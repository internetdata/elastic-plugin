"""A stand-in for InternetData's database API, whose addresses are ones kept for documentation (RFC 5737, RFC 3849)."""

import csv
import gzip
import hashlib
import io
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

PLACE = 'start_ip,end_ip,continent,country,country_name,region_code,region,city,latitude,longitude,timezone,postal_code'
COUNTRY = 'start_ip,end_ip,continent,continent_name,country,country_name,timezone,currency_code'
DATABASES = {
    'ip_country_v1': f"""{COUNTRY}
192.0.2.0,192.0.2.127,NA,North America,US,United States,America/Chicago,USD
192.0.2.128,192.0.2.255,NA,North America,US,United States,America/Chicago,USD
198.51.100.0,198.51.100.255,EU,Europe,DE,Germany,Europe/Berlin,EUR
203.0.113.0,203.0.113.255,EU,Europe,NL,The Netherlands,Europe/Amsterdam,EUR
2001:db8::,2001:db8:ffff:ffff:ffff:ffff:ffff:ffff,EU,Europe,SE,Sweden,Europe/Stockholm,SEK""",
    'ip_geolocation_v1': f"""{PLACE}
198.51.100.0,198.51.100.255,EU,DE,Germany,DE-HE,Hesse,Frankfurt am Main,50.11092,8.68213,Europe/Berlin,60311""",
    'ip_asn_v1': """start_ip,end_ip,prefix,asn,name,domain,type,country,rpki_status
192.0.2.0,192.0.2.255,192.0.2.0/24,64496,"Example Corporation, Inc.",example.com,business,US,valid
198.51.100.0,198.51.100.255,198.51.100.0/24,64497,Example Hosting,example.net,hosting,DE,valid
203.0.113.0,203.0.113.255,203.0.113.0/24,64498,Example Telecom,example.org,isp,NL,valid
2001:db8::,2001:db8:ffff:ffff:ffff:ffff:ffff:ffff,2001:db8::/32,64499,"Örnek ""Net"" Networks",,isp,SE,valid""",
    'ip_company_v1': """start_ip,end_ip,name,domain,type,country
203.0.113.0,203.0.113.63,Example University,example.edu,education,NL""",
    'vpn_ip_v1': """start_ip,end_ip,provider,confidence,last_seen
198.51.100.10,198.51.100.10,example_vpn,high,2026-12-22
198.51.100.11,198.51.100.11,example_vpn,high,2026-12-23
198.51.100.12,198.51.100.12,,medium,2026-12-23""",
    'tor_ip_v1': """start_ip,end_ip,confidence,last_seen
198.51.100.66,198.51.100.66,high,2026-12-23""",
    'relay_ip_v1': """start_ip,end_ip,provider,confidence,last_seen
192.0.2.128,192.0.2.143,apple_private_relay,high,2026-12-23""",
    'hosting_ip_v1': """start_ip,end_ip,provider,confidence,last_seen
198.51.100.0,198.51.100.255,example_hosting,high,2026-12-23""",
    'resproxy_ip_7d_v1': """ip,provider,first_seen,last_seen,hits,hits_days_pct,providers_num
203.0.113.50,example_proxies,2026-12-20,2026-12-23,4,100,1""",
    'dcproxy_ip_30d_v1': """ip,provider,first_seen,last_seen,hits,hits_days_pct,providers_num
203.0.113.50,example_proxies,2026-12-20,2026-12-23,4,100,1
198.51.100.20,other_proxies,2026-12-20,2026-12-23,9,57,1""",
    'pubproxy_ip_7d_v1': """ip,exit,entry,protocols,num_ports,num_proxies,country,last_seen,last_usable
198.51.100.80,true,false,"http,https",1,1,DE,2026-12-23,2026-12-23
198.51.100.81,false,true,http,1,1,DE,2026-12-23,2026-12-23""",
}
# In the list, but not licensed.
UNLICENSED = ['mobproxy_ip_7d_v1']


class DatabaseApi:
    def __init__(self, port=0):
        self.updated = '2026-12-23'
        self.rows = dict(DATABASES)
        self.agents = set()
        self.downloads = []
        self.broken = set()
        self.truncated = set()
        # Whose checksum is answered once, and refused when it's asked for again.
        self.once = set()
        self.sums = []
        api = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                url = urlsplit(self.path)
                query = {name: values[0] for name, values in parse_qs(url.query).items()}
                if url.path.startswith('/storage/'):
                    # A presigned link refuses a request that signs in as well.
                    database = url.path.rsplit('/', 1)[1]
                    file = api.file(database)
                    if database in api.truncated:
                        file = file[: len(file) // 2]
                    return self.answer(400 if self.headers['Authorization'] else 200, file, 'application/gzip')
                api.agents.add(self.headers['User-Agent'])
                if self.headers['Authorization'] != 'Bearer test-key':
                    return self.answer(401, {'rc': 'UNAUTHORIZED'})
                if not url.path.startswith('/api/v2/database/'):
                    return self.answer(404, {'error': 'no such route'})
                what, database = url.path.rsplit('/', 1)[1], query.get('id')
                if what == 'list':
                    return self.answer(
                        200,
                        {
                            'databases': [
                                {
                                    'base': re.sub(r'_v\d+$', '', name),
                                    'standing': standing,
                                    'versions': [{'id': name, 'version': 1}],
                                }
                                for standing, listed in (('licensed', api.rows), ('unlicensed', UNLICENSED))
                                for name in listed
                            ]
                        },
                    )
                if what == 'metadata':
                    return self.answer(200, {'id': database, 'updated': api.updated})
                if database not in api.rows:
                    return self.answer(403, {'rc': 'NOT_LICENSED'})
                if what == 'download':
                    api.downloads.append(database)
                    self.send_response(302)
                    self.send_header('Location', f'/storage/{database}')
                    self.send_header('Content-Length', '0')
                    return self.end_headers()
                api.sums.append(database)
                if database in api.once and api.sums.count(database) > 1:
                    return self.answer(500, {'rc': 'INTERNAL'})
                digest = '0' * 64 if database in api.broken else hashlib.sha256(api.file(database)).hexdigest()
                return self.answer(200, {'checksums': {'sha256': digest}})

            def answer(self, status, body, kind='application/json'):
                body = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(status)
                self.send_header('Content-Type', kind)
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(('0.0.0.0', port), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def file(self, database):
        return gzip.compress((self.rows[database] + '\n').encode(), mtime=0)


def rows(text):
    return csv.reader(io.StringIO(text))
