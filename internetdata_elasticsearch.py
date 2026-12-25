#!/usr/bin/env python3
"""Loads InternetData's databases into Elasticsearch, and enriches the IP addresses in your logs with them.

Each database becomes an enrich policy of type `range`, and one ingest pipeline looks an event's addresses up in all of
them. Run it once a day: it loads each database whose build is newer than the one Elasticsearch has, and a running
pipeline goes from one build to the next without missing an event.

It needs Python 3.9 or later and nothing else, and Elasticsearch 7.16 or later.
"""

import argparse
import base64
import concurrent.futures
import csv
import gzip
import hashlib
import http.client
import io
import json
import os
import re
import secrets
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib

# ---- What is one brand's. The rest of this file is the same for each. ----

BRAND = 'internetdata'
TITLE = 'InternetData'
VERSION = '1.0.2'
SITE = 'https://internetdata.io'
DATABASE_API = '/api/v2/database'
EXAMPLE = 'ip_country_v1,ip_asn_v1'

# Each database's kind, which the pipeline knows it by, and the columns that are kept. A column named with a type is a
# number in Elasticsearch, and every other a keyword.
DATABASES = {
    'ip_country': ('country', ['continent', 'continent_name', 'country', 'country_name', 'timezone']),
    'ip_geolocation': (
        'geolocation',
        [
            'continent',
            'country',
            'country_name',
            'region_code',
            'region',
            'city',
            'latitude:double',
            'longitude:double',
            'timezone',
            'postal_code',
        ],
    ),
    'ip_asn': ('asn', ['asn:long', 'name', 'domain', 'type']),
    'ip_company': ('company', ['name', 'domain', 'type']),
    'vpn_ip_extended': ('vpn', ['provider', 'confidence']),
    'vpn_ip': ('vpn', ['provider', 'confidence']),
    'tor_ip': ('tor', ['confidence']),
    'relay_ip': ('relay', ['provider', 'confidence']),
    'hosting_ip': ('hosting', ['provider', 'confidence']),
    'resproxy_ip': ('residential', ['provider']),
    'mobproxy_ip': ('mobile', ['provider']),
    'dcproxy_ip': ('datacenter', ['provider']),
    'ispproxy_ip': ('isp', ['provider']),
    'pubproxy_ip': ('public', ['exit', 'entry', 'protocols']),
}

# Removes a field however its keys are written: a.b is one key to a script, and to Elasticsearch the same field as b
# under a, as it is in a map inside a list.
FORGET = """
void forget(def at, String field) {
  if (at instanceof List) {
    for (def one : at) { forget(one, field); }
  } else if (at instanceof Map) {
    for (def key : new ArrayList(at.keySet())) {
      if (key == field || key.startsWith(field + '.')) { at.remove(key); }
    }
  }
}
"""

# Runs before the lookups: every database is asked about one address. Of several, in a list such as host.ip or under
# keys that Elasticsearch reads as one field, that is the first public one, since a lookup of them all would mix what
# two databases say of two addresses. What the event says already under this brand's name goes, whether it's an older answer or something its sender wrote.
CHOOSE = (
    FORGET
    + """
boolean isFour(String ip) {
  int parts = 0;
  int start = 0;
  for (int i = 0; i <= ip.length(); i++) {
    if (i < ip.length() && ip.charAt(i) != (char)'.') {
      if (ip.charAt(i) < (char)'0' || ip.charAt(i) > (char)'9') { return false; }
      continue;
    }
    String part = ip.substring(start, i);
    if (part.isEmpty() || part.length() > 3 || part.length() > 1 && part.startsWith('0')) { return false; }
    if (Integer.parseInt(part) > 255) { return false; }
    parts++;
    start = i + 1;
  }
  return parts == 4;
}
boolean isAddress(String ip) {
  int last = ip.lastIndexOf(':');
  if (last < 0) { return isFour(ip); }
  String six = ip;
  if (ip.indexOf('.') >= 0) {
    if (!isFour(ip.substring(last + 1))) { return false; }
    six = ip.substring(0, last + 1) + '0:0';
  }
  int gap = six.indexOf('::');
  if (gap >= 0 && six.indexOf('::', gap + 1) >= 0) { return false; }
  if (six.startsWith(':') && gap != 0 || six.endsWith(':') && !six.endsWith('::')) { return false; }
  int groups = 0;
  int digits = 0;
  for (int i = 0; i < six.length(); i++) {
    char c = six.charAt(i);
    if (c == (char)':') { digits = 0; continue; }
    if (!(c >= (char)'0' && c <= (char)'9' || c >= (char)'a' && c <= (char)'f' || c >= (char)'A' && c <= (char)'F')) {
      return false;
    }
    digits++;
    if (digits == 1) { groups++; }
    if (digits > 4) { return false; }
  }
  return gap >= 0 ? groups < 8 : groups == 8;
}
boolean isPrivate(String text) {
  String ip = text.toLowerCase();
  if (ip.startsWith('::ffff:') && ip.indexOf('.') > 0) { ip = ip.substring(7); }
  for (def start : ['10.', '192.168.', '127.', '169.254.', 'fe8', 'fe9', 'fea', 'feb', 'fc', 'fd']) {
    if (ip.startsWith(start)) { return true; }
  }
  if (ip.startsWith('172.') || ip.startsWith('100.')) {
    int dot = ip.indexOf('.', 4);
    int second = -1;
    try { second = Integer.parseInt(ip.substring(4, dot)); } catch (Exception e) { return true; }
    if (ip.startsWith('172.')) { return second >= 16 && second < 32; }
    return second >= 64 && second < 128;
  }
  return ip == '::1';
}
void collect(def ip, List held) {
  if (ip instanceof List) {
    for (def one : ip) { collect(one, held); }
  } else if (ip != null) { held.add(ip); }
}
void gather(def at, List held) {
  if (at instanceof List) {
    for (def one : at) { gather(one, held); }
  } else if (at instanceof Map) { collect(at.ip, held); }
}
def chosen = [:];
def said = ctx['internetdata'];
ctx.remove(params.lookup);
for (def root : params.roots) {
  forget(ctx, 'internetdata.' + root);
  forget(said, root);
  List held = new ArrayList();
  gather(ctx[root], held);
  collect(ctx[root + '.ip'], held);
  def ip = held.size() == 1 ? held[0] : null;
  for (def one : held) {
    if (one instanceof String && isAddress(one) && !isPrivate(one)) { ip = one; break; }
  }
  if (ip instanceof String) { chosen[root] = ['ip': ip]; }
}
if (said instanceof List) { said.removeIf(one -> one instanceof Map && one.isEmpty()); }
if ((said instanceof List || said instanceof Map) && said.isEmpty()) { ctx.remove('internetdata'); }
if (!chosen.isEmpty()) { ctx[params.lookup] = chosen; }
"""
)

# Runs after the lookups, on each of params.roots. The country and the network go where the Elastic Common Schema has
# them, in place of what an earlier geoip processor wrote, and the rest under this brand's own name.
SCRIPT = (
    FORGET
    + """
void gather(def at, String field, Map held) {
  if (!(at instanceof Map)) { return; }
  for (def entry : at.entrySet()) {
    if (entry.getKey().startsWith(field + '.')) { held[entry.getKey().substring(field.length() + 1)] = entry.getValue(); }
  }
  if (at[field] instanceof Map) { held.putAll(at[field]); }
}
for (def root : params.roots) {
  def found = ctx[params.lookup]?.get(root);
  if (found == null) { continue; }
  def side = ctx[root] instanceof Map ? ctx[root] : [:];
  def place = found.geolocation != null ? found.geolocation : found.country;
  if (place?.country != null) {
    Map had = [:];
    gather(ctx, root + '.geo', had);
    gather(side, 'geo', had);
    if (ctx[root] instanceof List) {
      // Only what one map that holds this address says, since two of them can name two places.
      for (def one : ctx[root]) {
        if (!(one instanceof Map) || one.ip != found.ip && !(one.ip instanceof List && one.ip.contains(found.ip))) { continue; }
        Map here = [:];
        gather(one, 'geo', here);
        if (here.country_iso_code == place.country) { had = here; break; }
      }
    }
    def geo = found.geolocation == null && had.country_iso_code == place.country ? had : [:];
    for (def field : params.geo.entrySet()) {
      if (place[field.getValue()] != null) { geo[field.getKey()] = place[field.getValue()]; }
    }
    if (place.latitude != null && place.longitude != null) {
      geo.location = ['lat': place.latitude, 'lon': place.longitude];
    }
    forget(ctx, root + '.geo');
    forget(ctx[root], 'geo');
    side.geo = geo;
  }
  def more = [:];
  if (found.asn != null) {
    forget(ctx, root + '.as');
    forget(ctx[root], 'as');
    side['as'] = ['number': found.asn.asn];
    if (found.asn.name != null) { side['as'].organization = ['name': found.asn.name]; }
    if (found.asn.type != null) { more.as_type = found.asn.type; }
    if (found.asn.domain != null) { more.as_domain = found.asn.domain; }
  }
  if (found.company != null) {
    def company = [:];
    for (def field : ['name', 'domain', 'type']) {
      if (found.company[field] != null) { company[field] = found.company[field]; }
    }
    more.company = company;
  }
  for (def flag : ['vpn', 'tor', 'relay', 'hosting']) {
    if (found[flag] == null) { continue; }
    more[flag] = true;
    if (found[flag].provider != null) { more[flag + '_provider'] = found[flag].provider; }
  }
  def proxies = [];
  def providers = [];
  for (def kind : ['residential', 'mobile', 'datacenter', 'isp', 'public']) {
    def proxy = found[kind];
    if (proxy == null) { continue; }
    // A public proxy's requests come out of one address and go into another, not always the same.
    if (kind == 'public' && proxy[root == 'destination' || root == 'server' ? 'entry' : 'exit'] != 'true') { continue; }
    proxies.add(kind);
    if (proxy.provider != null && !providers.contains(proxy.provider)) { providers.add(proxy.provider); }
  }
  if (!proxies.isEmpty()) { more.proxy = proxies; }
  if (!providers.isEmpty()) { more.proxy_provider = providers; }
  if (!more.isEmpty()) {
    // A list holds what a line says of its own there, and to Elasticsearch one more map in it is the same field. A bare
    // value beside a map is refused, and the document with it.
    if (ctx[params.brand] instanceof List) {
      ctx[params.brand].removeIf(one -> !(one instanceof Map));
      ctx[params.brand].add([(root): more]);
    } else {
      if (!(ctx[params.brand] instanceof Map)) { ctx[params.brand] = [:]; }
      ctx[params.brand][root] = more;
    }
  }
  if (side.isEmpty()) { continue; }
  // In a list of maps, one more map is the same field to Elasticsearch.
  if (ctx[root] instanceof List) {
    // With its address, by which a second time through this pipeline finds what it says.
    side.ip = found.ip;
    ctx[root].add(side);
  }
  else if (ctx[root] == null || ctx[root] instanceof Map) { ctx[root] = side; }
}
"""
)
GEO = {
    'continent_code': 'continent',
    'continent_name': 'continent_name',
    'country_iso_code': 'country',
    'country_name': 'country_name',
    'region_iso_code': 'region_code',
    'region_name': 'region',
    'city_name': 'city',
    'postal_code': 'postal_code',
    'timezone': 'timezone',
}

# ---- What every brand shares. ----

USER_AGENT = f'{BRAND}-elasticsearch/{VERSION}'
KEY_VARIABLE = f'{BRAND.upper()}_API_KEY'
LOOKUP = f'{BRAND}_lookup'
# Of a proxy database's windows, the first of these that you have a license for.
WINDOWS = ['7d', '1d', '14d', '30d', '60d', '90d', '']
# How much one bulk request holds, and how many are on their way at once.
BATCH_BYTES = 4_000_000
WORKERS = 4


# What reading a download that broke off, or that isn't one, raises.
UNREADABLE = (OSError, EOFError, zlib.error, http.client.HTTPException, csv.Error, LookupError, ValueError)
# A run takes minutes, so an index this old, in seconds, is one that broke off.
LEFT_BEHIND = 12 * 3600


class Failure(Exception):
    """Something the reader can act on, said in one line."""

    def __init__(self, message, status=None):
        super().__init__(message)
        self.status = status


class Elasticsearch:
    def __init__(self, url, api_key=None, username=None, password=None, ca_certs=None):
        parts = urllib.parse.urlsplit(url if '//' in url else f'https://{url}')
        self.secure = parts.scheme == 'https'
        self.host = parts.hostname
        self.port = parts.port or (443 if self.secure else 9200)
        self.prefix = parts.path.rstrip('/')
        self.context = ssl.create_default_context(cafile=ca_certs) if self.secure else None
        self.headers = {'User-Agent': USER_AGENT, 'Accept': 'application/json'}
        if api_key:
            self.headers['Authorization'] = f'ApiKey {api_key}'
        elif username:
            self.headers['Authorization'] = (
                'Basic ' + base64.b64encode(f'{username}:{password or ""}'.encode()).decode()
            )
        self.local = threading.local()
        self.answered = False

    def call(self, method, path, body=None, missing=None, timeout=600):
        """One call, answered with its JSON, or with `missing` where Elasticsearch says 404 and that is given."""
        lines = isinstance(body, bytes)
        payload = body if lines or body is None else json.dumps(body).encode()
        headers = dict(self.headers)
        if payload is not None:
            headers['Content-Type'] = 'application/x-ndjson' if lines else 'application/json'
        for attempt in range(8):
            try:
                status, text = self.send(method, self.prefix + path, payload, headers, timeout)
            except ssl.SSLCertVerificationError as error:
                raise Failure(
                    f'this machine does not trust the certificate of {self.host}:{self.port} ({error.verify_message}): '
                    'name the file of the authority that signed it in ELASTICSEARCH_CA_CERTS'
                ) from error
            except (OSError, http.client.HTTPException) as error:
                self.local.connection = None
                # One that has answered before is worth waiting for, and a wrong address is not.
                if attempt == 7 or not self.answered:
                    raise Failure(f"can't reach Elasticsearch at {self.host}:{self.port}: {error}") from error
                time.sleep(min(2**attempt, 30))
                continue
            self.answered = True
            # Elasticsearch is busy, or a node of it is on its way out.
            if status in (429, 502, 503, 504) and attempt < 7:
                time.sleep(min(2**attempt, 30))
                continue
            break
        if status == 404 and missing is not None:
            return missing
        answer = json.loads(text) if text.strip().startswith(('{', '[')) else {}
        if status >= 300:
            error = answer.get('error', text) if isinstance(answer, dict) else text
            reason = error.get('reason') if isinstance(error, dict) else str(error)[:300]
            if status in (401, 403):
                reason = f'{reason}. The README lists the privileges it needs'
            raise Failure(f'Elasticsearch refused {method} {path.split("?")[0]} ({status}): {reason}', status)
        return answer

    def send(self, method, path, payload, headers, timeout):
        connection = getattr(self.local, 'connection', None)
        if connection is None:
            connection = (
                http.client.HTTPSConnection(self.host, self.port, timeout=timeout, context=self.context)
                if self.secure
                else http.client.HTTPConnection(self.host, self.port, timeout=timeout)
            )
            self.local.connection = connection
        connection.request(method, path, body=payload, headers=headers)
        response = connection.getresponse()
        return response.status, response.read().decode('utf-8', 'replace')


class Databases:
    """The brand's database API."""

    refusals = {
        'UNAUTHORIZED': f'{TITLE} does not accept the key, or the key lacks the "Download databases" permission',
        'NOT_LICENSED': 'your organization has no license for it',
        'LICENSE_EXPIRED': 'its license has ended',
        'IP_NOT_ALLOWED': 'the key may not be used from this address',
    }

    def __init__(self, key, site):
        self.key = key
        self.site = site

    def open(self, what, **query):
        url = f'{self.site}{DATABASE_API}/{what}?{urllib.parse.urlencode(query)}'
        request = urllib.request.Request(url, headers={'User-Agent': USER_AGENT})
        # Kept off the storage a download is redirected to.
        request.add_unredirected_header('Authorization', f'Bearer {self.key}')
        try:
            return urllib.request.urlopen(request, timeout=300)
        except urllib.error.HTTPError as error:
            try:
                code = json.loads(error.read()).get('rc')
            except ValueError:
                code = None
            raise Failure(self.refusals.get(code, f'{TITLE} answered {code or error.code}')) from error
        except (OSError, http.client.HTTPException) as error:
            raise Failure(f"can't reach {TITLE}: {error}") from error

    def ask(self, what, **query):
        with self.open(what, **query) as response:
            try:
                return json.load(response)
            except UNREADABLE as error:
                raise Failure(f"can't read what {TITLE} answered: {error}") from error

    def licensed(self):
        """The newest version of each database your organization may download today."""
        found = {}
        for database in self.ask('list')['databases']:
            if database.get('standing') == 'licensed' and database.get('versions'):
                found[database['base']] = max(database['versions'], key=lambda version: version['version'])['id']
        return found


class Hashed(io.RawIOBase):
    """A download that keeps its own checksum as it is read."""

    def __init__(self, response):
        self.response = response
        self.sha256 = hashlib.sha256()

    def readable(self):
        return True

    def readinto(self, buffer):
        chunk = self.response.read(len(buffer))
        buffer[: len(chunk)] = chunk
        self.sha256.update(chunk)
        return len(chunk)


def base_of(database):
    """The database a version is of, without its window: resproxy_ip of resproxy_ip_7d_v1."""
    return re.sub(r'(_\d+d)?(_v\d+)?$', '', database)


def number(text):
    """An address as a number that orders with its neighbors."""
    return int.from_bytes(socket.inet_pton(socket.AF_INET6 if ':' in text else socket.AF_INET, text), 'big')


def address(value, six):
    return socket.inet_ntop(socket.AF_INET6 if six else socket.AF_INET, value.to_bytes(16 if six else 4, 'big'))


def documents(rows, columns):
    """The rows as documents, neighbors that say the same joined into one range: a list of single addresses has many."""
    header = next(rows, None)
    if header is None:
        raise ValueError('it is empty')
    at = {name: position for position, name in enumerate(header)}
    first, last = (at['start_ip'], at['end_ip']) if 'start_ip' in at else (at['ip'], at['ip'])
    # A column the file has no longer is left out, as an empty value is.
    kept = [
        (name, at[name], {'long': int, 'double': float}.get(kind, str))
        for name, _, kind in (column.partition(':') for column in columns)
        if name in at
    ]
    start = end = values = None
    six = False
    for row in rows:
        low, high = number(row[first]), number(row[last])
        now = tuple(row[position] for _, position, _ in kept)
        six_now = ':' in row[first]
        if now == values and six == six_now and low == end + 1:
            end = high
            continue
        if values is not None:
            yield document(start, end, six, kept, values)
        start, end, values, six = low, high, now, six_now
    if values is not None:
        yield document(start, end, six, kept, values)


def document(start, end, six, kept, values):
    found = {name: kind(value) for (name, _, kind), value in zip(kept, values) if value != ''}
    found['range'] = {'gte': address(start, six), 'lte': address(end, six)}
    return found


def load(es, databases, database, build, columns):
    """Puts one build into an index of its own, and answers its name, how many ranges it holds and an address in it."""
    # Its name is no other run's, so two at once don't take each other's away.
    index = f'{BRAND}-{database}-{build}-{secrets.token_hex(3)}'
    # Neither searched nor sorted by, these cost only their place in the document, and ES|QL finds them.
    fields = {name: {'type': kind, 'index': False, 'doc_values': False} for name, kind in typed(columns)}
    settings = {'number_of_shards': 1, 'number_of_replicas': 0, 'refresh_interval': '-1', 'index.hidden': True}
    properties = {'range': {'type': 'ip_range'}, **fields}
    es.call('PUT', f'/{index}', {'settings': settings, 'mappings': {'dynamic': 'strict', 'properties': properties}})
    try:
        count, probe = fill(es, databases, database, build, columns, index)
        es.call('POST', f'/{index}/_refresh')
        held = es.call('GET', f'/{index}/_count')['count']
        if held != count:
            raise Failure(f'Elasticsearch holds {held} of its {count} ranges')
        return index, count, probe
    except Failure:
        es.call('DELETE', f'/{index}?ignore_unavailable=true')
        raise
    except UNREADABLE as error:
        es.call('DELETE', f'/{index}?ignore_unavailable=true')
        reason = str(error) or type(error).__name__
        raise Failure(f'the download broke off, or is not the file it should be ({reason})') from error


def fill(es, databases, database, build, columns, index):
    """Streams a database into an index, and answers how many ranges that made and an address in the first."""
    count, probe, waiting = 0, None, set()
    asked = sum_of(databases, database)
    with databases.open('download', id=database, format='csvgz') as response:
        download = Hashed(response)
        pool = concurrent.futures.ThreadPoolExecutor(WORKERS)
        try:
            with gzip.open(io.BufferedReader(download, 1 << 20), 'rt', encoding='utf-8', newline='') as text:
                for batch, size, first in batches(documents(csv.reader(text), columns), build):
                    count += size
                    probe = probe or first
                    waiting.add(pool.submit(bulk, es, index, batch))
                    if len(waiting) >= WORKERS * 2:
                        done, waiting = concurrent.futures.wait(waiting, return_when=concurrent.futures.FIRST_COMPLETED)
                        for finished in done:
                            finished.result()
                for rest in waiting:
                    rest.result()
            while download.read(1 << 20):
                pass
        finally:
            pool.shutdown(cancel_futures=True)
    found = download.sha256.hexdigest()
    # Asked again only where it has to be, since a new build can come out while a long download runs.
    if found != asked and found != sum_of(databases, database):
        raise Failure('the download does not match its checksum')
    if not count:
        raise Failure('the download holds no ranges')
    return count, probe


def sum_of(databases, database):
    return databases.ask('checksum', id=database, format='csvgz')['checksums']['sha256']


def batches(found, build):
    """Bulk requests of the documents. Each one's number is its ID, so that a request sent twice changes nothing."""
    lines, held, first = [], 0, None
    for number_of, entry in enumerate(found, 1):
        line = json.dumps({**entry, 'build': build}, ensure_ascii=False, separators=(',', ':'))
        lines.append(f'{{"index":{{"_id":"{number_of}"}}}}\n{line}\n')
        held += len(line)
        first = first or entry['range']['gte']
        if held >= BATCH_BYTES:
            yield ''.join(lines).encode(), len(lines), first
            lines, held = [], 0
    if lines:
        yield ''.join(lines).encode(), len(lines), first


def bulk(es, index, batch):
    for attempt in range(8):
        answer = es.call('POST', f'/{index}/_bulk?filter_path=errors,items.*.error.type,items.*.error.reason', batch)
        if not answer.get('errors'):
            return
        refused = [item['index']['error'] for item in answer['items'] if item.get('index', {}).get('error')]
        # A busy cluster turns some of a request away, and takes it a little later.
        busy = all(error.get('type') == 'es_rejected_execution_exception' for error in refused)
        if not busy or attempt == 7:
            raise Failure(f'Elasticsearch refused a range: {refused[0].get("reason")}')
        time.sleep(min(2**attempt, 30))


def execute(es, database, build, index, columns, probe):
    """Has the policy read the new index, which every node then uses at once, and removes it: the policy has its own."""
    policy = f'{BRAND}-{database}'
    alias = policy
    actions = [{'add': {'index': index, 'alias': alias, 'is_hidden': True}}]
    for old in es.call('GET', f'/_alias/{alias}?expand_wildcards=all', missing={}):
        if old != index:
            actions.insert(0, {'remove_index': {'index': old}})
    es.call('POST', '/_aliases', {'actions': actions})
    made = policy not in policies(es)
    if made:
        config = {'indices': alias, 'match_field': 'range', 'enrich_fields': [name for name, _ in typed(columns)]}
        es.call('PUT', f'/_enrich/policy/{policy}', {'range': config})
    try:
        task = es.call('POST', f'/_enrich/policy/{policy}/_execute?wait_for_completion=false')['task']
        while not es.call('GET', f'/_tasks/{task}', missing={'completed': True}).get('completed'):
            time.sleep(1)
        # A task that ends doesn't say how, so the policy itself is asked which build it has.
        for _ in range(30):
            if build_of(es, policy, probe) == build:
                return
            time.sleep(1)
        raise Failure(f'the enrich policy {policy} did not take the new build: the log of Elasticsearch says why')
    except Failure:
        if made:
            # One that never had an index can be in no pipeline.
            es.call('DELETE', f'/_enrich/policy/{policy}', missing={})
        raise


def build_of(es, policy, probe):
    """The build a policy answers with, for an address the newest build holds."""
    lookup = {'enrich': {'policy_name': policy, 'field': 'ip', 'target_field': 'found', 'max_matches': 1}}
    body = {'pipeline': {'processors': [lookup]}, 'docs': [{'_source': {'ip': probe}}]}
    try:
        document = es.call('POST', '/_ingest/pipeline/_simulate', body)['docs'][0]
    except Failure:
        return None
    return document.get('doc', {}).get('_source', {}).get('found', {}).get('build')


def typed(columns):
    """The columns with their types, and the build, which says what a policy holds."""
    return [(name, kind or 'keyword') for name, _, kind in (column.partition(':') for column in [*columns, 'build'])]


def clear(es, older_than):
    """Removes the index of a run that broke off, which is any that is older than a run takes."""
    path = f'/{BRAND}-*?expand_wildcards=all&allow_no_indices=true&filter_path=*.settings.index.creation_date'
    for index, found in es.call('GET', path).items():
        name = re.fullmatch(rf'{BRAND}-(\w+_v\d+)-\d{{8}}-[0-9a-f]{{6}}', index)
        age = time.time() - int(found['settings']['index']['creation_date']) / 1000
        if name and base_of(name[1]) in DATABASES and age > older_than:
            es.call('DELETE', f'/{index}')


def drop(es, policy):
    """Removes an enrich policy, unless another pipeline names it."""
    try:
        es.call('DELETE', f'/_enrich/policy/{policy}', missing={})
        return True
    except Failure as error:
        if error.status != 409:
            raise
        return False


def policies(es):
    """This brand's enrich policies, by name, with the fields of each."""
    found = {}
    for entry in es.call('GET', '/_enrich/policy')['policies']:
        config = entry['config'].get('range')
        if config and config['name'].startswith(f'{BRAND}-') and database_of(config['name']):
            found[config['name']] = config['enrich_fields']
    return found


def database_of(policy):
    """The database a policy is of, or None for one this doesn't make."""
    database = policy.removeprefix(f'{BRAND}-')
    return database if re.fullmatch(r'\w+_v\d+', database) and base_of(database) in DATABASES else None


def looked_up(roots):
    return ', '.join(f'{root}.ip' for root in roots)


def pipeline(builds, roots):
    """The ingest pipeline: an address of each field, one lookup in each database, and the script that writes it all."""
    params = {'roots': roots, 'lookup': LOOKUP}
    choice = {'description': 'Takes one address of each field', 'source': CHOOSE, 'params': params}
    processors = [{'script': choice}]
    for root in roots:
        for database in builds:
            processors.append(
                {
                    'enrich': {
                        'description': f'Looks {root}.ip up in {database}',
                        'policy_name': f'{BRAND}-{database}',
                        'field': f'{LOOKUP}.{root}.ip',
                        'target_field': f'{LOOKUP}.{root}.{DATABASES[base_of(database)][0]}',
                        'ignore_missing': True,
                        'max_matches': 1,
                        'on_failure': [
                            {'append': {'field': 'tags', 'value': [f'_{LOOKUP}_failure'], 'allow_duplicates': False}}
                        ],
                    }
                }
            )
    processors.append(
        {
            'script': {
                'description': 'Writes what was found',
                'if': f'ctx.{LOOKUP} != null',
                'source': SCRIPT,
                'params': {**params, 'geo': GEO, 'brand': BRAND},
            }
        }
    )
    processors.append({'remove': {'field': LOOKUP, 'ignore_missing': True}})
    return {
        'description': f"Adds what {TITLE}'s databases know of {looked_up(roots)}. {USER_AGENT} keeps it.",
        '_meta': {'managed_by': USER_AGENT, 'builds': builds, 'fields': roots},
        'processors': processors,
    }


def choose(databases, asked):
    """The databases to load: those asked for, or the ones your organization is licensed for that the pipeline knows."""
    if asked:
        unknown = [database for database in asked if base_of(database) not in DATABASES]
        if unknown:
            raise Failure(
                f'--databases names {", ".join(unknown)}, which the pipeline has no use for: '
                f'it knows {", ".join(DATABASES)}'
            )
        return asked
    licensed = databases.licensed()
    chosen = {}
    for base, (kind, _) in DATABASES.items():
        window = next((window for window in WINDOWS if f'{base}_{window}'.rstrip('_') in licensed), None)
        if window is not None and kind not in chosen:
            chosen[kind] = licensed[f'{base}_{window}'.rstrip('_')]
    # A country database says nothing that a geolocation one doesn't.
    if 'geolocation' in chosen:
        chosen.pop('country', None)
    return list(chosen.values())


def current(es, name):
    """The pipeline's own record of what it was built with."""
    found = es.call('GET', f'/_ingest/pipeline/{name}', missing={}).get(name)
    if found is None:
        return {}, [], None
    meta = found.get('_meta') or {}
    if not str(meta.get('managed_by', '')).startswith(f'{BRAND}-elasticsearch/'):
        raise Failure(
            f'Elasticsearch has an ingest pipeline named {name} that this did not make: choose another with --pipeline'
        )
    return meta.get('builds', {}), meta.get('fields', []), meta['managed_by']


def kind_of(database):
    return DATABASES.get(base_of(database), (None,))[0]


def subject(database):
    """What a database says of an address. Two can say the same: IP Geolocation has the country IP Country has."""
    kind = kind_of(database)
    return 'place' if kind in ('country', 'geolocation') else kind


def ended(builds, wanted):
    """The databases a pipeline looks up that no license covers any more, nor another database that says as much."""
    kinds = {kind_of(database) for database in wanted}
    # IP Geolocation has all that IP Country has, and IP Country only the country of what IP Geolocation has.
    return [old for old in builds if not kinds & {kind_of(old), 'geolocation' if kind_of(old) == 'country' else None}]


def update(es, databases, args):
    builds, roots, maker = current(es, args.pipeline)
    wanted = choose(databases, args.databases)
    clear(es, LEFT_BEHIND)
    known = policies(es)
    # Another version of this makes another pipeline, though no build is new.
    stale = args.fields != roots or maker != USER_AGENT
    failed = False
    loaded = {}
    for database in wanted:
        columns = DATABASES[base_of(database)][1]
        fields = [name for name, _ in typed(columns)]
        policy = f'{BRAND}-{database}'
        try:
            build = databases.ask('metadata', id=database)['updated'].replace('-', '')
            if builds.get(database) == build and known.get(policy) == fields:
                say(f'{database}: {build} is loaded already')
                loaded[database] = build
                continue
            started = time.monotonic()
            index, count, probe = load(es, databases, database, build, columns)
            try:
                if policy in known and known[policy] != fields:
                    # A policy can't change, nor go while a pipeline names it: ours does without it for a moment.
                    rest = {name: made for name, made in {**builds, **loaded}.items() if name != database}
                    there = {name: made for name, made in rest.items() if f'{BRAND}-{name}' in known}
                    es.call('PUT', f'/_ingest/pipeline/{args.pipeline}', pipeline(there, roots or args.fields))
                    stale = True
                    es.call('DELETE', f'/_enrich/policy/{policy}')
                    # No later database's pipeline may name it, should this one not be made again.
                    del known[policy]
                execute(es, database, build, index, columns, probe)
                known[policy] = fields
            finally:
                es.call('DELETE', f'/{index}?ignore_unavailable=true')
            loaded[database] = build
            say(f'{database}: loaded {build}, {count:,} ranges in {time.monotonic() - started:.0f} s')
        except Failure as error:
            failed = True
            say(f'{database}: {error}')
            # What answered this until now goes on doing so, where its policy is still there.
            there = policies(es)
            for old, made in builds.items():
                if subject(old) == subject(database) and f'{BRAND}-{old}' in there:
                    loaded.setdefault(old, made)
    # A pipeline whose every license has ended is left with no lookup, and not deleted: another may name it.
    if not loaded and (args.databases or not maker):
        raise Failure('no database is loaded, so there is no pipeline to make')
    if stale or loaded != builds:
        es.call('PUT', f'/_ingest/pipeline/{args.pipeline}', pipeline(loaded, args.fields))
        if loaded:
            say(f'the ingest pipeline {args.pipeline} looks up {looked_up(args.fields)} in {len(loaded)} databases')
    # A license that ended takes its fields with it, which a run that ends well would never tell anybody.
    for old in [] if args.databases else ended(builds, wanted):
        if old not in loaded:
            failed = True
            say(f'{old}: your organization has no license for it any more, so nothing is looked up in it')
    for policy in policies(es):
        if database_of(policy) not in loaded and drop(es, policy):
            say(f'removed {policy}, which no pipeline uses')
    if not loaded:
        raise Failure(f'no database is loaded, so the ingest pipeline {args.pipeline} looks nothing up')
    return failed


def remove(es, _, args):
    if current(es, args.pipeline)[2]:
        es.call('DELETE', f'/_ingest/pipeline/{args.pipeline}')
    left = [policy for policy in sorted(policies(es)) if not drop(es, policy)]
    clear(es, 0)
    say(f'removed the ingest pipeline {args.pipeline} and its enrich policies')
    if left:
        say(f'left {", ".join(left)}, which another pipeline uses')
    return False


def say(line):
    print(line, flush=True)


def names(text):
    return [name for name in re.split(r'[\s,]+', text) if name]


def env(name, default=None):
    """A setting, without the line ending that a file from Windows leaves on it."""
    return os.environ.get(name, '').strip('\r\n') or default


def main():
    parser = argparse.ArgumentParser(
        description=__doc__.split('\n\n')[0],
        epilog=f'Environment: {KEY_VARIABLE}, a key with the "Download databases" permission. ELASTICSEARCH_URL. '
        'ELASTICSEARCH_API_KEY, or ELASTICSEARCH_USERNAME and ELASTICSEARCH_PASSWORD. ELASTICSEARCH_CA_CERTS, a file '
        'with the certificate of your own authority.',
    )
    parser.add_argument(
        'command',
        nargs='?',
        choices=['update', 'remove'],
        default='update',
        help='update loads what is new (the default); remove takes the pipeline and its policies away',
    )
    parser.add_argument(
        '--databases',
        type=names,
        metavar='IDS',
        default=names(env(f'{BRAND.upper()}_DATABASES', '')),
        help=f'the databases to load, such as {EXAMPLE} (default: all you are licensed for that it knows)',
    )
    parser.add_argument(
        '--fields',
        type=names,
        metavar='NAMES',
        default=['source', 'destination'],
        help='whose .ip to look up (default: source,destination)',
    )
    parser.add_argument(
        '--pipeline', metavar='NAME', default=BRAND, help=f'the ingest pipeline to make (default: {BRAND})'
    )
    parser.add_argument('--version', action='version', version=USER_AGENT)
    args = parser.parse_args()
    try:
        nested = [name for name in args.fields if not re.fullmatch(r'\w+', name)]
        if nested:
            raise Failure(f'--fields names {", ".join(nested)}: it takes a field that has an ip, such as source')
        url = env('ELASTICSEARCH_URL')
        if not url:
            raise Failure('ELASTICSEARCH_URL is not set')
        key = env(KEY_VARIABLE)
        if not key and args.command == 'update':
            raise Failure(f'{KEY_VARIABLE} is not set')
        es = Elasticsearch(
            url,
            env('ELASTICSEARCH_API_KEY'),
            env('ELASTICSEARCH_USERNAME'),
            env('ELASTICSEARCH_PASSWORD'),
            env('ELASTICSEARCH_CA_CERTS'),
        )
        databases = Databases(key, env(f'{BRAND.upper()}_URL', SITE))
        failed = {'update': update, 'remove': remove}[args.command](es, databases, args)
    except Failure as error:
        print(f'{os.path.basename(sys.argv[0])}: {error}', file=sys.stderr)
        return 1
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
