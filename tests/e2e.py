"""The loader and its pipeline in a real Elasticsearch, which scripts/e2e.sh starts: python3 tests/e2e.py <its URL>"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import internetdata_elasticsearch as loader  # noqa: E402
from stand_in import DatabaseApi  # noqa: E402

here = os.path.join(os.path.dirname(__file__), '..')
url = sys.argv[1]
admin = loader.Elasticsearch(url, username='elastic', password='test-password')
for _ in range(120):
    try:
        version = admin.call('GET', '/')['version']['number']
        admin.call('GET', '/_cluster/health?wait_for_status=yellow&timeout=30s')
        break
    except loader.Failure:
        time.sleep(1)
api = DatabaseApi()

# Everything the loader does, it does with the privileges the README asks for and no more.
granted = admin.call(
    'POST',
    '/_security/api_key',
    {
        'name': 'loader',
        'role_descriptors': {'loader': json.load(open(os.path.join(here, 'privileges.json')))},
    },
)
encoded = granted.get('encoded') or loader.base64.b64encode(f'{granted["id"]}:{granted["api_key"]}'.encode()).decode()


def run(*args, **env):
    done = subprocess.run(
        [sys.executable, os.path.join(here, 'internetdata_elasticsearch.py'), *args],
        capture_output=True,
        text=True,
        env={
            **os.environ,
            'INTERNETDATA_API_KEY': 'test-key',
            'INTERNETDATA_URL': f'http://127.0.0.1:{api.port}',
            'ELASTICSEARCH_URL': url,
            'ELASTICSEARCH_API_KEY': encoded,
            **env,
        },
    )
    return done.returncode, done.stdout + done.stderr


def equal(got, want, what=''):
    assert got == want, (
        f'{what}\n got  {json.dumps(got, sort_keys=True, default=str)}\n'
        f' want {json.dumps(want, sort_keys=True, default=str)}'
    )


def enriched(event):
    answer = admin.call('POST', '/_ingest/pipeline/internetdata/_simulate', {'docs': [{'_source': event}]})['docs'][0]
    assert 'doc' in answer, json.dumps(answer)
    return answer['doc']['_source']


code, said = run()
equal(code, 0, said)
assert 'ip_company_v1: loaded 20261223, 1 ranges' in said, said
assert '10 databases' in said, said
place = {
    'continent_code': 'EU',
    'country_iso_code': 'DE',
    'country_name': 'Germany',
    'region_iso_code': 'DE-HE',
    'region_name': 'Hesse',
    'city_name': 'Frankfurt am Main',
    'postal_code': '60311',
    'timezone': 'Europe/Berlin',
    'location': {'lat': 50.11092, 'lon': 8.68213},
}
equal(
    enriched({'message': 'x', 'source': {'ip': '198.51.100.10', 'port': 1}, 'destination': {'ip': '10.0.0.1'}}),
    {
        'message': 'x',
        'destination': {'ip': '10.0.0.1'},
        'source': {
            'ip': '198.51.100.10',
            'port': 1,
            'geo': place,
            'as': {'number': 64497, 'organization': {'name': 'Example Hosting'}},
        },
        'internetdata': {
            'source': {
                'as_type': 'hosting',
                'as_domain': 'example.net',
                'vpn': True,
                'vpn_provider': 'example_vpn',
                'hosting': True,
                'hosting_provider': 'example_hosting',
            }
        },
    },
)
equal(
    enriched({'source': {'ip': '203.0.113.50'}})['internetdata']['source'],
    {
        'as_type': 'isp',
        'as_domain': 'example.org',
        'company': {'name': 'Example University', 'domain': 'example.edu', 'type': 'education'},
        'proxy': ['residential', 'datacenter'],
        'proxy_provider': ['example_proxies'],
    },
)
equal(enriched({'source': {'ip': '198.51.100.66'}})['internetdata']['source']['tor'], True)
equal(enriched({'source': {'ip': '192.0.2.130'}})['internetdata']['source']['relay_provider'], 'apple_private_relay')
equal(
    enriched({'source': {'ip': '2001:db8::7'}})['source']['as'],
    {'number': 64499, 'organization': {'name': 'Örnek "Net" Networks'}},
)
# Where a public proxy's requests come out is a source's business, and where they go in a destination's.
both = enriched({'source': {'ip': '198.51.100.80'}, 'destination': {'ip': '198.51.100.81'}})['internetdata']
equal([both['source']['proxy'], both['destination']['proxy']], [['public'], ['public']])
both = enriched({'source': {'ip': '198.51.100.81'}, 'destination': {'ip': '198.51.100.80'}})['internetdata']
equal(['proxy' in both['source'], 'proxy' in both['destination']], [False, False])
for event in (
    {'source': {'ip': '10.0.0.1'}},
    {'source': {'ip': '8.8.8.8', 'geo': {'country_iso_code': 'US'}}},
    {'message': 'x'},
    {'source': 'x'},
):
    equal(enriched(event), event)
equal(
    enriched({'source': {'ip': 'not an address'}}),
    {'source': {'ip': 'not an address'}, 'tags': ['_internetdata_lookup_failure']},
)
# IP Geolocation replaces what another database said of the place, whole.
equal(
    enriched({'source': {'ip': '198.51.100.10', 'geo': {'country_iso_code': 'FR', 'city_name': 'Paris', 'name': 'x'}}})[
        'source'
    ]['geo'],
    place,
)

code, said = run()
equal([code, said.count('is loaded already'), len(api.downloads)], [0, 10, 10], said)
left = [name for name in admin.call('GET', '/internetdata-*?expand_wildcards=all&allow_no_indices=true')]
equal(left, [], 'the source indices are gone, since the policies have their own copies')

# Named in logs@custom, it runs on every logs data stream, as the README says.
if tuple(map(int, version.split('.')[:2])) >= (8, 12):
    # Elasticsearch puts its own templates in place a little after it starts.
    while not admin.call('GET', '/_index_template/logs', missing={}):
        time.sleep(1)
    admin.call('PUT', '/_ingest/pipeline/logs@custom', {'processors': [{'pipeline': {'name': 'internetdata'}}]})
    admin.call(
        'POST',
        '/logs-nginx.access-default/_doc?refresh=true',
        {'@timestamp': '2026-12-23T10:00:00Z', 'source': {'ip': '203.0.113.50'}},
    )
    hits = admin.call(
        'POST',
        '/logs-nginx.access-default/_search',
        {
            'query': {
                'bool': {
                    'filter': [
                        {'term': {'source.as.number': 64498}},
                        {'term': {'internetdata.source.proxy': 'residential'}},
                        {'term': {'internetdata.source.company.type': 'education'}},
                    ]
                }
            }
        },
    )['hits']['hits']
    equal(len(hits), 1, 'the enriched log is not found by its new fields')
    admin.call(
        'POST',
        '/logs-nginx.access-default/_doc?refresh=true',
        {'@timestamp': '2026-12-23T10:00:00Z', 'source': {'ip': '198.51.100.10'}},
    )
    near = {'geo_distance': {'distance': '5km', 'source.geo.location': {'lat': 50.11, 'lon': 8.68}}}
    equal(
        admin.call('POST', '/logs-nginx.access-default/_count', {'query': near})['count'],
        1,
        'the coordinates are no geo_point',
    )
    admin.call('DELETE', '/_ingest/pipeline/logs@custom')

# With IP Country alone, the place another database gave stays where the two agree on the country.
code, said = run('--databases', 'ip_country_v1,ip_asn_v1', '--fields', 'client')
equal(code, 0, said)
assert 'removed internetdata-vpn_ip_v1, which no pipeline uses' in said, said
kept = enriched(
    {
        'client': {'ip': '198.51.100.10', 'geo': {'country_iso_code': 'DE', 'city_name': 'Berlin'}},
        'source': {'ip': '198.51.100.10'},
    }
)
equal(
    [kept['client']['geo']['city_name'], kept['client']['geo']['continent_name'], kept['source']],
    ['Berlin', 'Europe', {'ip': '198.51.100.10'}],
)
moved = enriched({'client': {'ip': '198.51.100.10', 'geo': {'country_iso_code': 'FR', 'city_name': 'Paris'}}})[
    'client'
]['geo']
equal(['city_name' in moved, moved['country_iso_code']], [False, 'DE'])

# A new build is swapped in under events that are being indexed, none of which goes without.
admin.call('PUT', '/logs', {'mappings': {'properties': {'client': {'properties': {'ip': {'type': 'ip'}}}}}})
sending, sent = True, 0


def index():
    global sent
    es = loader.Elasticsearch(url, username='elastic', password='test-password')
    while sending:
        es.call('POST', '/logs/_doc?pipeline=internetdata', {'client': {'ip': '198.51.100.10'}, 'n': sent})
        sent += 1


indexing = threading.Thread(target=index)
indexing.start()
time.sleep(1)
api.updated = '2026-12-24'
api.rows['ip_asn_v1'] = api.rows['ip_asn_v1'].replace('Example Hosting', 'Next Hosting')
code, said = run('--databases', 'ip_country_v1,ip_asn_v1', '--fields', 'client')
time.sleep(1)
sending = False
indexing.join()
equal(code, 0, said)
admin.call('POST', '/logs/_refresh')


def count(query):
    return admin.call('POST', '/logs/_count', {'query': query})['count']


def named(name):
    return count({'match_phrase': {'client.as.organization.name': name}})


equal(
    [count({'match_all': {}}), named('Example Hosting') + named('Next Hosting')],
    [sent, sent],
    'events without their network',
)
assert named('Example Hosting') > 0 and named('Next Hosting') > 0

# The policies answer ES|QL too, for logs that are already indexed.
if int(version.split('.')[0]) >= 8:
    rows = admin.call(
        'POST',
        '/_query',
        {
            'query': 'FROM logs | ENRICH internetdata-ip_asn_v1 ON client.ip WITH name, type'
            ' | STATS events = COUNT(*) BY name',
        },
    )['values']
    equal(rows, [[sent, 'Next Hosting']])

# A policy made by another version of the loader, with other fields, is made again.
admin.call('DELETE', '/_ingest/pipeline/internetdata')
admin.call('DELETE', '/_enrich/policy/internetdata-ip_asn_v1')
admin.call(
    'PUT', '/internetdata-old', {'mappings': {'properties': {'range': {'type': 'ip_range'}, 'asn': {'type': 'long'}}}}
)
admin.call(
    'PUT',
    '/_enrich/policy/internetdata-ip_asn_v1',
    {'range': {'indices': 'internetdata-old', 'match_field': 'range', 'enrich_fields': ['asn']}},
)
admin.call('POST', '/_enrich/policy/internetdata-ip_asn_v1/_execute')
admin.call('DELETE', '/internetdata-old')
older = loader.pipeline({'ip_country_v1': '20261224', 'ip_asn_v1': '20261224'}, ['source', 'destination'])
admin.call('PUT', '/_ingest/pipeline/internetdata', older)
code, said = run('--databases', 'ip_country_v1,ip_asn_v1')
equal(code, 0, said)
equal(enriched({'source': {'ip': '198.51.100.10'}})['source']['as']['organization']['name'], 'Next Hosting')

# Another version of the loader makes the pipeline again, though no build is new.
made = admin.call('GET', '/_ingest/pipeline/internetdata')['internetdata']
older = {**made['_meta'], 'managed_by': 'internetdata-elasticsearch/0.9.0'}
admin.call('PUT', '/_ingest/pipeline/internetdata', {'_meta': older, 'processors': made['processors'][-1:]})
code, said = run('--databases', 'ip_country_v1,ip_asn_v1')
equal([code, said.count('is loaded already')], [0, 2], said)
equal(enriched({'source': {'ip': '198.51.100.10'}})['source']['as']['number'], 64497)

# What someone else made under a name like ours stays, and so does what another run is filling.
admin.call(
    'PUT', '/internetdata-reports', {'mappings': {'properties': {'range': {'type': 'ip_range'}, 'a': {'type': 'long'}}}}
)
theirs = {'range': {'indices': 'internetdata-reports', 'match_field': 'range', 'enrich_fields': ['a']}}
admin.call('PUT', '/_enrich/policy/internetdata-reports', theirs)
admin.call('PUT', '/internetdata-ip_asn_v1-20261224-abcdef', {})
# A second pipeline shares the policies, and takes none away that the first still names.
code, said = run('--pipeline', 'web', '--databases', 'ip_asn_v1', '--fields', 'client')
equal(code, 0, said)
code, said = run('remove', '--pipeline', 'web')
equal(code, 0, said)
assert 'left internetdata-ip_asn_v1, internetdata-ip_country_v1, which another pipeline uses' in said, said
equal(
    sorted(entry['config']['range']['name'] for entry in admin.call('GET', '/_enrich/policy')['policies']),
    [
        'internetdata-ip_asn_v1',
        'internetdata-ip_country_v1',
        'internetdata-reports',
    ],
)
equal(list(admin.call('GET', '/internetdata-*?expand_wildcards=all')), ['internetdata-reports'])
equal(enriched({'source': {'ip': '198.51.100.10'}})['source']['geo']['country_iso_code'], 'DE')

# Every database is asked about one address of a list, the first public one.
listed = enriched(
    {'source': {'ip': ['10.0.0.1', '198.51.100.10', '203.0.113.50']}, 'destination': {'ip': ['10.0.0.1']}}
)
equal([listed['source']['as']['number'], listed['source']['geo']['country_iso_code']], [64497, 'DE'])
equal(listed['destination'], {'ip': ['10.0.0.1']})
for address, passed_over in (
    ('172.15.0.1', False),
    ('172.31.0.1', True),
    ('100.64.0.1', True),
    ('fe80::1', True),
    ('febf::1', True),
    ('::ffff:10.0.0.1', True),
    ('172.xx.1.1', True),
    ('172.', True),
    ('unknown', True),
    ('-', True),
    ('203.0.113.9:443', True),
    ('999.1.1.1', True),
    ('1.2.3', True),
    ('198.51.100.010', True),
    ('12:30', True),
    ('cafe.be', True),
    (':1::2', True),
    ('1:2:3:4:5:6:7:8:9', True),
    ('2001:db8::ffff::1', True),
    ('', True),
):
    listed = enriched({'source': {'ip': [address, '198.51.100.10']}})
    equal(['as' in listed['source'], 'internetdata' in listed, 'tags' in listed], [passed_over, passed_over, False], address)
# A key with a dot in it is the same field to Elasticsearch, and an ingest pipeline has to be told so.
network = {'as_type': 'hosting', 'as_domain': 'example.net'}
for written in ({'source.ip': '198.51.100.10'}, {'source.ip': '198.51.100.10', 'source': {'port': 1}}):
    dotted = enriched(written)
    equal([dotted['source']['as']['number'], dotted['source']['geo']['country_iso_code']], [64497, 'DE'], written)
    equal([dotted['source.ip'], dotted['internetdata']], ['198.51.100.10', {'source': network}], written)
# Every form is the same field to Elasticsearch, so an address beside an internal one, or in a list of maps, is looked up.
beside = enriched({'source.ip': '198.51.100.10', 'source': {'ip': '10.0.0.1'}})
equal([beside['source']['as']['number'], beside['internetdata']], [64497, {'source': network}])
maps = [{'port': 1, 'geo': {'country_iso_code': 'FR'}, 'as.number': 1}, {'ip': '10.0.0.1'}, {'ip': ['198.51.100.10']}]
listed = enriched({'source': maps})
equal(listed['source'][:3], [{'port': 1}, *maps[1:]])
equal([listed['source'][3]['as']['number'], listed['source'][3]['geo']['country_iso_code']], [64497, 'DE'])
equal([len(listed['source']), listed['internetdata']], [4, {'source': network}])
equal(enriched({'source': [{'ip': '10.0.0.1'}, {'port': 1}]}), {'source': [{'ip': '10.0.0.1'}, {'port': 1}]})
# What a line said of the place and the network goes in every form, or the field would hold two answers.
for written in (
    {'source.geo.country_iso_code': 'FR', 'source.as.number': 1},
    {'source.geo': {'country_iso_code': 'FR'}, 'source.as': {'number': 1}},
    {'source': {'ip': '198.51.100.10', 'geo.country_iso_code': 'FR', 'as.number': 1}},
):
    said_so = enriched({'source': {'ip': '198.51.100.10'}, **written})
    equal([sorted(said_so), sorted(said_so['source'])], [['internetdata', 'source'], ['as', 'geo', 'ip']], written)
    equal([said_so['source']['as']['number'], said_so['source']['geo']['country_iso_code']], [64497, 'DE'], written)
# A city that fits the country stays, written with dots too.
for written in (
    {'source.ip': '198.51.100.10', 'source.geo.country_iso_code': 'DE', 'source.geo.city_name': 'Berlin'},
    {'source': {'ip': '198.51.100.10', 'geo.country_iso_code': 'DE', 'geo.city_name': 'Berlin'}},
    {'source.ip': '198.51.100.10', 'source.geo': {'country_iso_code': 'DE', 'city_name': 'Berlin'}},
):
    fits = enriched(written)
    equal([fits['source']['geo']['city_name'], fits['source']['geo']['continent_name']], ['Berlin', 'Europe'], written)
    equal([key for key in [*fits, *fits['source']] if 'geo.' in key or '.geo' in key], [], written)
# In a list, that is the city beside the address looked up, not beside another.
berlin = {'country_iso_code': 'DE', 'city_name': 'Berlin'}
listed = enriched({'source': [{'ip': '198.51.100.10', 'geo': berlin}, {'ip': '10.0.0.1', 'geo': {**berlin, 'city_name': 'Bonn'}}]})
equal([listed['source'][-1]['geo']['city_name'], len(listed['source'])], ['Berlin', 3])
# It is there the second time through too, as when an event is reindexed.
equal(enriched(listed)['source'][-1]['geo']['city_name'], 'Berlin')
# Of two maps with that address, the one that agrees on the country has the city, in either order.
new_york = {'ip': '198.51.100.10', 'geo': {'country_iso_code': 'US', 'city_name': 'New York'}}
for maps in ([new_york, {'ip': '198.51.100.10', 'geo': berlin}], [{'ip': '198.51.100.10', 'geo': berlin}, new_york]):
    equal(enriched({'source': maps})['source'][-1]['geo']['city_name'], 'Berlin', maps)
bare = [new_york, {'ip': '198.51.100.10', 'geo': {'country_iso_code': 'DE'}}]
equal('city_name' in enriched({'source': bare})['source'][-1]['geo'], False)
# An older answer goes, and so does one that the log's sender wrote.
equal(enriched({'source': {'ip': '10.0.0.1'}, 'internetdata': {'source': {'tor': True}}}), {'source': {'ip': '10.0.0.1'}})
equal(
    enriched({'source': {'ip': '198.51.100.10'}, 'internetdata': {'source': {'vpn': True}, 'client': {'vpn': True}}})[
        'internetdata'
    ],
    {'source': network, 'client': {'vpn': True}},
)
# Written with dots or in a list it is the same field to Elasticsearch, and goes too. What isn't this pipeline's stays.
for written in (
    {'internetdata.source.relay': True},
    {'internetdata.source': {'relay': True}},
    {'internetdata': {'source.relay': True}},
    {'internetdata': [{'source': {'relay': True}}]},
):
    equal(enriched({'source': {'ip': '198.51.100.10'}, **written})['internetdata'], {'source': network}, written)
    equal(enriched({'message': 'x', **written}), {'message': 'x'}, written)
for others in (
    {'internetdata': {'note': 'y', 'sourced': 1}, 'internetdata.sourced.at': 2},
    {'internetdata': [{'note': 'y'}, {'client': {'vpn': True}}]},
):
    equal(enriched({'message': 'x', **others}), {'message': 'x', **others})
listed = {'internetdata': [{'note': 'y', 'source.relay': True}, {'source': {'relay': True}}]}
equal(
    enriched({'source': {'ip': '198.51.100.10'}, **listed})['internetdata'],
    [{'note': 'y'}, {'source': network}],
)
# A bare value beside the answer would have Elasticsearch refuse the document.
equal(enriched({'source': {'ip': '198.51.100.10'}, 'internetdata': ['x']})['internetdata'], [{'source': network}])
# The place the lookups write to is the pipeline's alone.
equal(enriched({'message': 'x', 'internetdata_lookup': {'source': {'tor': {}}}}), {'message': 'x'})

# What goes wrong says so, and leaves what works alone: a download cut short, and one that is to take another's place.
api.updated = '2026-12-25'
api.truncated.add('ip_asn_v1')
api.broken.add('ip_geolocation_v1')
code, said = run('--databases', 'ip_geolocation_v1,ip_asn_v1,tor_ip_v1')
equal(code, 1, said)
assert 'ip_asn_v1: the download broke off' in said, said
assert 'ip_geolocation_v1: the download does not match its checksum' in said, said
assert 'tor_ip_v1: loaded 20261225' in said, said
still = enriched({'source': {'ip': '198.51.100.10'}})['source']
equal([still['geo']['country_iso_code'], still['as']['organization']['name']], ['DE', 'Next Hosting'])
api.truncated.clear()
code, said = run('--fields', 'source.nat')
equal([code, 'it takes a field that has an ip' in said], [1, True], said)
api.broken.add('ip_asn_v1')
code, said = run('--databases', 'ip_country_v1,ip_asn_v1,mobproxy_ip_7d_v1')
equal(code, 1, said)
assert 'ip_asn_v1: the download does not match its checksum' in said, said
assert 'mobproxy_ip_7d_v1: your organization has no license for it' in said, said
assert 'ip_country_v1: loaded 20261225' in said, said
equal(enriched({'source': {'ip': '198.51.100.10'}})['source']['as']['number'], 64497)
code, said = run(INTERNETDATA_API_KEY='wrong')
equal([code, 'does not accept the key' in said], [1, True], said)
code, said = run(ELASTICSEARCH_API_KEY='d3Jvbmc6d3Jvbmc=')
equal([code, 'The README lists the privileges it needs' in said], [1, True], said)
admin.call('PUT', '/_ingest/pipeline/theirs', {'processors': [{'set': {'field': 'x', 'value': 1}}]})
code, said = run('--pipeline', 'theirs')
equal([code, 'that this did not make' in said], [1, True], said)

# A license that ended is said once, by a run that fails, and its fields go.
api.updated = '2026-12-26'
api.broken.clear()
del api.rows['ip_asn_v1']
code, said = run()
equal([code, 'ip_asn_v1: your organization has no license for it any more' in said], [1, True], said)
assert '9 databases' in said, said
equal('as' in enriched({'source': {'ip': '198.51.100.10'}})['source'], False)
code, said = run()
equal(code, 0, said)
# IP Country knows the country alone of what IP Geolocation knew, so the city's going is said, and never the reverse.
geolocation = api.rows.pop('ip_geolocation_v1')
code, said = run()
equal([code, 'ip_geolocation_v1: your organization has no license for it any more' in said], [1, True], said)
only = enriched({'source': {'ip': '198.51.100.10'}})['source']['geo']
equal([only['country_iso_code'], 'city_name' in only], ['DE', False])
api.rows['ip_geolocation_v1'] = geolocation
code, said = run()
equal([code, 'license' in said], [0, False], said)

# A download that is what its checksum says is kept, though the checksum can't be asked for twice.
api.updated = '2026-12-27'
api.sums.clear()
api.once.add('tor_ip_v1')
code, said = run()
equal([code, 'tor_ip_v1: loaded 20261227' in said], [0, True], said)
api.once.clear()

# Two databases take other columns at once, and the first is not made again: the second one is, all the same.
both = ['ip_country_v1', 'hosting_ip_v1']
code, said = run('--databases', ','.join(both))
equal(code, 0, said)
admin.call('PUT', '/_ingest/pipeline/internetdata', {**loader.pipeline({}, ['source']), '_meta': {}})
for database in both:
    policy = f'internetdata-{database}'
    column = {'range': {'type': 'ip_range'}, 'provider': {'type': 'keyword'}}
    admin.call('PUT', '/internetdata-old', {'mappings': {'properties': column}})
    admin.call('DELETE', f'/_enrich/policy/{policy}')
    config = {'indices': 'internetdata-old', 'match_field': 'range', 'enrich_fields': ['provider']}
    admin.call('PUT', f'/_enrich/policy/{policy}', {'range': config})
    admin.call('POST', f'/_enrich/policy/{policy}/_execute')
    admin.call('DELETE', '/internetdata-old')
admin.call('PUT', '/_ingest/pipeline/internetdata', loader.pipeline(dict.fromkeys(both, '20261226'), ['source']))
execute = loader.execute


def broken(es, database, *rest):
    if database == both[0]:
        raise loader.Failure('its policy did not run')
    execute(es, database, *rest)


loader.execute = broken
asked = argparse.Namespace(databases=both, fields=['source'], pipeline='internetdata')
equal(loader.update(admin, loader.Databases('test-key', f'http://127.0.0.1:{api.port}'), asked), True)
loader.execute = execute
equal(enriched({'source': {'ip': '198.51.100.10'}})['internetdata']['source']['hosting_provider'], 'example_hosting')

# The last license ends, and nothing old is answered: the pipeline stays, for one that names it, and looks nothing up.
code, said = run()
equal(code, 0, said)
api.rows.clear()
code, said = run()
equal([code, said.count('has no license for it any more'), 'looks nothing up' in said], [1, 9, True], said)
event = {'source': {'ip': '198.51.100.10'}}
equal([enriched({**event, 'internetdata': {'source': {'tor': True}}}), loader.policies(admin)], [event, {}])
code, said = run()
equal([code, 'any more' in said, 'looks nothing up' in said], [1, False, True], said)

code, said = run('remove')
equal(code, 0, said)
equal([admin.call('GET', '/_ingest/pipeline/internetdata', missing={}), loader.policies(admin)], [{}, {}])
print(
    f'ok: Elasticsearch {version} loads the databases, enriches events with them, '
    f'and swaps a new build in under {sent} events'
)
