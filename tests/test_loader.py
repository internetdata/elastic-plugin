"""What the loader makes of a database, without Elasticsearch: python3 -m unittest discover tests"""

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
sys.path.insert(0, os.path.dirname(__file__))

import internetdata_elasticsearch as loader  # noqa: E402
from stand_in import DATABASES, DatabaseApi, rows  # noqa: E402


def ranges(database, columns):
    return [
        (d['range']['gte'], d['range']['lte'], {k: v for k, v in d.items() if k != 'range'})
        for d in loader.documents(rows(DATABASES[database]), columns)
    ]


class Documents(unittest.TestCase):
    def test_neighbors_that_say_the_same_are_one_range(self):
        self.assertEqual(
            ranges('vpn_ip_v1', ['provider']),
            [
                ('198.51.100.10', '198.51.100.11', {'provider': 'example_vpn'}),
                ('198.51.100.12', '198.51.100.12', {}),
            ],
        )
        self.assertEqual(
            [found[:2] for found in ranges('ip_country_v1', ['country'])],
            [
                ('192.0.2.0', '192.0.2.255'),
                ('198.51.100.0', '198.51.100.255'),
                ('203.0.113.0', '203.0.113.255'),
                ('2001:db8::', '2001:db8:ffff:ffff:ffff:ffff:ffff:ffff'),
            ],
        )

    def test_values_keep_their_types_and_empty_ones_are_left_out(self):
        self.assertEqual(
            ranges('ip_asn_v1', ['asn:long', 'name', 'domain'])[-1][2], {'asn': 64499, 'name': 'Örnek "Net" Networks'}
        )
        place = ranges('ip_geolocation_v1', ['latitude:double', 'postal_code'])[0][2]
        self.assertEqual(place, {'latitude': 50.11092, 'postal_code': '60311'})

    def test_the_last_ipv4_address_and_the_first_ipv6_one_are_not_neighbors(self):
        text = 'start_ip,end_ip,provider\n255.255.255.255,255.255.255.255,a\n::,::1,a'
        self.assertEqual(len(list(loader.documents(rows(text), ['provider']))), 2)

    def test_single_addresses(self):
        self.assertEqual(
            ranges('resproxy_ip_7d_v1', ['provider']),
            [('203.0.113.50', '203.0.113.50', {'provider': 'example_proxies'})],
        )

    def test_a_column_the_file_has_no_longer(self):
        found = list(loader.documents(rows('ip,provider\n203.0.113.1,a'), ['provider', 'confidence']))
        self.assertEqual(found, [{'provider': 'a', 'range': {'gte': '203.0.113.1', 'lte': '203.0.113.1'}}])

    def test_an_empty_database(self):
        self.assertEqual(list(loader.documents(rows('ip,provider'), ['provider'])), [])
        with self.assertRaisesRegex(ValueError, 'it is empty'):
            list(loader.documents(rows(''), ['provider']))


class Choice(unittest.TestCase):
    def setUp(self):
        self.api = DatabaseApi()
        self.databases = loader.Databases('test-key', f'http://127.0.0.1:{self.api.port}')

    def test_what_is_licensed_and_one_window_of_each_proxy_database(self):
        self.api.rows['resproxy_ip_30d_v1'] = self.api.rows['resproxy_ip_7d_v1']
        chosen = loader.choose(self.databases, [])
        self.assertIn('resproxy_ip_7d_v1', chosen)
        self.assertNotIn('resproxy_ip_30d_v1', chosen)
        self.assertIn('dcproxy_ip_30d_v1', chosen)
        self.assertNotIn('mobproxy_ip_7d_v1', chosen)
        self.assertNotIn('ip_country_v1', chosen, 'IP Geolocation has the country too')

    def test_an_entry_of_the_list_with_no_version_is_passed_over(self):
        self.databases.ask = lambda what: {
            'databases': [
                {'base': 'ip_asn', 'standing': 'licensed', 'versions': []},
                {'base': 'new_kind'},
                {
                    'base': 'tor_ip',
                    'standing': 'licensed',
                    'versions': [{'id': 'tor_ip_v2', 'version': 2}, {'id': 'tor_ip_v1', 'version': 1}],
                },
            ]
        }
        self.assertEqual(self.databases.licensed(), {'tor_ip': 'tor_ip_v2'})

    def test_one_vpn_database(self):
        self.api.rows['vpn_ip_extended_v1'] = self.api.rows['vpn_ip_v1']
        self.assertEqual(
            [name for name in loader.choose(self.databases, []) if name.startswith('vpn')], ['vpn_ip_extended_v1']
        )

    def test_a_database_the_pipeline_has_no_use_for(self):
        with self.assertRaisesRegex(loader.Failure, 'asn_whois_v1, which the pipeline has no use for'):
            loader.choose(self.databases, ['ip_asn_v1', 'asn_whois_v1'])

    def test_a_key_that_is_wrong(self):
        with self.assertRaisesRegex(loader.Failure, 'does not accept the key'):
            loader.Databases('wrong', f'http://127.0.0.1:{self.api.port}').licensed()

    def test_every_call_names_the_loader(self):
        self.databases.licensed()
        self.assertEqual(self.api.agents, {f'internetdata-elasticsearch/{loader.VERSION}'})

    def test_an_answer_that_is_no_http(self):
        real = loader.urllib.request.urlopen
        loader.urllib.request.urlopen = self.garbled
        try:
            with self.assertRaisesRegex(loader.Failure, "can't reach InternetData"):
                self.databases.licensed()
        finally:
            loader.urllib.request.urlopen = real

    def garbled(self, *_, **__):
        raise loader.http.client.BadStatusLine('x')

    def test_a_setting_from_a_file_with_windows_line_endings(self):
        loader.os.environ['INTERNETDATA_TEST'] = 'a key\r'
        self.assertEqual(loader.env('INTERNETDATA_TEST'), 'a key')
        del loader.os.environ['INTERNETDATA_TEST']
        self.assertEqual(loader.env('INTERNETDATA_TEST', 'none'), 'none')

    def test_what_ended_when_a_license_did(self):
        cases = [
            # What says the same or more takes a database's place, and IP Country says less than IP Geolocation.
            (['ip_country_v1'], ['ip_geolocation_v1'], []),
            (['ip_geolocation_v1'], ['ip_country_v1'], ['ip_geolocation_v1']),
            (['vpn_ip_v1'], ['vpn_ip_extended_v1'], []),
            (['resproxy_ip_7d_v1'], ['resproxy_ip_30d_v1'], []),
            (['ip_asn_v1', 'tor_ip_v1'], ['tor_ip_v1'], ['ip_asn_v1']),
            (['ip_asn_v1', 'ip_country_v1'], [], ['ip_asn_v1', 'ip_country_v1']),
        ]
        for builds, wanted, gone in cases:
            with self.subTest(builds=builds, wanted=wanted):
                self.assertEqual(loader.ended(dict.fromkeys(builds, '20261223'), wanted), gone)


class Cluster:
    """Elasticsearch as far as one test needs it: what each call answers, by its method and path, and what was asked."""

    def __init__(self, **answers):
        self.answers = answers
        self.calls = []

    def call(self, method, path, body=None, missing=None, timeout=None):
        self.calls.append((method, path))
        for start, answer in self.answers.items():
            if f'{method}{path}'.startswith(start):
                answer = answer.pop(0) if isinstance(answer, list) else answer
                if isinstance(answer, Exception):
                    raise answer
                return answer
        return missing if missing is not None else {}


class Loading(unittest.TestCase):
    def setUp(self):
        self.waits = []
        self.real, loader.time.sleep = loader.time.sleep, self.waits.append

    def tearDown(self):
        loader.time.sleep = self.real

    def test_a_build_that_comes_out_during_the_download(self):
        api = DatabaseApi()
        databases = loader.Databases('test-key', f'http://127.0.0.1:{api.port}')
        ask, asked = databases.ask, []

        def newer(what, **query):
            asked.append(what)
            return ask(what, **query) if len(asked) == own else {'checksums': {'sha256': 'another build'}}

        databases.ask = newer
        # The build of the first answer, which is asked for once, then of the second.
        for own in (1, 2):
            asked.clear()
            count, probe = loader.fill(Cluster(), databases, 'tor_ip_v1', '20261223', ['confidence'], 'x')
            self.assertEqual((count, probe, asked), (1, '198.51.100.66', ['checksum'] * own))
        own = 0
        with self.assertRaisesRegex(loader.Failure, 'does not match its checksum'):
            loader.fill(Cluster(), databases, 'tor_ip_v1', '20261223', ['confidence'], 'x')

    def test_a_pipeline_that_holds_no_database_is_removed_too(self):
        ours = {'internetdata': {'_meta': {'managed_by': loader.USER_AGENT, 'builds': {}}}}
        es = Cluster(**{'GET/_ingest': ours, 'GET/_enrich': {'policies': []}})
        said, loader.say = loader.say, lambda line: None
        try:
            loader.remove(es, None, loader.argparse.Namespace(pipeline='internetdata'))
        finally:
            loader.say = said
        self.assertIn(('DELETE', '/_ingest/pipeline/internetdata'), es.calls)

    def test_a_request_sent_twice_changes_nothing(self):
        found = [{'provider': 'a', 'range': {'gte': f'203.0.113.{n}', 'lte': f'203.0.113.{n}'}} for n in range(3)]
        [(body, size, first)] = loader.batches(found, '20261223')
        lines = [loader.json.loads(line) for line in body.splitlines()]
        self.assertEqual([line['index']['_id'] for line in lines[::2]], ['1', '2', '3'])
        self.assertEqual((size, first, lines[1]['build']), (3, '203.0.113.0', '20261223'))

    def test_a_busy_cluster_gets_the_same_request_again(self):
        busy = {'errors': True, 'items': [{'index': {'error': {'type': 'es_rejected_execution_exception'}}}]}
        es = Cluster(**{'POST/x/_bulk': [busy, busy, {}]})
        loader.bulk(es, 'x', b'')
        self.assertEqual((len(es.calls), self.waits), (3, [1, 2]))
        refused = {'errors': True, 'items': [{'index': {'error': {'type': 'mapper', 'reason': 'no such field'}}}]}
        with self.assertRaisesRegex(loader.Failure, 'no such field'):
            loader.bulk(Cluster(**{'POST/x/_bulk': refused}), 'x', b'')

    def test_a_policy_that_did_not_take_the_new_build(self):
        # Elasticsearch forgets a policy's run as it ends, whichever way that was.
        def cluster(build, known):
            policies = [{'config': {'range': {'name': name, 'enrich_fields': []}}} for name in known]
            answered = {'docs': [{'doc': {'_source': {'found': {'build': build}}}}]}
            return Cluster(
                **{
                    'GET/_enrich': {'policies': policies},
                    'POST/_enrich': {'task': 'a:1'},
                    'GET/_tasks': [{}, {'completed': True}],
                    'POST/_ingest': answered,
                }
            )

        given = ('tor_ip_v1', '20261224', 'an-index', ['confidence'], '203.0.113.1')
        loader.execute(cluster('20261224', []), *given)
        es = cluster('20261223', ['internetdata-tor_ip_v1'])
        with self.assertRaisesRegex(loader.Failure, 'internetdata-tor_ip_v1 did not take the new build'):
            loader.execute(es, *given)
        self.assertNotIn(('DELETE', '/_enrich/policy/internetdata-tor_ip_v1'), es.calls, 'its last build still answers')
        es = cluster(None, [])
        with self.assertRaises(loader.Failure):
            loader.execute(es, *given)
        self.assertIn(('DELETE', '/_enrich/policy/internetdata-tor_ip_v1'), es.calls, 'one that never had a build')

    def test_only_an_old_index_of_ours_is_cleared(self):
        def made(hours):
            return {'settings': {'index': {'creation_date': str(int((loader.time.time() - hours * 3600) * 1000))}}}

        es = Cluster(
            **{
                'GET/internetdata-': {
                    'internetdata-ip_asn_v1-20261223-a1b2c3': made(13),
                    'internetdata-ip_asn_v1-20261223-d4e5f6': made(1),
                    'internetdata-reports': made(99),
                    'internetdata-reports_v1-20261223-a1b2c3': made(99),
                }
            }
        )
        loader.clear(es, loader.LEFT_BEHIND)
        self.assertEqual(es.calls[1:], [('DELETE', '/internetdata-ip_asn_v1-20261223-a1b2c3')])


class Connection(unittest.TestCase):
    def test_addresses_of_elasticsearch(self):
        for url, expected in {
            'https://es.example.com': (True, 'es.example.com', 443, ''),
            'http://localhost:9200': (False, 'localhost', 9200, ''),
            'es.example.com:9243/path/': (True, 'es.example.com', 9243, '/path'),
            'http://localhost': (False, 'localhost', 9200, ''),
        }.items():
            es = loader.Elasticsearch(url)
            self.assertEqual((es.secure, es.host, es.port, es.prefix), expected, url)

    def test_one_that_never_answered_is_not_waited_for(self):
        waits = []
        loader.time.sleep, real = waits.append, loader.time.sleep
        try:
            es = loader.Elasticsearch('http://127.0.0.1:9')
            with self.assertRaisesRegex(loader.Failure, "can't reach Elasticsearch at 127.0.0.1:9"):
                es.call('GET', '/')
            self.assertEqual(waits, [])
            es.answered = True
            with self.assertRaises(loader.Failure):
                es.call('GET', '/')
            self.assertEqual(waits, [1, 2, 4, 8, 16, 30, 30])
        finally:
            loader.time.sleep = real


if __name__ == '__main__':
    unittest.main()
