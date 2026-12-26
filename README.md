# [<img src="https://s3.internetdata.io/internetdata-public/brand/mark.svg" alt="InternetData" height="28"/>](https://internetdata.io/?utm_source=readme&utm_medium=referral&utm_campaign=elastic-plugin) InternetData for Elasticsearch

[![release](https://img.shields.io/github/v/release/internetdata/elastic-plugin)](CHANGELOG.md)
[![license](https://img.shields.io/github/license/internetdata/elastic-plugin)](LICENSE)

The official [InternetData](https://internetdata.io/?utm_source=readme&utm_medium=referral&utm_campaign=elastic-plugin) loader for [Elasticsearch](https://www.elastic.co/elasticsearch). It puts InternetData's databases into your cluster, and an ingest pipeline that enriches the IP addresses in your logs with them: where each one is, whose network and company it belongs to, and whether it's a VPN, a proxy, a Tor node, a privacy relay or hosting.

Elasticsearch looks every address up in its own copy, so no event waits for a request and no address leaves the cluster.

```json
{
  "source": {
    "ip": "198.51.100.10",
    "geo": { "country_iso_code": "DE", "country_name": "Germany", "city_name": "Frankfurt am Main", "location": { "lat": 50.11092, "lon": 8.68213 } },
    "as": { "number": 64497, "organization": { "name": "Example Hosting" } }
  },
  "internetdata": {
    "source": { "as_type": "hosting", "hosting": true, "vpn": true, "vpn_provider": "example_vpn" }
  }
}
```

Elasticsearch's own `ip_location` processor reads only two other vendors' files, so this one uses enrich policies of type `range`, which every Elasticsearch since 7.16 has, on the free Basic license too.

## Getting Started

You need [Python](https://www.python.org) 3.9 or later on a machine that reaches Elasticsearch, and nothing else.

1. Create an InternetData API key in the [console](https://app.internetdata.io/?utm_source=readme&utm_medium=referral&utm_campaign=elastic-plugin), and turn on **Download databases** under its **Permissions**. A free key, with no card, downloads the open databases: IP Country, IP ASN, Tor IP and Relay IP. The others take a [database license](https://internetdata.io/databases?utm_source=readme&utm_medium=referral&utm_campaign=elastic-plugin).
2. Create an Elasticsearch API key with these privileges, on Kibana's **API keys** page, and copy its **Encoded** value:

```json
{
  "cluster": ["manage_enrich", "manage_ingest_pipelines", "monitor"],
  "indices": [
    { "names": ["internetdata-*"], "privileges": ["all"] }
  ]
}
```

3. Download the loader and run it:

```bash
curl -fsSLO https://github.com/internetdata/elastic-plugin/releases/latest/download/internetdata_elasticsearch.py

export INTERNETDATA_API_KEY="YOUR_API_KEY"
export ELASTICSEARCH_URL="https://elasticsearch.example.com:9200"
export ELASTICSEARCH_API_KEY="YOUR_ENCODED_KEY"
python3 internetdata_elasticsearch.py
```

It loads every database you're licensed for, and says so:

```
ip_country_v1: loaded 20261223, 2,598,654 ranges in 206 s
ip_asn_v1: loaded 20261223, 506,790 ranges in 68 s
tor_ip_v1: loaded 20261223, 13,796 ranges in 11 s
relay_ip_v1: loaded 20261223, 153,138 ranges in 13 s
the ingest pipeline internetdata looks up source.ip, destination.ip in 4 databases
```

4. Try the pipeline, in Kibana's **Dev Tools**:

```
POST _ingest/pipeline/internetdata/_simulate
{
  "docs": [{ "_source": { "source": { "ip": "8.8.8.8" } } }]
}
```

## Use the pipeline

**For Elastic Agent and every other `logs-*` data stream**, name it in `logs@custom`, which Elasticsearch 8.12 and later run on each of them:

```
PUT _ingest/pipeline/logs@custom
{
  "processors": [{ "pipeline": { "name": "internetdata" } }]
}
```

If you have a `logs@custom` already, add the processor to it. For one integration alone, use its own, such as `logs-nginx.access@custom`.

**For an index of your own**, set `index.final_pipeline` to `internetdata`. **For Beats and Logstash**, set `pipeline` to `internetdata` in their Elasticsearch output.

**For logs you already have**, ask the same databases in ES|QL, where each one is an enrich policy named after it:

```
FROM logs-*
| ENRICH internetdata-ip_asn_v1 ON source.ip WITH name, type
| STATS events = COUNT(*) BY name
```

## Keep it current

Most of the databases are rebuilt every day. Run the loader once a day, such as from cron:

```
17 11 * * * . /etc/internetdata.env && python3 /opt/internetdata_elasticsearch.py
```

It loads only what has a new build. Each build goes into an index of its own, the enrich policy reads that index, and Elasticsearch moves to it at once, so no event goes without in between. When something fails, the last build stays in use, and the loader says why and exits with `1`. It also exits with `1` when a license has ended and no other database takes that one's place. The `build` field of each policy says which build it holds.

## Fields

The place and the network go into the fields the [Elastic Common Schema](https://www.elastic.co/docs/reference/ecs) keeps for them, where Kibana's maps and Elastic Security look, and the rest into fields of InternetData's own. `source` stands for `destination` too.

| Field | Holds | Database |
| --- | --- | --- |
| `source.geo.country_iso_code`, `country_name`, `continent_code`, `continent_name`, `timezone` | The country, its continent and time zone | IP Country or IP Geolocation |
| `source.geo.region_iso_code`, `region_name`, `city_name`, `postal_code`, `location` | The region, the city, and coordinates, which `logs-*` data streams map as a `geo_point` | IP Geolocation |
| `source.as.number`, `source.as.organization.name` | The network's AS number and who runs it | IP ASN |
| `internetdata.source.as_type`, `as_domain` | `isp`, `hosting`, `business`, `education` or `government`, and the operator's domain | IP ASN |
| `internetdata.source.company.name`, `domain`, `type` | The company behind the address | IP Company |
| `internetdata.source.vpn`, `vpn_provider` | `true` for a VPN server, and whose it is | VPN IP |
| `internetdata.source.tor` | `true` for a Tor node | Tor IP |
| `internetdata.source.relay`, `relay_provider` | `true` for a privacy relay, such as iCloud Private Relay, and whose it is | Relay IP |
| `internetdata.source.hosting`, `hosting_provider` | `true` for a server at a hosting or cloud provider, and which | Hosting IP |
| `internetdata.source.proxy`, `proxy_provider` | The kinds of proxy the address is: `residential`, `mobile`, `datacenter`, `isp` or `public` | Residential, Mobile, Datacenter, ISP and Public Proxy IP |

A field is there only when a database has its value, and a flag only when it's true: an address with no `vpn` isn't known to be one, or you have no VPN IP loaded. IP Geolocation replaces what an earlier `geoip` processor wrote in `source.geo`. IP Country does so only where the two disagree on the country, so a city that fits stays.

Where `ip` is a list, as `host.ip` is, the first public address in it is looked up. Whatever a log line already says for that address under `internetdata` is replaced, so its sender can't mark it as `tor`, or leave that out. An `ip` that isn't an address gets the tag `_internetdata_lookup_failure`, and the event goes in as it came.

## Settings

| Option | Default | What it does |
| --- | --- | --- |
| `--databases` | all you're licensed for | The databases to load, such as `ip_country_v1,ip_asn_v1`. Of a proxy database's windows, it takes the 7-day one unless you name another |
| `--fields` | `source,destination` | Whose `.ip` to look up, such as `client,server` or `host` |
| `--pipeline` | `internetdata` | The name of the ingest pipeline |

It reads `ELASTICSEARCH_USERNAME` and `ELASTICSEARCH_PASSWORD` in place of an API key, and `ELASTICSEARCH_CA_CERTS`, a file with the certificate of your own authority. `python3 internetdata_elasticsearch.py remove` takes the pipeline and its policies away again. **Take it out of `logs@custom`, and out of any other pipeline that names it, first**: Elasticsearch deletes it all the same, and then refuses every document that comes through the other one. Two pipelines, with `--pipeline`, share the policies of the databases they have in common. Give each its own `--fields`, since the later one replaces what the other said of the same field.

## What it costs

- **Disk**: the four open databases take 185 MB on each node that ingests, and twice that for the moment a build is swapped.
- **Indexing**: on four cores, Elasticsearch 9.5 took in 34,000 small events a second without the pipeline. With the four databases it took in 17,000 where addresses came again, as they do in most logs, and 9,000 where every event brought a new one.

## Development

`python3 -m unittest discover tests` runs the tests that need no Elasticsearch, and `bash scripts/e2e.sh` the rest, in Docker, on Elasticsearch 9.6, 8.19 and 7.17.

## Other Libraries

There are official InternetData client libraries available for many languages including PHP, Python, Go, Java, and Ruby. See our GitHub at https://github.com/internetdata for more.

## About InternetData

Geolocation, anonymity, ownership, network, service and domain data for any IP address, AS or domain, by API or as databases you download.

[<picture><source media="(prefers-color-scheme: dark)" srcset="https://s3.internetdata.io/internetdata-public/brand/logo-dark.svg"><img src="https://s3.internetdata.io/internetdata-public/brand/logo.svg" alt="InternetData" height="40"/></picture>](https://internetdata.io/?utm_source=readme&utm_medium=referral&utm_campaign=elastic-plugin)

## License

This project is licensed under the [MIT License](LICENSE).
