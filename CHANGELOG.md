# Changelog

What each release changed for you, newest first. Each line is a commit's summary, linked to its full description and diff.

## 1.0.3 - 2026-12-26

Download the loader again and run it once, and it makes your pipeline anew with all of these.

### Fixes

- Take the lookups out of the pipeline when the last license ends, so events stop getting old answers, and exit with `1` ([`8e6bf72`](https://github.com/internetdata/elastic-plugin/commit/8e6bf72e7292edba1664bcef900d6ea9da40fc99))
- Say so, and exit with `1`, when IP Geolocation's license ends and only the country goes on being answered ([`8e6bf72`](https://github.com/internetdata/elastic-plugin/commit/8e6bf72e7292edba1664bcef900d6ea9da40fc99))
- Keep a download that matches its checksum when the checksum can't be asked for a second time ([`8e6bf72`](https://github.com/internetdata/elastic-plugin/commit/8e6bf72e7292edba1664bcef900d6ea9da40fc99))
- Carry on with the next database when the columns of several change at once and one can't be loaded again ([`8e6bf72`](https://github.com/internetdata/elastic-plugin/commit/8e6bf72e7292edba1664bcef900d6ea9da40fc99))
- Keep the city written beside an address in a list when an event goes through the pipeline again ([`ecbb267`](https://github.com/internetdata/elastic-plugin/commit/ecbb267fb547c2fd914f873e7bcc6c5613687534))

## 1.0.2 - 2026-12-25

Download the loader again and run it once, and it makes your pipeline anew with all of these.

### Fixes

- Look an address up wherever a log line writes it: beside an internal one, as `"source.ip"` next to `source`, or in a list of maps. Its sender could hide it from the lookup that way ([`fd36509`](https://github.com/internetdata/elastic-plugin/commit/fd36509c36c16f7274fbfec9ad9e6131edbeb99f))
- Pass over text that only looks like an address, such as `203.0.113.9:443` or `1.2.3`, for the real one after it ([`20db14b`](https://github.com/internetdata/elastic-plugin/commit/20db14b062026afee5ba579b81293df05061a940))
- Keep the city written beside an address in a list when it fits the country, as outside a list ([`20db14b`](https://github.com/internetdata/elastic-plugin/commit/20db14b062026afee5ba579b81293df05061a940))

## 1.0.1 - 2026-12-24

Download the loader again and run it once, and it makes your pipeline anew with all of these.

### Fixes

- Take a list that holds something like `172.xx.1.1`, which had Elasticsearch refuse the whole document, and pass over `unknown` and `-` ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Look up an address written as one key, `"source.ip"` ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Replace what a log line says of an address under `internetdata`, which its sender could write and a reindexed document kept ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Exit with `1`, and say so, when a license has ended and no other database takes that one's place ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Load a database whose build is replaced during the download, and carry on past one whose answer can't be read ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Never print a key that came from a file with Windows line endings ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Remove a pipeline that holds no database ([`df16b0a`](https://github.com/internetdata/elastic-plugin/commit/df16b0a5a2696986a7b4628094d8cecf02f01775))
- Drop bare values from a list under `internetdata`, since Elasticsearch refuses them beside an answer ([`79d1a96`](https://github.com/internetdata/elastic-plugin/commit/79d1a963f02f494b109a5b9857d50e5b930550c4))

## 1.0.0 - 2026-12-23

### Features

- Enrich documents in Elasticsearch from InternetData's databases ([`23330df`](https://github.com/internetdata/elastic-plugin/commit/23330df7e3d5660236444148e0d2f75534e1b2d2))
