# Changelog

What each release changed for you, newest first. Each line is a commit's summary, linked to its full description and diff.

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
