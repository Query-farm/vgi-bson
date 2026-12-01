<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Decode and Encode BSON and MongoDB Extended JSON in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-bson/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-bson/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-bson/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-bson?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/bson/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="License: MIT"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-bson</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

A [VGI](https://query.farm) worker that decodes and encodes **BSON** (Binary
JSON, [bsonspec.org](https://bsonspec.org)) blobs to and from DuckDB values and
**MongoDB Extended JSON v2**, with first-class handling of BSON's rich type zoo:
**ObjectId**, **Decimal128**, **Binary** subtypes (incl. UUID `0x04` and
encrypted/FLE), **Timestamp** vs **UTCDateTime**, Int32/Int64/Double, Regex,
MinKey/MaxKey, DBPointer, and Code/CodeWScope.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/bson/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'bson' AS bson (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-bson'
);

-- Render a BSON document as canonical (lossless) Extended JSON v2.
SELECT bson.main.to_json(bson.main.from_json('{"a":1}'));

-- Render the same document as relaxed, human-readable Extended JSON.
SELECT bson.main.to_json(bson.main.from_json('{"a":1}'), 'relaxed');

-- Extract a nested leaf by dotted path without decoding the whole document.
SELECT bson.main.field(bson.main.from_json('{"o":{"sku":"abc"}}'), 'o.sku');
```

## Documentation

- **[Orchard: Decode and Encode BSON and MongoDB Extended JSON](https://query.farm/products/orchard/connectors/bson/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/bson/#catalog): the full list of functions and tables with their arguments and columns.
- [Executed notebooks](notebooks/README.md): worked analyses using the published worker.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

MIT, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
