# Mexico source integration status

The source catalog is `config/mexico_sources.yaml`. Every source is disabled by default.
List entries locally with:

```powershell
python -m packages.scrapers.mexico.pipeline --list-sources
```

This command does not acquire data. The pipeline fails when no matching source is enabled;
`--dry-run` still performs source requests and only skips output writes.

| Source key | Role | Current acquisition state |
| --- | --- | --- |
| `denue` | Establishment API | Existing adapter; token, API behavior, source rights, and bounded state coverage need review. |
| `denue_bulk` | Official establishment bulk data | Existing local CSV adapter; obtain files from INEGI and validate schema, rights, and resource limits. No automatic ZIP download. |
| `zenodo_denue_duckdb` | Historical third-party snapshot | Catalog only; record, license, lineage, and schema unverified. |
| `datos_gob` | Open-data catalog | Catalog only as a company source. Existing adapter returns dataset metadata, not establishment records. |
| `siem` | Establishment dataset | Existing adapter requires a reviewed direct CSV resource URL. No sample or generated records. |
| `zenodo_mexico_companies` | Third-party company snapshot | Catalog only; record, license, lineage, and schema unverified. |
| `banxico_sie` | Economic time series | Catalog only; reference-data pipeline and token required. Not a company feed. |
| `sat` | Restricted tax service | Catalog only; authorized e.firma workflow required. |
| `sepomex` | Postal reference catalog | Catalog only; review permitted use before implementation. Not a company feed. |
| `rpc` | Corporate registry | Automated bulk acquisition prohibited. No scraping. |
| `companydata` | Commercial company provider | Catalog only; contract, API specification, and credentials required. |
| `syntage` | Commercial data provider | Catalog only; contract, consent, API specification, and credentials required. |
| `knowyourcustomer` | Commercial KYC provider | Catalog only; contract, API specification, and credentials required. |

Source activation requires a named rights decision, verified endpoint and schema, contract tests,
bounded volume, rate limits, and operational monitoring. Keep credentials in the local ignored
environment or approved secret store. Enabling a `catalog_only` or `prohibited_bulk` entry fails
at configuration load. The listed sources are inventory, not evidence of active acquisition.

The existing Mexico ingestion pipeline is legacy code. It is not yet integrated with the V2
durable Stage 1 dispatch, evidence, checkpoint, and approval workflow. Its DENUE API path uses a
single configured default state and does not cover all 32 states. Large bulk inputs are currently
materialized in memory. These limits block an all-Mexico production run.

## One-off OpenStreetMap acquisition

The standalone `packages.scrapers.mexico.collect_osm` command requests a bounded named-shop and
office sample for a specified Mexico bounding box. It writes JSON Lines and a checksum/provenance
manifest under ignored `data/raw/mexico_osm/`. It excludes phone and email tags. This collector
does not activate the legacy or V2 ingestion pipelines.

```powershell
python -m packages.scrapers.mexico.collect_osm --bbox 19.40 -99.17 19.44 -99.13 --limit 200
```

The maximum is 1,000 records per request. The source is OpenStreetMap contributors, licensed
under ODbL 1.0; attribution and license handling are required before downstream publication.
The public Overpass endpoint can be unavailable, in which case the command exits without a data file.

Geofabrik publishes an OSM PBF bulk extract for Mexico at
`https://download.geofabrik.de/north-america/mexico/mexico-latest.osm.pbf`.
The PBF is a source archive, not normalized company records. Keep it in ignored `data/raw/`,
verify its published checksum, and use an approved parser and projection before ingestion.
