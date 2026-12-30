# r2g — Relational-to-Graph for ArangoDB


[![CI](https://github.com/arango-solutions-org/r2g-arango/actions/workflows/ci.yml/badge.svg)](https://github.com/arango-solutions-org/r2g-arango/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://github.com/arango-solutions-org/r2g-arango/blob/main/LICENSE)
[![Python: 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)

> **Purpose.** This repository is a working reference application for
> relational-to-graph mapping with ArangoDB: it implements the patterns,
> trade-offs, and techniques for projecting relational and structured data
> into a graph model, and serves as the reference consumer of the
> `relational-schema-analyzer` core. That core (RSA) is actively adopted by
> other projects in ArangoDB Solutions (e.g. the contextual-data-fabric
> building blocks) — so it is an active dependency, not a throwaway demo.

> Project relational and structured data sources as a graph in ArangoDB —
> materialize via batch ETL, sync via CDC/Kafka, or query interactively
> through the mapping studio. **Or federate**: emit CSI v1 + R2RML mappings so a
> query engine reaches your data where it lives — across PostgreSQL, ClickHouse,
> and ArangoDB, joined on declared cross-source keys — with no data movement.

![R2G Mapping Studio showing relational source fields mapped to a target graph model](https://raw.githubusercontent.com/arango-solutions-org/r2g-arango/main/docs/assets/r2g-mapping-studio.jpg)

*The Mapping Studio: source tables on the left, the target graph model on the right, and a line for each mapping between them.*

`r2g` turns relational schemas into ArangoDB graph schemas mechanically:
tables become document collections, foreign keys become edges, and types are
coerced from the source's representations into proper JSON types. PostgreSQL, MySQL / MariaDB, SQL Server, Snowflake, and
ClickHouse are supported as relational sources today (plus CSV directories,
and Kafka topics and Delta Lake tables for change capture); the connector layer
is designed for additional structured and semi-structured sources over time. Beyond loading data *into* ArangoDB, r2g can
also emit **federation mappings** (CSI v1 + R2RML) so a query engine reaches your
data where it lives — see [Federation](#federation-query-your-data-where-it-lives-csi-v1--r2rml).

> **Status — actively used; the production core is RSA.** r2g is the
> reference *application* for relational-to-graph migration with ArangoDB, and
> its reusable introspection/analysis core has been extracted into
> [`relational-schema-analyzer`](https://github.com/ArthurKeen/relational-schema-analyzer)
> (RSA). **This core is actively adopted by other projects in ArangoDB
> Solutions** — the contextual-data-fabric building blocks depend on it — so
> RSA is the production-grade dependency and carries the production bar. **Downstream
> systems depend on RSA (and named, tested r2g modules), not on r2g as a
> whole.** r2g itself is well-tested (CI: ruff + mypy + a large unit suite +
> Dockerized integration); its operational envelope is still single-node with
> no scale/HA guarantees — tracked in [Known limitations](#known-limitations).

See [`docs/PRD.md`](https://github.com/arango-solutions-org/r2g-arango/blob/main/docs/PRD.md) for the full product requirements document
and roadmap.

## Concepts

Relational databases model relationships implicitly through foreign keys and resolve them at query time via joins. Graph databases model relationships explicitly as first-class edges, enabling direct traversal without joins.

The R2G pipeline applies a mechanical mapping:

- Each **table** becomes an ArangoDB **document collection** (vertices). The table's primary key becomes the document `_key`.
- Each **foreign key** becomes an **edge collection**. For every row in the source table, an edge is created from the source vertex to the target vertex, using the FK value to resolve the `_to` endpoint.
- **Join tables** (many-to-many) are detected and flagged. Like any other table, they load as a document collection with one edge per foreign key, so a many-to-many link is two steps in the graph.
- **Data types** are coerced from the source's representations to proper JSON types: integers, floats, booleans, nested JSON (`jsonb`, for example), and arrays.

The diagram shows the two command-line routes from PostgreSQL. Other databases are
registered with `r2g source add` and loaded with `r2g stream --source`; their tables are
dumped with `r2g source dump`.

```mermaid
flowchart LR
    PG[(PostgreSQL)] -->|ingest-schema| SJ[schema.json]
    SJ -->|generate-config| MY[mapping.yaml]
    PG -->|"dump-tables"| CSV[".csv per table"]
    CSV --> CSVPATH["generate-csv-import<br/>(file-based)"]
    MY --> CSVPATH
    SJ --> CSVPATH
    CSVPATH --> SH1["import_csv.sh"]
    SH1 -->|"arangoimport --type csv"| ADB[(ArangoDB)]
    PG -->|"stream (direct)"| STREAM["streaming pipeline<br/>server-side cursors"]
    MY --> STREAM
    SJ --> STREAM
    STREAM -->|"HTTP API bulk import"| ADB
```

## Federation: query your data where it lives (CSI v1 + R2RML)

Beyond *moving* data into ArangoDB, r2g can emit the mappings that let a query
engine reach your data **where it already lives** — unmoved, across several
engines at once. This is r2g's role as the forward mapping producer for the
Contextual Data Fabric federated-query engine.

Two exports, both load-independent (no migration required):

- **`export-csi`** emits a **CSI v1** (Conceptual Schema Interchange) document
  pairing the conceptual model — CC-12 OWL naming: singular PascalCase entities,
  lowerCamel properties — with its ArangoDB physical mapping. It drives the
  fabric's Arango leg (CSI → MappingBundle → `arango-sparql-py`).
- **`export-r2rml`** emits **R2RML** for the relational leg (R2RML → Ontop), so a
  Virtual Knowledge Graph engine can answer SPARQL over the live relational
  database with no data movement. Both legs default to the same concept
  namespace, so they share one vocabulary.

**Cross-source join keys (P6.7).** Two sources often share a business key — say
`account_id` in a ClickHouse analytics table and in a PostgreSQL CRM `Account`.
r2g proposes these as *shared keys* (confirm-to-accept, never invented) and emits
them as `conceptualModel.joinKeys` in the CSI export: declared cross-source join
keys the federated executor **bind-joins** on, with no materialized edge.

The payoff is a single conceptual query spanning **PostgreSQL (via Ontop) ⋈
ClickHouse (via a native executor) ⋈ ArangoDB (via `arango-sparql-py`)**, joined
on a declared key and grounded with citations — three engines, no data movement.

```bash
r2g export-csi   --config mapping.yaml --schema schema.json --output analytics.csi.json
r2g export-r2rml --config mapping.yaml --schema schema.json --output analytics.r2rml.ttl
```

> Federation is read-only by construction and reuses r2g's mapping model, so the
> same introspect → shape → validate workflow yields both a migration and a
> federation mapping from one source.

### Reviewing what a project exported

To see what a federation will actually run, export a catalog project's mapping and open it in the
Studio with **View exported mapping** in the project or canvas menu:

```bash
r2g export-csi   --project NAME
r2g export-r2rml --project NAME
```

Both use the project's mapping and the latest snapshot of its source, and write to
`<catalog>/projects/NAME/`. They refuse a mapping that names a table or column the snapshot lacks.
For expressions, that covers declared sources, pass-through targets and AQL `@column` references.
A column named only inside KSQL or Python text is not checked.
`--project` replaces `--config` and `--schema`. With `--output`, the file goes only there and the
Studio's copy is not updated. The view is read-only and never generates an export, and it says when
an export is missing, out of date or damaged. `R2G_EXPORT_MAX_BYTES` limits the size it will read
(default 10 MiB).

The commands write four files to `<catalog>/projects/NAME/`:

- `mapping.csi.json`: the exported CSI document.
- `mapping.csi.export.json`: the CSI export receipt, with its provenance and integrity hashes.
- `mapping.r2rml.ttl`: the exported R2RML document.
- `mapping.r2rml.export.json`: the R2RML export receipt, with its provenance and integrity hashes.

Each export has its own receipt because each exporter has its own options and generation details.

The Mapping tab also compares the ontology terms you selected in the Studio with what the exports
carry. For each table, column and relationship it shows the Studio term beside the `rr:class` or
`rr:predicate` IRI in the R2RML export, marked **Match**, **Differs**, **No term selected** or
**Not in export**. CSI has no ontology IRIs: its entity and property names are structural, so they
are shown beside the Studio term and never compared. Today R2RML builds its IRIs from the
export's concept base and the mapping's names, not from the terms selected in the Studio, so a
term from an external vocabulary such as `https://schema.org/Person` shows as **Differs** by
design. A term on a table mapped as an edge collection shows as **Not in export**, since that table
is exported as a relationship. When the R2RML export is missing, out of date or fails its checks,
nothing is compared: the selected terms are listed as not compared, with the reason, so an export
that cannot be trusted is never presented as a confirmed comparison.

Under a control plane, the Studio has no export action. An administrator runs these commands as
a non-root user in the tenant's Studio environment, with the same `R2G_CATALOG_DIR`, `R2G_TENANT`
and secret key as the Studio. `/data` must persist and be shared by every Studio replica.

So that the administrator who publishes these files and the Studio that reads them can share them,
they are written with mode `0640` and the project directory's group. A replaced file keeps its
group and mode. If the group cannot be set and the writer owns the directory, the file falls back
to owner-only `0600` and the command warns. If the writer does not own the directory, the command
refuses instead. This does not guarantee access in every deployment: that still depends on the
Studio user's group membership and the volume's permissions.

`export-r2rml --csi`, which makes R2RML name a collided column as the CSI does
([#17](https://github.com/arango-solutions-org/r2g-arango/issues/17)), works in path mode only:
`export-r2rml --project` refuses `--csi`, because its receipt would not record which CSI shaped the
predicates. A project's two exports can therefore still name a collided column differently, and the
view shows where they do. `export-csi --project` takes `--publisher-uri` and
`--allow-collapsed-names` as path mode does, and its receipt records both. A catalog snapshot does not keep CSI's bitemporal stamps, so a
project export reports them as unavailable.
Two tables mapped to one collection produce R2RML that R2RML itself does not allow, and the view
reports that export as malformed instead of merging the tables.

## Prerequisites

- **Python 3.10+**
- **A source**: PostgreSQL, MySQL / MariaDB, SQL Server, Snowflake or ClickHouse, a directory of CSV files, or a schema file for a [source you cannot connect to](#a-source-you-cannot-connect-to)
- **ArangoDB** (tested with 3.12)
- Only for generated import scripts: `arangoimport` on your PATH, or `arangox` (see [4b](#4b-optional-the-arangox-loader)). Streaming and the Studio need neither.

## Features

- **Schema introspection** -- connects to PostgreSQL, MySQL / MariaDB, SQL Server, Snowflake or ClickHouse (or reads a CSV directory) and extracts tables, columns, primary keys, and foreign keys
- **Mechanical mapping** -- tables become document collections, foreign keys become edge collections
- **Type coercion** -- PostgreSQL types (integer, boolean, jsonb, arrays, etc.) are converted to proper JSON types
- **YAML-driven configuration** -- auto-generate a default mapping or hand-tune collection names, field renames, include/exclude lists
- **Polars-powered file processing** -- CSV/TSV/GZ dump files processed via Polars for high throughput
- **`arangoimport` script generation** -- produces executable bash scripts that load documents first, then edges, with configurable connection parameters
- **Studio batch-script viewer** -- previews the current draft mapping as a secret-safe JSONL or CSV-direct `arangoimport` bundle, or as one focused vertex/edge command, with copy and client-side download; this is an alternative artifact, while Studio **Load** continues to stream directly over HTTP
- **Opt-in arangox loader** -- `--loader arangox` on `generate-import` and `generate-csv-import` (and `loader` in Studio's preview) writes the same scripts for [arangox](https://github.com/arango-solutions-org/arangodb-data-tools-rs) v0.1.5 instead of `arangoimport`, with no ArangoDB client tools needed. With `--null-value` on the dump and the script, nullable text columns load exactly
- **Named graph creation** -- generates arangosh JavaScript to create ArangoDB named graph definitions from edge mappings
- **Structured logging** -- human-readable dev output or JSON for production via structlog
- **CSV-direct import** -- generate `arangoimport --type csv` scripts that import PG CSV dumps directly with `--translate` for key remapping, `--datatype` for type coercion, and collection prefixes for edge `_from`/`_to` construction; no intermediate JSONL needed
- **Mapping visualizer** -- interactive HTML visualization (D3.js force-directed graph) of the relational-to-graph mapping with four views: graph schema, relational schema cards, edge mapping detail, and a mapping editor with YAML export
- **Direct streaming** -- stream data directly from the source to ArangoDB via the HTTP API in configurable batches, inside one consistent read where the source offers it (`REPEATABLE READ` on PostgreSQL) -- no intermediate files; supports parallel streaming with `--workers`
- **Dry-run mode** -- `stream --dry-run` validates connectivity to both the source and ArangoDB, reads and transforms all data, but skips writes and graph creation -- reports row counts and sample documents per collection for pre-flight validation
- **Progress bars and throughput** -- Rich progress bars during streaming with real-time row counts; elapsed time and rows/second throughput displayed on completion
- **Retry with backoff** -- transient ArangoDB write failures (connection errors, server overload) are retried with exponential backoff
- **Collection management** -- `--drop-collections` flag drops each target collection once, just before the first table that writes it is imported, for idempotent re-runs; a collection that tables outside the run also write is kept and its rows replaced
- **Table filtering** -- `--include-tables` and `--exclude-tables` on `stream` for selective import of large schemas, and on `cdc-start` (Snowflake and Delta Lake) to keep such a copy current
- **Import error reporting** -- document-level errors from ArangoDB bulk imports are captured, logged, and displayed in the summary table instead of silently dropped
- **Comprehensive type mapping** -- 50+ PostgreSQL types explicitly mapped to JSON types: integer variants, float variants, boolean, JSON/JSONB, UUID, timestamps, intervals, network types, geometric types, and text search types
- **Schema diff** -- `diff-schema` command compares two schema snapshots and reports added/removed tables, column type changes, nullable changes, primary key changes, and foreign key changes; supports `--json` output for scripting
- **Config migration** -- `migrate-config` command auto-updates a mapping YAML when the PostgreSQL schema evolves: adds collections for new tables, adds edges for new FKs, removes edges for dropped FKs, flags orphaned collections, and cleans stale field references and type overrides -- keeping renames, field mappings and include/exclude lists. It adds back a table you removed from the mapping, and drops YAML comments ([#200](https://github.com/arango-solutions-org/r2g-arango/issues/200))
- **Data validation** -- `validate-data` command checks referential integrity of dump files before import: builds PK lookup sets per table and verifies every FK value references an existing PK; reports orphaned references that would produce broken edges
- **Topological import ordering** -- document collections are imported in dependency order (FK targets before FK sources) so that referenced vertices exist before edges are created; circular FK dependencies are detected and warned
- **Environment variable support** -- connection parameters (`PG_CONN`, `ARANGO_ENDPOINT`, `ARANGO_DB`, `ARANGO_USER`, `ARANGO_PASSWORD`) can be set via environment variables or a `.env` file; CLI flags override env vars when both are provided
- **Skip existing** -- `stream --skip-existing` skips collections that already contain data, enabling resumption of partial streaming runs without re-importing completed collections
- **Incremental streaming** -- `stream --since 2026-04-01T00:00:00` filters rows by a timestamp column (auto-detects `updated_at`/`created_at` or use `--since-column`); combine with `--on-duplicate=replace` for basic incremental updates
- **PK-less table keys** -- a table without a primary key is warned during validation and streaming, and, unless its mapping selects one of its UNIQUE keys as its identity (`key_fields`, set by the ontology import), each row is keyed by every column in schema order (NULL written as `%null`, keys over 200 characters hashed), so its edges load; identical rows collapse to one document, and so do distinct rows whose values join to the same key (`('x_y', 'z')` and `('x', 'y_z')` with the default `_` separator), as composite primary keys already do. The CSV-direct path (`generate-csv-import`) still gives such a table no edges
- **CDC (Change Data Capture)** -- keeps the copy current from PostgreSQL logical replication, [Snowflake streams](#snowflake-cdc-streams), the [Delta Lake change feed](#delta-lake-cdc-change-data-feed) or [Kafka](#kafka-cdc). For PostgreSQL, `PGReplicationListener` manages replication slots, polls `pg_logical_slot_get_changes`, parses output via `test_decoding` (built-in) or `wal2json` plugins. `DeltaTransformer` converts row-level changes to graph mutations (document upserts/deletes + edge recalculation). `CDCHandler` orchestrates event processing with transaction grouping and stats tracking. Configurable conflict resolution policies: `source_wins` (default), `last_write_wins`, `log_and_skip`, `fail`. CLI commands: `cdc-setup`, `cdc-teardown`, `cdc-status`, `cdc-start`
- **Composite foreign key support** -- multi-column foreign keys are correctly introspected from `pg_catalog`, represented in mappings, and transformed into composite `_key` / `_from` / `_to` values using a configurable separator
- **Multi-schema support** -- `--pg-schema` option on `ingest-schema`, `dump-tables`, and `stream` commands allows introspection and import from any PostgreSQL schema, not just `public`
- **Automated table dumping** -- `dump-tables` command connects to PostgreSQL and exports each table as a CSV file in one pass
- **Join table auto-detection** -- `generate-config` heuristically identifies junction tables (exactly 2 FKs, no non-structural data columns) and flags them as join tables

## Project structure

The package, by area. Each module's docstring says what it is for.

```
src/r2g/
├── main.py             # the Typer CLI; bundle_cli.py holds `r2g bundle`
├── types.py            # Pydantic models: Schema, Table, MappingConfig, EdgeDefinition, ...
├── config.py           # mapping YAML load/save, type map, validation, default mapping
├── catalog.py          # sources, snapshots, projects and targets, kept in ~/.r2g/catalog.json
├── snapshot.py         # introspection plus reviewed key overlays
├── security.py         # credential encryption and masking; env_refs.py reads $VAR references
├── expressions.py      # computed fields; masking.py builds on it
├── governance.py       # entitlement report and load gate; classification.py holds the levels
├── denorm.py           # denormalization analysis
├── csi.py              # CSI v1 export; r2rml.py is the R2RML export
├── xsk.py              # keys shared across sources
├── selective_reload.py # applies what mapping_diff.py finds
├── approval_bundle.py  # the offline load package; bundle_runtime.py runs it
├── control_plane.py    # running the Studio under a control plane
├── mcp_server.py       # the MCP server
├── catalogs/           # external data catalogs (OpenMetadata)
├── cdc/                # change capture: PostgreSQL, Snowflake, Delta Lake and Kafka
├── connectors/         # one module per source type, and the ArangoDB reader and writer
├── demo/               # the Snowflake Customer 360 sample data
├── forge/              # synthetic schemas and data from an ontology
├── generators/         # import scripts and the HTML mapping visualizer
├── input/              # dump-file reader
├── llm/                # model-proposed ontologies
├── schemas/            # vendored JSON Schemas
├── streaming/          # the source-to-ArangoDB load pipeline
├── temporal/           # versioned (time-travel) graphs
├── transformers/       # rows to documents and edges
└── ui/                 # the Studio: FastAPI server and static front end
```

## Installation

`r2g` is a CLI plus an optional FastAPI mapping studio. It ships from PyPI as
`r2g-arango` and is designed around opt-in extras so you only pull in the
connectors / UI you actually need.

### End users — install with `pipx`

We recommend [`pipx`](https://pipx.pypa.io/) so the CLI lives in its own
isolated venv and does not pollute your project environments:

```bash
pipx install 'r2g-arango[postgres,ui]'   # PG source + interactive mapping studio
r2g --help
r2g ui                                   # serves http://localhost:8501
```

Plain `pip install` works too; just be aware that the connector
dependency trees (psycopg, snowflake-connector-python, confluent-kafka) are
substantial and you probably don't want them in an unrelated app venv.

### Extras matrix

Pick the extras that match your use case. Combine with commas.

| Extra        | What it pulls in                                        | When you need it                              |
| ------------ | ------------------------------------------------------- | --------------------------------------------- |
| `postgres`   | `psycopg[binary]`                                       | Any PostgreSQL source — schema introspection, dumps, streaming, CDC via logical replication |
| `mysql`      | `pymysql`                                               | MySQL / MariaDB source — introspection, dumps, streaming |
| `sqlserver`  | `pymssql`                                               | SQL Server source — introspection, dumps, streaming |
| `snowflake`  | `snowflake-connector-python`                            | Snowflake source                              |
| `clickhouse` | `clickhouse-connect`                                    | ClickHouse source — introspection, dumps, streaming, and federation (CSI/R2RML) |
| `kafka`      | `confluent-kafka`                                       | Kafka-fed CDC consumer (Debezium or flat JSON) |
| `delta`      | `deltalake`, `pyarrow`                                  | Delta Lake change capture (`cdc-start` with a `delta` source) |
| `ui`         | `fastapi`, `uvicorn[standard]`, `httpx`, `python-multipart` | Local mapping studio (`r2g ui`)               |
| `mcp`        | `mcp[cli]`                                              | Run r2g as an MCP server for AI assistants    |
| `openmetadata` | `httpx`                                               | Discover & import sources from an OpenMetadata data catalog (`r2g catalog`) |
| `llm`        | `httpx`                                                 | Ontology suggestions from a model (`r2g ontology suggest`) |
| `ontology`   | `relational-schema-analyzer[owl]`                       | Import a curated ontology (OWL / Turtle) |
| `all`        | everything above                                        | Don't think about it; want every feature      |

Common recipes:

```bash
pipx install 'r2g-arango[postgres,ui]'              # mapping studio against PG
pipx install 'r2g-arango[mysql,ui]'                 # mapping studio against MySQL/MariaDB
pipx install 'r2g-arango[sqlserver,ui]'             # mapping studio against SQL Server
pipx install 'r2g-arango[postgres,kafka]'           # batch load + Kafka CDC worker
pipx install 'r2g-arango[snowflake,ui]'             # Snowflake source via the studio
pipx install 'r2g-arango[snowflake,ui,ontology]'    # + import a curated ontology (OWL/Turtle)
pipx install 'r2g-arango[clickhouse,ui]'            # ClickHouse source via the studio
pipx install 'r2g-arango[postgres,llm]'             # PG + AI ontology suggestions (Phase 10)
pip   install 'r2g-arango[all]'                     # kitchen sink
```

### Contributors — editable install

```bash
git clone https://github.com/arango-solutions-org/r2g-arango
cd r2g-arango
pip install -e ".[all,test,dev]"   # all extras + pytest, ruff and mypy
ruff check src/ tests/
pytest tests/ -m "not integration"
```

## Quick start

### 0. Configure credentials (optional)

Instead of passing connection strings on the command line, create a `.env` file (see `.env.example`):

```bash
cp .env.example .env
# Edit .env with your PostgreSQL and ArangoDB credentials
```

The CLI auto-loads `.env` from the working directory. All connection flags (`--conn`, `--pg-conn`, `--endpoint`, `--database`, `--username`, `--password`) can be set via environment variables (`PG_CONN`, `ARANGO_ENDPOINT`, `ARANGO_DB`, `ARANGO_USER`, `ARANGO_PASSWORD`). CLI flags override env vars. The ArangoDB database has no default: name a dedicated one with `--database` or `ARANGO_DB`; `_system` is refused, which holds ArangoDB's own data.

Snowflake accepts password URLs and Contextual Data Fabric-style key-pair URLs:

```text
snowflake://user:password@account/DATABASE/SCHEMA?warehouse=WH&role=R
snowflake://$SNOWFLAKE_USER:@$SNOWFLAKE_ACCOUNT/DATABASE/SCHEMA?warehouse=$SNOWFLAKE_WAREHOUSE&role=$SNOWFLAKE_ROLE&private_key_file=$SNOWFLAKE_PRIVATE_KEY_FILE&private_key_file_pwd=$SNOWFLAKE_PRIVATE_KEY_FILE_PWD
```

Password and key-pair credentials are mutually exclusive. Key-pair connections
use `SNOWFLAKE_JWT`; missing/unreadable key files fail before the driver is
called, and credentials are scrubbed from API errors. The private key must exist
on the machine or container running r2g at the path resolved from
`SNOWFLAKE_PRIVATE_KEY_FILE`; an environment reference does not upload or copy
the key. r2g fills in a `$VAR` only when `R2G_ENV_REFS` lists it, so list
the ones your URL names (see [environment references](#environment-references)).

A snapshot lists base tables only (dynamic tables included). Add
`&include_views=true` to also list the schema's views and materialized views,
for a schema whose joinable objects are views; a view declares no keys, so
give it a reviewed key overlay or run FK inference.

### Snowflake quick start

Install the connector, register the source, and capture its schema:

```bash
pip install 'r2g-arango[snowflake,ui]'
export R2G_ENV_REFS='SNOWFLAKE_USER,SNOWFLAKE_ACCOUNT,SNOWFLAKE_WAREHOUSE,SNOWFLAKE_ROLE,SNOWFLAKE_PRIVATE_KEY_FILE'
r2g source add \
  --name customer360 \
  --type snowflake \
  --conn 'snowflake://$SNOWFLAKE_USER:@$SNOWFLAKE_ACCOUNT/DATABASE/SCHEMA?warehouse=$SNOWFLAKE_WAREHOUSE&role=$SNOWFLAKE_ROLE&private_key_file=$SNOWFLAKE_PRIVATE_KEY_FILE' \
  --key-overlay ./keys.overlay.json
r2g source snapshot customer360 --pg-schema SCHEMA
```

`--key-overlay` is optional, but recommended for Snowflake schemas whose PK/FK
constraints are absent or informational. It accepts a reviewed RSA JSON/YAML
overlay; r2g stores the parsed overlay and records its source and fingerprint on
each snapshot. r2g never invents those keys. If you have no overlay,
`r2g source suggest-keys customer360` profiles the data and writes a draft one;
review it, then attach it with `r2g source set-key-overlay` and take a new snapshot.
`r2g source infer-fks` also proposes foreign keys, but for Snowflake it goes by column
names only.

### A source you cannot connect to

When a partner hands over its schema rather than a connection, register the
source offline and take its snapshot from a schema file:

```bash
r2g source add --name partner --type snowflake --offline --key-overlay ./keys.overlay.json
r2g source snapshot partner --pg-schema SCHEMA --from-file ./schema.json
```

The file is RSA `PhysicalSchema` JSON, the format `r2g ingest-schema` writes. It
goes through the same key-overlay and classification steps as an introspected
schema, and the snapshot records the file's path and SHA-256. An offline source
stores no connection string, so anything that would read from it directly
(`source dump`, `source suggest-keys`, `stream`, `cdc-start`, value sampling) refuses with that reason. Raw
DDL is not read here: convert it to `PhysicalSchema` JSON first.

Export CSV files or stream directly from the registered source. `stream` reads the schema
from the source's latest snapshot; the mapping is the one you save in the Studio, in
`~/.r2g/projects/NAME/mapping.yaml`:

```bash
r2g source dump customer360 --pg-schema SCHEMA --output-dir ./dumps
r2g stream --source customer360 --pg-schema SCHEMA \
  --config ~/.r2g/projects/NAME/mapping.yaml \
  --database customer360_graph
```

In Studio, **Load** uses the direct streaming path from Snowflake to ArangoDB.
**View arangoimport script bundle** only renders an alternative, secret-safe
batch artifact; it does not execute the script or create its input files. The
bundled live demo and role/setup instructions are in
`examples/snowflake_customer_360/README.md`.

For a governed handoff built from a curated OWL/Turtle physical mapping, follow
the [curated ontology approval-bundle workflow](https://github.com/arango-solutions-org/r2g-arango/blob/main/docs/CURATED-ONTOLOGY-BUNDLES.md).
It pins one source snapshot and registered ArangoDB target, and reconciles the
ontology before project creation. `r2g bundle create PROJECT -o package.zip` then
builds a package without credentials or rows, which IT can inspect and approve
before anything is extracted or loaded (PRD P6.14).

### 1. Extract schema from PostgreSQL

```bash
r2g ingest-schema --conn "postgresql://user:pass@localhost/mydb" --output schema.json
```

### 2. Generate a default mapping config

```bash
r2g generate-config --schema schema.json --output mapping.yaml
```

This creates a YAML file with one document collection per table and one edge collection per foreign key. Edit it to rename collections, exclude fields, or mark join tables.

### 3. Dump tables to CSV

Use the built-in `dump-tables` command to export all tables at once:

```bash
r2g dump-tables --conn "postgresql://user:pass@localhost/mydb" --output-dir ./dumps
```

Or use `psql` manually (one file per table, filename must match the table name):

```bash
for table in users orders products; do
  psql -d mydb -c "COPY ${table} TO STDOUT WITH CSV HEADER" > dumps/${table}.csv
done
```

### 3a. Visualize the mapping (optional)

```bash
r2g visualize-mapping --schema schema.json --config mapping.yaml --output mapping.html
```

Opens an interactive HTML report in your browser showing the PG-to-graph mapping: draggable graph schema, table cards with PK/FK badges, and edge mapping details.

### 4. Generate CSV-direct import script (preferred)

CSV-direct loads each CSV column as it stands. If your mapping masks or excludes columns,
filters them with `include_fields`, computes fields with expressions, or sets type
overrides, `generate-csv-import` refuses it and names what it cannot reproduce; use the
JSONL path (4a) instead. Renames in `field_mappings` work on both paths.

It also refuses a table with a boolean column. arangoimport stores every boolean except
`false` and `0` as `true`, so PostgreSQL's `f` (and Snowflake's `False`) would load as
`true`. Use the JSONL path, or `--loader arangox` (4b) for a dump that writes
`true`/`false` or `1`/`0`.

And it refuses a relationship whose foreign key has several columns if any of them is
nullable, with either loader. A row with a NULL in one of them has no parent, but both
loaders would give it an edge to a document that does not exist. The JSONL path leaves
that edge out. Primary-key columns do not count as nullable, so a key overlay must name
columns that are never empty. For a folder of CSV files, every other column does count,
so use the JSONL path if such a foreign key has one.

```bash
r2g generate-csv-import \
  --schema schema.json \
  --config mapping.yaml \
  --data-dir ./dumps \
  --output import_csv.sh \
  --endpoint http://localhost:8529 \
  --database mydb \
  --graph-name my_graph
```

### 4a. Alternative: JSONL transform path

Transform an entire directory of CSV dumps in one pass:

```bash
r2g transform-all \
  --schema schema.json \
  --config mapping.yaml \
  --input-dir ./dumps \
  --output-dir ./output \
  --file-pattern "*.csv"
```

Or transform a single table's nodes or edges:

```bash
r2g transform-nodes --schema schema.json --config mapping.yaml --table users --input dumps/users.csv --output output/users.jsonl
r2g transform-edges --schema schema.json --config mapping.yaml --table orders --input dumps/orders.csv --output output/orders_edges.jsonl
```

Then generate the arangoimport script:

```bash
r2g generate-import \
  --config mapping.yaml \
  --data-dir ./output \
  --output import.sh \
  --endpoint http://localhost:8529 \
  --database mydb \
  --graph-name my_graph
```

This produces an executable `import.sh` (documents first, then edges) and an arangosh graph creation script.
Neither generator writes the password into its script: set `ARANGO_PASSWORD` where you run it.

### 4b. Optional: the arangox loader

Both generators can write their script for
[arangox](https://github.com/arango-solutions-org/arangodb-data-tools-rs), a Rust
import tool, instead of `arangoimport`: add `--loader arangox`. The script needs no
ArangoDB client tools, so it also creates the named graph itself (`arangox graph
create`), where `generate-import` would otherwise write an arangosh file. arangox is
not on crates.io yet; build the release r2g's scripts are written against (they stop,
without touching any data, on an older one):

```bash
git clone --branch v0.1.5 https://github.com/arango-solutions-org/arangodb-data-tools-rs
cd arangodb-data-tools-rs && cargo build --release -p arangodb-tools-cli
# then put target/release/arangox on your PATH
```

What differs from an `arangoimport` script:

- **It needs arangox 0.1.5 or later**, and checks before it does anything. Like the
  `arangoimport` script, it replaces what the target collections hold, and releases
  before 0.1.4 lose documents doing that while reporting success.
- **A table with nothing to load stops the script if its collection still holds
  documents.** arangox empties a collection just before its first batch, so with no rows
  (or, for an edge, no foreign key set) the earlier load's documents would stay. Empty
  that collection yourself, then run the script again.
- **An empty field in a number or boolean column is stored as `null`**, so nullable
  columns of those types are typed too; arangoimport would discard the row. A value the
  type cannot hold fails the load and names the column. Its `boolean` accepts only
  `true`, `false`, `1` and `0`, so a PostgreSQL dump's `t`/`f` fails a CSV-direct load:
  use the JSONL path for those tables.
- **An edge row whose foreign key is empty is skipped and counted.** The script accepts
  that only where the schema says the foreign key is nullable, and fails otherwise, as
  the `arangoimport` script does.
- **A row with the wrong number of fields fails the load**, rather than loading with
  attributes missing.

#### Loading nullable text columns exactly

A CSV dump normally writes NULL as an empty field. In a nullable text column no setting
then loads everything as it is: `true` becomes a boolean and `789` a number, or every
NULL becomes an empty string. `generate-csv-import` warns about those columns.

To load them exactly with arangox, have the dump write NULL as text that is not in your
data, and give the script the same text:

```bash
r2g dump-tables --conn "postgresql://user:pass@localhost/mydb" --output-dir ./dumps \
  --null-value __NULL__
r2g generate-csv-import --schema schema.json --config mapping.yaml --data-dir ./dumps \
  --output import_csv.sh --database mydb --loader arangox --null-value __NULL__
```

- **Use the same text in both commands.** r2g cannot tell when they differ. A script
  that names a marker the dump lacks loads each NULL in a text column as an empty string;
  a dump whose marker the script does not name loads the marker as text.
- **A table that holds the text itself is refused**, and no file is written for it. Pick
  another marker and dump again.
- `r2g source dump` takes the option too. `validate-data`, `transform-all`,
  `transform-nodes` and `transform-edges` need it to read such a dump. `arangoimport` has
  no equivalent, so `generate-csv-import` refuses the option without `--loader arangox`.
- **Empty strings stay empty strings.** `stream`, change capture and the JSONL path store
  blank text in a nullable column as `null`, so a table loaded this way and then kept
  current by change capture can hold both.

The Studio exposes the same renderer under **Actions → View arangoimport script
bundle** and on target collection/edge context menus. The preview defaults to
`./output/*.jsonl` or `./dumps/*.csv`; the artifact directory is editable and
shell-quoted in every generated command. It reads `ARANGO_PASSWORD` only at
runtime and never executes or writes the displayed script on the server.

### 5. Load into ArangoDB

**CSV-direct path (step 4):**

```bash
./import_csv.sh
```

**JSONL path (step 4a):**

```bash
./import.sh
```

Override connection details via environment variables (works with the generated scripts):

```bash
ARANGO_ENDPOINT=http://prod:8529 ARANGO_DB=prod_db ARANGO_PASSWORD=secret ./import_csv.sh
```

### Pre-flight: validate data integrity (optional)

```bash
r2g validate-data --schema schema.json --config mapping.yaml --data-dir ./dumps
```

Checks that every FK value in your dump files references an existing PK in the target table. Reports orphaned references that would produce broken edges in ArangoDB.

### Schema evolution: migrating the mapping config

When your PostgreSQL schema changes (new tables, dropped columns, added/removed FKs), update the mapping config automatically:

```bash
# Re-extract the updated schema
r2g ingest-schema --conn "postgresql://user:pass@localhost/mydb" --output schema_v2.json

# Migrate the existing config to match
r2g migrate-config --schema schema_v2.json --config mapping.yaml
```

This keeps your collection renames, field mappings, include/exclude lists and type overrides. It adds back a table you removed from the mapping, and drops YAML comments, so review the result ([#200](https://github.com/arango-solutions-org/r2g-arango/issues/200)). Use `--output new_mapping.yaml` to write to a different file, or `--json-report` for machine-readable output.

### Alternative: Direct streaming (no intermediate files)

Skip steps 3-5 entirely and stream data directly from PostgreSQL to ArangoDB:

```bash
r2g stream \
  --pg-conn "postgresql://user:pass@localhost/mydb" \
  --schema schema.json \
  --config mapping.yaml \
  --endpoint http://localhost:8529 \
  --database mydb \
  --batch-size 10000 \
  --graph-name my_graph
```

This uses server-side cursors with REPEATABLE READ isolation for consistent snapshots and bulk-imports via the ArangoDB HTTP API.

Options:

- `--workers 4` -- parallel streaming with per-worker PG + ArangoDB connections. **Note:** each worker opens its own `REPEATABLE READ` transaction; this provides per-worker consistency but not a single global snapshot across all workers. For strict point-in-time consistency, use `--workers 1` (default).
- `--on-duplicate replace` -- ArangoDB duplicate handling strategy (`replace`, `update`, `ignore`, `error`)
- `--include-tables users,orders` -- only stream specified tables (and their edges)
- `--exclude-tables audit_log` -- skip specified tables
- `--drop-collections` -- drop each target collection once, just before the first table that writes it is imported (a collection that a table outside the run also writes is kept, and its rows replaced)
- `--skip-existing` -- skip collections that already have data (for resuming partial runs)
- `--r2rml mapping.r2rml.ttl` -- record which mapping loaded the copy, for a consumer that answers
  from it (see below)

**Recording which mapping loaded the copy (`--r2rml`).** A consumer such as the contextual data
fabric answers from this copy only if it was loaded through the R2RML its live queries use. The
fingerprint vouches for everything in a collection, so `--r2rml` needs a load that replaces each
collection whole: `--drop-collections` with `--on-duplicate replace` (or `error`), and not
`--skip-existing`; anything else is refused, since documents this load did not write would survive
under its fingerprint. Give the file:

```bash
r2g stream --source crm --config mapping.yaml --database crm --r2rml crm.r2rml.ttl --drop-collections
```

and r2g:

1. checks, before writing anything, that the load and the file agree both ways, and stops naming
   each difference;
2. deletes the `_cdf_ingest` record of every collection it is about to load, so a reload in progress,
   or one that fails, is never read as current;
3. drops each target collection once, then loads it;
4. after the load, writes a new record for each collection that loaded without errors:
   `ingested_at` (when loading began, in UTC; the collection now holds only rows read since) and,
   where the file covers every write into the collection, `mapping_sha256`, the file's SHA-256.

A collection that had errors gets no record, whether the error is reported under the collection or
under a label it holds (LPG). With `--include-tables` or `--exclude-tables`, a checked load whose
drop would empty a collection that tables outside the run also write into (the shared LPG pair,
which the drop always empties together, or one edge collection two edge definitions share) is
refused before anything is written, naming the collection and the tables: their content would be
destroyed and not reloaded. `--dry-run` runs the check without `--drop-collections`. A load
**without** `--r2rml` writes no records, but it removes `mapping_sha256` from the record of every
collection it will load before it writes, since nothing checked what it adds; so does every other
load through the same pipeline (the Studio's load, the MCP server's `start_load`, a selective
reload). `--r2rml` cannot be combined with `--since`, which does not apply deletes; keep a copy
current with `r2g cdc-start --r2rml` instead. With `--dry-run` the check runs and nothing is cleared
or written.

Add `--dry-run` to preview row counts and sample documents without writing to ArangoDB:

```bash
r2g stream --dry-run \
  --pg-conn "postgresql://user:pass@localhost/mydb" \
  --schema schema.json \
  --config mapping.yaml \
  --endpoint http://localhost:8529 \
  --database mydb
```

## CLI reference

| Command | Description |
|---|---|
| `ingest-schema` | Connect to PostgreSQL and extract schema metadata to JSON |
| `validate-schema` | Validate a schema JSON file against the internal model |
| `inspect-dump` | Preview rows from a CSV/TSV/GZ dump file |
| `generate-config` | Auto-generate a YAML mapping config from a schema file |
| `transform-nodes` | Transform a single table dump into ArangoDB document JSONL |
| `transform-edges` | Transform a single table dump into ArangoDB edge JSONL |
| `transform-all` | Transform all tables and edges in one pass with progress bar |
| `generate-import` | Generate arangoimport bash script and optional graph creation JS (`--loader arangox` for arangox) |
| `generate-csv-import` | Generate arangoimport script for direct CSV import (no JSONL intermediate; `--loader arangox` for arangox) |
| `visualize-mapping` | Generate interactive HTML visualization of the PG-to-graph mapping |
| `dump-tables` | Connect to PostgreSQL and dump each table to a CSV file |
| `validate-config` | Validate mapping config against schema (checks table references, column names, edge definitions) |
| `validate-data` | Check referential integrity of dump files (FK values vs target PKs); reports orphaned references before import |
| `diff-schema` | Compare two schema.json files and report structural changes (tables, columns, types, PKs, FKs); supports `--json` for machine-readable output |
| `migrate-config` | Auto-update a mapping config YAML to match an evolved schema: adds new tables/edges, removes stale edges, flags orphaned collections, cleans dropped-column references; `--json-report` for machine-readable output |
| `cdc-setup` | Create a PostgreSQL logical replication slot for CDC (`--slot`, `--plugin test_decoding\|wal2json`) |
| `cdc-teardown` | Drop a logical replication slot |
| `cdc-status` | Show replication slot metadata (active, LSN positions) |
| `cdc-start` | Start the CDC listener: polls for changes, transforms via mapping config, applies deltas to ArangoDB in near real-time (`--pg-conn`, or `--source` for a PostgreSQL, Snowflake or Delta Lake catalog source — Snowflake reads standard streams: `--stream-schema`, `--stream-prefix`, `--no-create-streams`, `--once`; Delta Lake reads each table's change data feed under the source's root: `--once`, `--no-recover-streams`; `--r2rml`, `--include-tables` and `--exclude-tables` for either; `--poll-interval`, `--batch-size`, `--create-slot/--no-create-slot`, `--conflict-policy`, `--temporal`; `--govern` applies the Phase 9 sensitivity gate so changed rows carry classification policy — `--allow-sensitive`, `--sensitivity-threshold`) |
| `kafka-start` | Start Kafka CDC consumer: consumes Debezium or flat JSON messages from Kafka topics, transforms via mapping config, applies deltas to ArangoDB (`--brokers`, `--topics`, `--group-id`, `--format`, `--offset-reset`, `--conflict-policy`, `--temporal`, `--govern`) |
| `stream` | Stream data directly from a source to ArangoDB via HTTP API (no intermediate files): `--source` for a catalog source, or `--pg-conn`; supports `--dry-run`, `--pg-schema`, `--drop-collections`, `--workers`, `--include-tables`, `--exclude-tables`, `--skip-existing`, `--on-duplicate`, `--since`, and `--since-column` |
| `mapping-diff` | Compare two mapping configs and show what ArangoDB changes are needed |
| `selective-reload` | Compute and execute a selective reload based on mapping changes |
| `history` | Show load history (`--project`, `--limit`) |
| `export-csi` | Emit a **CSI v1** conceptual-schema-interchange document (conceptual model + ArangoDB physical mapping) for federation; drives the fabric's Arango leg (`--config`, `--schema`, `--output`, `--source-type`, `--source-ref`, `--label-policy`, `--curated-labels`, `--allow-unapplied-labels`, `--publisher-uri` (publisher-scoped mapping ids; refused when two physical sources would share one conceptual name), `--allow-collapsed-names` (without a publisher URI, write a CSI that keeps only one of two sources sharing a conceptual name, which is otherwise refused), `--validate/--no-validate`); `--project NAME` exports a catalog project's mapping for the Studio's read-only view |
| `export-r2rml` | Emit an **R2RML** mapping (relational → RDF) for SPARQL→SQL pushdown via Ontop — the federation relational leg (`--config`, `--schema`, `--output`, `--concept-base`, `--resource-base`, `--source-type`, `--curated-labels`, `--allow-unapplied-labels`, `--csi`: take collided labels' names from the CSI exported from the same mapping, so the two exports agree); `--project NAME` exports a catalog project's mapping for the Studio's read-only view |
| `ui` | Start the Relational-to-Graph Studio web UI (requires the `ui` extra) |
| `mcp` | Start the R2G MCP server for AI agent integration (requires the `mcp` extra) |

### `r2g source` — catalog source management

| Command | Description |
|---|---|
| `source add` | Register a new data source (PostgreSQL, MySQL / MariaDB, SQL Server, Snowflake, ClickHouse, CSV directory, Kafka topic, or a root of Delta Lake tables); `--offline` registers one with no connection |
| `source list` | List all registered data sources |
| `source remove` | Remove a registered data source |
| `source snapshot` | Introspect the schema from a source and save a snapshot (`--from-file` reads it from a schema file instead; required for a source registered offline) |
| `source dump` | Dump every table in a cataloged source to CSV files (source-agnostic replacement for `dump-tables`) |
| `source suggest-keys` | Propose primary and foreign keys from the data, as a draft key overlay to review (PostgreSQL and Snowflake; `--output`, `--schema`, `--max-queries`) |
| `source set-key-overlay` | Attach a reviewed key overlay to a source, applied at its next snapshot (`--reviewed` confirms a draft was reviewed; `--clear` removes it) |
| `source infer-fks` | Propose foreign keys for a source's latest schema snapshot (`--sample` for value-overlap scoring, `--accept` to write back) |
| `source analyze-denorm` | Detect denormalization smells (repeating column groups; embedded lookups via `--sample`) and recommend graph remedies — advisory, read-only (`--min-confidence`, `--no-sample-columns`, `--json`) |

### `r2g project` — project management

| Command | Description |
|---|---|
| `project create` | Create a new project |
| `project list` | List all projects |
| `project status` | Show the status of a project (last load, snapshot age, mapping path) |

### `r2g entitlements` — governance (Phase 9)

| Command | Description |
|---|---|
| `entitlements report` | List a project's mapped fields at/above a sensitivity threshold with source lineage (mosaic = max-of-contributors). The report itself changes no load; [which loads leave these fields out](#which-loads-leave-sensitive-fields-out) depends on the path (`--threshold`, `--json`) |
| `entitlements emit` | Emit the Phase 9c governance artifacts under `<project>/governance/`: `classification-manifest.json`, `suggested-rbac.json` (collection grants by clearance), `policy.rego` (OPA stub), `lineage.json`, and (with `--tier-layout`) `tier-layout.json`. r2g emits; the serving layer enforces (`--threshold`, `--out`, `--tier-layout`, `--no-rego`) |
| `catalog resync-classifications` | Re-pull classifications/owners/tier from the catalog a source was imported from, refresh the stored map + `classifications_synced_at`, and re-merge onto the latest snapshot's columns (counters source-policy drift) |
| `ontology suggest` | **(Phase 10)** Propose a richer target ontology (vertex-vs-edge, implicit relationships, clearer names) from the snapshot; prints the proposal + a diff vs the current mapping + validation/provenance notes. Two engines via `--engine`: **`llm`** (default) asks a model to propose (metadata-only; Phase-9 Restricted/PII columns redacted, `confidential` and above never sampled; providers OpenAI/Anthropic/OpenAI-compatible+local via `--provider`/`--base-url`; `--sample` grounds with non-sensitive example values, `--ground` adds Phase-11 denormalization findings; needs `r2g-arango[llm]` + the provider key), and **`rsa`** which derives a conceptual model **deterministically and offline** via `relational-schema-analyzer` (semantic names, join-table detection, FK relationships, confidence/provenance; add `--refine` to LLM-improve it; needs `r2g-arango[ontology]`). Either way every proposal is validated/repaired against the real schema so it always yields a loadable mapping, and nothing is written without `--apply` (`--domain`, `--model`, `--api-key`, `--samples-per-column`, `--yes`, `--json`) |

The load API also accepts `emit_governance` / `tier_layout` to drop the artifact set on a governed load.

#### Which loads leave sensitive fields out

A field at or above the threshold (`confidential` by default) that no mask covers is:

| Path | Treatment |
|---|---|
| Studio load and migration, `bundle create` | Left out, unless you allow it |
| `cdc-start`, `kafka-start` | Copied, unless you pass `--govern` |
| `stream`, `selective-reload`, `transform-*`, the generated import scripts, the MCP server's `start_load` | **Copied.** Exclude or mask the field in the mapping |

#### Which columns are sampled

`source infer-fks --sample`, `source analyze-denorm --sample`, `shared-keys infer --sample` and
`source suggest-keys` read values from the source to score what they propose. They skip every column
classified `confidential` or above; `--sensitivity-threshold` moves the line and `--allow-sensitive`
reads them all. The Studio's versions always skip them, and so does
`ontology suggest`, whose `--sample` values go to the model's provider. A column's classification is the higher of the one in the snapshot and the one
last synced from the catalog, whatever the case of its name.

### `r2g target` — ArangoDB targets

| Command | Description |
|---|---|
| `target add` | Register an ArangoDB target (`--name`, `--endpoint`, `--database`, `--username`, `--password`; honours `ARANGO_*`); under a control plane, projects are created only on registered targets, and `--project NAME` registers it for that one project |
| `target list` | List registered targets (passwords never shown) |
| `target remove` | Remove a registered target |

### `r2g secrets` — catalog credential encryption

| Command | Description |
|---|---|
| `secrets init` | Initialize (or replace) the on-disk catalog secret key; respects `R2G_SECRET_KEY` |
| `secrets migrate` | Force-encrypt every secret in the catalog with the active key |
| `secrets status` | Show where the active secret key is coming from |

### `r2g bundle` — offline load packages

Build a project's load as a ZIP that someone else can inspect, approve and run. See the
[workflow](https://github.com/arango-solutions-org/r2g-arango/blob/main/docs/CURATED-ONTOLOGY-BUNDLES.md).

| Command | Description |
|---|---|
| `bundle create` | Build a project's load package; connects to nothing (`--output`) |
| `bundle inspect` | Check a package's files, and that its queries, import commands and reports are the ones its mapping gives; show what it would do. Needs the r2g version that built it |
| `bundle approve` | Record an approval of exactly this package (`--approver`, `--output`) |
| `bundle extract` | Read the approved package's rows from Snowflake (`--approval`, `--runtime`; connection string in `R2G_BUNDLE_SOURCE`) |
| `bundle load` | Load the extracted rows into the approved target (`--approval`, `--runtime`; password in `ARANGO_PASSWORD`) |

### Shared keys and test data

| Command | Description |
|---|---|
| `shared-keys infer` | Propose keys shared by two or more catalog sources (`--source`, `--sample`, `--min-confidence`; [classified columns](#which-columns-are-sampled) are not sampled) |
| `forge generate` | Generate a schema and synthetic data from an ontology, for PostgreSQL, Snowflake, ClickHouse or ArangoDB (`--ontology`, `--dialect`, `--seed`, `--rows-per-entity`, `--bulk`) |

### `r2g catalog` — external data catalog discovery (Phase 8a)

Connect to an external enterprise data catalog (OpenMetadata today) and use it
to discover and import migration sources ("discover-then-connect"). Credentials
are **not** read from the catalog — imported sources use `$ENV_VAR` placeholders
you resolve at connect time, after listing them in
[`R2G_ENV_REFS`](#environment-references) (`R2G_DB_USER,R2G_DB_PASSWORD`).

| Command | Description |
|---|---|
| `catalog add` | Register an external catalog (`--type openmetadata --endpoint <url> [--token $OM_TOKEN]`); the token is stored encrypted |
| `catalog list` | List registered catalogs |
| `catalog browse` | Browse a catalog: top-level sources, the children of `--path <fqn>`, or `--search <q>` results |
| `catalog import-source` | Resolve a catalog asset (database / schema / Kafka topic) into a new r2g source (`--as <source-name>`) |
| `catalog remove` | Remove a registered catalog |

`--verbose` / `-v` (debug logging), `--json-log` (JSON log lines) and `--env-file` go before the command: `r2g -v stream ...`.
Run `r2g --version` to print the installed version, and `r2g --install-completion` to set up shell tab-completion (bash/zsh/fish).

## Mapping configuration

The YAML mapping config controls how PostgreSQL tables map to ArangoDB collections. See [`examples/sample_mapping.yaml`](https://github.com/arango-solutions-org/r2g-arango/blob/main/examples/sample_mapping.yaml) for a commented example.

Key sections:

- **`collections`** -- per-table settings: target collection name, field renames (`field_mappings`), `exclude_fields`, `include_fields`, `is_join_table`
- **`edges`** -- foreign key relationships: edge collection name, from/to vertex collections, from/to fields
- **`type_overrides`** -- force a specific JSON type for a column when auto-detection is wrong
- **`key_separator`** -- character used to join composite primary key values (default: `_`)

### Soft deletes

Some sources never delete a row: they set a flag such as `IS_DELETED` and keep it. Say so on the
table's collection, and r2g treats a flagged row as deleted:

```yaml
collections:
  Account:
    source_table: ACCOUNT
    target_collection: Account
    soft_delete:
      column: IS_DELETED   # a boolean column of the table
      action: delete       # or keep
```

- **`delete`** (the default): a flagged row has no document and no edges in the copy.
  - `r2g stream` and Studio **Load** leave it out, and remove a document or edge an earlier load
    wrote for it. An incremental load (`--since`), or a load onto an existing copy, therefore
    ends as a fresh one would. The summary counts the rows left out per collection.
  - Change capture (every source) deletes the document and its edges when the flag is set, and
    writes them again when it is cleared. A resync after a lost history does the same.
  - `transform-all`, `transform-nodes` and `transform-edges` leave flagged rows out of their files
    and say how many. Files cannot remove anything, so importing them onto an existing copy keeps
    documents loaded for those rows earlier.
  - `generate-csv-import` refuses the table, because arangoimport and arangox load every row of a
    CSV file.
- **`keep`**: the document stays and carries the flag, for a consumer to filter on. The mapping
  must write the column (not excluded, not replaced by an expression).

The column must be boolean (or overridden to boolean in `type_overrides`). True means deleted,
read as a boolean column is read: `true`, `t`, `1` and `yes` are true; null is not. Every
collection one table is mapped to must use the same setting, because a row's edges belong to the
table. A load refuses a mapping that breaks any of these rules, naming the collection.

Edges from *other* tables that point at a soft-deleted row stay, as they do for a row deleted
outright.

### Insert-only tables

Some tables only grow: an event log, an audit trail, cases once closed. Say so on the table's
collection, and change capture carries the table's inserts and ignores its updates and deletes:

```yaml
collections:
  ClosedCase:
    source_table: CLOSED_CASES
    target_collection: ClosedCase
    insert_only: true
```

- Every change-capture source honours it (`cdc-start` from PostgreSQL, Snowflake and Delta Lake,
  and `kafka-start`). An update or delete is counted as `insert_only_skipped` in the session
  statistics and writes nothing, so a document keeps the row as it was first written.
- **Snowflake** reads an insert-only table or view through an `APPEND_ONLY` stream, which records
  inserts only. Snowflake refuses `APPEND_ONLY` on a dynamic table, so an insert-only dynamic
  table keeps a standard stream and r2g ignores the updates and deletes it reports. If a stream named for the object already exists in the other mode (the mapping changed
  after it was created), `cdc-start` stops and names it rather than reading it: drop the stream and
  run again, and resync the copy if changes made between the drop and the new stream matter.
- **A resync** (a Snowflake stream that can no longer be read, a Delta table whose history is lost)
  writes every row the source holds and **deletes nothing**: a row gone from the source keeps its
  document, as change capture would keep it. Each collection is reported unswept with that reason.
- Bulk loads (`r2g stream`, the Studio, `transform-*`) are unaffected: they load every row.

Every collection one table is mapped to must agree, because the table has one change stream; every
load, `cdc-start` and `kafka-start` refuse a mapping where they do not.

## CDC (Change Data Capture)

After an initial full load, use CDC to keep ArangoDB in sync with PostgreSQL changes in near real-time:

```bash
# 1. Create a logical replication slot on PostgreSQL
r2g cdc-setup --pg-conn "postgresql://user:pass@localhost/mydb"

# 2. Start the CDC listener (blocks, Ctrl+C to stop)
r2g cdc-start --pg-conn "postgresql://user:pass@localhost/mydb" \
  schema.json mapping.yaml \
  --endpoint http://localhost:8529 \
  --database mydb \
  --username root --password secret \
  --poll-interval 1.0 --batch-size 1000

# 3. Check slot status
r2g cdc-status --pg-conn "postgresql://user:pass@localhost/mydb"

# 4. Clean up when done
r2g cdc-teardown --pg-conn "postgresql://user:pass@localhost/mydb"
```

The listener supports two PostgreSQL output plugins:
- **`test_decoding`** (default) -- built-in to PostgreSQL, no extensions needed
- **`wal2json`** -- requires the [wal2json](https://github.com/eulerto/wal2json) extension, 2.0 or later; provides cleaner JSON output. If PostgreSQL answers `library "wal2json" may not be used as an output plugin`, add it to the server's `output_plugin_libraries` setting

A `TRUNCATE` is not captured: r2g logs `cdc_truncate_not_carried`, and the table's documents stay until you reload it.

### Conflict resolution

Use `--conflict-policy` to control how write conflicts are handled:

```bash
r2g cdc-start --pg-conn "..." schema.json mapping.yaml --database mydb \
  --conflict-policy last_write_wins
```

| Policy | Behaviour |
| :--- | :--- |
| `source_wins` (default) | PostgreSQL is the source of truth. INSERT duplicates become upserts; REPLACE on missing documents falls back to insert; DELETE is idempotent. |
| `last_write_wins` | Skips an INSERT, UPDATE or DELETE whose log position (LSN) is older than the one stored in the document's `_r2g_lsn` field. An UPDATE whose document is missing writes it. |
| `log_and_skip` | Logs every conflict as a warning, skips the write, and continues processing. Useful for monitoring conflict frequency. |
| `fail` | Raises an error on the first conflict. Use when conflicts indicate a bug. |

A conflict summary table is printed at the end of each CDC session showing counts by conflict type.

Limits of `last_write_wins`:

- It is refused with `--temporal`, which writes versions in the order changes arrive and does not compare their positions.
- A deleted document leaves no position behind, so an INSERT or UPDATE that arrives late creates it again. A late change to a row whose document is still there does not bring back an edge that a newer change removed.
- A document that a bulk load wrote has no position, so it accepts the next change.
- A change without a position (a Kafka message with no `lsn`) is applied, and r2g logs `cdc_change_without_position` once.
- Positions compare only within one PostgreSQL cluster. After you move the source to a new cluster, reload the tables: its positions can start lower, and its changes would be skipped as old.

An UPDATE that changes a foreign key, or sets it to NULL, removes the old edge. One that changes a primary key removes the old document and its edges. In temporal mode the old document's version is expired instead, and edges are kept. There, the document that a bulk load wrote for a row becomes the row's first version when a change first writes it, deletes it or refers to it. Until then, point-in-time queries do not return it.

If capture missed changes in temporal mode, load the tables again and restart `cdc-start` or `kafka-start`. When it starts, each row that already had versions gets a new one if the load brought other values. Rows deleted at the source in the meantime stay live, unless you load with `--drop-collections`, which also removes the history. Without it, the load still overwrites the values that a row had when it was first loaded.

Set `REPLICA IDENTITY FULL` on source tables, so that PostgreSQL sends the old row with each UPDATE and DELETE:

```sql
ALTER TABLE users REPLICA IDENTITY FULL;
```

Without it, PostgreSQL sends at most the old primary key, and r2g does not know the old foreign key:

- r2g then deletes the document's other edges in that edge collection, including any that something other than r2g added. This takes one more query per foreign key for each UPDATE.
- Where two tables write edges from one document collection into one edge collection, r2g cannot tell whose the other edges are. It keeps them and logs `cdc_old_edges_kept` once.
- PostgreSQL sends no old key for a table without a primary key, or whose primary key is `DEFERRABLE`. When the key of such a row changes, the old document stays. A table without a primary key is keyed by every column, so any UPDATE changes its key, and a DELETE deletes nothing.

Identical rows of a table without a primary key share one document, so an UPDATE or DELETE of one of them removes it for all.

Set it too on tables with large values (roughly 2 kB and up). PostgreSQL leaves such a value out of an UPDATE that did not change it. r2g then keeps the value the document already has, but it cannot recompute a field expression that combines it with a column that did change: it logs `cdc_expression_not_recomputed` and keeps the old result. In temporal mode each new version takes the value from the version before it. If that does not have it, r2g logs `cdc_document_incomplete`; an UPDATE of that row after you set `REPLICA IDENTITY FULL` supplies it.

### Snowflake CDC (streams)

`cdc-start --source <name>` with a Snowflake catalog source keeps the copy current from Snowflake
**standard streams**, one per mapped table, view or dynamic table (a dynamic table must refresh
incrementally); an insert-only table or view is read through an `APPEND_ONLY` stream instead (see
[Insert-only tables](#insert-only-tables)). Load the copy first (`r2g stream --source <name>`), then:

```bash
# Continuous: one cycle per minute (the default for Snowflake), Ctrl+C to stop
r2g cdc-start --source crm schema.json mapping.yaml --database crm

# Scheduled batches (cron, Airflow): one cycle, then exit
r2g cdc-start --source crm schema.json mapping.yaml --database crm --once

# Streams in their own schema, so the reading role needs no CREATE rights on the data
r2g cdc-start --source crm schema.json mapping.yaml --database crm --stream-schema R2G_CDC

# Only some of the mapped tables
r2g cdc-start --source crm schema.json mapping.yaml --database crm --include-tables ACCOUNT,CASES
```

r2g creates any missing stream (`R2G_<object>`; change the prefix with `--stream-prefix`, or pass
`--no-create-streams`). r2g creates the streams and one session temporary table in the stream schema,
so the role needs `CREATE STREAM` there and `SELECT` on the mapped objects. Creating the first stream
on a table without change tracking needs the table's owner, and a stream on a view needs change
tracking on the view's tables (`ALTER TABLE … SET CHANGE_TRACKING = TRUE`).

A stream begins at the moment it is created. A change made after the load read an object and before
its stream existed is never delivered, so the copy keeps the older row until that row changes again.
To leave no such gap, the streams must exist before the load starts: `cdc-start` reuses a stream
named `R2G_<object>` that already reads the object, and the first cycle after the load then applies
each row's net change since the stream was created.

Each cycle reads, applies and advances every stream inside one Snowflake transaction. If any change
fails to apply in ArangoDB the transaction rolls back, and the same changes are read again next
cycle. An update that changes no mapped column writes nothing (`noop_updates_skipped` in the
session statistics). `last_write_wins` is refused; use `source_wins`.

**Freshness, as part of r2g's output.** After each cycle r2g writes, for every collection the streams
feed, how far the copy is current:

| Collection | Document | Field |
| :--- | :--- | :--- |
| `_cdf_ingest` (system) | `_key` = the ArangoDB collection's name | `ingested_at`: ISO 8601 with offset, the source time the collection's changes are applied through; `mapping_sha256` with `--r2rml` (below) |
| `_r2g_cdc_streams` (system) | `_key` = the stream's name when that is a legal ArangoDB key; otherwise a readable form of it ending in a digest (`R2G_Order_Items.<16 hex digits>`) | `stream` (the name as Snowflake has it), `applied_through`, `basis`, and the last cycle's counts |

`ingested_at` is the **oldest** watermark among the streams that write to that collection, and a
lower bound: the Snowflake clock read before the stream was read, or a dynamic table's
`data_timestamp` when older. contextual-data-fabric reads `_cdf_ingest` to cite how fresh an answer
is.

**Which mapping loaded the copy (`--r2rml`).** A consumer that serves a concept from this copy needs
to know it was loaded through the R2RML its live query uses. Give that file:

```bash
r2g cdc-start --source crm schema.json mapping.yaml --database crm --r2rml crm.r2rml.ttl
```

Before it touches ArangoDB, r2g checks that the run and the file agree, both ways: each mapped
object's table is in the file, the columns loaded as properties are exactly the ones the file maps,
no mapped property is replaced by a computed value or converted by `type_overrides`, the subject IRI
is built from the primary key, and each foreign-key edge matches one reference in the file with
exactly its join columns. If they disagree, the run stops and names each difference.

**Change capture keeps the fingerprint; Snowflake capture never grants it.** (Delta Lake capture
grants it to a collection a resync replaces whole; see Delta Lake CDC below.) Before the first stream is read, a
collection keeps `mapping_sha256` only if the file covers every write into it **and** its
`_cdf_ingest` record already carries that same fingerprint, which `r2g stream --r2rml` writes after
a bulk load it checked. Each cycle then writes the fingerprint on those collections' records. Every
other record of a collection the run writes has the fingerprint removed first, with or without
`--r2rml`: the run may write into the collection before its record is next rewritten (a batch that
fails part-way, a resync left pending), and an old fingerprint must not vouch for that content. A
long-running listener also re-reads each record it keeps before rewriting it, and stops keeping the
fingerprint on one another writer replaced without it. Writers that are never checked against an
R2RML (`cdc-start` from PostgreSQL, `kafka-start`, a selective reload from the CLI or the Studio's
migrate, and any bulk load without `--r2rml`, including the Studio's and MCP's) remove the
fingerprint from every collection they can write before they write. So load the copy with
`r2g stream --r2rml`, then keep it current with `r2g cdc-start --r2rml`.

An edge to or from a collection that is not an entity is not in the R2RML (`export-r2rml` leaves it
out too), so its collection gets no fingerprint. Under the LPG layout, where tables share one node
and one edge collection, a shared collection keeps it only when every table writing to it is
covered. `--r2rml` needs a Snowflake or Delta Lake source, since PostgreSQL change capture writes no
record, and it cannot be combined with `--temporal`, whose versioned documents are not the rows the
file describes.

**A stream that can no longer be read** (stale, or its source dropped or recreated) has lost the
changes since its last cycle. r2g then recreates the stream and resyncs the object: it reads every
current row and applies it, then deletes the object's documents and edges that no current row
produced, so rows deleted while the stream was broken leave the copy too. The resync is marked
pending in `_r2g_cdc_streams` until it finishes, so a failure or restart resumes it rather than
reading on, and the object's collections keep their previous stamp meanwhile. A collection another
mapped table also writes to is not swept and is reported in `last_resync_not_swept` (PG layout; under
LPG each document's `sourceTable` tells them apart). If rows come back but none maps to a document,
r2g refuses to sweep rather than empty the collection. Pass `--no-recover-streams` to stop the run
and name the stream instead.

A resync has to replace what the copy holds, so in three cases r2g does not attempt one and stops the
run naming the stream, as with `--no-recover-streams`:

- with `--temporal`, where an insert never replaces an existing version;
- under a conflict policy other than `source_wins`: `log_and_skip` would skip every changed row, and
  `fail` would stop at the first row the copy already holds;
- for an object with no primary key in the schema, whose identical rows collapse to one document, so
  the sweep could not tell them apart.

One case a resync does not correct. The stream is recreated and the object is read a moment later. A
row that changes between the two and changes back before the next cycle, or is inserted and then
deleted, shows no net change in the stream, so the copy keeps what the read saw until that row
changes again.

**Without a stream (`--changes`).** A role that may not create streams can still read an object, given
`SELECT` on it and its change tracking on. Name each such object; the others keep their streams:

```bash
r2g cdc-start --source crm schema.json mapping.yaml --database crm --changes ACCOUNT --changes CASES
```

r2g never switches to this by itself. If creating a stream fails for lack of privileges, the error
names the option.

Each cycle then reads the object's `CHANGES` from a high-water mark that r2g keeps in
`_r2g_cdc_streams` (`changes_through`), up to the Snowflake clock read just before. The next cycle
starts exactly there, so no change is read twice or skipped. Nothing is created or advanced in
Snowflake, and a cycle that fails to apply keeps its mark. The first cycle only records the mark, as a
new stream begins when it is created, so the same recipe applies: run `cdc-start --once` before the
load. An insert-only table or view is read with `INFORMATION => APPEND_ONLY`, except a dynamic table,
on which Snowflake refuses it.

Change tracking must be on: `ALTER TABLE … SET CHANGE_TRACKING = TRUE`, run by the object's owner (for
a view, on the view and on every table it reads). `cdc-start` refuses an object whose change tracking
is off and names that command. Snowflake keeps changes only within the object's Time Travel
retention, and none from before it was recreated. A mark beyond either is recovered as an unreadable
stream is, without a stream to recreate. The object is read as of the new mark (Time Travel `AT`), so
the case above that a stream resync does not correct cannot happen here.

**Only some tables (`--include-tables`, `--exclude-tables`).** For a copy that holds only some of the
mapped tables, give the names you gave `r2g stream`. A table left out gets no stream, is not read, and
the records of the collections only it writes stay as they are; `--r2rml` checks the chosen tables
only. Before it touches ArangoDB, r2g refuses a name that is not a mapped table (names match exactly),
a filter that names or leaves no table, and a filter that leaves out a table writing into a collection
the run also writes (always so in the LPG layout): that collection would be stamped current without the
missing table's changes. The options work the same for Delta Lake. A PostgreSQL source refuses them,
because reading its replication slot uses up every table's changes.

### Delta Lake CDC (change data feed)

`cdc-start --source <name>` with a `delta` catalog source keeps the copy current from Delta Lake
tables through their change data feed. The source's connection string is a root (a directory,
`file://…`, `s3://…` or `abfss://…`; `$VAR` is read from the environment if [`R2G_ENV_REFS`](#environment-references) lists it), and mapped table `T` is
read from `<root>/T`. Install the `delta` extra (`pip install 'r2g-arango[delta]'`). Object-store
credentials come from the environment variables delta-rs reads (`AWS_*` for S3, `AZURE_STORAGE_*`
for Azure), never from the catalog.

Each table's state is named by its location under the root (with any `$VAR` filled in, so the name
stored in ArangoDB holds the value), so the root is resolved first: a local
directory, however it is written (relative, `~`, `file://`, `//` or `.` in it, or through a symbolic
link), becomes its one real path. An object-store URL is kept as written, less a trailing `/`. Changing the root, or how a URL
is written, starts a fresh first sync.

```bash
r2g source add --name lake --type delta --conn s3://bucket/lake

# Continuous: one cycle per minute by default, Ctrl+C to stop
r2g cdc-start --source lake schema.json mapping.yaml --database lake

# Scheduled batches: one cycle, then exit
r2g cdc-start --source lake schema.json mapping.yaml --database lake --once
```

Each table needs `delta.enableChangeDataFeed = true`, and a primary key in the schema or `key_fields`
in the mapping; otherwise the run stops naming it. r2g cannot read a Delta table's schema or load
one yet, so the schema file is written by hand (`source snapshot --from-file` records it), and
`stream`, `source dump` and `source snapshot` without `--from-file` refuse a `delta` source by name.
The options for Snowflake streams and PostgreSQL slots (`--namespace`, `--stream-schema`,
`--stream-prefix`, `--create-streams`, `--slot`, `--plugin`, `--create-slot`) are refused too.

The first cycle takes a snapshot of each table at its latest version, applies it, and removes what
the copy holds that the snapshot does not, so no separate load is needed. Later cycles apply each
new version in commit order. The feed does not say which old row an updated row replaced, so every
update removes the document and writes it again, and a reader can briefly miss it. The version each
table is applied through is kept in `_r2g_cdc_streams` with the table's Delta id, and each cycle
stamps `_cdf_ingest` as Snowflake capture does, with r2g's clock read before the table is listed, so
a table nobody writes to stays fresh.

When the feed can no longer serve the versions since the last cycle (history vacuumed) or the table
was recreated, r2g resyncs the table from a snapshot, as it does for a stale Snowflake stream;
`--no-recover-streams` stops the run naming the table instead. A table that cannot be read is read
again next cycle, and does not hold back the other tables; with `--once` the command then exits 1
with "CDC cycle incomplete", after applying the others. `--temporal` and `last_write_wins` are
refused.

`--r2rml` checks the run against the file and keeps a fingerprint a checked load left, as for
Snowflake. No r2g load reads a Delta table, so Delta capture also **grants** the fingerprint, which
Snowflake capture never does. A checked bulk load replaces each collection whole
(`--drop-collections`); a resync of the only table writing a collection does the same, since it
rewrites every current row through the checked mapping and deletes every other document there. So
a collection gets the fingerprint when the one table writing it is resynced from a snapshot, as
each table is on its first sync. A collection another table also writes, and the shared `nodes`
and `edges` of the LPG layout, never get it from change capture: a resync cannot remove what
another writer left there. Start a Delta copy with `--r2rml` from its first run. A copy first
synced without it gets the fingerprint only when a table is resynced again: when its history is
lost, it is recreated, its cursor is ahead of it, or its state document is removed from
`_r2g_cdc_streams`. A record another writer later replaces without the fingerprint is not given it
back until the table writing it is resynced again.

### Kafka CDC

Consume change events from Kafka instead of PostgreSQL logical replication. Requires the optional dependency:

```bash
pip install 'r2g-arango[kafka]'
```

**Debezium** messages (default `--format debezium`):

```bash
r2g kafka-start schema.json mapping.yaml \
  --brokers localhost:9092 \
  --topics dbserver1.public.users,dbserver1.public.orders \
  --group-id r2g-cdc \
  --format debezium \
  --offset-reset earliest \
  --endpoint http://localhost:8529 \
  --database mydb \
  --username root --password secret
```

**Flat JSON** from custom producers (`--format flat`):

```bash
r2g kafka-start schema.json mapping.yaml \
  --brokers kafka.example.com:9092 \
  --topics my_app.changes \
  --format flat \
  --group-id r2g-flat \
  --conflict-policy source_wins \
  --endpoint http://localhost:8529 \
  --database mydb
```

Use `--offset-reset earliest` or `latest` to control where a new consumer group starts. The same conflict policies as PG CDC apply via `--conflict-policy`. Press Ctrl+C for graceful shutdown (offsets committed for processed batches). Optional flags include `--batch-size` for poll batching.

## Known limitations

r2g is a reference application (see the Status note near the top): well-tested, but not held to a production operational bar. The following constraints apply:

- **Supported sources: PostgreSQL, MySQL / MariaDB, SQL Server, Snowflake, ClickHouse, and CSV directories** (Kafka is supported for streaming sync via `kafka-start` and introspection in the catalog). Schema introspection, FK inference (with value-overlap sampling on PostgreSQL, MySQL, SQL Server, and CSV), dump export (`r2g source dump`), and streaming into ArangoDB (`r2g stream --source …`) work across these backends through a common `SourceConnector` / `SourceSession` abstraction. MySQL is gated on the optional `r2g-arango[mysql]` extra (pure-Python `pymysql`, also covers MariaDB); SQL Server on `r2g-arango[sqlserver]` (pure-Python `pymssql`); Snowflake on `r2g-arango[snowflake]`; ClickHouse on `r2g-arango[clickhouse]` (pure-Python `clickhouse-connect`). PostgreSQL, MySQL, and SQL Server are verified end-to-end against live servers in the integration suite; ClickHouse is checked there with generated schemas and data; Snowflake password/key-pair snapshot, reviewed-key overlay, mapping, dump, and streaming paths are field-validated against the live Customer 360 demo. Delta Lake tables are read by `cdc-start` only. No SQLite or Oracle support yet.
- **External data catalog discovery (Phase 8a):** connect to an [OpenMetadata](https://open-metadata.org) catalog (`r2g-arango[openmetadata]`) to browse its database/schema/Kafka assets and import a selection as an r2g source — see `r2g catalog`. Distinct from r2g's internal catalog; read-only; credentials stay with the user (the catalog supplies host/db, not secrets). AWS Glue and Atlan are planned next (see [docs/PRD.md](https://github.com/arango-solutions-org/r2g-arango/blob/main/docs/PRD.md) Phase 8).
- **Ontology derivation (Phase 10):** an *optional* way to **propose** a richer target graph from the introspected schema — the engine proposes, the deterministic pipeline disposes. Two engines: an **LLM engine** (`r2g-arango[llm]`; OpenAI, Anthropic/Claude, or any OpenAI-compatible/local endpoint like Ollama, vLLM, LM Studio), and a **deterministic engine** (`r2g-arango[ontology]`) that runs the shared [`relational-schema-analyzer`](https://github.com/ArthurKeen/relational-schema-analyzer) — the introspection core originally extracted from r2g — to derive a conceptual model (semantic collection names, join-table detection, foreign-key relationships, confidence/provenance) **offline, from structure alone** (no rows, no network); add `--refine` to LLM-improve it. The LLM path is metadata-only (no row data; Phase-9 Restricted/PII columns redacted to name-only, `confidential` and above never sampled), prompt-injection-hardened; opt-in `--sample`/`--ground` add non-sensitive example values and Phase-11 denormalization findings. Both engines' proposals are validated/repaired against the real schema so a proposal can never load a hallucinated table or column, flowing through the **same** `validate_config` → mapper-review → loader path as Auto-Map (still the default); nothing is applied without explicit confirmation. Use it from the CLI (`r2g ontology suggest --engine {llm,rsa}`) or the **Mapping Studio**: a "Suggest model (AI)" action (Actions menu / canvas right-click / `m`) opens a floating review panel — pick the engine, accept or reject each suggestion per item, then apply the selection as an editable draft to review and Save.
- **Data validation is opt-in** -- orphaned foreign key references (FK values pointing to non-existent PKs) will produce edges to vertices that don't exist in ArangoDB. Use `validate-data` before import to catch these, but it is not enforced automatically.
- **Incremental + change capture** -- `stream --since` filters rows by a timestamp column for basic incremental loads; full change capture is available via the CDC (`cdc-start`) and Kafka (`kafka-start`) pipelines with configurable conflict resolution, and `mapping-diff` / `selective-reload` reconcile mapping changes against an already-loaded target.
- **Self-referential FKs** -- these work but produce edges within the same collection (e.g., `orders.referrer_id -> customers.id` creates `orders_to_customers_referrer_id`). This is correct but may be unexpected.
- **ArangoDB write path** -- the `stream` command connects directly to ArangoDB via python-arango, but the file-based paths (`generate-csv-import`, `generate-import`) still require `arangoimport`, or `arangox` with `--loader arangox`, installed separately.
- **Credential handling** -- catalog secrets (source connection strings, target passwords) are encrypted at rest with Fernet using a key from `R2G_SECRET_KEY` or `secret.key` in the catalog directory, `~/.r2g` unless `R2G_CATALOG_DIR` says otherwise (managed via `r2g secrets init|status|migrate`); API responses redact them. Credentials written into an ArangoDB endpoint (`http://user:pass@host`), a source's parameters (a schema-registry URL, say) or an external catalog's endpoint and parameters are not encrypted there. Generated import scripts still reference connection defaults via environment variables, and there is no integrated remote secrets manager (e.g. Vault).

## Testing

```bash
pytest tests/ -v
```

The unit suite covers every module and needs no services. Integration tests run against live
databases, and each skips when its service is unreachable: `docker compose up -d --wait` starts
PostgreSQL, MySQL, SQL Server, ClickHouse and ArangoDB. The Snowflake and OpenMetadata tests need
an account or a server of your own. See
[CONTRIBUTING.md](https://github.com/arango-solutions-org/r2g-arango/blob/main/CONTRIBUTING.md#running-tests).

To run unit tests only (no Docker required):

```bash
pytest tests/ -m "not integration"
```

## Roadmap

[`docs/PRD.md`](https://github.com/arango-solutions-org/r2g-arango/blob/main/docs/PRD.md) holds the
requirements and the status of each one. In short:

| Phase | What it covers | Status |
|---|---|---|
| 1 | File loads: schema ingestion, JSONL and CSV-direct scripts, visualizer | implemented |
| 2 | Direct streaming into ArangoDB | implemented |
| 3, 4 | Change capture from PostgreSQL, and from Kafka | implemented |
| 5 | Temporal graphs: versioned documents and edges, on `cdc-start` and `kafka-start` | implemented |
| 5b, 5c, 5e, 5g | Mapping Studio and computed fields | implemented |
| 5d | Catalog kept in ArangoDB instead of a local file | planned |
| 5f | Naming conventions, and renames on a loaded graph | implemented |
| 6 | Snowflake, more sources, key suggestions, curated ontologies, Snowflake and Delta Lake change capture, load packages | implemented |
| 8 | External data catalogs | OpenMetadata implemented; AWS Glue and Atlan planned |
| 9 | Classification and entitlement reports, load gate, masking | implemented |
| 10 | Ontology suggestions, from a model or from RSA | implemented |
| 11 | Denormalization analysis | implemented, advice only |
| 12 | Federation: CSI and R2RML exports, shared keys | implemented on r2g's side |
| 13 | LPG layout: one node and one edge collection | implemented; one item open (P13.12) |
| 14 | Running the Studio under a control plane | implemented; one item planned (P14.17) |

Further sources, ArangoRDF and syncing back to the source are being explored.

## Contributing

Contributions are welcome. Before opening a pull request please read
[CONTRIBUTING.md](https://github.com/arango-solutions-org/r2g-arango/blob/main/CONTRIBUTING.md) and the
[Code of Conduct](https://github.com/arango-solutions-org/r2g-arango/blob/main/CODE_OF_CONDUCT.md).

Bug reports and feature requests go to the
[issue tracker](https://github.com/arango-solutions-org/r2g-arango/issues). Use the
provided templates so reports include the context needed to reproduce.

## Security

Please do **not** report security vulnerabilities through public issues.
See [SECURITY.md](https://github.com/arango-solutions-org/r2g-arango/blob/main/SECURITY.md) for the responsible disclosure process.

### Hardening the Studio UI and MCP server

The Studio UI and MCP servers are built for frictionless local use: bound to
loopback they need no token. When exposing either on a shared host, set these
environment variables (see [.env.example](https://github.com/arango-solutions-org/r2g-arango/blob/main/.env.example)):

| Variable | Effect |
|---|---|
| `R2G_ALLOWED_HOSTS` | Studio only. Extra host names (comma-separated) an open Studio — loopback bind, no token — answers to, beyond `localhost`, `127.0.0.1` and `[::1]`. Requests addressed to any other name are refused, which stops a web page reaching the Studio by DNS rebinding. |
| `R2G_API_TOKEN` | Require `Authorization: Bearer <token>` on the UI API and the MCP SSE transport. A token is auto-generated and printed when binding to a non-loopback address. |
| `R2G_CORS_ORIGINS` | Comma-separated allow-list of CORS origins for the UI (default: same-origin only). |
| `R2G_CATALOG_DIR` | Directory holding the catalog (`catalog.json`), its `secret.key` and the dead-letter queue (default: `~/.r2g`). |
| `R2G_ENV_REFS` | Variables a stored connection string or catalog token may name as `$VAR`, comma-separated (`PG_CONN,DB_PASSWORD`). Also `PGPASSWORD`, if libpq is to use it. Default: none. See [environment references](#environment-references). |
| `R2G_CSV_BASE_DIR` | Confine CSV sources to a trusted directory tree; paths outside it (including via symlinks/`..`) are rejected. |
| `R2G_SECRET_KEY` | Fernet key for encrypting catalog credentials at rest (else `secret.key` in the catalog directory). |

Variables other features read:

| Variable | Effect |
|---|---|
| `OPENAI_API_KEY`, `ANTHROPIC_API_KEY` | The provider's key for `ontology suggest`, when `--api-key` is not given. |
| `OPENAI_BASE_URL` | Endpoint for an OpenAI-compatible provider, when `--base-url` is not given. |
| `R2G_EXPORT_MAX_BYTES` | Largest export the Studio's exported-mapping view reads (default: 10 MiB). |
| `R2G_BUNDLE_SOURCE` | Snowflake connection string `bundle extract` reads from. |
| `CONTROL_PLANE_URL` | Runs the Studio under that control plane, which then decides who may do what. |
| `R2G_TENANT` | The tenant this Studio serves; required with `CONTROL_PLANE_URL`. |
| `CONTROL_PLANE_HOME` | Where the Studio's link back to the control plane goes (default: `/`). |

#### Environment references

A source's connection string (or CSV path) and a catalog's token can name an environment
variable instead of holding the secret: `$PG_CONN`, or `postgresql://$DB_USER:$DB_PASSWORD@host/db`.
r2g reads only the variables you list where it runs:

```bash
export R2G_ENV_REFS='PG_CONN,DB_USER,DB_PASSWORD'
```

`PREFIX_*` lists every name with that prefix. A variable that is set but not listed is refused, and
the error names it. `R2G_SECRET_KEY` and `R2G_API_TOKEN` are never read this way. List only what
your sources use: anyone who can add a source or catalog can have r2g send a listed value to a host
they choose, so prefer exact names to a prefix. The values are masked in connection errors.

A `$` that is part of a password is written `%24` in a URL; left as `$`, it is read as a reference
when a variable of that name is set. ClickHouse's driver does not decode `%24`: there, choose a
password without a `$`, or put it in a listed variable.

`PGPASSWORD` follows the same rule. libpq sends it to whatever host a PostgreSQL connection string
without a password names, so r2g withholds it unless `R2G_ENV_REFS` lists `PGPASSWORD`; an error
says so. The password file (`~/.pgpass`, `PGPASSFILE`) still works, by the host r2g connects to. A string
without a password that sets `hostaddr` or `passfile` is refused, since either could send an entry to
another server. If its login needs no password (a client certificate, say), add any text as one:
`password=unused`. Name the host in every entry: one for any host (`*`) goes to whatever host a source
names. While `PGPASSWORD` is withheld, so is a password in a `pg_service.conf` service.

A PostgreSQL string without a password that names both a service (`service=prod`) and a server
(`host`, `hostaddr` or `port`) is refused, since the service's password would go to that server.
A service set with `PGSERVICE` gives no password to a string that names its own server.
libpq also reads settings such as `PGUSER`, `PGDATABASE`, `PGOPTIONS` and `PGAPPNAME`, whatever
`R2G_ENV_REFS` says, and sends them to the server: keep secrets out of them.

The Studio uses `ARANGO_PASSWORD` for a project with no registered target only when the project's
endpoint is `ARANGO_ENDPOINT` (default `http://127.0.0.1:8529`), written the same way. For any other
endpoint, add a target with its own password.

The MCP `stdio` transport (Cursor / Claude Desktop) is local-only and needs no
token. Over SSE, a server without a token answers only requests addressed to `localhost`, `127.0.0.1`
or `[::1]`; one with a token answers to any name, and every request must carry the token.

## License

`r2g` is licensed under the [Apache License, Version 2.0](https://github.com/arango-solutions-org/r2g-arango/blob/main/LICENSE).
Third-party dependency notices are in [NOTICE](https://github.com/arango-solutions-org/r2g-arango/blob/main/NOTICE).

## Changelog

See [CHANGELOG.md](https://github.com/arango-solutions-org/r2g-arango/blob/main/CHANGELOG.md) for release notes.
