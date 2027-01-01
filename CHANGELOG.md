# Changelog

All notable changes to `r2g` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project aspires to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Upgrading

- **Under a control plane, r2g needs a control-plane SDK with the browser module.** Build the image
  from an up-to-date control-plane checkout; on an older SDK the image does not build, and the Studio
  does not start. Studio tabs that are open during the upgrade have to be opened from the project again.
  Without a control plane, nothing changes.

### Changed

- **Under a control plane, the page keeps its context with the control plane's own SDK (PRD P14.5, #63)**
  in place of r2g's copy of that code. What changes for a user:
  - One failed renewal no longer ends the session: the page tries again every 15 seconds until the
    context expires.
  - If someone else signs in to the control plane from another tab, the session ends in this one. It
    used to carry on under the other person's name.
  - The page works in a browser that refuses storage, until it is reloaded.
  - If the SDK's module does not load, the page says so.

## [0.30.0] — 2027-01-01

### Upgrading

- **Look through suggested foreign keys again before you accept them all.** `source infer-fks --accept`
  and the Studio's "Accept all" take every suggestion above the confidence limit, and there are now more
  of them (see below). Keys you already accepted, and mappings you already have, don't change.
- **Upgrading r2g alone keeps the relational-schema-analyzer you have, and its suggestions.** To get the
  new ones, run `pip install --upgrade r2g-arango relational-schema-analyzer`.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Changed

- **r2g finds more foreign keys and keys (PRD P6.6, #209).** It now accepts relational-schema-analyzer up
  to 0.21 (`>=0.17.0,<0.22.0`, was `<0.19.0`), and a new install gets 0.21. This affects
  `source infer-fks`, the Studio's "Suggest FKs", `source suggest-keys`, and
  `ontology suggest --engine rsa` where a table declares no foreign keys:
  - A column that refers to its own table is suggested when its name says so: `employee.reports_to`.
  - A column named for its role is suggested: `film.original_language_id` to `language`,
    `store.manager_staff_id` to `staff`.
  - Without `--sample`, a descriptive column such as `url` is no longer matched to another table's unique
    column of the same name. With `--sample` the values decide, as before.
  - `source suggest-keys` finds more composite keys and uses fewer queries. On Northwind it now proposes
    `(employee_id, territory_id)` for `employee_territories`, where it proposed `territory_id` alone.
  - `source infer-fks --sample` on MySQL no longer holds a lock on the tables it read until it finishes,
    so an `ALTER TABLE` doesn't wait for it.

  On Chinook, Northwind and Pagila with their foreign keys removed, r2g finds 61 of the 63 declared keys,
  up from 58, and loses none. To keep the old suggestions, install `relational-schema-analyzer<0.19`
  beside r2g.
- **The package states its license in the current format.** Its metadata now has
  `License-Expression: Apache-2.0` in place of the `License` field and the license classifier, so a tool
  that reads only those finds nothing there. The license is the same. setuptools stops accepting the
  old setting in February 2027. Building r2g from source needs setuptools 77 or later, which pip fetches
  by itself.

### Fixed

- **`cdc-start` needed `psycopg` for Snowflake and Delta Lake sources too (#273).** With only the
  `snowflake` or `delta` extra installed, it stopped with `No module named 'psycopg'` before reading
  anything. Now only a PostgreSQL source needs the `postgres` extra. If you installed `postgres` just to
  get past this, you can leave it out.

## [0.29.2] — 2026-12-31

### Upgrading

- **If you load from ClickHouse and your mapping has a collection for a hidden table, take a new schema
  and remove it.** Look for source tables whose names start with `.inner` or `.tmp.inner`. `migrate-config`
  names such a collection but leaves it in the mapping, so delete it there yourself, with any edges that use
  it. `validate-config` then reports nothing. If you already loaded it, drop that collection from ArangoDB.
  Leave the `.inner_id.data`, `.inner_id.tags` and `.inner_id.metrics` tables of a `TimeSeries` table:
  r2g still reads them.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Fixed

- **A ClickHouse materialized view no longer adds a table named after a UUID (#283).** A view created
  without `TO` keeps its rows in a hidden table such as `.inner_id.<uuid>`. r2g skips views, but read
  that table as one of yours, so the mapping got a collection and a concept such as
  `InnerIdF544e26d…`. Such tables are now left out, for window views too. If you load a view's rows
  through its hidden table, create the view with `TO <table>` and load that table instead. A schema
  file or mapping you already have keeps the hidden table until you make it again. The hidden
  tables of a `TimeSeries` table are still read, because they are the only way to its rows.

## [0.29.1] — 2026-12-30

### Upgrading

- **If you load with CSV-direct scripts and a foreign key has several columns, generate the scripts
  again.** The ones you have can add edges to documents that do not exist. If r2g now refuses the mapping,
  use JSONL mode. The entry under *Fixed* has a query that finds such edges in a graph you already loaded.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Fixed

- **CSV-direct added edges to documents that do not exist (PRD P1.7).** In a relationship whose foreign
  key has several columns, a row with a NULL in any of them got an edge to an id such as `parents/x_`,
  and the script reported success. This happened with arangoimport and with arangox, with or without
  `--null-value`. `generate-csv-import` and Studio's CSV-direct preview now refuse such a relationship
  when one of its columns is nullable, and name it; use JSONL mode (`transform-all`, then
  `generate-import`), which leaves those edges out, as `stream` and change capture do. Primary-key columns
  do not count as nullable, but in a folder of CSV files every other column does. Load packages use
  JSONL mode and were not affected. CSV-direct scripts made earlier still add the edges. After such a load,
  `FOR e IN <edge collection> FILTER DOCUMENT(e._to) == null RETURN e` finds them, along with any other
  edge whose target is missing.

## [0.29.0] — 2026-12-30

### Upgrading

- **If r2g reads PostgreSQL through a login that has only `SELECT`, take a new schema and reload.**
  r2g now sees primary keys it missed before, so those tables' documents and edges get different keys.
  Loading over the old graph leaves second documents and stale edges. The entry under *Fixed* has the
  steps.
- **If you use `--temporal`, run `cdc-start` or `kafka-start` once before your next bulk load.** The first
  start replaces an index, which can take a while on a large collection.
- **If you loaded a table again to repair a `--temporal` graph, restart capture.** Rows that had changed
  before that load kept their old values. The entry under *Fixed* says which rows need one more load.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Fixed

- **With `--temporal`, loading a table again did not update rows that had changed before (PRD P5.1).** Their
  live versions kept the old values, and the next change to such a row filed the newly loaded document as
  history. `cdc-start` and `kafka-start` now make a new version of each such row when they start, if its
  values differ. **To upgrade:** if you loaded a table again to repair a temporal graph, restart capture.
  Rows that no change has touched since that load are then brought up to date; load the table once more
  for the others.
- **With `--temporal`, a bulk load failed if capture had started on the empty collection (PRD P5.6).**
  ArangoDB answered `invalid arithmetic value`, because the index on the versions' dates refused
  documents without dates. That index is now sparse. **To upgrade:** run `cdc-start` or `kafka-start`
  once before you load. r2g then replaces the index, which can take a while on a large collection. If you
  loaded the rows before capture started, r2g made an ordinary index instead, which still works; to get
  the faster one, drop the index `temporal_interval`, and r2g creates it again at the next start.
- **With `--temporal`, a failed write could leave a version's `hasVersion` edges live or missing (PRD
  P5.3).** The next change to the row now completes them.
- **A read-only PostgreSQL login sees primary keys.** r2g read them from `information_schema`, which
  hides a table's constraints from a login that has only `SELECT` on it. Such a table looked
  keyless, so its R2RML subject was usually built from every column, and R2RML gives a row with a `NULL` in
  any of them no subject. Keys are now read from `pg_catalog`, as foreign keys already were, and a
  composite key keeps its declared column order. A key with a column the login may not read is still
  left out. **To upgrade** a graph
  loaded through such a login: (1) take a new schema first (`r2g source snapshot` or
  `r2g ingest-schema`), since loads and exports use the saved one; (2) if a key overlay or a
  mapping's `key_fields` gave such a table its key, check it, because the table's own primary key now
  wins over an overlay's; (3) empty the affected tables' collections and every edge collection that
  starts or ends at them, then reload. Both are keyed differently now, so loading over them leaves
  second documents and stale edges; (4) export the R2RML mapping again.

## [0.28.1] — 2026-12-29

### Upgrading

- **If you ran 0.28.0 with `--temporal` on a graph that a bulk load wrote, look for missing rows.** A
  failed write could take a row out of the current graph. The entry under *Fixed* says how to find such
  rows and bring them back.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Fixed

- **With `--temporal`, a row could disappear from the current graph after a failed write (PRD P5.1).**
  0.28.0 turns the document that a bulk load wrote into the row's first version, in several writes. If the
  last one failed, or the run was stopped just before it, the next change that referred to the row expired
  it, although it was still in the source. The next run now finishes the job, and the row stays current.
  **To upgrade:** if 0.28.0 logged `cdc_temporal_delta_failed` or was killed, look for rows of the source
  that have no current version in the graph. Any update brings a row back, even one that changes nothing
  (`UPDATE t SET id = id WHERE ...`).

## [0.28.0] — 2026-12-29

### Upgrading

- **If you use `--temporal` with `--conflict-policy last_write_wins`, drop that policy.** `cdc-start` and
  `kafka-start` now refuse the two together. The policy never had an effect there.
- **If you use `--temporal` on a graph that a bulk load wrote, look for deleted rows.** Earlier releases
  left them in the graph, and upgrading does not remove them. The entry under *Fixed* says how to find
  them.
- **Generate your import scripts again.** The ones you have can report success without loading a table.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Changed

- **`cdc-start` and `kafka-start` refuse `--temporal` with `--conflict-policy last_write_wins` (PRD Phase 5).**
  Temporal mode writes versions in the order changes arrive and does not compare their positions, so the
  policy had no effect: a change that arrived late became the current version, with no warning. **To
  upgrade:** if you use both, drop `--conflict-policy last_write_wins`. What r2g writes stays the same.

### Fixed

- **With `--temporal`, a deleted row stayed in the graph if a bulk load had written it (PRD P5.1).** Such a
  row had no version, so a delete changed nothing. If the row had changed first, its versions expired but
  the loaded document stayed. A new relationship to such a row led to a document that does not exist. The
  loaded document now becomes the row's first version, valid from when it was loaded, when a change first
  writes the row, deletes it or refers to it. Its relationships move to the row's proxies. **To upgrade:**
  r2g cannot tell which rows were deleted before the upgrade. In each collection, compare the keys of the
  documents that have no `_proxy` field with the source, and remove the documents whose rows are gone.
- **A generated import script reported success when a collection could not be created (PRD P1.9).**
  `arangoimport` then loads no rows, yet counts no errors and exits 0, so the script went on without
  that table. It happens when ArangoDB refuses the collection's name (one that starts with a digit,
  such as `2020_sales`) or the user cannot write to the database. The script now stops and shows
  ArangoDB's message, and so does loading a package. Scripts for arangox already stopped. **To
  upgrade:** generate your scripts again, and look for empty or missing collections in what the old ones
  loaded.

## [0.27.1] — 2026-12-28

### Upgrading

- **If you use `--temporal` with `--smart-field`, repair the graph.** Earlier releases kept deleted rows
  current and gave every relationship ends that do not exist. The entry under *Fixed* has the steps.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Fixed

- **`--temporal --smart-field` ignored deletes, and its relationships led nowhere (PRD P5.8).** The keys
  of a row's documents start with its value of that field, and neither a delete nor a foreign key says
  it. So deleted rows stayed current, every relationship pointed to a document that does not exist, and
  a row whose value changed was current twice. A value that is not legal in a key, such as one with a
  space, was refused. r2g now stores each row's own key in its `ProxyIn` document (`_row`) and finds the
  document by that. When a row's value changes, it keeps its history and relationships. A graph written
  with this option by an earlier release needs repair. With capture running, write every row again
  (`UPDATE <table> SET id = id`), referenced tables first. Current versions created before that are left
  over from the defects above: list them with `FOR d IN <collection> FILTER d.expired >= 9e18 AND
  d.created < <when you started> RETURN d`, and set their `expired` to the current time.
- **`--temporal` lost a version whose key another row had (PRD P5.1).** Version 0 of row 1 has the key
  `1-0`. If a bulk load had written a row whose own key is `1-0`, the version was not written, and
  nothing was logged. It now takes the next number that is free.

## [0.27.0] — 2026-12-28

### Upgrading

- **If you use `--temporal`, expect the first write to each collection to take longer.** r2g builds an
  index on it and adds version links that earlier releases left out. In a test, adding the links took
  about 5 seconds for 100,000 versions.
- **If you use `--temporal`, check for rows that were deleted and came back.** Earlier releases could
  leave them absent, and upgrading does not bring them back. The entry under *Fixed* has the query that
  lists them and how to repair them.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Added

- **`cdc-start` reads the tables you choose (PRD P6.23, #214).** `--include-tables` and
  `--exclude-tables`, as on `r2g stream`, keep a copy that holds only some of the mapped tables current
  from a Snowflake or Delta Lake source. Until now `cdc-start` read every mapped table and wrote the
  others into the copy too. A name that is not a mapped table, a filter that leaves no table, and one that
  leaves out a table writing into a collection the run also writes are refused before anything is written.
  A PostgreSQL source refuses both options, since reading its slot uses up every table's changes.

### Changed

- **`--temporal` adds an index named `temporal_version` to each document collection (PRD P5.6).** It is
  built the first time r2g writes to the collection after you upgrade, and that write waits for it; reads
  and other writes go on. Each UPDATE and DELETE read every current version to find its row's, so they
  slowed as the table grew. In a test with 100,000 rows an UPDATE took 88 ms, and now takes about 5 ms,
  the same as with 1,000.

### Fixed

- **`--temporal` left out version links when two tables had a row with the same key (PRD P5.3).** All
  tables' links share the `hasVersion` collection, and their keys did not name the table. If two tables
  both had a row 1, the second one's links were dropped and nothing was logged. The version history query
  then returned nothing for that row, and a traversal could not get from it to its relationships or back.
  The rows themselves were stored correctly. Existing graphs are repaired: the first time r2g writes to a
  collection after you upgrade, it adds the links that are missing, with their dates, and logs
  `temporal_links_added`. That write waits for it, about 5 seconds for 100,000 versions in a test. A
  collection that r2g does not write to again is not repaired. New links have a different kind of `_key`,
  so find a link by its `_from` or `_to`.
- **`--temporal` lost rows that were deleted and came back (PRD P5.1).** When a deleted row was inserted
  again, or a primary key changed and later changed back, no version was written and nothing was logged.
  The row stayed absent, whatever changed in it later, until its first version aged out (`--ttl-seconds`,
  30 days by default). It now gets the next version number. Upgrading does not bring back rows already
  lost; the next change to each one does. To find them, run
  `FOR p IN <collection>ProxyIn FILTER LENGTH(FOR d IN <collection> FILTER d._proxy == p._key AND
  d.expired >= 9e18 LIMIT 1 RETURN 1) == 0 RETURN p._key`, which also lists rows that really are deleted.
  Then, with capture running, set `REPLICA IDENTITY FULL` on the table and update those rows
  (`UPDATE <table> SET id = id WHERE id IN (…)`).

## [0.26.0] — 2026-12-28

### Upgrading

- **If you use `--temporal`, check for incomplete versions.** Earlier releases could drop an unchanged
  large value from the version an UPDATE wrote. The entry under *Fixed* has the query that finds the
  affected rows and how to repair them.
- **Install arangox 0.1.5 before you generate scripts with `--loader arangox` again.** New scripts stop on
  an older one.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.

### Added

- **CSV-direct loads nullable text columns exactly with arangox.** `dump-tables` and `source dump`
  take `--null-value TEXT` and write NULL as that text; `generate-csv-import --loader arangox` takes
  the same option and loads it as `null`. Text such as `true` or `789` then stays text, and NULL stays
  apart from an empty string. A table that holds the text itself is refused, since that value would
  load as NULL. `validate-data`, `transform-all`, `transform-nodes` and `transform-edges` take the
  option to read such a dump. Without it nothing changes.

### Changed

- **Scripts written with `--loader arangox` need arangox 0.1.5 or later** (it was 0.1.4), and stop
  before touching any data on an older one.

### Fixed

- **`--temporal` lost large values that did not change (PRD P5.1).** PostgreSQL leaves an unchanged
  large value (roughly 2 kB and up) out of an UPDATE unless the table has `REPLICA IDENTITY FULL`. Each
  UPDATE then wrote a version without that field, and nothing was logged. The new version now takes the
  value from the one before it, also when the primary key changed, or from the document a bulk load
  wrote. If neither has it, r2g logs `cdc_document_incomplete`. Upgrading does not repair versions
  already written. To find the rows whose current version lacks a field, here `body`, run
  `FOR d IN <collection> FILTER d.expired >= 9e18 AND !HAS(d, "body") RETURN d._proxy`. Then, with
  capture running, set `REPLICA IDENTITY FULL` on the table and update those rows
  (`UPDATE <table> SET id = id WHERE id IN (…)`): each gets a complete new version. Older versions stay
  incomplete.

## [0.25.0] — 2026-12-27

### Upgrading

This release fixes security problems. After upgrading:

- **Look at the entitlement report** of every project with classified columns, and load it again. A
  classification now applies whatever the letter case of its name, and one made after the project was
  created counts too, so columns that loaded in clear may now be left out.
- **Generate your import scripts again**, set `ARANGO_PASSWORD` where they run, and delete old scripts
  that hold a password, or change it.
- **Build and approve load packages again.** A package opens only in the r2g version that built it.
- **Rewrite field expressions for `ksql` or `python`** for `aql`. Loads now refuse them; before, the
  column was loaded unchanged.
- **Check any mapping you exported from the visualizer page.** The export dropped field expressions,
  masks included.
- **Treat old logs, load histories and dead-letter files as holding source data.** They may repeat row
  values, and upgrading does not clean them.
- **Empty and reload** tables you capture whose foreign or primary keys changed at the source, and,
  with `wal2json`, those truncated there. `--plugin wal2json` now needs wal2json 2.0 or later.
- **Update the `mcp` package** to 1.23 or later if you pin it.

### Security

- **The sensitivity gate could load a classified column it had not reported (PRD P9.5).** Where a field
  expression and a plain column gave the same property, the gate removed the expression and the plain
  column loaded in its place, whatever its classification. Both are left out now. Where two mappings
  load one table into the same collection, it could also remove the mask in one because of a field in
  the other. If your mapping has either, load that table again.
- **Text that only read like a mask counted as one**, so a sensitive column could load in clear.
- **A classification was lost when its letter case differed from the column's (PRD P9.2)**, and a
  re-synced one did not reach a project pinned to an older snapshot. The gates and the samplers then
  took the column for a public one, the Studio's load and AI suggestions included. Names now match in
  any case, one that matches no column is logged, and the higher of the snapshot's and the source's
  level counts. If you classified columns after you created a project, look at its entitlement report
  and load it again.
- **Breaking: a field expression for `ksql` or `python` is refused (PRD P5c.1.4).** r2g cannot run
  either, and loaded the source column unchanged instead, so a column hashed that way was loaded in
  clear. `validate-config` and every load now name the field. Write the expression for `aql`.
- **A CSV file that could not be read put its rows in the error.** After an unclosed quote that was the
  rest of the file, in logs, the load history and the API. The error now gives the column's number.
- **`R2G_API_TOKEN` did not cover every Studio route.** Behind a root path or a mount, no route asked
  for it. Elsewhere, any path ending in `/stream` was let through, so a source or project named
  `stream` could be read, changed or deleted without the token.
- **A load package could show one thing and run another (PRD P6.14).** Its checksums said only that the
  files were the ones listed. `r2g bundle` now writes the whole package again from the mapping, snapshot
  and ontology in it, and refuses one that does not come out the same, byte for byte.
  `preflight.json` and `bundle inspect` say what becomes of every sensitive column: left out, masked,
  loaded, or used in a key. **To upgrade:** a package opens only in the r2g version that built it,
  `bundle inspect` and `bundle approve` included. Build packages again after upgrading, and review them
  again.
- **A row without a key was printed whole.** The error named every value in the row, including columns
  left out as sensitive, in logs, the load history and the API. It now names the key column only.
- **More row values are kept out of logs and the API.** The Studio's load-errors route repeated the
  document ArangoDB rejected. Logs held values that did not fit their column's type, change messages
  that could not be read, what a failed AQL expression was given, and the change-capture keys of tables
  without a primary key, which are whole rows: those are now logged as a digest, and ArangoDB's errors
  about them as a number. Dead-letter files are readable by their owner only.
- **A table or column named `@NAME@` was replaced from the environment in generated import scripts.**
  `arangoimport` and `arangosh` do this to every option, so `@ARANGO_PASSWORD@` in a source's names
  put the password into a collection or field name. The target's user and database are escaped too.
  Generate your scripts again.
- **Breaking: `generate-import` and `generate-csv-import` no longer write the password into the
  script**, which anyone on the machine could read. The script takes `ARANGO_PASSWORD` when it runs
  and stops if it is needed and not set. Delete old scripts that hold a password, or change it. In
  Python, `generate_script` and `generate_csv_script` write it only with `secret_safe=False`.
- **The mapping visualizer ran markup in names.** A table, column or collection name could add a script
  to the page. Names are now shown as text.
- **The mapping visualizer's YAML export lost settings**, field expressions among them, so a masked
  column was no longer masked in the exported mapping. It now holds the whole mapping with your edits,
  and quotes names that would otherwise change it. Check a mapping you exported and use.
- **Classified columns were value-sampled on some paths (PRD Phase 9).** The Studio's foreign-key and
  denormalization checks, `shared-keys infer` and `source suggest-keys` read columns that
  `source infer-fks` skips. All of them now skip columns classified `confidential` or above.
  `shared-keys infer` and `source suggest-keys` gain `--allow-sensitive` and `--sensitivity-threshold`;
  the Studio has no override.
- **AI suggestions with samples sent `confidential` values to the model's provider (PRD P10.2, P11.10).**
  `ontology suggest --sample`, and the Studio's version, skipped only `restricted` columns. They now
  skip every column classified `confidential` or above, and `--ground` no longer reads them either (it
  sent counts, not values). The model still sees a `confidential` column's name and type. If you
  sampled a source that has such columns, example values from them were in the prompt.
- **The MCP server over SSE could be reached by a web page when it had no token**, with mcp 1.20 to
  1.22: they did not check which host name a request was addressed to. The `mcp` extra now needs 1.23
  or later, and r2g sets the check itself.
- **`bundle inspect` could show a target as another one**, where a name held an invisible character or a
  letter that looks like another. It quotes each part and spells such letters out.

### Changed

- **`--plugin wal2json` needs wal2json 2.0 or later (PRD P3.1).** `cdc-start` now reads its format 2.
  With 1.0 every poll fails with `cdc_poll_error`, and no change is lost. Existing replication slots
  work as they are. For this plugin `--batch-size` now counts rows, plus two per transaction, where it
  counted transactions.

### Fixed

- **A generated append script could empty a collection** if a column's name held the text
  ` --overwrite true `.
- **`r2g mcp --transport sse --host 0.0.0.0` refused clients that used the machine's name or address**
  with HTTP 421. With a token, which such a server always has, it now answers to any name.
- **A classified column kept every column of the same name from being sampled**, in other tables too.
- **Change capture left the old relationship and document behind when a key changed (PRD P3.0b).** An
  UPDATE that changed a foreign key kept the old edge beside the new one, and one that set it to NULL
  kept the edge. An UPDATE that changed a primary key kept the old document and its edges. This happened
  under every conflict policy, with PostgreSQL and Kafka sources, and with Snowflake where a foreign key
  or a selected key (`key_fields`) changed. All are now removed. **Reload any table whose keys may have
  changed since it was loaded:** upgrading does not remove what is already there.
  - Without `REPLICA IDENTITY FULL`, PostgreSQL does not send the old foreign key. r2g then deletes the
    document's other edges in that edge collection, **including any you added yourself**, and a DELETE
    now removes the row's edges too. This costs one more query per foreign key for each UPDATE; `FULL`
    avoids it. Where the primary key is `DEFERRABLE`, or there is none, the old document is removed only
    with `FULL`.
  - `log_and_skip` and `fail` now write the new edge or document. Before, `log_and_skip` skipped it and
    `fail` stopped.
- **`--conflict-policy last_write_wins` let old changes overwrite newer ones (PRD P3.4).** Only an
  INSERT was compared with the stored document, so an UPDATE or DELETE that arrived late was applied.
  Positions were also compared as text, where `0/10000000` sorts before `0/9000000`, so a newer INSERT
  could be skipped. All three operations are now compared, as numbers, and an INSERT stores its position
  in `_r2g_lsn` as an UPDATE did. If you use this policy and moved the source to a new PostgreSQL
  cluster, reload its tables: the new positions can be lower than the stored ones. The default,
  `source_wins`, is not affected.
- **`--conflict-policy last_write_wins` dropped updates with nothing to replace (PRD P3.4).** Filling
  in a foreign key that was NULL created no edge, and changing a primary key created no new document,
  even when no change arrived late. Both are now written, as `source_wins` does. An UPDATE that arrives
  late can now recreate a deleted document, as an INSERT already could. If you use this policy, reload
  the tables where either happened.
- **`cdc-start --plugin wal2json` ignored a `TRUNCATE` without a word (PRD P3.1).** The warning added in
  0.24.0 came only with `test_decoding`, because wal2json's format 1 leaves a `TRUNCATE` out. Both
  plugins now log `cdc_truncate_not_carried` for each table. If you capture with `wal2json`, reload any
  table that was truncated at the source.

## [0.24.0] — 2026-12-26

### Upgrading

Some copies hold wrong or duplicate documents that this release does not repair. After upgrading:

- **Empty and reload** a graph loaded with `transform-all`, or kept current with `cdc-start`, whose keys
  are of a type listed under "different keys" below.
- **Reload** tables you capture that have quoted names, array or bit columns, or large values, and
  tables with array columns loaded with `transform-all`.
- **Reload** the tables captured in any session whose log shows `cdc_poll_error` with "Row missing key
  value".
- **Change** any `collection_type: edge` in a mapping to `document`, then load again. Loads now refuse
  the setting; before, they left those rows out.
- **Name a dedicated ArangoDB database** wherever you relied on the default, in commands, scripts, MCP
  calls, the Studio API and the Python library. Nothing falls back to `_system` any more, and the
  command line and MCP server refuse it. If your graph is in `_system`, load it into another database.

Otherwise, a graph loaded only by `stream` needs no reload.

### Changed

- **The ArangoDB database is required; nothing defaults to `_system` any more (PRD §5).** `stream`,
  `cdc-start`, `kafka-start`, `selective-reload`, `generate-import`, `generate-csv-import` and
  `project create` wrote to, or were set up for, ArangoDB's own `_system` database when no database
  was named. They now stop and ask for `--database` or `ARANGO_DB`, dry runs included. The MCP tools
  `create_project` and `add_target` require it too, as the argument before the endpoint.
  `kafka-start` and `project create` now read `ARANGO_DB`; they ignored it. **To upgrade:** name the
  database in any script that relied on the default. An `.env` copied from an earlier `.env.example`
  still names `_system`, which is now refused (see below): change `ARANGO_DB` there.
  `stream`, `cdc-start` and `kafka-start` create a missing database; a generated import script does
  not, so create it before running one.
- **The Studio API and the Python library require it too.** `POST /api/targets` without `database`
  answers 422, and `POST /api/projects` with neither `target_name` nor `arango_database` answers 400.
  `CatalogManager.add_target` and `create_project` (unless given a `target_name`), `ArangoWriter`,
  `ArangoIntrospector`, `ArangoImportGenerator` and `CsvImportGenerator` raise `ValueError` without a
  database; the order of their arguments is unchanged. The Forge's ArangoDB loader scripts exit 2
  when `ARANGO_DB` is not set. Existing catalogs already store the name and need no change.
- **The CLI and the MCP server refuse `_system` when it is named (PRD §5),** as Studio loads already
  did. Every command with `--database` exits 2, dry runs and import scripts included, whether the
  name came from the option or from `ARANGO_DB`. The MCP tools `create_project` and `add_target`
  return an error, and `start_load` refuses a project saved with `_system` earlier. Spellings that
  the client resolves to `_system`, such as `%5Fsystem`, are refused too, in the Studio as well.
  **To upgrade:** load into a dedicated database; a graph already in `_system` stays there, and
  `introspect_target_graph` still reads it. The Python library still accepts `_system` when named.
- **`cdc-start` warns when it reads a `TRUNCATE`,** which it does not carry, instead of ignoring it.

### Fixed

- **A table mapped with `collection_type: edge` was left out of every load without a word (PRD P1.5).**
  The Studio's "Convert to edge collection" and `ontology suggest` could make such a mapping, usually
  for a join table. No load has ever written those rows, yet `validate-config` said "Config valid!" and
  the load reported success. Every load, change capture and import script now refuses the mapping and
  says what to change: set `collection_type: document`, then load again. The exports still accept the
  setting, which marks a table as a link rather than a class, and `validate-config` and the Studio's
  validation warn about it. `ontology suggest` no longer proposes it.
- **Change capture: one row without its key no longer loses the changes polled with it (PRD P6.13).**
  In a transaction of several changes, a row whose key column was NULL or missing raised an error that
  dropped the whole poll. PostgreSQL had already handed those changes over, so unrelated transactions
  in the same poll were lost too, with `deltas_failed` still 0 and one `cdc_poll_error` line in the log.
  `kafka-start` took the same path. Such a row is now counted in `deltas_failed` and logged as
  `cdc_row_not_keyable`, and everything else is applied. This covers a missing primary-key value as
  well as a selected identity (`key_fields`). Delta and Snowflake capture read a failed change again,
  so they still stop at a missing primary-key value until it is repaired. If a log shows
  `cdc_poll_error` with "Row missing key value", reload the tables captured in that session.
- **`cdc-start` ignored changes to tables and columns whose names PostgreSQL quotes (PRD P3.1).** With
  the default `test_decoding` plugin, a name with a capital letter, a space or a reserved word (`"Order"`,
  `"user"`) was read with its quotes, so it matched nothing in the mapping. Every change to such a table
  was ignored, and such a column was missing from an updated document, with no error. If you capture from
  a source with such names, reload those tables.
- **`cdc-start` stored wrong values for array and bit columns (PRD P3.1).** An array became text such as
  `]:'{a,b}'`, and a bit string kept its `B'…'`. Arrays now keep their elements' types, NULLs, commas and
  nesting, as `stream` loads them. `wal2json` lost element types too. `transform-all` had the same fault
  with NULLs, commas and nested arrays, and stored an empty array as an empty object; it still reads the
  elements as text, since a dump file does not say their type. Reload tables with such columns.
- **`cdc-start` overwrote or lost large values that an update did not change (PRD P3.1).** PostgreSQL
  leaves a large, unchanged value (roughly 2 kB and up) out of an `UPDATE`. The document then got the
  text `unchanged-toast-datum` (`test_decoding`), lost the field (`wal2json`), or got
  `__debezium_unavailable_value` (`kafka-start`). It now keeps the value it has, including fields computed
  from it. If the document's key is made from such a value, the change is refused and counted as failed.
  Documents already damaged are not repaired: reload tables with large values that you capture.
- **`stream`, `cdc-start` and `transform-all` could give one row different keys (PRD P6.13).** `stream`
  wrote the key `1.50` and `cdc-start` wrote `1.5`, so an update added a second document and a delete
  removed nothing. This affected keys, and foreign keys pointing at them, of type `numeric` with a
  fraction, floating point, `timestamp`, `timestamptz`, `time`, `interval`, `bytea` and, in
  `transform-all`, `boolean`. A table without a primary key is keyed by every column, so it was affected
  if it had any such column. All three now write the key `stream` writes. `cdc-start` also stores times,
  intervals and `bytea` as `stream` does, and keeps every digit of a `numeric` key.

  **Reload** a graph with such keys if you loaded it with `transform-all`, or have run `cdc-start` on it.
  Empty the collections first: the old keys are not replaced. A graph loaded only by `stream` is right.
  `generate-csv-import` cannot write these keys and now warns about the columns.

### Documentation

- **The README and guides match 0.23.0 again.** The CLI reference lists every command, with
  `r2g bundle`, `source suggest-keys`, `source set-key-overlay`, `shared-keys` and `forge` added; the
  extras table adds `delta`, `llm` and `ontology`; and the environment variables r2g reads are listed.
  The BigQuery walkthrough used commands that do not exist. The README said join tables become edges
  (they load as a collection with an edge per foreign key) and that loads leave sensitive fields out by
  default; it now says which loads do. `tests/test_docs_consistency.py` and `tests/test_prd_shape.py`
  check the parts a test can.

## [0.23.0] — 2026-12-25

### Added

- **`r2g bundle`: an offline load package for a Snowflake project (PRD P6.14, #78).** `create` turns
  a project's saved mapping, pinned snapshot and ontology into a ZIP with every query and import
  command it will run, and no rows or credentials. `inspect` checks it, `approve` records an approval
  of exactly that ZIP, and `extract` and `load` run it. They refuse a changed package, another
  package's approval, another account or r2g version, a key that repeats, and a target that already
  holds documents. The documents are the ones a direct load stores.

### Changed

- **`--loader arangox` scripts need arangox 0.1.4 and replace what is there (PRD P1.12).** They now
  empty each target collection before loading it, as the `arangoimport` scripts do, instead of
  refusing to run when one already held documents. That refusal worked around a bug in arangox 0.1.3
  and earlier (`--overwrite` kept only the last batch and reported success), fixed in 0.1.4. The
  script checks the version first and stops on an older arangox before it loads or deletes anything.
  Build v0.1.4 and generate the script again; a script generated earlier keeps its old behavior.
  On the CSV-direct path, where relationships or tables share a collection, only the first import
  empties it. If a table has nothing to load and its collection still holds documents, the script
  stops, because arangox leaves that collection as it was. The warning `generate-import`,
  `generate-csv-import` and the Studio preview gave about this is gone.

### Fixed

- **CSV-direct `arangoimport` scripts lost rows when several tables or relationships load one
  collection (PRD P1.7).** Every import passed `--overwrite true`, so each deleted what the one before
  it had loaded and only the last one's rows remained, while the script reported success. Now only the
  first import into a collection empties it; if that one has no rows, `arangoimport` empties nothing,
  so the next import does. Generate `generate-csv-import` scripts for such a mapping again, and reload.
  JSONL scripts were not affected.

## [0.22.0] — 2026-12-25

### Security

- **Breaking: `$VAR` in a connection string or catalog token is read only if you list it.** r2g
  filled in any variable of its own environment that a source's connection string, a CSV path or a
  catalog's token named. A Studio or MCP caller who could add one could read a variable back from
  the connection error (`$R2G_SECRET_KEY`, which decrypts the catalog) or have r2g send it to a
  host they chose. Set `R2G_ENV_REFS` to the names in use, comma-separated (`PG_CONN,DB_PASSWORD`);
  a variable that is set but not listed is refused with an error that names it and the setting.
  `R2G_SECRET_KEY` and `R2G_API_TOKEN` are refused even when listed. A `$` in a literal password
  still works when it names no variable that is set. A filled-in value is masked in the errors of
  the connection it was used for, wherever in the string it stood. Applies to the CLI, the Studio,
  the MCP server and `cdc-start --source`; an API key given to the ontology suggester is unchanged.
  The CLI prints the refusal without a traceback, the Studio answers 400 (sampling and migration used
  to carry on without the source, and a refused load stayed "running" in the history), the Studio's
  table preview fills in `$VAR` like every other route, and a catalog token may also be written `${VAR}`.
- **Breaking: `PGPASSWORD` is used only if `R2G_ENV_REFS` lists it.** libpq sends that variable to the
  host a connection string names when the string gives no password, so whoever added a PostgreSQL
  source could receive it. It is now withheld unless listed, on every PostgreSQL connection r2g
  makes, and the error says so. `~/.pgpass` and `PGPASSFILE` still work.
- **Breaking: a PostgreSQL string without a password may not set `hostaddr` or `passfile`.** libpq
  looks a `~/.pgpass` password up by `host` but sends it to `hostaddr`, so a source could name one
  server and collect its password on another; `passfile` could name any password file. A string whose
  login needs no password (a client certificate, say) can carry any text as one: `password=unused`.
- **Breaking: the Studio sends `ARANGO_PASSWORD` only to `ARANGO_ENDPOINT`.** A project with no
  registered target used it for whatever endpoint the project named. Such a project is now refused
  unless its endpoint is `ARANGO_ENDPOINT` (default `http://127.0.0.1:8529`); register a target.
- **Breaking: a `pg_service.conf` password goes only to the service's own server.** A PostgreSQL
  string without a password that names both a service and a host or port is refused, and a service
  set with `PGSERVICE` gives no password to a string that names its own server.
- **A CSV source's errors and logs no longer repeat its path unmasked.** A database's connection
  string saved as a CSV source by mistake was printed whole, and so was a path filled in from a
  variable. ClickHouse errors after connecting, and Delta Lake locations, are masked the same way.
- **Logged errors no longer print the values of local variables.** With the default console log
  (no `--json-log`), every logged exception was rendered as a rich traceback that listed each
  frame's local variables, so a failing command printed its `password` argument, a source DSN or
  a credential just decrypted from the catalog, and the log redaction never saw those values.
  Long-running commands (`r2g ui`, `r2g mcp`, the CDC and Kafka listeners) could write catalog
  secrets into their logs this way. Tracebacks now show the call stack and source lines only, and
  the CLI turns off Typer's own locals display, which older Typer releases in the supported range
  enabled by default. The Studio app as the control-plane image starts it (`uvicorn
  r2g.ui.server:create_app --factory`) never ran the CLI's logging setup, so it kept structlog's
  default renderer, locals included, and printed the target password from a failed ArangoDB
  request; it now configures logging itself unless the process already has. The JSON log was not
  affected.
- **Masked connection strings no longer show any part of the password.** `GET /api/sources` and
  the MCP `list_sources`/`get_source` tools masked a connection string without a `scheme://host`
  part by keeping its last six characters, usually the end of the password and often all of it
  (`host=... password=Tr0ub4` read `***Tr0ub4`). URLs were masked in place, so a password that
  Python's URL parser reads differently from libpq (one holding `#`, `?` or `/`) was shown whole,
  as were libpq's `sslpassword` and passwords with escaped quotes or spaces. A connection string is
  now shown rebuilt from the parts that tell sources apart (scheme, user, hosts, database and named
  non-secret parameters, with libpq's own parser where psycopg is installed), every other value
  masked; one r2g cannot parse completely, with a part holding characters it should not (a user or
  database with `:` or `@`, a path with a space), or longer than 4096 characters, is shown as `***`. A
  `$VAR` reference, a path or a broker list is shown as written. A source's `source_params` show
  only the CSV, Kafka topic and subject, and Snowflake view settings, with a schema-registry URL
  masked like a connection string; any other parameter's value is masked, since a name such as
  `basic.auth.user.info` does not say it holds a secret. A target's endpoint is masked as well
  (`GET /api/targets` showed `https://root:pass@host` as written), and so is the copy a project
  takes from its target (`GET /api/projects`, MCP `get_project`, `list_projects` and
  `r2g://projects`, `r2g project list` and `status`), a data catalog's endpoint (Studio, MCP,
  `r2g catalog list`), the endpoint `r2g target add` and `target list` print, the connection
  `r2g catalog import-source` prints and the brokers `r2g kafka-start` prints.
- **Target passwords and catalog tokens are shown as `***`.** They were masked by keeping their
  last three characters (`***0rd`) in `GET /api/targets`, `GET /api/catalogs`, the MCP
  `list_targets`, `add_target` and `list_catalogs` tools, `r2g://targets`, and any log field
  named like a secret (`password`, `token`, `api_key`). No part of the value is shown now.
- **A malformed connection string's password stays out of error messages.** Drivers repeat a
  connection string they cannot parse, and r2g masked only the password it read itself and
  `scheme://user:pass@`, so a mistyped DSN (`postgres:/u:pass@h/db`), a password holding `/`, a
  quote, a space or an unencoded `@`, or an unquoted libpq value split by a space reached the CLI's
  error line, the log and Studio's and MCP's error responses. So did a password a connector's URL
  parser could not read (`Port could not be cast to integer value as '<piece>'`, raised before any
  masking), a piece of one echoed as a lowercased host name or split at a non-ASCII character, and
  the Kafka schema-registry URL, which went into its error message as written (and into the
  client's own `Invalid url` error, raised before r2g's handling). A password split by a tab or a
  line break reached the error whole, since Python's URL parser deletes them before it quotes the
  rest. The Studio and MCP repeated the body of a request they refused as invalid (a missing
  `name`, say), connection string and password included; they now report only what was wrong.
  The MCP server also logged such a request to stderr, through the MCP SDK. The SDK's lines now
  say where in the SDK they were logged and leave the message out, and its DEBUG lines are dropped.
  This holds in a program that imports `r2g.mcp_server` too, whose own log lines are left alone.
  `r2g dump-tables` passed a failed connection's error through unmasked. Connection errors
  now mask the password however libpq or the driver reads it and, failing closed, every word of
  the connection string that its masked display does not show, in any case; a string r2g cannot
  parse has all its words masked. Errors raised while a connector reads its connection string are
  masked the same way, as are the warnings of the value samplers behind `infer-fks --sample` and
  `analyze-denorm --sample` (relational-schema-analyzer's own masking is replaced with r2g's) and
  Snowflake change capture's; the MySQL, SQL Server and Snowflake connectors log the masked
  source instead of the host and database they parsed from it; the Kafka message shows the
  registry URL masked; and any `user:pass@` starting a word or a quoted string is masked
  whatever it holds. Masking reads a piece of a secret Python printed escaped (`\xad`,
  `\xc3\xa9`) and keeps the engine's name. The credential scrubber is now linear in the length
  of its input and masking is bounded (error text past 8192 characters is cut): a connection
  string built to backtrack took 18 to 42 seconds to mask at 128 KB, holding the Studio's event
  loop.
- **A damaged `catalog.json` is reported without its values.** The error repeated them, a stored
  password or token included. It now names the entry and what is wrong with it.
- **A catalog token or LLM API key with a line break at its end no longer appears in the error.**
  A token read from a file often ends in one; the HTTP client refused it and repeated it whole
  (`Illegal header value b'Bearer ...'`) in the Studio, MCP, the CLI and the log. The line end is now
  removed, a token or key holding any other control character is refused without repeating it, and
  every OpenMetadata, OpenAI and Anthropic request error has the credentials masked.
- **An ArangoDB or catalog endpoint's password stays out of errors, logs and output.** A mistyped
  endpoint (`root:pass@host`, or a password with an unencoded `/` or `#`) was repeated by the
  driver's error in the Studio's load status and load history, target introspection, MCP
  `start_load` and the streaming, CDC and Kafka commands. All of r2g's ArangoDB connections now
  mask their errors, keep the error's type for retries, and refuse such an endpoint before the
  driver sees it. An endpoint with an empty user (`http://@host`) still sends the catalog's token. `r2g stream` printed the endpoint as written, and its `--pg-conn` when that was a
  `key=value` string; both are masked. Credentials in a catalog's or an LLM's URL are passed beside
  it, so the HTTP client's request log, which `r2g mcp` turns on, no longer holds them. The Studio's
  log of a failed load holds the call stack, without the text of the exceptions behind it.
- **The mask `***` is refused where a real value belongs.** The Studio's "Add database here" copied
  an endpoint as displayed, so masking it would have saved `https://root:***@host` as the new
  target's endpoint. The form now names the target to copy from (`endpoint_from` in
  `POST /api/targets`), and a source, target, project or catalog cannot be saved with `***` in its
  connection string, endpoint, password, token or parameters (a real password may contain `***`). "Copy endpoint" is off for a masked one.
- **A password in the wrong part of a connection string is not shown.** A string that is not a URL,
  a path or a broker list (`password hunter2`), a "port" no host can have (`root:12345678`), and a
  user, host or path hiding an encoded separator (`user%3Apass@host`) are shown as `***`; for a
  database source, so is anything but a URL or `key=value` string. A Delta source's location shows
  `s3://KEY:***@bucket` and no signature (`?sig=`) in errors, logs and `cdc-start` output, and a data
  catalog's `params` show their names only. A database string saved as a CSV or Delta source by
  mistake is shown as `***`. Several coordinators or brokers, each with a scheme, are masked one by one.
- **Browsing a data catalog no longer returns its services' credentials.** MCP `catalog_browse` and the
  Studio's catalog browser returned a service's broker list, schema-registry URL and host as the
  catalog holds them, `user:pass@` included.
- **The Studio's arangoimport script never holds an endpoint credential.** It is written with the
  endpoint less its `user:pass@` (it held `***:***@`, which cannot work); where the endpoint is not a
  plain URL, the script asks for `ARANGO_ENDPOINT`.
- **Breaking: addresses with credentials where none belong are refused.** A Delta source's root with a
  user, password or query, or a mistyped scheme (`s3:/…`, `s3//…`): it named the table's state in ArangoDB, credential included, and
  object-store credentials are read from the environment. An ArangoDB endpoint with a query. A Kafka
  broker list with an `@`: Kafka takes none, and its C client printed the list to stderr.
- **`r2g mcp` over stdio logs to stderr.** stdout carries the protocol.
- **Log redaction covers more.** Nested values, credentials without a `scheme://`, passwords with
  spaces, parameters named as secrets (`?password=`, `sig=`, `token=`) and the messages in a logged
  traceback are scrubbed; tracebacks are plain text, since colour codes split a password from what
  marks it. Importing `r2g.mcp_server` without the CLI now configures logging, on stderr. Masked
  error text also covers a secret after an escape such as `\n`, one cut off at the length limit,
  and a password of one to three symbols.

## [0.21.1] — 2026-12-22

### Fixed

- **A CSV header with a doubled quote names the column as the file means it (PRD P6.4, #216).** A
  quoted header field writes a `"` as `""`. Polars undoes that in values but not in column names, so
  r2g read the column `odd "name"` as `odd ""name""`: in the CSV source's schema and rows, in the
  reader a database export's dump goes through, and in the value sampler. For a database dump the
  column's declared text type then did not apply, so `007` loaded as `7`, and the document field
  did not match the schema. A CSV-direct `--translate` or `--datatype` naming the column matched
  nothing and was ignored without a warning, because arangoimport reads the header correctly; and a
  rewritten dump (`r2g source dump` with null markers) doubled the quotes again. Every read now
  reads under Polars's names, so `schema_overrides` keeps working, and renames to the header's. The
  value sampler asks RSA for Polars's names, so it works with RSA releases before and after
  relational-schema-analyzer#133. An unquoted `a""b` keeps both quotes, as CSV says.

## [0.21.0] — 2026-12-22

### Added

- **Soft deletes from a source flag column (PRD P6.20, issue #65).** A collection's mapping can
  name a boolean column that marks a row deleted at the source (`soft_delete: {column, action}`).
  With `action: delete` (the default), a flagged row has no document and no edges in the copy:
  `r2g stream`, Studio Load, MCP loads and selective reloads leave it out and remove what an
  earlier load wrote for it, so an incremental load ends as a fresh one would; change capture from
  every source deletes the document and its edges when the flag is set and writes them again when
  it is cleared, and a resync does the same; the `transform-*` commands leave flagged rows out of
  their files. With `action: keep` the document stays and carries the flag. `generate-csv-import`
  refuses a table set to `delete`, since its loaders load every row. A mapping whose flag is
  missing or not boolean, whose collections of one table disagree, or that keeps the flag without
  writing it, is refused by every load, `cdc-start` and `kafka-start`. The Studio keeps the setting when it
  saves a mapping, but does not edit it yet.
- **Insert-only tables (PRD P6.21, issue #65).** A collection's mapping can say its table only
  grows (`insert_only: true`). Change capture from every source (`cdc-start` from PostgreSQL,
  Snowflake and Delta Lake, and `kafka-start`) then carries the table's inserts and ignores its
  updates and deletes, counting them as `insert_only_skipped`. Snowflake reads an insert-only table
  or view through an `APPEND_ONLY` stream; a dynamic table, on which Snowflake refuses one, keeps a
  standard stream. An existing stream of the other mode is refused, naming it, rather than read. A
  resync of an insert-only object deletes nothing, and reports each collection unswept with the
  reason. Collections of one table that disagree are refused by every load, `cdc-start` and
  `kafka-start`. The Studio keeps the setting when it saves a mapping, but does not edit it yet.
- **Snowflake objects read without a stream (PRD P6.22, issue #65).** `cdc-start --changes OBJECT`
  (repeatable) reads a mapped Snowflake object with a `CHANGES` query, for a role that may not create
  streams. Each cycle reads from a high-water mark kept in `_r2g_cdc_streams` up to the Snowflake
  clock, so consecutive cycles neither repeat nor skip a change. A first cycle only records the mark.
  An object whose change tracking is off is refused with the command its owner must run. A mark
  beyond the object's retention, or from before it was recreated, is recovered by a resync read as of
  the new mark. r2g never switches to this by itself; a privilege failure creating a stream names
  the option.

### Fixed

- **Change capture now updates and deletes documents whose key holds a percent-escape (PRD P6.16,
  issue #103).** r2g writes a space, `/`, `%` or any non-ASCII character in a key value as a
  percent-escape (a timestamp primary key `2022-01-24 21:40:19+00` becomes
  `2022-01-24%2021:40:19+00`). python-arango puts a key into the URL path unescaped and the server
  decodes it there, so an update to such a row failed with "document not found" and a delete
  removed nothing, from every change-capture source. Under `source_wins` the failed update was then
  retried as an insert and failed again; `last_write_wins` and `log_and_skip` skipped it as missing,
  and `last_write_wins` never found the stored version it compares against. As a workaround for
  that upstream behaviour (python-arango#100, arangodb/arangodb#5885), replace, delete and the
  `last_write_wins` read now send the key in an AQL bind variable. Bulk and streaming loads were not
  affected. `ArangoWriter.delete_document` also returned `True` whether or not it deleted anything;
  it now returns `False` when no document had that key.

## [0.20.1] — 2026-12-18

### Fixed

- **CSV-direct no longer loads PostgreSQL's `false` as `true` (PRD P1.7).** With arangoimport, a
  NOT NULL boolean column was typed `--datatype boolean`, which stores every value except `false`
  and `0` as `true`. PostgreSQL's `COPY` writes `t`/`f` and r2g's Snowflake dump `True`/`False`, so
  every false loaded as true, with no warning and exit 0. A nullable boolean column was left
  untyped and loaded `t`/`f` as text, which AQL treats as true. arangoimport has no setting that
  loads them correctly, so `generate-csv-import` and Studio's CSV-direct preview now refuse a
  mapping with a boolean column (other than a primary key), naming each one and pointing to JSONL
  mode or `--loader arangox`, which loads `true`/`false` or `1`/`0` and refuses `t`/`f` by name.
  This refuses mappings that generated a script before; those scripts loaded wrong values.

## [0.20.0] — 2026-12-16

### Added

- **A clustered fan-out for the Federation Forge (#194).** A relationship in `ForgeScale` may set
  `{"distribution": "clustered", "width": w}`, with `w` in `(0, 1]` a share of the parent's rows.
  Child `i` of `C` picks uniformly among the `round(w * P)` parents (at least one) centred on
  parent `ceil(i * P / C)`, so a range of child keys points at a narrow range of parent keys and a
  join's seeds are clustered by the data rather than by a filter. Row counts, `nullRate` and the
  `uniform` and `zipf` draws are unchanged; a missing or out-of-range width, a width on another
  distribution and `clustered` on a self-link are refused by name.
- **arangox as an opt-in loader for generated import scripts (PRD P1.12).** `r2g generate-import`
  and `r2g generate-csv-import` take `--loader arangox`, and Studio's import-script preview takes
  `loader`, to write the script for [arangox](https://github.com/arango-solutions-org/arangodb-data-tools-rs)
  v0.1.1 instead of `arangoimport`, which stays the default and whose scripts are unchanged. The
  password is read by arangox from `ARANGO_PASSWORD` (`--password-env`), never from the command
  line. Each import runs through `run_arangox`, which fails the script when arangox fails, when its
  JSON result is missing or not `ok`, or when it skipped edge rows whose foreign key the schema
  declares NOT NULL; a nullable foreign key's skipped edges are reported. The named graph is created
  with `arangox graph create`, so no ArangoDB client tools are needed (with `generate-import` the
  graph step goes in the script rather than an arangosh file). In CSV-direct mode nullable number
  and boolean columns are typed as well, since arangox stores an empty one as `null`. The script
  never passes `--overwrite`, working around an arangox 0.1.1 defect that truncates the collection
  before every batch: where an initial load asked for overwrite, it stops before loading if any
  target collection already holds documents, says so, and the CLI and preview warn of it.
- **A Delta Lake change-capture listener (#145, PRD P6.19).** `r2g.cdc.delta_listener.DeltaLakeListener`
  keeps an ArangoDB copy current from Delta tables under one root (mapped table `T` is read from
  `<root>/T`). Its first cycle takes a snapshot of each table at its latest version and removes
  what the copy holds that the snapshot does not. Later cycles apply the change data feed from the
  table's cursor: within a version, deletes and update preimages remove their key before update
  postimages and inserts are written. The cursor is saved once a version is known to be complete,
  so a failed write replays only that version, and a failed read also the one before it. History
  that is gone (vacuumed, log cleaned up, a version written with the feed off) or a recreated table
  (its Delta table id, kept with the cursor, changed) is resynced from a snapshot, unless recovery is
  off. A table that cannot be read, or is gone since discovery, is read again next cycle; a table
  that fails with any error does not hold back the others, which are applied and stamped. Each
  cycle stamps `_cdf_ingest` like Snowflake capture, with r2g's clock read before the table is
  listed. A table without the feed, or with neither a primary key nor a selected identity
  (`key_fields`), and `--temporal`, are refused by name.
- **`cdc-start --source` reads Delta Lake (#145, PRD P6.19).** A catalog source of the new type
  `delta` holds a root (a directory, `file://…`, `s3://…`, `abfss://…`) as its connection string,
  and `r2g cdc-start --source <it>` runs the Delta Lake listener on it, with `--once`,
  `--poll-interval` (60 s by default), `--batch-size` and `--no-recover-streams`. A local root is
  resolved to the directory's real path (`r2g.cdc.delta_listener.resolve_root`), since it names each
  table's state; an object-store URL is kept as written. `--r2rml` checks the run against the R2RML
  before ArangoDB is touched and keeps a fingerprint a checked load left, as for Snowflake.
  `--temporal`, `last_write_wins` and the options for Snowflake streams and PostgreSQL slots are
  refused before ArangoDB is touched. Object-store credentials come from the environment, as
  delta-rs reads them. `stream`, `source dump` and `source snapshot` without `--from-file` refuse a
  `delta` source by name (`r2g.connectors.base.SourceNotLoadable`), since r2g cannot read a Delta
  table's schema or load one yet.
- **`DeltaTableInfo.table_id` (#145).** `DeltaRsReader.describe` reports the table's Delta id, which
  every write, overwrite, property change and VACUUM keeps and only a drop-and-create changes.
- **Studio-to-export ontology term comparison in Mapping Studio (#54, PRD P14.20).** The exported
  mapping viewer now displays the ontology terms selected in the saved MappingConfig alongside the
  actual exported R2RML IRIs, identifies matches and differences, and reports missing or
  non-comparable values. Terms saved on a table mapped as an edge collection are listed too, marked
  as carried by no export element (`exported_as_relationship`). CSI conceptual names are displayed
  as structural information rather than treated as ontology IRIs. R2RML is compared whenever its
  own export is current and verified, even with no CSI export; a missing, stale or differently
  labelled CSI export only hides the CSI names. Stale or unverified exports are not presented as
  confirmed comparisons. `term_parity.reason` and `term_parity.csi_names.reason` are always
  machine-readable codes (`export_missing`, `export_unverified`, `mapping_changed`,
  `schema_changed`, `mapping_unreadable`, `different_curated_labels`), worded by the viewer.

### Changed

- **The vendored CSI schema follows arangodb-schema-analyzer 0.23.0 (PRD P12.10, P12.14).** The
  analyzer's 0.23.0 schema adds only optional keys: on a conceptual property, `datatype` (a closed
  set of XSD datatypes), `datatypeSource`, `typeEvidence` and `allowedValues`, and on a relational
  column, `property` (the property that column feeds). r2g writes none of them, so its documents
  are unchanged. Without the analyzer installed, `validate_csi` validates against this copy, so
  it now refuses a malformed value for one of these keys (a `datatype` outside the set, a
  `datatypeSource` without a `datatype`, an empty column `property`) that it accepted before.
  With the analyzer installed it already used the analyzer's schema. The `[test]`/`[dev]`
  analyzer range is now `>=0.23.0,<0.24`; the floor rises with it because the drift test compares
  the vendored copy with the installed analyzer's. No runtime dependency.
- **Delta Lake capture grants the mapping fingerprint after a resync (#145, PRD P6.18, P6.19).**
  With `cdc-start --r2rml` on a `delta` source, a covered collection's `_cdf_ingest` record gets
  `mapping_sha256` when the one table writing it is resynced from a snapshot, as each is on its
  first sync: that resync replaces the collection whole, as a checked bulk load does. A collection
  another table also writes, and the LPG layout's shared collections, are never granted. The run
  prints the collections it granted. No r2g load reads a Delta table, so before this no Delta copy
  could carry the fingerprint. Snowflake capture still only keeps a fingerprint a checked load
  left. `FreshnessRecorder(grant_on_resync=...)` takes the collections a resync may grant (empty
  by default); `collections_replaced_by_resync` works them out from the sweep's rules.
- **`cdc-start` reads `$VAR` in a catalog source's connection string (#192).** PostgreSQL,
  Snowflake and Delta Lake sources now expand `$VAR` and `${VAR}` from the environment, as loading
  from the same catalog entry already did; before, the string reached the driver unexpanded.
- **`cdc-start` says why a run stopped, without a traceback (#192).** A source the listener cannot
  keep current (a table without the change feed, a stream that cannot be recovered) ends with
  "CDC stopped" and the reason. A `--once` cycle in which something failed that the next run reads
  again ends with "CDC cycle incomplete". Both exit 1, as before.
- **The Snowflake listener's poll loop is shared (#145).** `r2g.cdc.polled_capture.CycleLoop` runs
  both listeners: a batch that failed is retried, any other change-capture error stops the run, and
  anything else is logged and reconnected, as Snowflake capture did. The Delta listener also retries
  a table it could not read. A listener's `poll_interval` still paces the next cycle when it is
  changed after the listener is built.
- **`why_not_resyncable` takes the mapping's selected identity (#145).** With `key_fields`, a table
  without a primary key is resyncable, since its documents are keyed by those fields. Delta Lake
  capture passes it; Snowflake capture does not, and refuses such a table as before.

### Fixed

- **The README's Mapping Studio screenshot loads on PyPI (#195).** `README.md` is the package
  description; its image used a path inside the repo, which PyPI leaves as written, so the project
  page showed no picture. The image now uses an absolute `raw.githubusercontent.com` address on
  `main`, the file is named `.jpg` to match its JPEG bytes, and the README's in-repo file links and
  the package's Homepage/Repository/Issues/Changelog/Documentation URLs name
  `arango-solutions-org/r2g-arango` rather than the ArthurKeen mirror. A test fails on a relative
  image or in-repo file link in `README.md`.


## [0.19.2] — 2026-12-07

### Fixed

- **An ontology that maps two classes to one table imports both (#187, PRD P6.12).** The import
  built one collection per source table, so when two classes mapped the same table the second
  replaced the first: the mapping kept one collection, named and classed after whichever class the
  bundle listed last, and the reconciliation report said nothing. Under a control plane the
  collection's class decides who may change and load it, so the other class's policy no longer
  applied. Now each class becomes its own collection. A table that one class maps keeps the
  table's name as its key, so existing imports are unchanged; a table that several classes map gets
  one collection per class, keyed by the class, and a relationship on it names its class's
  collection (P1.10). The reconciliation report refuses three cases instead of guessing: classes on
  one table that select different identities, a relationship end whose class is not on its table,
  and a class whose collection key is also another table's.

## [0.19.1] — 2026-12-07

### Changed

- **r2g accepts relational-schema-analyzer 0.18.** The pin widens from `>=0.17.0,<0.18.0` to
  `>=0.17.0,<0.19.0`, in the core dependencies and the `ontology` extra, so r2g installs beside a
  consumer that needs 0.18. Nothing r2g produces changes: 0.18.0 adds bulk-read sessions to its
  DuckDB and Databricks connectors, which r2g does not use, and leaves the analysis output and
  every schema fingerprint as they were.
- **A table may be mapped to more than one document collection in the Studio, the MCP server and
  a migration (PRD P1.11, P14.9, P14.18).** 0.19.0 loads such a mapping into every collection on
  every path, but `validate_config` still refused it with "a load writes only one of them, so map
  it once", which no longer held. That refusal came from 0.12.0's sensitive-field gate fix: while a
  load wrote only one of the collections, the gate could exclude a column from one while the other
  was written. Each collection is now gated on its own fields, and a security review tried fifteen
  mappings (a decoy collection first and last, masks, exclusions and expressions on one but not
  the other, three collections) on the load and migrate routes without getting a sensitive column
  through, so the refusal is gone. Three things it covered for are fixed with it:
  - **A change to a collection is checked under every class its table is mapped to.** A second
    collection added on another class's table under one's own class was approved on that class
    alone, and the owner's next load wrote the table's rows into it. Under a control plane, adding,
    changing or removing a collection now also needs the classes of the other collections mapped
    from the same table.
  - **The entitlement report's edge levels no longer depend on the order of the collections.** An
    edge takes the level of the collection its end uses (the highest of the table's collections
    while the end is unnamed), so the suggested RBAC and the Rego policy grant it at that level.
    `collection_levels`, keyed by source table, holds the highest of the table's collections.
  - **A cross-source join-key binding names each collection that stores the key** (P6.7), not the
    last one mapped from the table, which might exclude the column. A table mapped once binds as
    before.

## [0.19.0] — 2026-12-07

### Changed

- **A relationship on a table mapped to more than one collection names the collection it uses
  (#176, PRD P1.10).** A relationship names its ends by source table, so where a mapping maps one
  table to two collections it did not say which one it meant. The loader (bulk, streaming and
  CDC), the named graph and the CSI and R2RML exports used the last collection mapped from the
  table and the arangoimport script the first, so which collection got the edges depended on the
  order of the mapping, while the permission check on a governed change counted every one. A
  relationship now names the collection in `from_target_collection` / `to_target_collection` (its
  `target_collection`), and every reader uses it. **A mapping that leaves it out is refused** on
  every load path, and `validate_config` reports it, naming the relationship, the table and the
  collections it could mean: such a mapping loaded until now, into the last collection mapped. To
  keep the behaviour it had, name that collection; to put the relationship on both, write it twice,
  once naming each. A mapping that maps each table once needs no change, and its file does not
  change.
- **The `ui` extra excludes only opentelemetry-api 1.46.0 (#168).** 0.18.0 capped it below 1.46,
  because 1.46.0 made `get_logger`'s `version` keyword-only and FastAPI's request telemetry, which
  passes it positionally, failed every Studio request. opentelemetry-api 1.46.1 restores positional
  arguments (opentelemetry-python#6018), so the Studio now installs with 1.46.1 and later; only
  1.46.0 is excluded.
- **What polled change capture shares has its own module (#145).** The freshness recorder, the
  per-target state document, the mapping-fingerprint check and the resync helpers move from
  `r2g.cdc.snowflake_streams` to `r2g.cdc.polled_capture`, so the Delta Lake listener (PRD P6.19)
  can use the same code. Snowflake change capture behaves as before: the same stamps, state
  documents, errors and log events. Import `STREAM_STATE_COLLECTION`, `ARANGO_MAX_KEY_LENGTH` and
  `clear_mapping_fingerprints` from `r2g.cdc.polled_capture`, and `FRESHNESS_COLLECTION` from
  `r2g.freshness`; `r2g.cdc.snowflake_streams` no longer has them. `FreshnessRecorder`,
  `StreamWatermark`, `CycleResult` and `plan_r2rml` live in `r2g.cdc.polled_capture` and still import
  from `r2g.cdc.snowflake_streams`. A `FreshnessRecorder` built without a label now writes
  `written_by: "r2g change capture"` on its stamps, where it wrote the Snowflake listener's label;
  the Snowflake listener passes its own. PostgreSQL change capture, `kafka-start` and
  `selective-reload` now log `cdc_mapping_hashes_settled` where they logged
  `snowflake_cdc_mapping_hashes_settled`.

### Fixed

- **A table mapped to more than one collection is loaded into each of them by the streaming load
  and change capture (#179, PRD P1.11).** Both kept one mapping per table, the last one mapped, so
  `r2g stream` never wrote the table's other collections, and CDC updated only that one, leaving the
  rest as they were at the last bulk load; a relationship naming one of the others (P1.10) could
  point at a document that was never written. Each now writes every collection, as `transform-all`
  and the arangoimport scripts already did: the streaming load runs one job per collection (reading
  the table once for each), and CDC inserts, updates and deletes reach every collection. A resync
  writes and sweeps each collection, and refuses to sweep when rows came back but any of them
  received no document (the check looked only at the first). The R2RML provenance hash is recorded
  on each collection the R2RML covers. A table mapped to one collection behaves as before.
- **The Studio's edge editor stores an end by its source table (#176).** It stored the name of the
  collection picked, which the backend reads as a table, so an edge drawn to a renamed collection
  failed validation. It stores the table, and the collection too where the table is mapped to more
  than one. Saving the editor no longer drops the relationship's ontology property.
- **The visualizer draws a relationship at the collection it uses**, not at its table's name, which
  added a node of its own for a collection renamed from its table (#176).
- **The sample mapping's relationship names its target table** (`users`), not its collection
  (`user_vertices`), which `validate_config` refuses.

## [0.18.0] — 2026-12-04

### Added

- **A Delta Lake reader for change capture (#145, PRD P6.19).** `r2g.cdc.delta_lake.DeltaRsReader`
  (new `delta` extra: `deltalake`, `pyarrow`) describes a Delta table, reads a snapshot at a
  version in batches, and reads a version range of its change data feed in commit order, every
  removal of a commit (`delete`, `update_preimage`) before its writes (an overwrite deletes and
  re-inserts a key in one commit). Memory follows the batch size, not the size of a commit. It
  refuses, with `ChangeFeedUnavailable`, a version written while `delta.enableChangeDataFeed` was
  off (delta-rs would return the whole contents of the files it rewrote, as deletes and inserts),
  a range past the latest version, and history removed by `VACUUM` or log cleanup; any other read
  failure is a `DeltaReadError`. `DeltaTableReader` is the contract a Databricks SQL backend will
  implement. No loader uses it yet.
- **A read-only view of a project's exported mapping (#54, PRD P14.19).** `r2g export-csi --project
  NAME` and `r2g export-r2rml --project NAME` export a catalog project's mapping against the latest
  snapshot of its source, to the project's directory, each with a receipt of its inputs. They refuse
  a mapping that names a table or column the snapshot lacks. The Studio's **View exported mapping**
  shows the tables and columns of the saved CSI and R2RML, their provenance, and whether they are
  current, through a new read-only `GET /api/projects/{name}/exports`. It never generates an export.
  Without `--project` both commands behave as before. Not yet: stable column identities (#91).
  `export-csi --project` takes `--publisher-uri` (#122) and `--allow-collapsed-names` (#141), and
  its receipt records the normalized publisher URI and the collapsed-names choice
  (`options.publisher_uri`, `options.allow_collapsed_names`); receipts written without them still
  read as current. `export-r2rml --csi` (#17) works in path mode only: `export-r2rml --project`
  refuses `--csi`, so a project's two exports can still name a collided column differently, which
  the view shows. A project name is validated before the catalog is read, and a catalog entry whose
  key differs from its project's name is refused, so an export is never written outside the
  project's own directory.
  The viewer's R2RML reader ends a Turtle comment at a carriage return as well as a newline, and
  refuses a raw carriage return inside a string.
  Catalog snapshots do not keep CSI's bitemporal stamps, so a project export reports them as
  unavailable.
  Two source tables mapped to one collection can make the R2RML emitter, which is unchanged, write
  repeated `<#Subject>` TriplesMap blocks. The structured reader rejects the repeated subject
  rather than merging the tables, the API reports the export as malformed with an explanation, and
  the exported Turtle stays available to reviewers. Changing exporter identities or federation
  output is separate work.
  The column check covers declared expression sources, pass-through targets and AQL `@column`
  references. KSQL and Python text is opaque, so a column named only there is not checked.
- **`r2g stream --r2rml FILE` records which mapping loaded the copy, and when (#144, PRD P6.18).**
  The run is checked against the R2RML before anything is written. The `_cdf_ingest` record of each
  collection it will load is deleted first, so a reload in progress or a failed one is never read
  as current. After the load, each collection that loaded without errors gets a new record:
  `ingested_at` (when loading began) and, where the file covers every write into it,
  `mapping_sha256`. Collections with errors get none, including errors reported under an LPG
  label or a name an edge type shares. Under a table filter, a checked load that cannot replace a
  collection whole, because tables outside the run also write into it, is refused before anything
  is written.
  `--dry-run` runs the check without `--drop-collections`.
  `--r2rml` needs a load that replaces each collection whole (`--drop-collections` with
  `--on-duplicate replace` or `error`, not `--skip-existing`) and is refused with `--since`, which
  does not apply deletes. Without `--r2rml`, `stream` writes no records, but
  `StreamingPipeline.run` now removes `mapping_sha256` from the record of every collection a load
  will write, before writing, for every caller (the CLI, the Studio's load, MCP's `start_load`, a
  selective reload): an unchecked load must not keep a checked load's fingerprint.
- `r2g.freshness` holds what both loaders use to write `_cdf_ingest` (`FRESHNESS_COLLECTION`,
  `write_load_stamps`, `clear_stamps`); `StreamingPipeline.planned_writes()` lists what a run will
  write.
- `r2g selective-reload --graph-name` names the graph that holds the reloaded collections, so it
  is dropped (collections kept) before the plan and restored after it; `--pg-schema` names the
  source schema to reload from.

### Changed

- `stream`, `selective-reload` and `source dump` exit 1 after row, action or table failures, where
  they printed a success line and exited 0; `stream --r2rml` still records each collection that
  loaded without errors first. `source dump` reads from the latest snapshot's schema unless
  `--pg-schema` is given.
- A selective reload refuses, before any change, a plan that reloads data when no source
  connection, schema and mapping are given; it used to drop, skip the reload and report no error.
  It stops at the first failed action, treats row errors as a failed reload, and refuses a rename
  when the new name already holds documents.
- A selective reload's refusal names what is missing (the CLI: pass `--pg-conn`), and a graph
  restored after a failed plan reports how many of its saved edge definitions came back.
- `catalog resync-classifications` exits 1, with the catalog's error, and keeps the stored
  classifications when the catalog could not be read for them. `catalog import-source` in that case
  exits 1 and stores no source; it used to store an empty map, which read every column as public.
- **Partial runs replace shared collections in place.** A run limited to some tables (a table
  filter or a selective reload) no longer drops a collection that tables outside the run also
  write. Its rows are replaced in place only with `--on-duplicate replace`, the default; rows
  deleted at the source stay until a full load; and in a shared edge collection, an edge whose
  foreign key changed keeps its old edge beside the new one.
- **A padded `CHAR(n)` foreign key no longer matches an unpadded key.** Edge endpoints are no
  longer trimmed (see Fixed), so a padded `CHAR(n)` foreign key that references an unpadded
  `VARCHAR` key, which used to match after trimming, now gives an edge to no document. Pad or trim
  the two columns alike in the source.

### Fixed

- **The Studio no longer fails every request on a fresh install (#168).** opentelemetry-api
  1.46.0 changed a function FastAPI 0.165.1 calls on each request, so every request failed with a
  `TypeError`. The `ui` extra now caps `opentelemetry-api` below 1.46. This works around the
  upstream break and will be removed once FastAPI fixes it.
- **Loads no longer lose data while reporting success.**
  - The generated import script's graph step dropped the graph *with its collections* on every
    re-run, emptying what it had just loaded. It now drops only the graph definition.
  - `stream --drop-collections` drops each target collection once, by the first table that writes
    it, after that table's row count has been read, and only when every table that writes it has
    a job in the run. A collection shared by two tables, two relationships or every LPG type was
    emptied by each writer in turn, and a selective reload of one table erased the other tables'
    rows. A source that fails to read, at the start or partway through, leaves the collections of
    the tables not yet reached as they were, and a named graph the run dropped is defined again.
    With `--skip-existing` nothing is dropped.
  - A selective reload drops the named graph before dropping its collections (ArangoDB refused
    every such drop) and restores it afterwards, including after a failed plan.
  - `transform-all` appends when two mappings share a target collection instead of overwriting.
  - A named graph over an edge collection that several relationships share gets one edge
    definition with the union of their endpoints, from the streaming load, a selective reload,
    and the graph step of the generated import scripts (`generate-import`, `generate-csv-import`,
    the Studio's import preview). Two definitions of one collection made ArangoDB refuse the graph
    (ERR 1920), so a successful selective reload then failed its rebuild and the script's graph
    step failed.
- **Wrong values loaded silently.**
  - CSV dumps read the table's text columns as text (`00789` stays `00789`, `007` stays `007`).
  - An edge's endpoint keeps a padded key as the target's `_key` does.
  - ClickHouse rows keep their values under the right names when a table has a MATERIALIZED or
    ALIAS column; `LowCardinality(Nullable(…))` columns are nullable.
- **OpenMetadata classifications.** Every page of a list is read, and two tables of the same name
  in one database keep both tables' tags and the more restrictive tier.
- **An ontology mapping's identity keys its documents (#157, PRD P6.13).** The ontology import
  selects each collection's identity (the declared key, else the primary key, else the single
  UNIQUE key), but the mapping dropped it, so a view was keyed by all its columns: changing any
  value gave a new document on reload or CDC, and no edge could point at it. The identity is now
  `CollectionMapping.key_fields`, written only when it is not the primary key, so other mappings
  keep their bytes. Document keys, `_from`, CDC deletes, the R2RML subject, the CSI and the
  sensitive-key check follow it, and edges into a view by its identity load. A load refuses an
  identity that is not the table's primary key or one of its UNIQUE keys, or two that disagree
  for one table; the ontology import refuses such a declared key (`identity-not-approved`), and
  CSV-direct import refuses a mapping that selects one (use JSONL mode). Every document mapping
  of one table must key it alike, a mapping without `key_fields` included. The Studio keeps it
  when it saves a mapping, and no longer reports such a view as keyless. A UNIQUE identity may
  hold a NULL: such a row is reported as not loaded (`stream`, `transform-all` and
  `transform-nodes` exit 1) and the rest load. Changing `key_fields` reloads the table and the
  edges into and out of it (`selective-reload`). `cdc-start` refuses a PostgreSQL table keyed by
  a selected identity unless it has `REPLICA IDENTITY FULL`, since a DELETE otherwise carries
  only the primary key, and a change whose identity cannot be read counts as failed rather than
  being dropped. For a sensitive declared primary key, `entitlements report` and a refused load
  now name the unique keys it could be keyed by instead.
- `transform-nodes` finds a table's mapping by its source table when the mapping names the
  collection otherwise, so it applies that mapping's renames as `transform-all` does; it used
  to write the table's columns unrenamed.

## [0.17.0] — 2026-12-03

### Added

- **Reading the R2RML a load runs under, and checking it covers the load (#144, PRD P6.18).**
  `r2g.mapping_provenance.read_r2rml` reads an R2RML file, hashes its bytes (SHA-256, as a consumer
  hashes the file) and indexes each table's property columns, subject columns and foreign-key
  references. `check_coverage` checks that a load and the file agree both ways: the columns loaded
  as properties are exactly the ones the file maps (so a column the load or the sensitivity gate
  leaves out is refused), no mapped property is replaced by a computed value such as a mask or
  converted to another type by `type_overrides`, no property comes from an `rr:template` or
  `rr:constant` object map, which a copy does not store, the subject IRI is built from the primary
  key in key order, and each foreign-key edge matches one reference with
  exactly its join pairs and points at the parent's primary key, while every reference the file
  has from a table in the run is an edge the run writes. It refuses, naming each disagreement. An
  `rr:sqlQuery` logical table, and a map with more than one value where R2RML allows one, are
  refused. Edges the R2RML cannot express (to or from a non-entity collection) are reported as
  unchecked.
- **`r2g cdc-start --r2rml FILE` keeps the record of which mapping loaded the copy (#144, PRD
  P6.18).** With a Snowflake source, the run is checked against the R2RML before ArangoDB is
  touched and refused, naming each difference, if the two disagree. Change capture keeps the
  fingerprint and never grants it: a collection whose `_cdf_ingest` record already carries the
  file's SHA-256 (written by `r2g stream --r2rml`), and whose every write the file covers, keeps
  `mapping_sha256` on each cycle's record. Before the first stream is read, the fingerprint is
  removed from the record of every other collection the run writes, with or without `--r2rml`, so
  content written by a batch that later fails is never vouched for by an older fingerprint. A
  running listener re-reads each record it keeps before rewriting it, so a record another writer
  replaced without the fingerprint does not get it back. `cdc-start` from PostgreSQL,
  `kafka-start` and a selective reload (`SelectiveReloader.execute`, so the CLI and the Studio's
  migrate alike), which are never checked against an R2RML, remove the fingerprint from every
  collection they can write before writing.
  `--r2rml` is refused with a PostgreSQL source, which writes no record, and with `--temporal`.
  `r2g stream --r2rml` follows.
- `rdflib` is now a runtime dependency (`>=7.0,<8.0`), for the reader above.

### Fixed

- **The MCP server opens the catalog the CLI and Studio open.** It read `R2G_CATALOG_DIR` raw, so
  `~/tenant` created a literal `./~/tenant` directory and an empty or blank value used the working
  directory: a different, empty catalog with its own `secret.key`. The variable is now trimmed and
  `~`-expanded, falling back to `~/.r2g`, as everywhere else.
- **A mapping whose edges would point at no document is refused on every load path (#154, PRD
  P1.5).** An edge's `_to` is built from the child row's foreign-key values, and its target's
  documents are keyed by their primary key in key order (or every column without one). An edge to
  a non-primary UNIQUE key, or to a composite key's columns listed in another order, loaded edges
  that pointed at nothing, and so did a join table whose foreign key does. Such a mapping is now
  refused before anything is written, naming the edge and the target's key: by `validate_config`
  (the Studio's load, migrate and arangoimport preview), `transform-edges`, `transform-all`,
  `generate-csv-import`, `stream`, `cdc-start`, `kafka-start`, `selective-reload` and the MCP
  server's `start_load`. Point the edge at the target's key, or leave it out.

## [0.16.0] — 2026-12-02

### Added

- **Curated ontology import and reconciliation against a pinned snapshot (#78, PRD P6.11–P6.13,
  P6.15).** The Studio imports a local OWL or Turtle closure (no `owl:imports` URL is fetched) through
  relational-schema-analyzer 0.17's `import_owl_bundle`, checks every mapped table or view, column,
  key and relationship against one snapshot, and creates a project from it, bound to that snapshot
  and a non-`_system` target. `POST /api/projects/{name}/rebase-snapshot` moves a project to its
  source's newest snapshot, with a preview, and reruns the check. A source can include Snowflake
  views through its `include_views` parameter. The `ontology` extra now installs what the import
  needs (`relational-schema-analyzer[owl]`): `pip install 'r2g-arango[ui,ontology]'`. Not yet: the
  approval package (P6.14).

### Changed

- **r2g requires relational-schema-analyzer 0.17 (#150).** The pin moves from
  `>=0.16.0,<0.17.0` to `>=0.17.0,<0.18.0`, for 0.17.0's `import_owl_bundle`, which the
  curated-ontology import (#106) calls. Nothing r2g produces changes: relational-schema-analyzer
  0.17.0 leaves its analysis output, and so every schema fingerprint, as it was. Its other
  changes are to its own OWL export, which r2g does not call.

- **A project reads the snapshot it is pinned to, not its source's newest (#78, PRD P6.12).**
  The Studio, the CLI's `entitlements` and `ontology suggest` commands and the MCP server's
  `start_load` all read it, and a newer snapshot is taken up only by a rebase. On upgrade, each
  existing project is pinned once to its source's newest snapshot, which is what it read before,
  so nothing changes until a new snapshot is taken.

### Fixed

- **A curated-ontology relationship whose edges would point at no document is refused (PRD
  P6.13).** An edge's `_to` is built from its target columns' values, and the target's documents
  are keyed by the primary key, or by every column when there is none. A relationship to another
  UNIQUE key, or into a view identified by its UNIQUE key, compiled as executable with only a
  warning, so its edges would have pointed at no document. It is now the error
  `edge-projection-required`: the ontology does not reconcile, and a project is not created or
  rebased from it, until the relationship targets that key (an edge projection is not built yet).

## [0.15.0] — 2026-12-02

### Changed

- **`export-csi` refuses an export in which two sources share one entity name or relationship type
  (#137, PRD P12.17).** This is a behaviour change. Since 0.14.0 such an export was written with a
  warning, although the document keeps only one of the sources (for example, tables `customer` and
  `customers` both become `Customer`). It now exits 1 without writing, naming every source behind
  each shared name. Rename one of them (a curated label, or a different target collection), or pass
  the new `--allow-collapsed-names` to write it as before, with the warning. A publisher export
  (`--publisher-uri`) refuses as before, and the flag does not change that. `mapping_to_csi` in
  the library still warns rather than refuses.

### Fixed

- **A refused sensitive key now says what can fix it (#126, PRD P14.18).** Under a control
  plane, a load or migration that would write a sensitive column into a key is refused, and the
  refusal advised a reviewed key overlay naming a non-sensitive key. That does not work for a
  table whose declared primary key is sensitive: an overlay cannot replace a declared primary key,
  and relational-schema-analyzer ignores it with a warning. The refusal now says, per table, what
  can: for a table without a primary key, an overlay declaring one, naming its declared unique keys
  with no sensitive or nullable column, or `r2g source suggest-keys` when there are none (Snowflake
  and PostgreSQL); for a sensitive declared primary key, leaving the table out or reviewing the
  classification; for an edge, leaving the edge out. `r2g entitlements report` prints the same.

- **CSI export honors `include_fields` and `exclude_fields` on renamed columns (related to #91, PRD
  P12.1).** A rename whose source column was filtered out was still exported as a property. It is
  now omitted, with or without a schema, unless a field expression also targets it. A curated label
  on a removed property is now unmatched, so `export-csi` and `export-r2rml` refuse to write without
  `--allow-unapplied-labels`, and that property's name is free for another curated rename.

## [0.14.0] — 2026-12-01

### Added

- **Publisher-scoped mapping ids in CSI (#91, PRD P12.17).** `export-csi --publisher-uri URI` (and
  `mapping_to_csi(publisher_uri=...)`) gives every entity, relationship and property mapping a
  deterministic id under the URI, records it as `provenance.publisher.uri` and writes the mapping
  again as `physicalMapping`, as arangodb-schema-analyzer 0.21 does. Ids already in a document are
  kept. Ids follow names: the same inputs give the same ids, but a change to the schema, label
  policy, curated labels or naming rules can change them (carrying ids across a rename is the
  analyzer's #52). An export that would give two tables or two edge definitions one conceptual name
  is refused, naming them. `--no-validate` skips the JSON Schema only; id integrity is always
  checked. Without `--publisher-uri` the output is unchanged.

### Changed

- **`export-csi` warns when two sources share one entity name or relationship type (#137, PRD
  P12.17).** The physical mapping is keyed by that name, so without `--publisher-uri` the export
  kept only one of the sources: a CSI declaring `Customer` twice mapped only one of the two
  tables, and passed validation. The output is unchanged, but each such name is now reported, as
  a `CollapsedMappingWarning` from `mapping_to_csi` and a printed warning from `export-csi`,
  naming every source behind it. With `--publisher-uri` it is refused, as before. Rename one of
  the sources (a curated label, or the target collection) to keep both.

- **Vendored CSI schema synced to arangodb-schema-analyzer 0.21.0 (#91, PRD P12.10, P12.14).**
  `src/r2g/schemas/csi_v1.schema.json` now matches the analyzer's released 0.21.0 schema apart from
  r2g's vendored-copy `description`; the new definitions are additive, so r2g's CSI output is
  unchanged. The `[test]`/`[dev]` analyzer range is now `>=0.21.0,<0.23`. No runtime dependency.

### Fixed

- **A join table that is still a document collection is exported as the entity it is loaded
  as.** `generate-config` flags a table with exactly two foreign keys and no data columns beyond
  junction metadata (`quantity`, `created_at`, …) `is_join_table`, and keeps it a `document`
  collection, so `transform-all` and the streaming pipeline load it as a vertex plus one edge per
  foreign key. `export-csi` and `export-r2rml` skipped every flagged table: the CSI declared both
  of its foreign-key relationships with a `fromEntity` it never declared, and the R2RML listed
  both under "Skipped edges", so the many-to-many link could not be queried through the R2RML
  mapping. Both exporters, and `export-r2rml`'s TriplesMap count, now share one rule,
  `r2g.csi.is_entity_collection`: every collection that is not an edge collection is an entity.
  A join table whose `collection_type` is `edge` is still not an entity, as before. **What
  changes for an existing mapping:** each flagged join table that is still a document collection
  gains a CSI entity, with its key and junction-metadata columns as properties, and an R2RML
  TriplesMap that carries both foreign keys. **No property of an existing entity is renamed**,
  unless a join table was mapped by hand into another table's collection, where that entity is
  declared twice and its colliding properties are qualified under `qualify`.
  The new entity's columns usually carry the same labels as properties of the tables it links
  (`student_id`, `created_at`). The other entities' collisions are resolved among themselves
  exactly as before, and then the join entity yields: under `qualify` and `roles` each of its
  colliding labels is qualified on the join entity only (`enrollmentStudentId`,
  `enrollmentCreatedAt`), recorded in `provenance.labelCollisions` with `kind: "join_entity"`;
  `warn` records them. A declared cross-source join key stays bare on every join entity that
  carries it, bound there or not, and on a linked entity that alone already carried the label,
  which then shares it with the join entity (recorded `join_key`). A binding on the join table
  alone does not exempt the linked entities' collision with each other, as before. A join key
  bound only on the join table refuses a curated rename on the join entity alone, so a curated
  rename of the same label on a linked entity applies as before. A curated rename that
  applied before is refused only where its target is the join entity's name or one of its labels
  (`Course.title` renamed to "quantity" when the join table has a `quantity` column), as P12.12
  refuses any name another entity carries. A join table with no primary key gets an R2RML
  subject template over its foreign-key and NOT NULL columns, not every column, so a NULL in
  a nullable junction column such as `created_at` does not drop the row, and rows that repeat a
  foreign-key pair (`position`) keep distinct subjects. A mapping with no such table
  exports byte-identical CSI and R2RML.
- **The R2RML can name collided labels as the CSI does (#17).** `export-csi` qualifies an
  attribute label two entities share (`name` becomes `accountName` on `Account`) and records the
  rename in `provenance.labelCollisions`; `export-r2rml` kept the bare label, so a consumer joining
  the two files on the predicate found no column map for every renamed property. `export-r2rml
  --csi FILE` (`mapping_to_r2rml(..., csi=...)`) now renames each column predicate as that CSI's
  `renamedTo` renamed it for the entity, so every CSI property backed by a column has a
  predicate map under every `--label-policy`. Relationship predicates, `rr:tableName` and
  `rr:column` are unchanged. A CSI that renames a property of an entity the mapping does not emit
  (another mapping, or other `--curated-labels`) is refused, as is a malformed `labelCollisions`
  or a new name that is not a lowerCamel identifier (including one export-csi writes for a column
  named wholly in a non-Latin script; curate it first). **What changes for a caller:** nothing without
  `--csi`; the output is byte-identical to before.

## [0.13.0] — 2026-12-01

### Changed

- **r2g requires relational-schema-analyzer 0.16 (#119).** The pin moves from
  `>=0.11.0,<0.12.0` to `>=0.16.0,<0.17.0`. Three changes in between reach r2g:
  - *An all-NULL sample no longer drops a foreign key.* When every sampled value in a
    PostgreSQL reference column is NULL, foreign-key inference now treats the candidate as
    not checked. It used to score it 0.0, which vetoes the key, so a correct inferred
    foreign key could disappear.
  - *An empty column is "not measured".* The denormalization probes return `None` for a
    column with no values on PostgreSQL, MySQL and Snowflake, as they already did on SQL
    Server and CSV. They returned 0.0, and the cross-source key check read that as "the hub
    column is not unique" and lowered the key's score. Denormalization findings do not
    change: they already ignored a 0.0.
  - *Sampler errors and logs mask credentials,* and some sampler log events were renamed
    (now `mysql_sampler_*`, `sqlserver_sampler_*` and `csv_sampler_read_failed`). A log
    filter on the old names needs updating.

### Fixed

- **A Forge bulk run replaces what an earlier run wrote (#94).** `BulkWriter`, `write_bulk`,
  `generate_bulk` and `forge generate --bulk` wrote into whatever `out_dir` held. A second, smaller
  run left the first run's extra chunk files beside a manifest that did not list them. A run that
  failed part-way rewrote chunks under the earlier run's `forge.bulk.json`, whose SHA-256s then no
  longer matched. A run is now written to `out_dir/.forge-staging/` and moved in once every file is
  written. A run that fails before that leaves `out_dir` as it was, and a failed first run leaves no
  `out_dir`. A directory where the run writes a file, a `data` that is not a directory, or an
  `out_dir` or `data` that is not writable fails the run before anything moves. Moving in removes
  the chunks the earlier manifest lists, each only if it still holds the SHA-256 recorded there, and
  every file at one of Forge's fixed names (`forge.sql`, `forge.rows.json`, `forge.load.py`, …),
  whoever wrote it, including those of another mode or dialect. Every other file in `out_dir` is
  kept, except one at a path the new run writes, which is overwritten as before, and anything at
  `out_dir/.forge-staging`, which Forge uses as its staging directory and removes. **What changes
  for a caller:** Forge files from an earlier run of another mode or dialect are removed. A
  directory where the run writes a file raises `ForgeError` instead of `IsADirectoryError`.
  `out_dir` and `data/` must be writable directories; a non-writable one is refused before anything
  changes. While a run moves in, `out_dir` holds the earlier run and the new one in full, about
  twice the disk of one run; on `main` a run overwrote the earlier chunks in place. A run that fails
  or is killed while it moves in leaves `out_dir` with no manifest, and its leftover chunks, and the
  earlier run's, stay until removed by hand. A run killed earlier leaves `out_dir/.forge-staging/`,
  which the next run removes.

- **A failed connection can no longer print a credential (#118).** MySQL, SQL Server and
  PostgreSQL put the driver's error text in their message and chained the driver's exception,
  which any traceback prints raw. Snowflake masked its message, but only the password as given,
  not percent-encoded, and then chained the raw exception too. ClickHouse and the PostgreSQL
  CDC listener didn't wrap the connection at all. Every source connector, its bulk-read
  session, `preview_table_rows`, and both CDC listeners now mask every credential in the
  connection string or parameters (raw, decoded and percent-encoded) and raise without the
  driver's exception attached. A failed connection reads `Failed to connect to MySQL:
  OperationalError: <driver text, credentials masked>`. The helpers (`secrets_in`, `redact`,
  `connection_error` in `r2g.security`) use relational-schema-analyzer 0.16's `redact`
  module, with r2g's `scheme://user:pass@` scrub added (#119). This closes a gap against PRD
  P6.1, which says passwords and key paths must not appear in client errors.
- **Under a control plane, the sensitive-key check follows actual writes (PRD P14.18).**
  A dry run wrote no keys but was refused when its mapping contained one built from a
  sensitive column. A migration checked every table in the mapping, so a sensitive-key
  table it did not reload blocked an unrelated migration. Applied loads still check all
  included tables; applied migrations now check the same reload-table write set used by
  their policy decision.
- **A migration that reloads a relationship writes back every relationship stored in its
  collection.** It dropped the whole edge collection but reloaded only the first relationship
  stored there, so when two tables wrote into one edge collection, the other table's edges were
  deleted and never written back.
- **Under a control plane, a renamed collection is checked on its class after the rename
  (PRD P14.10).** A migration may rename a collection and change its class; it was checked only
  on the class the collection had before. A reload's writes are also recorded under the
  database collection they go to, not the mapping key, so a renamed table's reload is recorded
  where it happens.
- **Under a control plane, a migration is checked on everything its reloads rewrite (#124,
  PRD P14.10).** A reload runs the load for the tables it reloads, so reloading one
  relationship rewrote its starting table's documents and other relationships, and reloading
  a collection dropped and rewrote the relationships starting from it, emptying an edge
  collection that other tables also write to. The policy was asked only about what the plan
  named. Each is now checked, as a load of those tables is, so a user who may change one class
  can no longer empty a collection that holds another's.
- **The Studio's `hash` and `tokenize` masks load (PRD P5c.1.4, P9.6).** "Mask this field" writes
  `MD5(TO_STRING(@col))` or `SHA512(TO_STRING(@col))`, which only ArangoDB evaluated, so mapping
  validation refused them and neither a load nor a migration could use either mask; only `redact`
  and `nullify` worked. r2g now evaluates `MD5` and `SHA512` itself, with ArangoDB's digests
  (lower-case hex of the value's text; checked against ArangoDB 3.12). One difference: a blank
  value stays blank, where ArangoDB would digest the empty text. A mapping that used these
  functions elsewhere now has them evaluated by r2g instead of ArangoDB.

## [0.12.0] — 2026-11-24

### Added

- **A schema entered from a file, for a source we cannot connect to (#78, PRD P6.17).**
  `r2g source add --offline` registers a source with no connection string, and
  `r2g source snapshot NAME --from-file schema.json` takes its snapshot from RSA `PhysicalSchema`
  JSON through the same key-overlay and classification steps as introspection. The snapshot records
  the file's path and SHA-256. Commands that would read from an offline source refuse with the
  reason instead of failing in a driver. Not yet: offline registration in the Studio and MCP, and
  reading raw DDL (convert it to `PhysicalSchema` JSON first).
- **Snowflake change capture through standard streams (#65, PRD P6.16).** `r2g cdc-start --source
  <snowflake source>` keeps an ArangoDB copy current from one Snowflake stream per mapped table,
  view or dynamic table, with no full reload. Inserts, updates and deletes go through the same
  mapping as a load. An update that changes no mapped column writes nothing. Each stream is read,
  applied and advanced in one Snowflake transaction, which rolls back if any change fails to apply.
  After each cycle r2g records, for every collection it feeds, the source time the collection is
  current through, in `_cdf_ingest` (`ingested_at`), where contextual-data-fabric already reads it.
  `--once` runs a single cycle for scheduled batches. Not yet: soft deletes, an insert-only path
  and a `CHANGES` fallback for objects without a stream grant.
- **Snowflake CDC recovers a stream that can no longer be read (#65, PRD P6.16).** When a stream
  is stale, or its source was dropped or recreated, `cdc-start` recreates the stream, re-reads the
  whole object and deletes the documents and edges whose rows are gone, so the copy matches the
  source again. An unfinished resync is resumed on the next cycle or run. A collection another table
  also writes to is not swept and is reported. Where a resync would not bring the copy up to date,
  none is attempted and the run stops naming the stream: with `--temporal`, under a conflict policy
  other than `source_wins`, and for an object with no primary key. `--no-recover-streams` stops the
  run instead.
- **`cdc-start --source` for PostgreSQL** reads the slot through a catalog source's connection
  string. An explicit `--source` wins over a `PG_CONN` set in the environment or `.env`.

### Changed

- **Under a control plane, a project sees only its own source, target and catalog (#61, PRD
  P14.16).** Once the transformation project the control plane opens exists, the source, target
  and catalog lists show only its source, the target its loads write to and the catalog its
  source was imported from. A route about another one answers "not found", as for a name the
  tenant does not have. Shared-key inference reads only the project's sources. Before the
  project exists, the Studio still creates it from the tenant's sources. Without
  `CONTROL_PLANE_URL` nothing changes.
- **A table without a primary key gets a deterministic key, so its edges load (#108, PRD
  known edge cases).** Each row is keyed by every column in schema order, with NULL written as
  `%null` and keys over 200 characters hashed. Vertices, the edges that reference them and
  PostgreSQL change capture build the key the same way, so a DELETE carrying the full old row
  (`REPLICA IDENTITY FULL`) now removes the document. Identical rows collapse to one document,
  and so do distinct rows whose values join to the same key (`('x_y', 'z')` and `('x', 'y_z')`
  with the default `_` separator), as composite primary keys already do. An UPDATE to such a
  row changes its key, so change capture writes a new document and the old one stays (known
  limitation). The CSV-direct path still gives such a table no edges, and Snowflake stream
  recovery still refuses such an object. **Upgrade:** a graph loaded before this change holds
  these documents under keys ArangoDB generated; reload keyless tables and the edges that start
  from them with `--drop-collections`, otherwise every document exists twice. In the `lpg`
  layout `--drop-collections` drops the shared node and edge collections, so an `lpg` graph
  needs a full reload.

### Fixed

- **`r2g secrets init` and `r2g secrets status` use the catalog's directory.** They
  hardwired `~/.r2g/secret.key`, while the catalog reads `secret.key` from its own
  directory and honours `R2G_CATALOG_DIR`. With that variable set (the control-plane
  image sets it), `status` reported a file that did not exist and `init` wrote a second
  key the catalog never read. Both now resolve the directory as the catalog does;
  `R2G_CATALOG_DIR` is documented in the README and `.env.example`.
- **CSV-direct import scripts build composite keys with the mapping's
  `key_separator`.** `r2g generate-csv-import` and the Studio's CSV-mode import
  preview joined composite primary and foreign keys with a hardcoded `_`, while every
  other load path uses the mapping's separator. With any other separator a CSV-direct
  load wrote documents and edge endpoints that a later stream or CDC run could not
  find. A separator containing `[` or `]`, which `--merge-attributes` cannot express,
  is now refused with a pointer to JSONL mode.

### Security

- **Identifiers a source reports are quoted in every query r2g sends back to it.** A
  table or column name containing a quote character could end its identifier in the
  row-count, streaming, dump and value-sampling queries for PostgreSQL, Snowflake and
  ClickHouse, and `r2g dump-tables` did not quote names at all. Each name is now
  quoted with its embedded quotes doubled (escaped, for ClickHouse). `r2g dump-tables`
  and `r2g source dump` also refuse a table name that would write outside the output
  directory, and `r2g generate-csv-import` one that would make its script read a file
  from outside the data directory.

- **Names in generated scripts and mappings stay inside their comments and strings.**
  The arangoimport scripts (`r2g generate-import`, `r2g generate-csv-import`, and the
  Studio's import preview) wrote table, column and collection names into `#` comment
  lines as they were; a newline in a name ended the comment, and the operator running
  the script ran the rest of the name. Every control and line-separator character in
  a comment is now written as its escape. R2RML mappings (`r2g export-r2rml`) had the
  same flaw in their comments on skipped edges and computed properties, where a newline
  let a name add a triples map whose `rr:sqlQuery` the mapping engine would run against
  the source. The OPA/Rego policy stub now writes collection and edge names as escaped
  string literals, so a quote in one cannot end its string.

- **Under a control plane, a project's load target is bound when the project is
  created (PRD P14.18).** A request could relink a project to another project's
  target, or create one at an address of its choosing and have the server's own
  `ARANGO_*` credentials used there, and a load could turn the sensitive-field gate
  off. Now:
  - creation binds a target an administrator registered and no other project holds,
    or registered for that project (`r2g target add --project`); before the project
    exists, only such targets are listed or read;
  - changing a project's target is refused;
  - a project with no registered target does not load or migrate;
  - a load or a migration may make the gate stricter, but not looser;
  - a load or a migration that would write a sensitive column into a document or edge
    key is refused, naming the column: keys are built from the row's values, so the
    gate, which removes properties, cannot keep a sensitive primary key, a column of a
    table without one, the key of the row an edge starts from, or a foreign key an edge
    follows (rated as the column it points at) out of the graph. A reviewed key overlay
    that names a key that is not sensitive is the remedy;
  - a load whose include list is empty, which loads every table, is governed and
    checked as the load of every table; the policy used to be asked about none.

  Outside a control plane these do not change.
  **Upgrading a control-plane deployment:** register a target with the new
  `r2g target add` for every project whose endpoint and database no registered target
  matches, with `--project` to keep it for that project. `r2g target list` and
  `r2g target remove` complete it.

- **The sensitive-field gate covers field expressions and migrations.** The gate
  excluded a sensitive field's source columns, but a field expression reads its
  columns from the row whether they are excluded or not, so an expression over a
  sensitive column (`@ssn`, or `CONCAT(@name, @ssn)`) loaded what it computed, and so
  did one that read a column without declaring it. A field is now rated by every column
  its expressions reference, and a field the gate excludes loses its expressions too. A
  field counts as masked only when each of its expressions is the mask the Studio's
  "mask this field" writes, not because a description carries the mask marker, or
  because a mask sits beside a second expression for the same property. A mapping that
  maps one table with two document collections is refused: a load only ever wrote one
  of them, so the gate could exclude a column from the other, and a migration could ask
  the policy about one and rewrite the other. A migration
  (`POST /api/projects/{name}/migrate`) now checks the mapping as a load does, and
  applies the same gate, taking `allow_sensitive` and `sensitivity_threshold` likewise:
  it used to reload a gated load's collections without the gate, and to send an
  expression it could not check to ArangoDB as AQL. The migration plan
  (`GET /api/projects/{name}/migration-plan`) is gated the same way, so it plans what
  the migration does. The entitlement report (`r2g entitlements report`, and its
  `key_exposures` in JSON) names every sensitive column a load would write into a key. A migration after a load with `allow_sensitive` now
  needs `allow_sensitive` too, or it removes the sensitive fields that load wrote.

- **An open Studio answers only requests addressed to a local name.** Bound to a
  loopback address with no token, the Studio trusts that only this machine can reach
  it, but it did not check the `Host` header, so a web page could rebind its own name
  to 127.0.0.1 and call the API. It now refuses any request not addressed to
  `localhost`, `127.0.0.1` or `[::1]`. `R2G_ALLOWED_HOSTS` adds names. Nor does it
  accept a change from a page on another site, another local app included: a request
  that changes something is refused when it names an `Origin` other than the Studio's
  own scheme, host and port, or one listed in `R2G_CORS_ORIGINS`. A Studio with a token, or
  under a control plane, is unchanged. An empty bind address (`--host ""`) listens on
  every interface, and the Studio and `r2g mcp` no longer treat it as loopback, so it
  needs a token like any other address others can reach.

- **The Studio escapes a source's names and data.** Column names and each cell's
  tooltip were written into the table preview's HTML unescaped, so a value stored in a
  source row could put markup, and script, into the Studio of whoever previewed that
  table. The table panel's primary-key list and the expression editor's column chips
  wrote column names the same way, where whoever clicked the table ran it, under a
  control plane too. All are now escaped, and the preview request encodes the source
  and table names.

## [0.11.1] — 2026-11-19

### Added

- **A project's mapping data carries each table's UNIQUE keys and the capture it comes from
  (PRD P14.15).** `GET /api/projects/{name}/graph-data` gives each table a `uniqueConstraints`
  list (each key as its columns) and adds a `snapshot` with its `id`, `capturedAt`, and
  `keepsUniqueConstraints`, which is false for a snapshot saved before UNIQUE keys were kept,
  whose empty lists say nothing. A consumer outside the Studio, such as a control plane's
  workspace, can then show a source's keys and when its schema was captured. Additive: every
  field already there is unchanged.

### Fixed

- **A Snowflake integer column loads as an integer, every digit kept (PRD P12.1).** Snowflake
  stores every integer column as `NUMBER(38,0)`. r2g typed it as a decimal, so a load converted
  each value to a floating-point number: `7` was stored as `7.0`, and an id above 2^53 (such as
  `9007199254740993`, or any 64-bit hash) silently lost its last digits. A fixed-point column
  whose declared scale is 0 now loads as an integer: Snowflake's `NUMBER(38,0)` and ClickHouse's
  `Decimal(18, 0)`, from the two connectors that record a scale. A whole `Decimal` value converts
  exactly. **What changes for an existing load:** such columns reload as integers instead of
  floating-point numbers; AQL compares them as equal,
  but values above 2^53 now keep their digits. A column with a fractional scale, or one whose
  type declares no scale (bare `numeric`, as PostgreSQL, MySQL and SQL Server report), is
  unchanged. ArangoDB itself stores a whole number above the 64-bit range as a double.
- **The catalog is no longer read half-written, and two changes at once both survive (PRD Phase 5d
  notes).** `catalog.json` was emptied and then rewritten on every save. The Studio records a
  load's result from a background thread while it answers requests, so a request arriving
  mid-save failed reading an empty file (`Invalid JSON: EOF while parsing`), and two saves at
  once each wrote back the catalog they had read, dropping the other's change. A save now writes
  a temporary file and renames it over the catalog, and changes within one process take turns.
  A save that fails, for example on a full disk, leaves the previous catalog in place. Two
  separate processes, such as a CLI command run while the Studio writes, can still lose a change,
  though neither can corrupt the file.
- **A CSV column of whole numbers too large for a 64-bit integer loads as text, as the snapshot
  types it (PRD P5b.1.2, P6.4).** The snapshot called such a column text, but the load read it as
  numbers. ArangoDB stores a number above the 64-bit integer range as a double, so
  `10000000000000000001` was stored as `1e+19` and every value in a column of 20-digit identifiers
  lost its low digits. A value of 40 digits or more failed both the snapshot and the load. The
  load now reads the column as text, exactly as written in the file, leading zeros included.
  **What changes for an existing source:** the values of such a column load as strings, not
  numbers, and `--since` on such a column compares as text. A column whose values all fit a
  64-bit integer is unchanged. **Needs Polars 1.41.1 or later**, the first release that reads
  such a column as a 128-bit integer. An older Polars refuses the file at the snapshot and at
  the load ("could not parse … as dtype i64"), as it did before this change.
- **A CSV text column holding an empty value is not proposed as the primary key (PRD P5b.1.2).**
  A quoted `""` is a value, not a missing one, so the column passed the unique and non-null check,
  but an empty value cannot be a document key. The next `id`-like column is tried.

## [0.11.0] — 2026-11-18

### Added

- **Forge at volume (PLAN F-9, F-10, F-11; contextual-data-fabric S5 and ADR-0011 D9).**
  - *Self-links.* An ontology may link a class to itself (`Employee -> Employee`, type
    `employeesToEmployees`). Each row points at an earlier row of its table or is a root (row 1
    always is), so the links form a forest, load in order with the declared constraint, and
    re-derive through Auto-Map as the declared relationship. The foreign-key column is nullable.
    A cycle between two different classes is still refused.
  - *Scale knobs.* `ForgeScale` (`r2g forge generate --scale scale.json`, and a `scale` argument on
    `generate`, `plan_schema` and `synthesize_rows`): a row count per class, and per relationship a
    fan-out distribution (`uniform`, or `zipf` with an `exponent`) and a `nullRate`. A knob naming
    nothing in the ontology, or out of range, is refused by name. With no knob set the rows are
    byte-identical to 0.10.0's for the same seed, so committed Forge suites do not move.
  - *Streaming.* `stream_rows` yields `(table, row)` without holding any row; `synthesize_rows`
    now collects it. `generate_bulk` / `BulkWriter` (`r2g forge generate --bulk --chunk-rows N`)
    write chunked CSV (SQL dialects) or JSON lines (arango), a bulk loader per dialect
    (`\copy`, `FROM INFILE`, `PUT`/`COPY INTO`, batched `import_bulk`) and `forge.bulk.json`, a
    manifest with each file's row count and SHA-256. Memory does not grow with the rows.

### Changed

- **The vendored CSI schema follows arangodb-schema-analyzer 0.20.0 (CSI 1.2).** An entity
  property mapping may carry `multiValued` (boolean): the attribute holds a list and each
  element is one value of the property. `csiVersion` admits `"1.2"`, and a `"1"` or `"1.1"`
  document may not carry the key. r2g does not write `multiValued`; a CSI document that
  carries it now validates against `csi_schema()` with or without the analyzer installed.
  The drift test `test_vendored_csi_schema_matches_installed_analyzer` failed once 0.20.0
  was published.
- **ArangoDB projection skips an edge whose foreign key is NULL** (`project_documents` and the
  generated `forge.load.py`). No ontology generated one before self-links and `nullRate`.
- `ColumnPlan` and `EdgePlan` gain `optional` (default `False`); `ColumnPlan.nullable` is true
  for an optional foreign key.

### Fixed

- **A CSV source proposes a primary key only when the column is unique in the whole file (PRD
  P5b.1.2).** The check read the first 1,000 rows. A value repeated once is only seen there when
  both copies fall inside those rows, and a missing value only when it does, so a column that was
  not a key was proposed as one for almost any longer file: one repeated value in a 60,000-row
  file was caught 0.03% of the time. Every row is now read. **What changes for an existing
  source:** a table whose `id`-like column repeats or is empty further down has no proposed key on
  the next snapshot. The same pass reads every column, so a file the load cannot read (invalid
  UTF-8, an unclosed quote, a row with more fields than the header) fails the snapshot, naming the
  table, whether or not it has an `id`-like column. Before, whether such a file passed the snapshot
  depended on the kind of bad row, its position and the file's size. Measured on a 325 MB,
  4,000,000-row file: the snapshot takes 1.2 s against 1.1 s before, and its peak memory is 720 MB
  against 515 MB. `CsvConnector` no longer takes `sample_rows`. The error for an unreadable file
  now says "Failed to read CSV file", not "CSV header".
- **A CSV source types each column from the whole file, at snapshot and at load (#80, PRD
  P5b.1.2, P6.4).** The snapshot guessed types from the first 1,000 rows of each file and the load
  from the first 100. A value further down that did not fit the guess, such as text in a column of
  whole numbers, stopped the read with `could not parse ... as dtype i64`: the snapshot when the
  value came shortly after row 1,000, the load when it came anywhere after row 100. Further down
  still, the snapshot missed it and recorded a number. Both now read every row to decide a type,
  so they agree with each other and neither fails on such a value. A sample cannot do this job:
  one exceptional value in a 60,000-row file falls outside a 1,000-row sample 98% of the time.
  **What changes for an existing source:** a column's type can differ on the next snapshot (a
  number column with one text value becomes text). A column that is empty for its first 100 rows
  used to load as text and is now typed by the values below, so `00789` there loads as `789`, as it
  always has in a column with values in its first rows. Typing takes one pass over the file,
  measured at about 220 MB per second (1.5 s for a 325 MB file), at each snapshot and each load.
- **CSV-direct import scripts keep text columns as text where `arangoimport` allows it
  (PRD P1.7).** Text columns had no `--datatype`, so `arangoimport` converted any value that
  looked like a number or boolean: a ZIP code `00789` was stored as the number `789`, with no
  warning. Required (NOT NULL) columns that load as text are now typed `string`: text, and also
  dates, UUIDs and `bit`, so a required `bit` value `1` now loads as `"1"`, as JSONL mode stores it.
  Nullable text columns cannot be fixed the same way, because `arangoimport` then stores a NULL as
  `""`, and its `--convert` switch applies to the whole file. The script, Studio's preview and
  `r2g generate-csv-import` now name those columns in a warning and point to JSONL mode, which keeps
  every value exact. Types whose values never look like a number or boolean, such as dates and UUIDs,
  are not named.
- **Generated import scripts accept passwords and other defaults with spaces or symbols.**
  A default written into the script sat inside `"${VAR:-...}"`, where bash keeps shell quotes
  as part of the value and expands `$`. A password with a space or `!` arrived wrapped in
  quotes and failed to log in, and one with `$` stopped the script (`unbound variable`). The
  default is now a plain shell assignment, used only when the variable is not already set.
- **Studio's single-command views say what a bare command leaves out.** The Selected command,
  documents and edges views of the batch-import viewer show commands without the script's
  preamble: they need `ARANGO_PASSWORD` exported, and nothing checks `arangoimport`'s
  `warnings/errors:` line, which it leaves non-zero while still exiting 0 after dropping rows.
  A comment at the top of those views now says so; the full bundle does both.
- **R2RML: a missing `rr:datatype` now means only "r2g did not classify this column"
  (#24, PRD P12.1).** Text columns were emitted with no `rr:datatype`, leaning on R2RML's
  natural mapping, and so were types r2g did not recognise, so a consumer could not tell
  "this is text" from "unknown". Text columns (`char`, `varchar`, `character varying`,
  `bpchar`, `text`, Snowflake `VARCHAR`/`TEXT`/`STRING`, ClickHouse `String`/`FixedString`,
  and the MySQL and SQL Server text types) now carry an explicit `rr:datatype xsd:string`.
  Some integer columns were left untyped and now carry `xsd:integer`: ClickHouse
  `Nullable(…)` and `LowCardinality(…)` are unwrapped before classifying, `NUMBER`/`DECIMAL`/
  `NUMERIC` with scale 0 (`NUMBER(38,0)`) is an integer, as are MySQL `tinyint` and
  `mediumint`. A `NUMBER` whose type string carries no scale may hold fractions and is
  `xsd:decimal` (it was untyped). `uuid`, `json`/`jsonb`, `bytea`, arrays and other
  unclassified types still have no `rr:datatype`; so do `interval` and range types such as
  `int4range`, which were wrongly `xsd:integer` because their names start with `int`.
- **The Snowflake connector records a number column's precision and scale (#24).**
  Snowflake's `INFORMATION_SCHEMA` reports every integer column (`INT`, `BIGINT`, …) as bare
  `NUMBER`, so without the scale none of them could be typed as an integer. A snapshot now
  records `number(38,0)` or `number(10,2)` from `NUMERIC_PRECISION` and `NUMERIC_SCALE`.
  The JSON type is unchanged (still `float`), and `--compare-last`, `diff-schema` and the
  MCP diff treat a snapshot's older bare `number` as the same type, so re-snapshotting
  reports no change. A `schema.json` written by hand or by an older r2g keeps its bare
  `number`, which the R2RML types as `xsd:decimal`: re-snapshot it, or write `number(38,0)`
  for its integer columns. Regenerate committed R2RML to pick this up: every text column gains a
  datatype, which Ontop reads the same as the natural mapping.
- **A CSV source reads `\N` as NULL (#73, PRD P6.4).** `\N` is how PostgreSQL's
  text-format `COPY` and Snowflake's default unload write NULL. A single one made a numeric
  column text, and the missing values loaded as the two-character string `\N`, with no
  warning. Type inference, streaming (with or without `--since`), value sampling and
  `r2g source dump` now read it as NULL; the dump writes it as an empty field. A quoted
  `""` is still an empty string. A real value `\N` now reads as NULL too, quoted or not:
  a source that holds one sets `null_values` to `[]` in its source params, which keeps the
  old reading. The analyzer's own foreign-key overlap probe still reads `\N` as a value, so a
  column holding only `\N` can veto a valid key; that is filed as
  arango-solutions-org/relational-schema-analyzer#47.
- **Under a control plane, the project ontology is read from the control plane (PRD P14.4,
  P14.8).** A context is issued for one tool, so the ontology service (AOE) refuses r2g's,
  and the ontology panel and the check that refuses a mapping naming an unknown term could no
  longer read it. They now read the project ontology's classes and properties from the control
  plane (the SDK's `project_ontology`) with r2g's own context; the control plane reads AOE with
  its own credential. As before, there is no partial list, and a failure says why. `AOE_URL` is
  no longer read. It needs a control plane that serves the project ontology to its tools:
  upgrade the control plane first.

## [0.10.0] — 2026-11-07

### Added

- **Snowflake snapshots can include views (PRD P6.1).** `include_views=true` in a Snowflake
  connection string lists the schema's views and materialized views beside its tables, so a
  schema whose joinable objects are views can be snapshotted, mapped and loaded. Off by
  default, as every r2g connector reads base tables only; dynamic tables were always
  listed. A view declares no keys and is not asked for any: they come from a reviewed key
  overlay or FK inference. The flag is consumed by r2g, never forwarded to the driver.
- **The control plane reads a project's mapping on its own behalf (PRD P14.14).** Under a
  control plane, `GET /api/projects/{name}/graph-data` accepts the control plane's
  short-lived service token for r2g, so it can join the project ontology to where the
  project's data lives without a user's pass for r2g. No other route accepts it.

- **Expression rules (PRD P5c.1.4).** `docs/EXPRESSION-RULES.md` decides how a field
  expression behaves wherever it runs: blanks in arithmetic and conditions, what may be
  a condition, `&&` and `||`, joining text, `+`, text that isn't a number, how numbers
  are written as text, character positions, division, comparing text with numbers,
  empty text, `COALESCE` and `??`, and time zones. Each rule was measured on r2g's
  evaluator, ArangoDB 3.12 and Postgres 16. Its worked examples now run against the
  mapping check and the evaluator, and in the integration job against AQL delegation.
  Neither route follows every rule yet: the evaluator breaks 11 examples, AQL
  delegation breaks 24, and the mapping check misses 7 refusals. Each break is
  recorded, so a fix fails the build until its record is removed. Of the rules, only
  rule 8 changes behaviour in this release (below).

### Changed

- **`cryptography` may be 49 or 50 (`<51.0`, was `<49.0`).** pyOpenSSL 26.3 and later
  require `cryptography>=49`, so the old cap held any project that installs r2g to
  pyOpenSSL 26.2 or older, and a project that installed r2g in a second step (after the
  Snowflake connector had brought in pyOpenSSL 26.4) was left with `cryptography` 48 under
  a pyOpenSSL that requires 49. r2g uses only `cryptography.fernet` (catalog credentials at
  rest); the suite passes unchanged on 49.0.0 and 50.0.2.

- **Numbers are written as text by the expression rules' rule 8.** A whole number
  below 10^16 has no decimal point, and any other number is written with the fewest
  digits that read back as the same number. A decimal column's value is written as the
  number stored in the document. So `CONCAT(@tenant, "_", @id)` with `id` 42.0 or a
  decimal `42.00` gives `"7_42"` (was `"7_42.0"` or `"7_42.00"`), and a decimal `1.50`
  gives `"1.5"`. The local evaluator and AQL delegation now agree on these. A stored
  field built this way changes on the next full reload; document keys do not change.

- **`r2g stream --source <name>` no longer needs `--schema`.** Without it, the source's
  latest snapshot is the schema, read from the namespace the snapshot was taken from, as
  for the Studio's load, so a catalog project loads from the command line with its source
  and mapping alone. A `--pg-schema` that differs from the snapshot's is refused.
  `--pg-conn` still needs `--schema`; a source with no snapshot says how to take one.

### Fixed

- **Under a control plane, the page renews its context for r2g (PRD P14.5).** The renewal
  asked the control plane for a new context without naming the tool. A control plane that
  issues each context for one tool would refuse it, and the page would keep its old context
  until that expired. The renewal now names r2g. A control plane that does not take a tool
  ignores the field.

- **CSV value sampling returns distinct values again.** Filtering blank cells no longer
  raises a Polars error when sampling CSV columns for suggestions.
- **`stream --since` on a CSV source now filters (PRD P6.4).** The CSV session accepted the
  since column and value and ignored them, so an incremental run against a CSV directory
  re-read every row and, with `--on-duplicate replace`, rewrote the whole table while
  reporting success. It now keeps the rows at or after the bound, comparing a timestamp
  column as a timestamp, a numeric column as a number and anything else as text (ISO 8601
  strings in one format order correctly; other date formats do not), and a
  null never qualifies. A since column the file lacks is an error rather than a full reload.
- **A streaming load never loads a document without a field calculated on ArangoDB
  (PRD P5c.1.5).** Before anything is written, each expression the load would send to
  ArangoDB is run once over no rows; one ArangoDB cannot evaluate, such as one using
  `COALESCE` or `??`, stops the load with an error naming the collection and the field.
  If the server step still fails for a batch, or answers with anything but one result
  per row, that batch is not imported: each of its documents goes to the rejected-rows
  log with the reason. Before, the batch was imported without those fields.

- **Under a control plane, a table preview is refused (PRD P14.12).** The preview returns
  up to 1,000 of a source's rows, of any source in the tenant, and every read was served
  without the policy deciding, so anyone who could open r2g in one project could read the
  rows of every source. It now answers 403 with why; standalone r2g is unchanged. The
  preview's error message now shows the API's reason rather than its raw reply, and under a
  control plane the Studio no longer offers the preview.
- **Under a control plane, a suggested ontology is made from the schema alone.** With
  `sample`, `suggest-ontology` sent up to `samples_per_column` values of each column to the
  model, at an address the request could name, without the policy deciding; that is now
  refused with why, and the Studio hides the option.
- **Under a control plane, a load that lays out the project is checked on the
  project-wide rules (PRD P14.10).** A load ends by declaring the project's named graph,
  which creates any collection it names that the database lacks, empty. That step is now
  checked when it changes something (a new graph, one declared differently, or a
  collection the load does not itself write), and recorded with the load; a target that
  cannot be read counts as a change. Once a project is laid out, a load is checked on its
  tables alone.

## [0.9.0] — 2026-10-31

### Added

- **Under a control plane, the Studio's changes are checked and recorded (PRD
  P14.9–P14.13).** Saving a mapping compares it with the saved one in full (every field
  of every table and relationship, and every mapping-wide setting) and asks the control
  plane's policy about each difference before writing anything: a table on its class, a
  column on its table's class, a relationship on its start table's class, a class change
  on both classes, and anything naming no class on the project-wide rules. If any part is
  refused the save is refused whole (403), saying which part and why. Loads and
  migrations are checked on every table and relationship they write. Each change and
  each refusal goes into the project's history through a queue in the tenant's catalog
  folder, resent under the same id until delivered or until the user's context expires;
  every saved mapping version is kept under `projects/<name>/versions/`, named by its
  hash. Of the 30 change routes, 5 are governed, 14 store nothing and are served, and 11
  are refused saying why (sources, targets and catalogs, deleting the project, demo
  presets, governance files); any other is refused by default. A load that drops its
  collections is checked on everything those collections hold, so in the graph layout with
  shared collections, on every class. Creating a project no longer reads a mapping file
  outside the tenant's catalog folder or inside another project's folder, and a project
  that starts from a folder left by a deleted one is checked on that folder's mapping.
  Suggesting an ontology no longer reads the server's environment for a request: a
  `$VAR` API key is refused, and so is a `base_url` without the request's own key, which
  would otherwise receive the server's key. r2g declares
  `mapping.update`, `data.load` and `data.migrate` (each taking a class optionally) and
  `transformation.update`, which need the control plane's SDK with optional terms
  (`control_plane_sdk`, 0.1.0 or later). Under a control plane the Studio refuses
  to start on an older SDK, and `control-plane.Dockerfile` refuses to build with one: an
  older SDK rejects a policy declaring these actions and then denies every action.
  Without `CONTROL_PLANE_URL` nothing changes.

- **Mapping elements name the ontology term they stand for (PRD P14.8).** A table may
  name a class (`term`), each source column a property (`field_terms`), and a
  relationship a property (`term`), as absolute IRIs kept in the mapping file. They are
  optional and omitted while unset, so existing mappings are written byte-identically.
  Under a control plane the Studio offers the project ontology's classes and properties,
  read from AOE (every page of classes, then the properties), and a save that names a new
  or changed term is refused (400) unless the term is in the project ontology, of the
  right kind; when the ontology cannot be read, such a save is refused (503) rather than
  written unchecked. A term already saved is not checked again. The page carries every
  term in any mode, including in the copy of the mapping it opens a project with
  (`/graph-data`), so a save never drops them. `control_plane.ontology_classes` is
  replaced by `ontology_terms`, and `/api/control-plane/context` lists properties too.
  Without `CONTROL_PLANE_URL` nothing reads the terms.

- **The Studio can run as a tool of a context-and-governance control plane (r2g-arango#44, PRD
  P14.1–P14.7).** With `CONTROL_PLANE_URL` set, every call except the page, its
  assets, `/api/health`, `/api/mode` and (with `R2G_CORS_ORIGINS` set) a CORS preflight
  needs the control plane's
  signed context token, verified offline by its SDK (imported only in this mode);
  `R2G_API_TOKEN` is not used. The check reads the path the router matches, so it holds
  when the app is mounted with a `root_path`. Only the load-progress stream takes the
  token as `?token=`, and the access log records it as `<redacted>`. A context the
  control plane refuses when asked for its project is a 401, not a 503. A load's
  status, progress and rejected rows are reached only through the project that started
  it. Only the transformation project the control-plane
  project names for r2g can be listed, read, changed, loaded or created; any other
  answers 404. `GET /api/control-plane/context` returns who, which project, and the
  project ontology's classes read from `AOE_URL`. The page keeps the token per tab,
  renews it, and works under any path prefix. Fail-closed: the Studio refuses to start
  without `R2G_TENANT`, and the MCP server refuses to start in this mode. Sources,
  targets and catalogs stay tenant-wide. `control-plane.Dockerfile` builds the image.
  With `CONTROL_PLANE_URL` unset nothing changes.

### Changed

- **The CLI honours `R2G_CATALOG_DIR`**, as the MCP server already did, so storage can
  be per tenant (PRD P14.6).
- **A load's rejected rows are kept with the catalog, per project**:
  `<catalog dir>/dlq/<project>/<load_id>.jsonl` (`~/.r2g/dlq/<project>/` by default; was
  `~/.r2g/dlq/<load_id>.jsonl`). Outside control-plane mode the Studio still shows rows
  kept at the old path (PRD P5b.3.3, P14.6).
- **The Studio's "Suggest model (AI)" sends the server's LLM key only to the provider's
  own address** (PRD P10.1). A request that sets a base URL passes its own key; a keyless
  local server (Ollama and the like) still works, and is sent no key. A gateway the
  server's key should go to is set on the server, as `$OPENAI_BASE_URL`. A `$VAR` key may
  name only `$OPENAI_API_KEY` or `$ANTHROPIC_API_KEY`. The CLI is unchanged.

### Fixed

- **The Studio no longer drops mapping settings it has no editor for.** Opening a
  project builds the editor from `/graph-data`, whose copy of the mapping left out the
  graph layout and its LPG settings and each collection's `extra_labels`; the page also
  never sent `naming_convention`. One reopen and save turned an LPG mapping back into the
  default layout without its extra labels, and lost the naming convention. All of them
  now go both ways.

- **`apiFetch` keeps the auth header when a caller passes its own headers**, and the
  expression editor's three direct `fetch` calls now send it.

- **R2RML names a Postgres table's schema outside `public`.** `rr:tableName` was written
  bare, and Ontop resolves a bare name in the connection's first schema only, so a
  mapping over tables in two or more schemas failed at start-up. A Postgres source read
  with `--pg-schema X` (not `public`) now writes `schema_name` in its snapshot and
  `"X"."table"` in its R2RML. `public`-only snapshots and mappings are unchanged
  (PRD P12.1).
  - Such a source gets a **new schema fingerprint once**, at its next snapshot, with no
    schema change: the recorded schema is now part of what is fingerprinted.
  - A schema produced outside r2g's connectors that records a schema other than `public`
    (for example `dbo`, or Snowflake's `PUBLIC`) now gets `"dbo"."t"` in its R2RML. That
    resolves in its own dialect; only the text changes.

## [0.8.2] — 2026-10-29

### Changed

- **`csiVersion` follows the mappings (r2g-arango#39, PRD P12.14).** CSI 1.1
  (arangodb-schema-analyzer 0.18.0, arango-sparql-py 0.5.0) adds `path` to a property
  mapping, for a value inside a nested object. `export-csi` now derives the version with
  `csi_version_for`: `"1.1"` only when some property mapping uses `path`, `"1"` otherwise.
  r2g writes `field` only, so its output is unchanged and still says `"1"`; a later change
  that emits `path` cannot keep the old version by accident.
- **CSI property mappings hold only CSI 1.1's strict keys.** `field`, `path`, `type`,
  `indexed`, `unique`, `required`, `role`, `sentinelValues`, `numericLike`,
  `sampleValues`, or an `x-` key (`CSI_PROPERTY_MAPPING_KEYS`). A test generates CSI six
  ways and fails if any property mapping holds another key.
- **The vendored CSI schema follows the analyzer's 0.18.0 copy**, and the
  `arangodb-schema-analyzer` floor in `[test]` and `[dev]` is `>=0.18.0`, so the drift
  test compares against a release that has the 1.1 schema.

## [0.8.1] — 2026-10-26

### Fixed

- **A foreign-key column that only repeats its table's name no longer names the class
  (PRD P12.13).** 0.8.0 read `orders.customers_id` -> `customers` as the schema
  designer's word for one row, so a schema that names every key `<table>_id` got
  `Customers` and `Orders` instead of `Customer` and `Order`. Nothing in one table tells
  that habit from a designer calling one row "goods", so such a column is no longer
  evidence at all, and a table's class name depends only on that table and the keys that
  reference it. Evidence is now a column that names one row with a singular of its own
  (`plans.basis_id` -> `bases` names `Basis`, where the singularizer gives `Base`).
  **Output change**: classes 0.8.0 named from a repeated table name return to the
  singularizer's name — `customers` -> `Customer` again, and also `goods` -> `Good`;
  name such a table with a curated `identifier` (`"identifier": "Goods"`, P12.12).
  Chinook, Northwind, Pagila and contextual-data-fabric's committed schemas are
  unchanged.
- **A collection two tables write to keeps the singularizer's class name**, instead of a
  name that depended on the order of the mapping.
- **`export-csi` without `--schema` warns** that its class names can differ from
  `export-r2rml`'s, which always reads the schema's foreign keys.

## [0.8.0] — 2026-10-26

### Changed

- **Class names consult a dictionary, then the schema's own foreign keys (r2g-arango#30,
  PRD P12.13).** The 0.7.0 rules still failed wherever nobody had listed the word:
  `cactus` -> `Cactu`, `knives` -> `Knive`, `analytics` -> `Analytic`, and `cacti`,
  `criteria`, `mice` unchanged. r2g's singularizer now checks the named lists, then
  relational-schema-analyzer's vendored noun dictionary, then the old rules for unknown
  words; on a held-out set of 72 words it scores 68 (0.7.0: 44). On top of that, when a
  schema's declared foreign-key columns name a table one way (`orders.goods_id` ->
  `goods`) and the singularizer says another (`Good`), the schema wins (`Goods`) and
  `provenance.entityNaming` records the columns. **This renames classes** for tables named
  this way the next time CSI or R2RML is exported; exported files and loaded graphs do
  not change, and ArangoDB collection names never do. Every class name in Chinook,
  Northwind, Pagila and contextual-data-fabric's committed CSI is unchanged.
- **relational-schema-analyzer 0.11.0 (band `>=0.11.0,<0.12.0`)**, which carries the
  dictionary; the `test` and `dev` extras require arangodb-schema-analyzer 0.17.0, whose
  vendored copy must match RSA's byte for byte.

### Added

- **Curated labels take an explicit `identifier` (r2g-arango#34, PRD P12.12).** An entry's
  `identifier` is used exactly as written, never singularized or re-cased (`Sales` stays
  `Sales`; without it the label `Sales` names `Sale`), and lets a label in a non-Latin
  script keep its words while the identifier names the concept. It must already be CC-12
  shaped and still goes through every collision and join-key refusal.

## [0.7.0] — 2026-10-21

### Added

- **Curated labels at export (PRD P12.12).** `export-csi` and `export-r2rml` take
  `--curated-labels FILE`: a curator's names for entities, properties and relationships,
  keyed by the names r2g generates (arango-ontoextract's lexicon exports this file). Both
  exports apply the same renames, so the SQL and graph legs agree; physical fields keep
  their names. The curator's words are kept as `prefLabel` and the old name as an
  `altLabels` entry. A rename that would break a join key or give two entities one label
  is refused and recorded in `provenance.curatedLabels`, and the export fails while any
  entry is refused or matches nothing, unless `--allow-unapplied-labels` is given.
  Accents in a label are folded (`Café owner` → `cafeOwner`); a label with letters that
  have no ASCII form, or no letters at all, is refused. A rename changes the name every
  consumer sees, so contextual-data-fabric manifests that list the old names must be
  updated with it.

### Changed

- **Class names no longer cut common plurals short (r2g-arango#30).** The singularizer
  behind every CSI and R2RML class name turned `warehouses` into `Warehous`, `courses` into
  `Cours`, `sizes` into `Siz`, `order_status` into `OrderStatu`, `analysis` into `Analysi`,
  `news` into `New` and `movies` into `Movy`. It now drops `-es` only after a sibilant
  (`addresses`, `boxes`, `batches`) or a singular that already ends in `s` (`statuses` →
  `Status`), otherwise only the `s`; turns `-ses` into `-sis` for `-is` words; keeps `-ie`
  words (`movies` → `Movie`); and leaves invariant words (`data`, `news`, `series`) and a
  short irregular table (`people` → `Person`) to named lists. `pluralize`, which the Forge
  uses for table names, is its inverse. **This renames classes** for any table named that
  way the next time CSI or R2RML is exported; already-exported files and loaded graphs do
  not change, and ArangoDB collection names never do. Cross-source key inference (`xsk`)
  now uses the same function instead of its own copy.
- **relational-schema-analyzer 0.10.0 (band `>=0.10.0,<0.11.0`).** RSA carries the same
  singularizer rules and publishes the list of known answers that
  `tests/test_naming_known_answers.py` checks r2g's copy, RSA's and
  arangodb-schema-analyzer's against. It also now reads declared `CHECK (col IN (…))`
  value lists from live PostgreSQL, MySQL and SQL Server, so such a schema gets a new
  `physicalSchemaFingerprint` once; bitemporal `valid_from` continuity by fingerprint
  restarts on that first export. The `test` and `dev` extras require
  arangodb-schema-analyzer 0.16.0, so CI's test job runs the ASA cross-check rather than
  skipping it.

### Security

- **Generated import scripts no longer put the ArangoDB password in the process list.**
  `arangoimport` and `arangosh` commands passed `--server.password "$ARANGO_PASSWORD"`,
  which the shell expands before running the command, so any user on the host could read
  the password with `ps` for as long as the import ran. They now pass
  `@ARANGO_PASSWORD@`, which the ArangoDB client tool reads from its own environment. The
  script exports `ARANGO_PASSWORD`, so a password set beforehand or written into the
  script both still work.
- **CSV-direct import no longer loads masked or excluded columns in clear.**
  `generate-csv-import` and Studio's CSV-direct preview ignored a mapping's masks,
  include and exclude filters, other field expressions and type overrides, because
  `arangoimport --type csv` loads every CSV column as it stands. A column masked with
  `redact` was stored with its original value, and an excluded column was loaded. The only
  notice was a comment inside the generated script, and the command exited 0. Such a
  mapping is now refused, with an error naming each collection and feature; use JSONL
  mode (`transform-all`, then `generate-import`), which applies them. Mappings that only
  rename columns (`field_mappings`) are unaffected. This refuses mappings that used to
  generate a script.

### Fixed

- **Generated import scripts stop when `arangoimport` silently loses rows.** This works
  around an `arangoimport` defect: it discards a row whose value is not valid for the type
  it was told to use (for example, an empty field in a column typed `number`), logs only a
  warning, and exits 0, so the script used to report success with rows missing. Each
  import now runs through a check of `arangoimport`'s printed summary and the script stops
  if any row was rejected. One rejection is expected and allowed: in CSV-direct mode, an
  edge whose foreign key column is nullable and holds NULL is skipped, with a note saying
  how many, because it has nothing to link to. Known limit: `arangoimport` logs at most
  20 rejections, so for a nullable foreign key that the source does not enforce, an
  unlogged rejection of another kind can be counted as a NULL.

## [0.6.1] — 2026-10-14

### Changed

- **`r2g source suggest-keys` works on PostgreSQL sources**, not only Snowflake. It
  proposes keys for tables that declare none, and, on tables that declare only a surrogate
  key, the natural key beside it (as a UNIQUE key, never as the primary key), with the
  references those keys unlock. The same cost controls apply on both: `--max-queries`, a
  per-query `--timeout` the database enforces, a query tag (`application_name` on
  PostgreSQL), and the cost report. For a PostgreSQL schema other than `public`, use
  `--schema`; the command then prints the `--pg-schema` the snapshot needs. Other source
  types are still refused. Requires relational-schema-analyzer 0.9.5.

### Fixed

- **`source infer-fks --accept` saved guessed foreign keys as if the source enforced them.**
  Each accepted key was written with the default `enforced: true`, which the serializer
  omits, and every key from one method shared one name (`inferred_name_suffix`). A
  snapshot or `schema.json` built from it read as constraints the database declared and
  enforces, so the visualizer called them source-declared, and relational-schema-analyzer's
  baseline treated those tables as authoritative and stopped inferring there. The new
  snapshot also lost its key-overlay record. Accepted keys are now `enforced: false`, named
  `inferred:<table>_<cols>_fk` the way overlay keys are, and their method and confidence
  are recorded on the snapshot (`inferred_keys`). The overlay record is carried forward,
  and the visualizer and Studio show these keys as `inferred`.
  **Migration:** snapshots written by earlier versions keep the old names and still read as
  enforced. Re-running `--accept` does not relabel them, because it skips keys already
  declared by column. To relabel, take a fresh `r2g source snapshot`, then accept again.

## [0.6.0] — 2026-10-12

### Added

- **Key suggestion from data (`r2g source suggest-keys`).** For sources that declare no keys
  (Snowflake), proposes primary keys and the references between them from the data and writes
  a **draft** key overlay with the evidence for every entry. Nothing is applied. Every query is
  counted against `--max-queries` (default 200), each is cancelled by the warehouse after
  `--timeout` seconds, and the run's cost is reported. Uses relational-schema-analyzer 0.9.0's
  key profiler and Snowflake sampler.
- **`r2g source set-key-overlay NAME FILE`** attaches a reviewed overlay to an existing source,
  applied at the next `source snapshot`; `--clear` removes it. A file still marked DRAFT is
  refused unless `--reviewed` is passed, and structural mistakes are rejected immediately
  rather than at the next snapshot.

## [0.5.0] — 2026-10-02

### Added

- **Snowflake Customer 360 Studio demo.** Snowflake URLs now support
  Contextual Data Fabric-style key-pair authentication with env-referenced key
  files and optional passphrases. The bundled idempotent demo seeds five
  constraint-free tables, applies a reviewed RSA key overlay (5 PKs / 6 FKs),
  persists overlay provenance through snapshots, and installs an editable
  five-vertex/six-edge project from the New Source surface. Credentials and key
  paths are scrubbed from errors and persisted API output.
- **Reviewed key overlays.** `r2g source add --key-overlay <json-or-yaml>`
  parses and stores reviewed PK/FK metadata with a source. RSA applies the
  overlay when a snapshot is captured and sets the resulting foreign-key
  models to `enforced=false`; that flag is not stored in the overlay JSON.
- **Generated arangoimport script viewer.** The Studio can render the current
  validated draft as a secret-safe JSONL or CSV-direct batch bundle, grouped
  document/edge commands, graph creation, or a focused collection/edge command.
  Project, Actions, canvas, collection, and edge context surfaces open a
  floating monospace viewer with warnings, copy, and client-side download.
  Previewing performs no command execution or server-side file writes; Studio
  Load remains the direct HTTP streaming path.

### Changed

- **relational-schema-analyzer raised to `>=0.9.0,<0.10.0`.** RSA 0.9.0 reports a unique
  index with no constraint as a UNIQUE key, so foreign keys that reference such a column are
  now inferred. On Postgres this is common (pagila's `store.manager_staff_id`). These keys
  are stored in `unique_constraints`, which snapshots already keep, so the inferred FK
  survives a catalog reload. Schemas with such indexes fingerprint differently once after
  upgrading. 0.9.0 also adds the Snowflake value sampler, primary-key profiling and draft
  key overlays that `r2g source suggest-keys` will build on. r2g's own connectors still
  read neither UNIQUE constraints nor unique indexes; that is Plan B.

### Fixed

- **UNIQUE keys were lost when a snapshot was saved.** r2g's table serializer kept primary and
  foreign keys but not `unique_constraints`, so a UNIQUE key present at capture -- including one
  declared in a reviewed key overlay -- vanished on catalog reload, and any FK inferred through
  that natural key vanished with it. UNIQUE keys are now persisted; tables without one serialize
  byte-identically to before. New snapshots record `schema_format_version: 2` ("can hold UNIQUE
  keys"); older snapshots read as format 1 and re-save unchanged. The marker versions storage,
  not introspection: r2g's connectors do not read declared UNIQUE constraints yet, so today
  UNIQUE keys reach a snapshot only through a key overlay. Re-snapshot a source to recover
  overlay UNIQUE keys an older snapshot dropped.
  Related: a reloaded table now re-derives each column's `is_unique` flag from its persisted
  single-column primary and UNIQUE keys, so ontology key detection agrees with the capture; a
  format-1 snapshot whose overlay declared UNIQUE keys is detected, logged on load, and never
  reused by the Customer 360 preset; and a snapshot from a newer r2g re-saves under this
  version's format marker rather than claiming data it just dropped.
- CSV-direct generation now honors `overwrite_on_initial`; both import modes
  resolve renamed endpoint collections consistently, warn when CSV cannot
  represent mapping transforms, and reject misleading LPG previews.
- Generated named-graph commands quote graph and project names for both shell
  and JavaScript contexts. Import previews accept an operator-selected,
  shell-quoted artifact directory, return runnable secret-safe graph scripts in
  both modes, and rebuild Snowflake demo snapshots when reviewed overlay
  content changes without changing its key counts.

## [0.4.3] — 2026-09-28

### Added
- **CSI: declared `uniqueConstraints` are now semantically validated.** A CSI entity
  is `additionalProperties: true`, so a malformed `uniqueConstraints` (a flat list, a
  source column name instead of a conceptual property, or a name belonging to no
  property on the entity) previously passed validation and only surfaced far
  downstream as a federated join grouping incorrectly. `validate_csi` now checks the
  field's shape and that every referenced name resolves to a property on its entity,
  raising `jsonschema.ValidationError` with the specific faults. The JSON Schema
  itself is `arango-schema-analyzer`'s to own — r2g only vendors a copy — so this is
  enforced in code rather than by widening the vendored schema (contextual-data-fabric
  ADR-0005 D1 v2).

### Changed
- **Forge Snowflake round-trip test uses the `R2G_RT_` throwaway-schema prefix**
  (was `FORGE_RT_`), aligning the integration test with the shared naming convention.

## [0.4.2] — 2026-09-21

### Added
- **Federation Forge S2 dialects: `snowflake`, `clickhouse`, `arango`** behind the
  unchanged `generate(ontology, dialect, seed)` seam (contextual-data-fabric
  ADR-0006 D-2..D-5). `r2g.forge` is now a package: `core` (ontology contract,
  dialect-independent `SchemaPlan`, seeded `synthesize_rows`) + `dialects/` (one
  module per target behind the `DIALECTS` registry; add a dialect by following
  `dialects/base.py` and adding one registry line). Rows are synthesized once and
  byte-identical across all four dialects for the same `(ontology, seed,
  rows_per_entity)`. Snowflake emits unquoted UPPERCASE identifiers with declared
  (recorded, unenforced) PK/FK; ClickHouse emits `MergeTree ORDER BY (id)` with the
  FK intent as column comments (no FK syntax exists); Arango emits a JSON collection
  manifest (`forge.collections.json`) plus a standalone python-arango loader
  (`forge.load.py`), edge collections named as the forward Auto-Map derives them.
  Live roundtrips through the real analyzers for each: RSA `SnowflakeConnector`
  (throwaway schema; the `NUMBER`→`float` type gap is pinned by name), r2g's
  `ClickHouseConnector` + FK inference (RSA has no ClickHouse connector; D-3's
  two-branch contract asserted both ways; new compose `clickhouse` service on
  8124), and ASA's deterministic baseline for Arango. Plan §"S2 dialects".
- **Breaking (Forge input):** a conceptual property or entity whose generated
  identifier is a SQL reserved word, or starts with a digit, is now refused at
  `generate` time rather than emitted into DDL the engine rejects at load
  (PLAN F-7). Ontologies accepted by the walking skeleton may need a property or
  class renamed — `primary`, `order`, `current_date` and `array` are examples,
  and an entity named `Value` (table `values`) or `Row` (table `rows`) is now
  refused too. The list is derived from the engines rather than written:
  `scripts/derive_reserved_words.py` probes Postgres's own `pg_get_keywords()`
  against live Postgres and ClickHouse and unions Snowflake's documented set.

- **Federation Forge walking skeleton** (`r2g forge generate --ontology … --dialect …
  [--seed] [--rows-per-entity] [--out-dir]`; contextual-data-fabric ADR-0006, D-4).
  `generate(ontology, dialect, seed, rows_per_entity=10)` returns
  `ForgeArtifacts(ddl, load_sql, rows)`, with naive seeded synthesis and declared
  PK/FK always emitted. The integration test checks that `introspect(generate(O))`
  matches `O` up to the CC-12 naming normalization, with generated `id` keys and FK
  columns allowed as extras. Landed as a single `src/r2g/forge.py` for Postgres
  only; superseded within this same release by the S2 entry above, which makes it a
  package and adds three dialects. Plan in `docs/internal/PLAN-federation-forge.md`
  (F-1..F-6 at the time; F-7 reserved words and F-8 followed).

### Changed
- **`snowflake` extra floor raised to `>=3.12,<4.0`.** Earlier
  `snowflake-connector-python` releases hard-pin `pyarrow==10.0.1`, which has no
  cp312 wheel and fails to build from sdist on Python 3.12 (missing
  `pkg_resources`), breaking `pip install -e ".[all,test]"` and the whole test
  matrix. 3.12+ loosen the pin and ship cp312 wheels.

### Fixed
- **`singularize` / `pluralize` are case-insensitive.** Snowflake uppercases
  unquoted identifiers and the suffix rules only matched lowercase, so
  `USAGE_METRICS` produced the plural class `UsageMetrics`. Replacement suffixes
  now follow the case of the word's trailing character (`USAGE_METRICS` singularizes
  to `USAGE_METRIC`, so the class becomes `UsageMetric`). The forced-lowercase
  workaround downstream consumers carried becomes removable once their mappings are
  regenerated against 0.4.2 (fixes ArthurKeen/r2g-arango#4).
- **CI green again on the 3.10/3.11/3.12 matrix.** The 3.12 dependency-install
  failure above cascaded (via `fail-fast`) into cancelled 3.10/3.11 legs; the
  matrix now sets `fail-fast: false` and upgrades pip/setuptools/wheel before
  install. Also fixed 4 mypy `union-attr` errors in `src/r2g/ui/server.py`
  (cross-source sampler loop re-fetched `source`/`snapshot` without a None-guard).
- **Forge walking-skeleton defects found in the S2 review.** Foreign keys named the
  child's primary key where the parent's belonged (correct only because every
  planned table shared one surrogate key). `split_sql_statements` silently dropped
  the rest of a script after an unterminated `/*`, and mis-scanned dollar quoting
  and backtick identifiers. The Arango loader skipped `create_graph` on an existing
  graph, so a second ontology kept the first one's edge definitions and still
  exited 0. The reserved-word guard accepted `current_date` and `array` and refused
  `key` and `range`; it is now derived from the engines (see the breaking entry
  above). The integration suite never loaded `.env`, so correctly configured
  Postgres and Snowflake credentials were invisible and the tests skipped as though
  the services were down.

## [0.4.1] — 2026-09-14

### Added

- **Bitemporal provenance passthrough (CDF §3.13.5).** `mapping_to_csi`
  (`src/r2g/csi.py`) threads the four bitemporal keys — `transactionTime`,
  `validTime`, `validTimeSource`, and `predecessorFingerprint` — onto the CSI
  `provenance` envelope when supplied, and **`r2g export-csi` now forwards them
  from the schema** (`--schema` pointing at a `schema.json` stamped by
  relational-schema-analyzer >= 0.8.0). r2g neither mints nor reshapes them.
  Converged with `arango-schema-analyzer` 0.13 and `relational-schema-analyzer`
  0.8. (Recorded under 0.4.0 in error on 2026-09-12; 0.4.0 shipped 2026-08-21
  without it.)

### Changed

- **`relational-schema-analyzer` band raised to `>=0.8.0,<0.9.0`.** The 0.7 band
  excluded the release that carries the bitemporal stamps this version forwards.
- **CSI schema: `validTimeSource` admits all five RSA values** (`catalog`,
  `event`, `file`, `fingerprint-continuity`, `observed`). The two-value enum
  rejected any catalog-dated relational schema at `export-csi` validation.
- **CSI schema is no longer trusted from the vendored copy alone.**
  `csi_schema()` prefers `arango-schema-analyzer`'s authoritative copy when that
  package is importable and falls back to the vendored file otherwise;
  `tests/test_csi.py::test_vendored_csi_schema_matches_installed_analyzer` fails
  the build if the two ever differ (contextual-data-fabric unified-architecture
  paper, step 2).

## [0.4.0] — 2026-08-21

### Added

- **Contextual Data Fabric federation producer (Phase 12 / M5).** r2g is now the
  forward producer of the interchange artifacts that drive the
  contextual-data-fabric federated-query engine:
  - `r2g export-csi` (`src/r2g/csi.py`) emits a **CSI v1** document pairing the
    conceptual model with its ArangoDB physical mapping. Load-independent — a
    mapping is exported without running a migration. Feeds the fabric's Arango leg
    (CSI → MappingBundle → `arango-sparql-py`).
  - `r2g export-r2rml` (`src/r2g/r2rml.py`) emits **R2RML** for the relational leg
    (R2RML → Ontop).
- **ClickHouse source connector — federation mapping *and* ETL** (new
  `r2g-arango[clickhouse]` extra). `ClickHouseConnector` introspects
  `system.tables`/`system.columns` (sorting-key PK via `is_in_primary_key`,
  `Nullable`/`LowCardinality` stripped) and feeds `generate-config` →
  `export-csi`/`export-r2rml`; `ClickHouseSession` streams rows via server-side
  block streaming for load into ArangoDB. `Int*`/`UInt*` map to `xsd:integer`.
  Registered in `SUPPORTED_SOURCE_TYPES` / `create_source_connector` alongside
  PostgreSQL, MySQL, SQL Server, Snowflake, CSV, and Kafka.
- **Cross-source shared-key inference (PRD P6.7).** Accepted shared keys are
  emitted as `conceptualModel.joinKeys` in the CSI export — the declared
  cross-source join keys the federated executor bind-joins on, with no
  materialized edge. `r2g.xsk` proposes shared-key hub relationships across
  sources under a confirm-to-accept discipline.
- **CC-12 OWL naming in exported conceptual models.** CSI/R2RML exports use
  singular PascalCase entity names and lowerCamel property names; the physical
  collection/table names are preserved in the physical mapping.
- **Attribute-label collision policy for CSI export**
  (`--label-policy qualify|roles|warn|off`). Labels shared by two entities are
  resolved deterministically and every collision recorded in
  `provenance.labelCollisions`. Declared P6.7 join keys are exempt — kept bare on
  every binding entity so the federation join spine survives.
- **Serialization compatibility corpus** (`tests/test_serialization_compat.py` +
  frozen fixtures) freezing the on-disk JSON shape of the physical types and
  `MappingConfig`, asserting byte-stability across the RSA type reversal.

### Changed

- **Physical types re-based on `relational-schema-analyzer` (Stage 2, step 2).**
  `r2g.types` `Schema`/`Table`/`Column` now subclass RSA's
  `PhysicalSchema`/`Table`/`Column`, and `ForeignKey` is re-exported from RSA, so
  the two projects share one physical-schema type core. `Column` keeps r2g's
  Phase-9 `classification` as a first-class field and a legacy-preserving
  serializer emits r2g's historical shape, so **existing snapshots,
  `~/.r2g/catalog.json`, and saved mappings are byte-identical — no migration**
  (guarded by a new serialization compatibility corpus). RSA-native
  `extra['classification']` is tolerated on input. `relational-schema-analyzer` is
  now a **core dependency** (`>=0.2.0,<0.3.0`); the `[ontology]` extra is retained
  as an empty back-compat alias. See `docs/internal/DESIGN-rsa-compat-layer.md`.
  The `--engine rsa` adapter now passes the r2g `Schema` straight to RSA's analyzer
  (no JSON round-trip), since the types are unified. No behavior change.
- **FK-inference heuristic engine shared with `relational-schema-analyzer`
  (Stage 2, step 4).** `r2g.fk_inference` now imports the inference engine
  (`infer_foreign_keys`, `InferenceOptions`, `InferredForeignKey`, sampler
  protocol) from RSA instead of duplicating ~500 lines of identical heuristics.
  r2g keeps a thin `InferredForeignKey` subclass that adds the ArangoDB-specific
  `to_edge_definition`, and a wrapper that re-wraps RSA's results as that subclass,
  so the public API is unchanged. The concrete value samplers (which carry r2g's
  `sample_values` and are coupled to r2g's connectors) stay in r2g for now and are
  reconciled in step 5. No behavior change (verified by the FK-inference suite).
- **FK/denorm value samplers share RSA's implementations (Stage 2, step 5 —
  sampler de-dup).** `PostgresValueSampler`, `MySQLValueSampler`,
  `SQLServerValueSampler`, and `CsvValueSampler` now subclass RSA's samplers,
  inheriting the FK-overlap query and the Phase-11 denormalization probes
  (`distinct_ratio`/`group_single_valued`/`delimiter_rate`) and adding only r2g's
  `sample_values` probe (used by `r2g.llm.sampling`). This removes ~700 lines of
  duplicated sampler code; the shared connector helpers (URL parsing, driver
  loading, CSV path resolution) are byte-identical, so behavior is unchanged (full
  suite green). The **introspection connectors** themselves remain in r2g: RSA's
  have diverged (enum sampling, provenance, `ordinal`/`is_unique`, duckdb/databricks
  vs r2g's kafka) and return RSA-typed objects, so swapping them is not byte-stable
  without a re-typing + classification-merge + live-DB parity effort — tracked as
  the remainder of steps 5–6.
- **Connector-layer shared helpers + RSA Stage 2 close-out (steps 5–6, descoped).**
  `r2g.connectors.session` now re-exports RSA's byte-identical `SourceSession`
  protocol, and `r2g.connectors.base` re-exports RSA's source-type helpers
  (`expand_env_vars`, `normalize_source_type`, `is_postgresql`/`is_mysql`/
  `is_sqlserver`, `serialize_rows`). The `SourceConnector` protocol stays local so
  its `get_schema()` remains typed to r2g's `Schema` subclass (which the snapshot,
  classification-annotate, and schema-diff paths depend on), as do
  `SUPPORTED_SOURCE_TYPES` (incl. `kafka`) and `create_source_connector`. The
  **introspection connectors and bulk-read sessions are kept in r2g by design** —
  RSA's have diverged and drive r2g's data-migration path — closing the RSA
  dependency reversal (Stage 2): the shared-semantics core (physical types,
  FK-inference engine, value samplers, source-type helpers, session protocol) is
  unified, with RSA a core dependency. A live-DB introspection parity audit is added
  at `tests/integration/test_rsa_introspection_parity.py` and expanded to an
  edge-case corpus (PostgreSQL northwind/chinook/pagila, MySQL shop, SQL Server shop,
  CSV csv_demo). Run against the docker-compose stack (2026-07-07): on every **shared
  base table** — including pagila's ENUM/`DOMAIN`/`text[]`/`tsvector`/composite-PK/
  partitioned-table edge cases — r2g and RSA agree exactly (0 column/PK/FK diffs). The
  **one divergence** is that RSA's Postgres introspector also returns views + a
  materialized view (8 objects on pagila) while r2g returns base tables only; a future
  reuse must filter view membership. The audit asserts parity on shared tables and
  records membership/column diffs (non-fatal) — see the ADR. No
  behavior change; import safety for minimal installs preserved (no DB drivers pulled
  by importing the connector base/session).
- **`relational-schema-analyzer` floor raised to `>=0.4.0,<0.5.0`** — r2g now
  builds on RSA's `extra` consumer-metadata passthrough (0.2.0), physical-model
  enrichment (0.3.0), and dbt/OSI data-catalog connectors (0.4.0).

### Fixed

- **CSI: declared P6.7 join keys are exempt from label qualification.** The
  default `qualify` policy no longer renames a shared join key
  (`accountId` → `accountAccountId`), which had silently desynced
  `conceptualModel.joinKeys` from the entities it references.
- **CSI: never emit one attribute label on two entities.** The label-collision
  resolver guarantees a conceptual label maps to at most one entity (or is
  recorded `unresolved`), so a downstream flat vocabulary cannot be ambiguous by
  construction.
- **R2RML: `TriplesMap` class IRI uses the CC-12 conceptual entity name** (not the
  physical table name), so the relational and graph legs agree on class identity.
- **UI: FK-inferred edges render under PascalCase naming.** The topology canvas
  resolves edge endpoints by source-table name as well as target-collection name,
  so join edges no longer silently vanish when a naming convention diverges the two
  (e.g. `film_actor` → `FilmActor`).
- **Catalog: a leading `~` in `mapping_config_path` is expanded** to the user's
  home directory.

## [0.3.0] — 2026-07-05

### Added

- **Deterministic ontology engine via `relational-schema-analyzer` (Phase 10,
  Stage 1)**: `r2g ontology suggest` gains an `--engine rsa` option (and the UI a
  matching **Engine** selector) that derives a conceptual model —
  semantic (PascalCase) collection names, join-table detection, foreign-key
  relationships, and provenance (confidence, detected patterns, fingerprint,
  review flags) — **deterministically and offline** (no rows, no network) using
  the shared [`relational-schema-analyzer`](https://github.com/ArthurKeen/relational-schema-analyzer)
  library (the introspection core originally extracted from r2g). The analyzer's
  tool-contract bundle is converted into an `OntologyProposal` and flows through
  the same validated `proposal_to_mapping` "hallucination gate" as the LLM path,
  so the resulting `MappingConfig` is always schema-valid and loadable. Pass
  `--refine` (UI: **Refine**) to additively LLM-improve the deterministic model.
  Install with the new `r2g-arango[ontology]` extra. Many-to-many join tables are
  surfaced as advisory review notes (loaded as a vertex + FK edges), consistent
  with embed hints.

## [0.2.0] — 2026-07-04

First tagged release. Everything below the 0.1.0 pre-release baseline: temporal
graph mode validated end-to-end, MySQL/MariaDB + SQL Server sources, the
object-centric Mapping Studio (naming conventions, rename change-management,
FK/denormalization suggestions), the ArangoDB-backed catalog, external data
catalog integration (Phase 8), classification propagation & entitlement-aware
loading (Phase 9), LLM-assisted ontology derivation (Phase 10a–c) with
deterministic grounding, denormalization analysis (Phase 11), and a hardened
security posture.

### Added

- **End-to-end validation for temporal graph mode (Phase 5)**: a
  skip-when-unavailable integration test (`tests/integration/test_temporal_e2e.py`)
  that closes the long-standing "field validation against a live temporal
  workload" gap. It drives INSERT → UPDATE → DELETE through `TemporalApplier`
  against a real ArangoDB and asserts the full immutable-proxy time-travel
  contract: ProxyIn/ProxyOut creation, entity versions with `[created, expired)`
  intervals, the two `hasVersion` edges (closed on update), `ttlExpireAt`
  stamping on expiry, the interval (`mdi`/`zkd`/`persistent`) and sparse TTL
  indexes, replay-safety (a duplicated INSERT creates no phantom version), and
  every point-in-time / version-history / interval-overlap / current-version AQL
  template returning correct results at each instant.

- **Deterministic grounding for ontology proposals (P11.10 → Phase 10)**: an
  opt-in `--ground` flag (CLI), `ground` field (`suggest-ontology` API), and
  "Add deterministic denormalization findings as advisory evidence" toggle
  (Studio dialog) that runs the Phase 11 analyzer over the schema and hands its
  findings to the model as advisory evidence, so a proposal is grounded in
  deterministic analysis (e.g. "zip determines city, state — consider a Location
  vertex") rather than name heuristics alone. New `r2g.llm.grounding.build_grounding`
  wraps `analyze_denormalization` + `summarize_findings_for_prompt`; structural
  detectors always run and functional-dependency detectors use the same value
  sampler as `--sample` when available. The grounding block is fence-neutralized
  in the prompt and carries only column names + counts/ratios (never raw values),
  and the **classification gate carries over** — Restricted/PII columns are added
  to the analyzer's `no_sample_columns` so they are never value-sampled while
  grounding. Provenance records whether the proposal was grounded. Tested in
  `tests/test_llm_grounding.py` plus CLI/API wiring cases.

- **LLM ontology enrichment — providers & sampling (Phase 10c)**: broadens the
  Phase-10 seam. **Two new providers behind the same factory:** an Anthropic
  (Claude) provider (`src/r2g/llm/anthropic_provider.py`, Messages API; JSON
  parsed from the response with Markdown-code-fence stripping; key from
  `$ANTHROPIC_API_KEY`) and an **OpenAI-compatible / local** provider for Ollama,
  vLLM, LM Studio, llama.cpp, and hosted compatibles — served by `OpenAIProvider`
  with `require_key=False` + a required `base_url` (the `Authorization` header is
  omitted when no key is present). Factory aliases (`claude`, `local`, `ollama`,
  `vllm`, `lmstudio`, …) resolve to the right provider. **Opt-in,
  classification-filtered value sampling:** `build_schema_digest` now takes a
  `table → column → values` sample map and renders a few bounded,
  injection-neutralized example values per column — **only** for columns below the
  redaction threshold, so Restricted/PII columns stay name-only and are never
  sampled. `r2g.llm.sampling.collect_samples` gathers them via a new bounded
  `sample_values` probe added to the Postgres/MySQL/SQL-Server/CSV value samplers
  (best-effort; redacted columns are skipped entirely). Wired through the CLI
  (`r2g ontology suggest --provider/--model/--api-key/--base-url/--sample/--samples-per-column`),
  the `suggest-ontology` API (`provider`/`base_url`/`sample`/`samples_per_column`),
  and the Studio dialog (provider select, base-URL field, "sample non-sensitive
  columns" toggle); provenance records whether and how many columns were sampled.
  A **`R2G_LLM_LIVE`-gated live smoke test** (`tests/test_llm_live.py`) exercises
  the real provider round-trip and asserts a valid `MappingConfig`; new
  network-free unit tests in `tests/test_llm_providers.py`,
  `tests/test_llm_sampling.py`, and added cases in `tests/test_llm_prompt.py` /
  `tests/test_cli_ontology.py`.

- **LLM ontology review & apply in the Studio (Phase 10b)**: brings Phase-10a's
  proposal into the Mapping Studio. Two UI-server endpoints:
  `POST /api/projects/{name}/suggest-ontology` (read-only — returns the structured
  proposal, the resulting *validated* candidate mapping, a `diff_mappings` diff vs
  the current mapping, and validation/provenance notes) and
  `POST /api/projects/{name}/apply-ontology` (rebuilds an accepted, possibly-subset
  proposal through the same `proposal_to_mapping` gate and returns an **editable
  draft** — nothing is persisted server-side, exactly like `apply-naming`). The
  Studio gains a "Suggest model (AI)" entry in the Actions menu, the canvas
  context menu, and an `m` keyboard shortcut; it opens a floating review panel
  listing each proposed relationship / collection change / property rename with its
  rationale and confidence and a **per-item checkbox**. "Apply selected" sends only
  the checked items, loads the returned draft into the mapper edit state, and marks
  the project dirty so the user Saves through the normal path (which offers an
  in-place migration when the target is already loaded). API key is sourced from
  the environment (`$OPENAI_API_KEY`, or a `$ENV_VAR` reference in the request) and
  never persisted or echoed. Context-menu-primary, overlay panel, no new route.
  Tested with a network-free fake provider (`tests/test_ui_api.py::TestSuggestOntologyApi`).

- **LLM-assisted ontology derivation (Phase 10a)**: an *optional* path where a
  model **proposes** a richer target ontology — the LLM proposes, the
  deterministic pipeline disposes. New `src/r2g/llm/` package mirroring
  `r2g.catalogs`: an `LLMProvider` Protocol + lazy-importing `create_llm_provider`
  factory (`base.py`); a REST-over-`httpx` `OpenAIProvider` in
  JSON-object/`temperature=0` mode reading `$OPENAI_API_KEY` from the environment
  (`openai_provider.py`); a **metadata-only** prompt builder (`prompt.py`) that
  redacts Phase-9 Restricted/PII columns to name-only (never sampled), fences
  schema text as untrusted data with fence/`\`\`\`` neutralization (prompt-injection
  hardening), and enforces a hard token budget; and `proposal_to_mapping`
  (`ontology.py`) — the **hallucination gate** that starts from the Auto-Map
  baseline, applies each proposed collection/edge/rename behind a guard mirroring
  `validate_config`, drops references to non-existent tables/columns (recorded in
  notes), de-dupes restated FK edges, rejects reserved-attribute rename targets,
  and guarantees the result always passes `validate_config` (worst case:
  Auto-Map-equivalent). Embed suggestions surface as advisory notes only (no
  mechanical apply in V1). CLI `r2g ontology suggest <project> [--domain]
  [--provider] [--model] [--api-key] [--apply] [--yes] [--json]` prints the
  proposal, a `diff_mappings` diff against the current mapping, and
  validation/provenance notes; nothing is written without `--apply` (with
  confirmation), which also drops a `llm-ontology-provenance.json` sidecar.
  Shipped as the optional `r2g-arango[llm]` extra (added to `[all]`); no LLM
  dependency or network call unless a suggestion is invoked. Fully unit-tested
  with a network-free fake provider (`tests/test_llm_base.py`,
  `test_llm_prompt.py`, `test_ontology_proposal.py`, `test_cli_ontology.py`).
  The Studio diff-review/apply UX (10b) and opt-in sampling / more providers
  (10c) follow.

- **Enforcement artifacts & classification re-sync (Phase 9c)**: the "enable
  enforcement — emit, don't enforce" layer. `src/r2g/governance.py` gains
  `classification_manifest` (canonical per-collection/edge/field classification
  + lineage + owners + sync timestamp), `suggested_rbac` (per-clearance ArangoDB
  collection read-grants, cumulative: a `confidential` clearance reads
  public/internal/confidential but not restricted), `policy_rego` (a default-deny
  OPA/Rego stub keyed on collection level vs. principal clearance, no `opa`
  dependency), and `tier_layout_recommendation` (group collections by tier with a
  suggested database/prefix per tier). `write_governance_artifacts` emits them all
  under `<project>/governance/`, keyed by **target** (ArangoDB) collection names.
  Surfaced via `r2g entitlements emit <project> [--threshold] [--out] [--tier-layout]
  [--no-rego]`, `POST /api/projects/{name}/governance/emit`, and `emit_governance` /
  `tier_layout` on the load endpoint. `r2g catalog resync-classifications <source>`
  re-pulls classifications from the bound catalog (provenance now stored on
  `SourceConfig`: `catalog_name`, `catalog_asset_fqn`, `classifications_synced_at`),
  refreshes the stored map, re-merges onto the latest snapshot, and reports
  lattice-level drift via the new `diff_classifications` helper (escalations
  called out). The CDC/temporal path carries the policy onto changed rows:
  `cdc-start` / `kafka-start` gain `--govern` (+ `--allow-sensitive`,
  `--sensitivity-threshold`) which applies the same sensitivity gate to the
  mapping so subsequent row changes don't launder newly sensitive columns.
  Retroactively re-gating already-loaded data on a tier rise is intentionally out
  of scope (a serving-layer/backfill concern); r2g advises and gates future
  writes. A gated OpenMetadata classification e2e test ships
  (skip-when-unavailable). r2g emits; the serving layer enforces. **Phase 9 is
  complete (9a + 9b + 9c).**
- **Entitlement report, load gate & masking (Phase 9b)**: the
  advise-and-gate layer on top of the 9a classification carrier. New
  `src/r2g/governance.py` builds an **entitlement report** (each target property,
  its source-column lineage, the mosaic-recomputed sensitivity level, and whether
  it is masked), a default-exclude **threshold gate** (above-threshold *unmasked*
  source columns are added to `exclude_fields` for the run unless `allow_sensitive`
  is set), and a `governance/lineage.json` **manifest** recording each field's
  handling. New `src/r2g/masking.py` supplies `hash`/`tokenize`/`redact`/`nullify`
  masking expressions built on the existing `FieldExpression` engine (hashes are
  AQL-delegated, so they work for every source type) and sentinel-tagged so the
  gate treats a masked field as safe to load. Surfaced via `r2g entitlements
  report <project> [--threshold] [--json]`, `GET /api/projects/{name}/entitlements`,
  and the load gate on `POST /api/projects/{name}/load` (`allow_sensitive`,
  `sensitivity_threshold`; the excluded set is reported, never silently dropped).
  The Mapping Studio gains an **entitlement-report panel** (Actions menu, canvas
  context menu, and the `g` shortcut) listing above-threshold fields with source
  lineage; a paint-only **sensitivity lens** (View as → Sensitivity / press `5`)
  that tints source columns and target properties by mosaic-recomputed tier
  (source-column color = the highest level it feeds) with a legend; and a
  one-click **"mask this field"** target-property context action that writes a
  masking `FieldExpression` (hash / tokenize / redact / nullify) so the field
  clears the load gate. r2g advises and emits; the serving layer enforces.
- **Classification capture & propagate (Phase 9a)**: the governance backbone for
  carrying catalog classifications across the relational→graph boundary. A new
  `Classification` model (`tags`, `tier`, `glossary_terms`, `source`) annotates
  `Column`; `CatalogAsset` and `ResolvedSource` gain `column_classifications`,
  `owners`, and `tier`. The OpenMetadata provider now reads `columns,tags,owners`
  and parses per-column tags, table owners, and the `Tier.*` confidentiality tier
  (glossary terms split out by tag source); `resolve_source` captures
  `table → column → Classification` for table/schema/database assets, best-effort
  so a limited governance API never blocks import. The resolved map persists on
  `SourceConfig.classifications` (with `data_owners`/`data_tier`) at
  `catalog import-source` and is merged onto `Column.classification` at
  `source snapshot`. New `r2g.classification` module supplies the sensitivity
  lattice (`public < internal < confidential < restricted`), an overridable
  tag/tier→level map, `max_sensitivity`/`exceeds_threshold`/`tier_of`, and
  `recompute_mosaic` — the max-of-contributors mosaic rule over fan-in
  properties, vertex collections, and edges. Advise/gate (9b) and
  emit-enforcement artifacts + re-sync (9c) remain; r2g carries governance
  metadata and never acts as a runtime authorization engine.
- **Denormalization analysis — advisory remediation + grounding (Phase 11c)**:
  each finding now carries concrete remediation guidance (`remediation_hint`),
  shown in the CLI (a "Suggested remediation" column), the API (a `hint` field on
  every finding), and the Studio card. Added `summarize_findings_for_prompt`, a
  compact confidence-ranked digest that grounds the (forthcoming) Phase-10
  ontology proposal in deterministic evidence. Mechanical auto-apply is
  intentionally deferred: the recommended remedies (vertex extraction, merge,
  split/combine to array) are not yet representable in the source-table-bound
  mapping + AQL expression model, so r2g advises rather than emit an invalid
  mapping — consistent with the phase's "advise, never silently rewrite".
- **Denormalization analysis — more detectors + Studio card (Phase 11b)**:
  three additional detectors — **multi-valued** columns (delimited lists, via a
  new bounded `delimiter_rate` probe on all four value samplers), **redundant
  reference** data (text columns with a very low distinct ratio, suppressed when
  already explained by an embedded-lookup finding), and **1:1 over-normalization**
  (structural: a table whose entire primary key is also a foreign key to another
  table → recommend merge/embed). Plus a read-only **Studio findings card** in
  the Mapping Studio, reachable from the Actions menu, the canvas right-click
  menu, and the `n` shortcut (clone of the Suggest-FKs card). Advisory only —
  accepting a finding into the mapping arrives in 11c.
- **Denormalization analysis — deterministic core (Phase 11a)**: a new
  `r2g source analyze-denorm <name>` command surfaces *advisory*, evidence-backed
  denormalization findings on a source's latest snapshot. Detects **repeating
  column groups** (`phone1/phone2/phone3`, structural, no sampling) and, with
  `--sample`, **embedded lookups** — a non-key column that functionally determines
  other non-key columns (e.g. `zip → city, state`), recommending extraction into a
  shared vertex. Backed by `src/r2g/denorm.py` (`analyze_denormalization`,
  mirroring `infer_foreign_keys`) and two new bounded probes (`distinct_ratio`,
  `group_single_valued`) added to all four value samplers (PostgreSQL, MySQL,
  SQL Server, CSV). Read-only, classification-aware (`--no-sample-columns` escape
  hatch plus a Phase-9 `is_sampleable` hook), and resilient (probe failures
  degrade to structural signals). `--json` output supported; no schema or data is
  ever rewritten. Also exposed over the API as
  `POST /api/sources/{name}/analyze-denorm` (mirrors `infer-fks`). 11b (remaining
  detectors + Studio review card) and 11c (remediation scaffolding + Phase-10
  grounding) remain.
- **External data catalog — MCP tools (Phase 8b, P8.6)**: five new MCP tools —
  `list_catalogs`, `add_catalog`, `remove_catalog`, `catalog_browse`, and
  `catalog_import_source` — let an agent register a catalog, browse its
  `service → database → schema → table` tree (or search), and import a discovered
  asset as a normal r2g source, mirroring the CLI/UI. Tokens are redacted on read
  and `$ENV_VAR` token references resolve at use time; errors are DSN-scrubbed and
  credentials are never taken from the catalog. `get_asset` is now part of the
  `CatalogProvider` protocol (the CLI, UI, and MCP all rely on it).
- **External data catalog — Studio UI import (Phase 8b)**: an "Import from
  catalog" path in the Studio (folder button on the Sources panel) — register a
  catalog, browse its `service → database → schema` tree, and import a
  database/schema as a source, all in the browser. New `/api/catalogs*`
  endpoints (list/add/remove/browse/import-source); catalog tokens redacted in
  responses. Validated end-to-end against a live OpenMetadata 1.13 instance.
- **Inline `$VAR` expansion in connection strings**: `create_source_connector`
  (and the FK sampler + MCP paths) now expand `$VAR` / `${VAR}` references
  *inline* within a DSN, not just whole-string — so catalog-imported sources
  whose credentials are `$R2G_DB_USER` / `$R2G_DB_PASSWORD` placeholders connect
  cleanly. Literal DSNs (no `$`) are unaffected.
- **External data catalog discovery — OpenMetadata (Phase 8a)**
  (`r2g-arango[openmetadata]`): a catalog-agnostic `CatalogProvider` abstraction
  + factory (`r2g.catalogs`) and an OpenMetadata provider that talks to the REST
  API via `httpx` (no heavy SDK). New `r2g catalog add/list/browse/import-source/
  remove` CLI: browse a catalog's `service → database → schema → table` tree (and
  Kafka topics), then import a selected database/schema/topic as a normal r2g
  source ("discover-then-connect"). Catalog provider tokens are encrypted at rest
  alongside source/target secrets. Credentials are **not** read from the catalog —
  imported sources use `$R2G_DB_USER` / `$R2G_DB_PASSWORD` placeholders resolved at
  connect time. Distinct from the internal Phase 5d catalog; read-only. Unit-tested
  with a mocked HTTP layer; a live OpenMetadata e2e (skipped when unavailable) is
  included for field validation.
- **SQL Server source connector** (`r2g-arango[sqlserver]`, pure-Python
  `pymssql`): schema introspection over `INFORMATION_SCHEMA` plus `sys.*`
  catalog views for declared foreign keys (clean composite-FK ordering), a
  batched cursor read session with CSV dump, and a SQL Server FK value-overlap
  sampler. `bit` columns are mapped to boolean; the schema namespace defaults
  to `dbo`. Works everywhere the other relational sources do —
  `source add --type sqlserver` (alias `mssql`), `source snapshot`,
  `source dump`, `source infer-fks --sample`, `stream --source`, the Studio
  UI, and MCP. Verified end-to-end against SQL Server 2022 via a docker-compose
  `sqlserver` service + `tests/integration/test_mssql_e2e.py`, wired into the
  CI integration job.
- **MySQL / MariaDB source connector** (`r2g-arango[mysql]`, pure-Python
  `pymysql`): schema introspection over `information_schema`, a
  consistent-snapshot read session (`REPEATABLE READ` + `START TRANSACTION
  WITH CONSISTENT SNAPSHOT`) with server-side cursor streaming and CSV dump,
  and a MySQL FK value-overlap sampler. Works everywhere PostgreSQL and
  Snowflake do — `source add --type mysql`, `source snapshot`, `source dump`,
  `source infer-fks --sample`, `stream --source`, the Studio UI, and MCP.
  `mariadb://` URLs and the `mariadb` source type alias are accepted.
  Verified end-to-end against MySQL 8.4 via a new docker-compose `mysql`
  service + `tests/integration/test_mysql_e2e.py` (introspection, streaming
  into ArangoDB, dry-run, and live session count/stream/dump), wired into the
  CI integration job.
- **Phase 5 — Temporal graph mode** (immutable-proxy time travel):
  ProxyIn/Entity/ProxyOut vertices with `hasVersion` edges, point-in-time
  AQL query helpers, `--temporal` / `--ttl-seconds` flags on `cdc-start`
  and `kafka-start`, mdi interval index plus sparse TTL index for version
  garbage collection, and `--smart-field` for SmartGraph key prefixes.
- **Phase 5g — Mapper UX refinements**: light-mode default, slim toolbar,
  graph explorer, on-demand panels, progressive disclosure, bidirectional
  highlight, function-node discoverability, composite-key nodes.
- Naming conventions for generated collections/edges with rename
  change-management, plus UI hints and bundled demo data.
- CSV directory and Kafka topic source types alongside PostgreSQL and
  Snowflake.
- Auto-creation of the target database and named graph on load.
- Expression preview and per-batch AQL delegation (Phase 5b/5c close-out).
- `r2g --version` flag; shell completion documented via Typer's built-in
  `--install-completion`.
- CI: coverage gate (`--cov-fail-under`), mypy type-check job, and an
  opt-in Docker-based integration test job.
- Public release preparation: Apache-2.0 LICENSE, NOTICE, CONTRIBUTING,
  CODE_OF_CONDUCT (Contributor Covenant 2.1), SECURITY policy, issue and
  pull-request templates, PyPI Trusted Publisher release workflow.
- `docs/` layout: canonical PRD moved to `docs/PRD.md`; internal planning
  notes moved to `docs/internal/`.

### Changed

- **Positioning corrected.** README + PRD now state the reality: r2g's
  introspection/analysis core — extracted into `relational-schema-analyzer`
  (RSA) — is actively adopted by other projects in ArangoDB Solutions (the
  contextual-data-fabric building blocks depend on it), so RSA is the
  production-grade dependency and carries the production bar. r2g is the
  *reference application* composing it.
  Downstream systems depend on RSA (and named, tested r2g modules), not on r2g
  as a whole. Removes the blanket "experimental / educational / not intended
  to supersede any ArangoDB roadmap" framing, which was both an undersell of
  the tested core and, given active adoption, simply inaccurate.
- Code-quality remediation: consolidated duplicated Python and JS helpers
  (edge-target map, PG connection factory, table preview, shared
  mapper/explorer UI helpers), removed dead code, unified HTML escapers.
- Partitioned tables collapse into a single logical table in the mapper.
- Major dependencies now declare upper version bounds in
  `pyproject.toml` to prevent silent breaking upgrades.
- PyPI distribution name is `r2g-arango`. The import package and CLI
  command remain `r2g`.
- `pyproject.toml` declares Apache-2.0 license, authors, keywords,
  trove classifiers, and project URLs.

### Fixed

- `drop_collections` no longer fails on collections that are members of a
  named graph.
- Document keys are sanitized to the ArangoDB legal character set.
- Preview SQL injection in table preview; DLQ now wired into streaming.
- Collapsed edge spine connects both endpoint tables; topology legend
  layout; `_key` node legibility.
- The docker-compose ArangoDB healthcheck no longer always reports
  "unhealthy" (the image ships no `curl`); it now uses BusyBox `wget` with a
  Basic-auth header, so `docker compose up --wait` succeeds in the CI
  integration job.

### Security

- Bearer-token auth for non-loopback UI binds (auto-generated token when
  none configured), CORS lockdown (same-origin unless `R2G_CORS_ORIGINS`
  set), and a path jail for mapping-file writes.
- Secret redaction in structured logs, DSN-credential scrubbing in error
  messages, redacted DLQ entries, MCP secret redaction.
- Closed inline-handler DOM XSS in mapper/explorer panes, with a static
  regression-guard test.
- MCP SSE transport now requires a Bearer token (reuses `R2G_API_TOKEN`,
  auto-generated on non-loopback bind); MCP tool errors are scrubbed of DSN
  credentials and `generate_mapping(save_path=...)` is confined to the
  catalog projects directory.
- CSV sources can be confined to a trusted directory tree via the opt-in
  `R2G_CSV_BASE_DIR` environment variable.

## [0.1.0] — pre-release

Initial phased implementation (not yet published to PyPI):

- **Phase 1** — Table dump file processing: schema ingestion, JSONL
  transforms, CSV-direct import via `arangoimport`, interactive HTML
  mapping visualiser.
- **Phase 2** — Direct PostgreSQL streaming with server-side cursors,
  REPEATABLE READ snapshot isolation, HTTP API bulk import, parallel
  workers, retry with backoff, topological ordering, table filtering,
  progress reporting.
- **Phase 3** — Change Data Capture (CDC): logical replication listener
  (`test_decoding` and `wal2json` parsers), delta transformer, handler,
  four conflict-resolution policies (`source_wins`, `last_write_wins`,
  `log_and_skip`, `fail`), CLI commands (`cdc-setup`, `cdc-teardown`,
  `cdc-status`, `cdc-start`).
- **Phase 4** — Kafka integration: Debezium and flat-JSON parsers,
  `confluent-kafka` consumer, `kafka-start` CLI.
- **Phase 5b/5c/5e** — Mapping studio UI (FastAPI + static HTML/JS):
  project catalog, schema introspection, mapping editor with YAML
  export, graph schema lens, edge mapping detail, expression evaluator.
- **Phase 6** — Snowflake source support: `SourceConnector` protocol,
  `SnowflakeConnector` schema introspection, source-agnostic streaming
  pipeline, `r2g source dump` CLI, pure-Python FK inference with
  optional value-overlap sampler.

[Unreleased]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.30.0...HEAD
[0.30.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.29.2...v0.30.0
[0.29.2]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.29.1...v0.29.2
[0.29.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.29.0...v0.29.1
[0.29.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.28.1...v0.29.0
[0.28.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.28.0...v0.28.1
[0.28.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.27.1...v0.28.0
[0.27.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.27.0...v0.27.1
[0.27.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.26.0...v0.27.0
[0.26.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.25.0...v0.26.0
[0.25.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.24.0...v0.25.0
[0.24.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.23.0...v0.24.0
[0.23.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.22.0...v0.23.0
[0.22.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.21.1...v0.22.0
[0.21.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.21.0...v0.21.1
[0.21.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.20.1...v0.21.0
[0.20.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.19.2...v0.20.0
[0.19.2]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.19.1...v0.19.2
[0.19.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.19.0...v0.19.1
[0.19.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.11.1...v0.12.0
[0.11.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.11.0...v0.11.1
[0.11.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.8.2...v0.9.0
[0.8.2]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.6.1...v0.7.0
[0.6.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.4.3...v0.5.0
[0.4.3]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.4.2...v0.4.3
[0.4.2]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/arango-solutions-org/r2g-arango/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/arango-solutions-org/r2g-arango/releases/tag/v0.2.0
