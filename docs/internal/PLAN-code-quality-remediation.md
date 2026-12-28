# Code-Quality Remediation Plan

> Internal working doc, rewritten by the **2026-12-26** audit (`/code-quality-review`, six
> dimensions, against `main` at `9e22eb3`, release 0.23.0). It replaces the 2026-11-22 plan.
> Baseline: **6436 passed, 3 skipped, 18 xfailed; 92% line coverage** on the unit suite
> (`pytest -m "not integration" --cov=r2g`); ruff and mypy clean.
> `file:line` references are as of `9e22eb3`.
>
> **Updated 2026-12-28** at 0.25.0 (`20f002e`): groups 1 and 2 are done and released, and parts of
> units 12 and 20 with them. Unit suite there: 7027 passed, 3 skipped, 18 xfailed; 93% line coverage.

## How to read this plan

Each unit is one PR: one concern, reviewable in five minutes, reversible on its own, green
in isolation. **Test** means the unit lands with an assertion that fails without its fix;
**prose** means the judgment is recorded here because no assertion can catch it. Unit numbers
are stable across audits (new ones start at 26); §1 gives the landing order.

"Run" means the defect was reproduced by execution during the audit; "read" means it was
found by reading and still needs a reproduction.

---

## 1. Landing order

| Order | Units | Why here |
|---|---|---|
| 1 | 26 | Security fixes. **Merged 2026-12-27** (#254), released in 0.25.0 |
| 2 | 27, 28, 13, 25 | Data is lost or wrong and nothing reports it. **All merged 2026-12-26** and released in 0.24.0: 27 (#236, #237), 28 (#235), 13 (#239), 25 (#238) |
| 3 | 14, 11, 29, 40 | Loads that skip the project's own rules. 14 creates the shared load service that 11 then puts the gate in |
| 4 | 31, 30 | 31 before 30: comparing every mapping field plans more reloads, and those must refuse a layout they cannot handle |
| 5 | 32, 33, 34, 35 | Small and independent; any order |
| 6 | 36, 12, 37 | Capture consistency, hardening, leftover docs |
| 7 | 20 | PRD restructuring, after PR #114, which edits 11 PRD rows |

Units 15 and 22 wait on work elsewhere (§3). Units 17, 38 and 39 are decisions (§4).

---

## 2. Units

### A. Security

26. **The audit's security findings** (fixed by #254, merged 2026-12-27, released in 0.25.0). The
    CHANGELOG's Security section for 0.25.0 is the record of what was wrong and what to do after
    upgrading. This repository is public, so a security finding is not described here before its
    fix ships. *Test.* Unanchored readers tried to bypass the fixes before release.

### B. Silent data loss

27. **PostgreSQL capture corrupts values that `test_decoding` writes specially** (fixed by #236
    and #237, merged 2026-12-26; found at `cdc/parsers.py:117,148`). Run, against PostgreSQL 16
    and ArangoDB 3.12:
    - updating any column of a row with a large out-of-line (TOAST) value replaces that
      value with the text `unchanged-toast-datum`;
    - an array column's update is stored as the text `]:'{a,b}'`, because the parser ends
      the type at the first `]` of `text[]`.

    The marker is an unquoted token, so it can be told from real text. A column the source did
    not send must be left as it is in the document, or taken from the old row when the table
    has `REPLICA IDENTITY FULL`; a whole-document replace cannot do that. #237 keeps the stored
    value, for `wal2json` and Kafka too. A field expression that reads such a column keeps its
    stored value as well; if it also reads other columns, the log says that value may be out of
    date. *Test* (parser cases, plus an integration test for both plugins).
28. **One bad row loses the whole polled batch** (fixed by #235, merged 2026-12-26).
    `handle_event` caught `UnkeyableRowError` and counted it; `handle_transaction`
    (`cdc/handler.py:310`) did not. The PostgreSQL slot had already moved on, so every other
    change in the poll was gone, with `deltas_failed` still 0. Run: two unrelated committed
    transactions were lost. The Kafka consumer used the same path (read). Deltas are now built
    in one place for both. PRD P6.13 (a selected identity) and P3.1 (a primary key) state the
    rule. *Test.*
13. **One `_key` rule for bulk, streaming and CDC** (fixed by #239, merged 2026-12-26). The
    rule is written once (`keys.row_key`), but the values reaching it differ by path. Run,
    live: with a `numeric(10,2)` or `timestamptz` key, a CDC update after `stream` adds a
    second document and a delete removes nothing. `double precision`, fractional `timestamp`
    and `boolean` keys also differ between paths (run on each path's input types).
    `transform-all` differs from `stream` the same way. Canonicalise by column type in
    `keys.py`, to the form `stream` writes, for vertex keys and edge ends alike. Graphs already
    loaded with `transform-all`, or already updated by CDC, keep their old keys: the release
    note must say they need a reload. *Test* (every type, every path, equal keys).
25. **A join table mapped as an edge collection loads nothing** (fixed by #238, merged 2026-12-26). The Studio can switch a join
    table's collection to an edge collection. The loaders write only `document` collections
    and the mapping's `edges`, and `EdgeTransformer.for_join_table` has no caller, so the
    rows are skipped and `validate-config` calls the mapping valid (run with
    `transform-all`; `stream` read). Load it through `for_join_table`, or refuse the mapping
    until that exists. Drift gap P5e.3.3. *Test.* #238 refuses it on every load and leaves the
    exports alone, because contextual-data-fabric exports two tables this way on purpose.
    Whether to build the loading is still open.

### C. Loads and commands that skip the project's own settings

14. **MCP `start_load` shares the Studio's load.** `mcp_server.py:655` against
    `ui/server.py:2538-2770`. Run, on one project through both: MCP ignores the linked
    target's user and password, loads a column the Studio withholds,
    passes a MySQL URL as a PostgreSQL one, keeps no DLQ, and does not record the loaded
    mapping, so a later Studio migration compares against a stale one. Move target
    resolution, validation, the gate, the connector and the records into one load service;
    control-plane checks stay as Studio hooks. Endpoint comparison there should ignore a
    trailing slash, as the browser does (`ui/server.py:198`). *Test* (both surfaces hand the
    pipeline the same thing).
11. **The sensitivity gate on every load path** (drift gap P9.5). Value sampling follows the
    classifications on every path since 0.25.0; not every load does. On by default: the Studio
    and `r2g bundle`. Only with `--govern`: `cdc-start`, `kafka-start`. Never: `stream`,
    `selective-reload`, `transform-*`, the generated scripts, MCP `start_load`.
    `entitlements report` still tells its reader that a load leaves these fields out
    (`main.py:4672`). *Test* (each path, one classified column).
29. **`ontology suggest --apply` keeps the saved settings.** It rebuilds the mapping from the
    proposal and keeps only `source_schema` (`main.py:4996`). Run: a saved
    `exclude_fields: [ssn]` came back empty and `graph_layout: lpg` became `pg`, and the
    printed plan mentions neither. Carry collection settings over in `proposal_to_mapping`.
    Check the Studio's auto-map for the same loss. #200 is the same fault in
    `migrate-config`. *Test.*
30. **Migration sees every mapping change.** `diff_mappings` (`mapping_diff.py:427`) plans
    nothing for a new mask, extra labels, a layout change or soft delete, so
    `selective-reload` answers "No changes detected" (run). A Studio migration would then
    record the unapplied mask as loaded (read). Compare the remaining fields generically and
    reload, or report them as unhandled. *Test* (every output-affecting field yields an
    action).
31. **Refuse `graph_layout: lpg` where it is not handled.** `transform-*` and the script
    renderers write per-type collections with un-prefixed keys; `selective-reload` "drops"
    collections that do not exist and reports success (run). One `refuse_lpg()` called by
    all of them. *Test.*

40. **`stream` loads arrays of numbers, dates and UUIDs.** A `numeric[]`, `date[]`,
    `timestamptz[]` or `uuid[]` column stops the load with `not JSON serializable` (run, live).
    It fails loudly and loses nothing. Capture and `transform-all` already read such arrays, so
    choose one form for the elements across all three. *Test* (add them to the live
    all-types test that #239 added).

### D. Small and independent

32. **The Anthropic provider works again** (`llm/anthropic_provider.py:25,53`). Its default
    model is a Claude 3.5 Sonnet, retired 2025-10-28, and it always sends `temperature: 0`,
    which Claude 4.7 and later refuse, so choosing a current model fails too. Use a current
    model, send `temperature` only when set, and raise `max_tokens`. PRD P10.6 promises
    `temperature=0`, so it needs an `OUTDATED-PRD` patch. Check the OpenAI default at the
    same time. *Test* (no `temperature` in the payload unless configured).
33. **One default per setting.** `kafka-start` ignores `ARANGO_ENDPOINT`, `ARANGO_USER` and
    `ARANGO_PASSWORD`, `project create` ignores the endpoint one, and `bundle create` the database
    one (check whether that is deliberate: it asks for a database by design);
    `generate-import --on-duplicate` is `ignore` where every other path is `replace` (was
    unit 16); the default endpoint is `127.0.0.1` in three commands and `localhost` in the
    rest; the Studio reports version 0.1.0; `LoadRequest` accepts `workers=0` and
    `batch_size=0`. *Test* (drafted: walks the Typer app and the request models; 7
    assertions, all fail today).
34. **Raise the Polars floor to 1.41.1** (was unit 19). `pyproject.toml:55` allows 1.0.0. Run:
    with 1.20.0, reading any CSV source fails with `Invalid engine argument`. Add a CI job
    that installs the lowest allowed versions; nothing checks any floor today. *Test.*
35. **The New project form stops naming `~/.r2g`** (`ui/static/index.html:2568,2617`). Left
    blank, it sends that path, and the server imports a same-named project's mapping from
    there even when the catalog is elsewhere (run). Send nothing. *Test* (no `~/.r2g` in the
    page).

### E. Consistency, hardening, documentation

36. **Snowflake capture matches Delta's.** One table's unexpected error stops the others
    (`cdc/snowflake_streams.py:1081`; `delta_listener.py:464` carries on), and a view with
    `key_fields` is refused a resync that Delta allows (`:1004`). Move the per-table loop
    into `cdc/polled_capture.py`. The second may be deliberate: CHANGELOG records the refusal
    without a reason. *Test* (drafted).
12. **Hardening batch**, *test* where noted (DLQ files are 0600 since 0.25.0): DLQ and catalog
    directories 0700 (`dlq.py:23`, `catalog.py:379`) *test*; MCP `validate_mapping`, `diff_mappings` and
    `create_project` confined like `_jailed_save_path` *test*; gitignore `*.p8`, `*.pem`,
    `*.key`, `secret.key`, `catalog.json` *test*; constant-time bearer comparison
    (`ui/server.py:447`); a `permissions:` block in `ci.yml` and actions pinned by SHA,
    `release.yml` first; delete the uncalled `temporal/queries.py:43-47`.
37. **Documentation the 2026-12-26 refresh left.** The generated scripts need the database to
    exist: say so, or pass `--create-database`. `README.md:502` writes `orders_edges.jsonl`,
    but the script reads the edge collection's name. The README names the LPG layout four
    times without saying how to turn it on. CONTRIBUTING's main setup block cannot run the
    unit suite (no `psycopg`). MCP `add_source` omits `clickhouse` and `delta`
    (`mcp_server.py:126`). Merge into `tests/test_docs_consistency.py`: commands named in
    prose, install lines, MCP tool names, `.env.example` against the integration defaults.
20. **PRD restructuring.** 343k characters, up from 258k on 2026-11-22; the longest line is
    8,667. The stale status prose is corrected (#240, and three patches accepted 2026-12-28).
    What is left, lowest risk first:
    - move the Document history (46k) to `docs/internal/PRD-HISTORY.md`, verbatim;
    - move phasing and research narrative (about 19k) to the matching plans;
    - give all 55 rows without a status one, then split the omnibus rows (P6.16, P6.18–P6.22,
      P12.1, P12.12, P12.13, P6.4, P14.18), updating citations and the ledger together;
    - add a size budget to `tests/test_prd_shape.py`;
    - decide whether `file:line` evidence moves to the ledger. It is 24k characters, and 32
      of the 117 commits that touched the PRD since 2026-11-22 changed nothing else in it.

---

## 3. Belongs elsewhere, or waits

- **15, relational-schema-analyzer: the Snowflake URL parser.** r2g refuses
  `authenticator=externalbrowser` without a password and an invalid `include_views`; RSA
  accepts the first and ignores the second (run). `suggest-keys` uses both parsers. RSA work
  first, then r2g imports it. r2g's schema-diff type equality and CSV reader fixes belong
  there too.
- **22, #126:** a keyed hash for keys built from sensitive columns. Design first; unit 13
  changed the same function.
- **contextual-data-fabric** pins r2g only as the Forge generator; nothing here changes that.

## 4. Decisions

- **17. `_system` as the default database.** PRD line 191 says new targets do not default to
  it, and nothing does any more: the CLI and the MCP server (#242), the Studio API, the
  library and the Forge's loader scripts require a name. Decided 2026-12-26: the CLI and the
  MCP server also refuse `_system` when it is named, as Studio loads do.
- **38. A mapping without PostgreSQL.** The CLI has no way from another registered source to a
  schema file, so the Snowflake quick start goes through the Studio. Recommended:
  `generate-config --source NAME`.
- **39. Security policy against practice.** `SECURITY.md` promises a published advisory for
  each fix; the 0.12.0 and 0.22.0 ones were closed unpublished. Change one. Its private
  report link also needs private vulnerability reporting turned on for the organization
  repository; it was off on 2026-12-26.

## 5. Done since 2026-11-22

Units 1–7, 9, 10, 18, 21, 23 and 24. From unit 8: preview `$VAR` expansion. From unit 12: the
`scrub_dsn_credentials` gaps. `openProjectDatabase` is moot: the server masks a non-HTTP
endpoint and the page refuses the mask. Units 16 and 19 became parts of 33 and 34. Unit 8's
other bullets are in 31 and 33; its `update_source` alias item is dropped, as no caller in the
tree reaches it.

## 6. Deliberately not proposed

- **SSRF blocking and rate limiting in local mode** — connecting to the endpoint the user
  names is the product, and the Studio is a local tool.
- **Importing RSA's identical copies** (`topo_sort.py`, `naming.py`, the MySQL and SQL Server
  URL parsers) — a 73,194-word differential on `naming` found no mismatch.
- **A coverage-only push** — 93%. `bundle_runtime.py` (73%) is the lowest large module.
- **Small drift with no consequence yet** — `cdc-start --batch-size` means a fetch size for
  Snowflake and Delta; `project_exports.py:670` repeats the catalog-directory rule.

## 7. Not reached by this audit

`r2rml.py` against `csi.py`, and `curated_labels` against `ontology_import`; live Kafka,
Snowflake and Databricks; Debezium's default encodings of decimals and timestamps, which
`kafka-start` does not decode (read); the Studio in a browser; a dependency
vulnerability scan; the `file:line` citations whose search term is more than one word, which
were checked only mechanically.
