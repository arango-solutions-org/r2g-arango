# Code-Quality Remediation Plan

> Internal working doc, rewritten by the **2026-11-22** audit (`/code-quality-review`,
> six dimensions, against `main` at `b1f2a56`). It replaces the 2026-06-05 plan; items
> that audit left open are carried below with their current state.
> Baseline: **4022 passed, 2 skipped, 18 xfailed; 87% line coverage** on the unit suite
> (`pytest -m "not integration" --cov=r2g`), 181 integration tests deselected.
> **Updated 2026-12-26, after 0.23.0 (documentation audit; the code units were re-checked,
> not re-audited):** units 1–7, 9, 10, 18, 21, 23 and 24 are done; 8, 11, 12, 13 and 15 are
> partly done; 14, 16, 17, 19, 20, 22 and 25 are open. `file:line` references are as of
> `b1f2a56`, except in text dated later.

## How to read this plan

Each unit is one PR: one concern, reviewable in five minutes, reversible on its own,
green in isolation. **Test** means the unit lands with an assertion that fails without
its fix; **prose** means no assertion can catch it and the judgment is recorded here.
Units are numbered in the order they should land; dependencies are stated where they
exist.

---

## 1. Carried from the 2026-06-05 audit

| Item | State on 2026-11-22 |
|---|---|
| SSRF via target introspect / source snapshot — "revisit if a hosted or multi-tenant mode ships" | Revisited now that control-plane mode has shipped; see §2. Local mode is unchanged: connecting to user-chosen endpoints is the product. |
| LOW — rate limiting on expression compile/preview and `infer-fks?sample=true` | Still open; still deliberately not done for local mode (see §5). |
| LOW — preview-modal header/title not escaped | Fixed: the title (`textContent`), and in 0.12.0 the column names and cell tooltips (unit 5). |
| LOW — `~/.r2g` and DLQ files created with default permissions | Still open → unit 12. |
| LOW — `openProjectDatabase` opens a user-controlled endpoint | Still open, and it accepts any URL scheme → unit 12. |
| Python `_resolve_target` vs JS `_resolveProjectTarget` | The two agree. Retired as a duplication item; the Python copy moves to `CatalogManager` in unit 14 for a different reason. |
| Coverage: `main.py` 46%, `postgres.py` 51%, `mcp_server.py` 59%, `selective_reload.py` 67%, `ui/server.py` 73%, `dump_reader.py` 76%, `node_transformer.py` 77%, `pipeline.py` 78% | Now 69%, 69%, 74%, 67%, 84%, 90%, 79%, 80%; total 87%. No coverage-only unit (see §5). |
| PRD Phase 5g "Planned"; P5c.1.5 "Not started"; P5c.2.5 preview deferred; `r2g[…]` package name | Fixed. |
| README test count | Fixed in unit 9: the README no longer quotes a count. |
| README CLI table stops at `stream`; quick start omits `--source` | Fixed; unit 9's test holds it. |
| README tree lists deleted `transformers/converter.py`; diagram and prerequisites PostgreSQL-only | Fixed in unit 9. |
| CDC section missing `--temporal` / `--ttl-seconds` / `--smart-field` | Mostly fixed; the CDC examples still omit the last two. |
| `PLAN-mapping-ui-catalog-reingest.md` stale | Retired: it carries an ARCHIVED banner. |

---

## 2. Security

Five findings with a concrete exploit path were reproduced by execution, fixed through a
temporary private fork, and released in **0.12.0** (2026-11-24; merged as `80dee8a`).
They are units 1–5 below. The CHANGELOG's 0.12.0 Security section is their record: the
draft advisories were closed without being published, since r2g is pre-1.0 with no
known outside users.

Hardening without a current exploit path is unit 12.

**Verified clean (2026-11-22, by execution unless noted):** table preview (hostile names
get 404 / an error; `preview_table_rows` uses `sql.Identifier`); Forge DDL (hostile
names refused by the naming round-trip); Snowflake streams/CDC SQL quoting and
connection-error scrubbing; AQL in CDC resync, the temporal applier and selective reload
(bind variables); `shlex.quote` on every arangoimport command argument; no
`eval`/`exec`/`subprocess`/`shell=True`/`pickle`/`yaml.load` in `src`; `catalog.json`
and `secret.key` written 0600; cross-site POST with a JSON body answers 422 (one with no body went through until
0.12.0's `Origin` check, unit 4); under a control
plane another project's routes answer 404, unknown non-GET routes are refused, the MCP
server refuses to start, `suggest-ontology` sampling is refused; API responses redact
source, target and catalog credentials; CI uses `pull_request`, not
`pull_request_target`; release publishes through OIDC trusted publishing.

---

## 3. Units, in landing order

### A. Security fixes — done in 0.12.0

Each landed with tests that fail without its fix, after six independent reviews.

1. **Source identifiers are quoted in every generated query** (SQL injection through
   table and column names), and the dump commands and `generate-csv-import` refuse a
   table name that would leave their directory.
2. **Names stay inside their comments and strings** in generated arangoimport scripts,
   R2RML mappings and the Rego stub.
3. **Under a control plane, a project's target is bound at creation** (PRD P14.18,
   `r2g target add [--project]`). The sensitive-field gate covers field expressions,
   migrations and keys, and a context that opens no project sees nothing.
4. **An open Studio answers only requests addressed to a local name** and takes changes
   only from its own origin (`R2G_ALLOWED_HOSTS` adds names).
5. **The Studio escapes a source's names and data** in the table preview, the table
   panel and the expression chips.

### B. Small correctness fixes (independent of each other)

6. **`r2g secrets init|status` use the catalog's directory** — done in #110 (0.12.0).
   Both hardwired `Path.home()/".r2g"` while the catalog reads
   `<catalog_dir>/secret.key`, honouring `R2G_CATALOG_DIR`, so under that variable
   `status` reported the wrong file and `init` wrote a second key the catalog never
   read. They now share `default_catalog_dir()`.
7. **CSV-direct import script honours `key_separator`** — done in #111 (0.12.0). It
   joined composite keys with a hardcoded `_` where the transformers use the mapping's
   separator, so a non-default separator gave bulk CSV loads keys that streaming and
   CDC never produce.
8. **Small surface fixes, one PR each:**
   - Studio table preview does not expand `$VAR` connection strings — done in 0.22.0.
   - `transform-all` / `transform-nodes` / `transform-edges` ignore `graph_layout: lpg`
     (`main.py:271,395,415,827`) and write property-graph keys an LPG load would not;
     refuse LPG there, as `generators/arangoimport.py` does. *Test.*
   - `kafka-start` (`main.py:1915-1924`) and `project create` (`main.py:3657-3658`)
     lack the `ARANGO_*` `envvar=` every other Arango option has. *Test* (walk the Typer
     app; every Arango option declares its env var).
   - `LoadRequest` (`ui/server.py:2383-2384`) has no bounds on `workers` / `batch_size`;
     only the browser enforces 1–16 and ≥100. *Test.*
   - `FastAPI(version="0.1.0")` (`ui/server.py:232`) → `r2g.__version__`. *Test.*
   - `.env.example`'s placeholders, once copied to `.env`, override the integration
     conftest's compose defaults and skip the integration suite. The file now says so and
     lists the compose values; there is no test.
   - Resolved, then split in 0.22.0: an LLM key is read by `security.resolve_env_ref`, a
     catalog token by `env_refs.resolve_token`, which reads `$NAME` or `${NAME}` only if
     `R2G_ENV_REFS` lists it.
   - `update_source` does not normalise the source type (`catalog.py:543`) and
     `cdc-start` refuses a stored `postgres` alias (`main.py:2253`) → `is_postgresql()`.
     *Test.* Low.

### C. Documentation and PRD guards (each lands with the fixes its test demands)

9. **`tests/test_docs_consistency.py`** — done 2026-12-26. It checks, against what defines
   them: every fenced `r2g` command in the guides; the README's command tables (every
   command listed, every option real); the environment variables the code reads; the
   extras table; the project tree; quoted RSA versions; and links between documents. The
   internal plans' banners that quoted an RSA band no longer do; no test reads them.
10. **`tests/test_prd_shape.py`** — done 2026-12-26, with the PRD formatting it demanded:
    five blank lines split the Phase 13 and history tables, and P8.9's status had no
    column. It checks headers, cell counts, unique markers, that markers cited in `src/`
    and `tests/` resolve, and that cited lines exist. Whether a cited line still holds what
    the row says stays with `check_evidence.py`, in `/prd-sync`.
11. **The sensitivity gate on every load path.** The README now says, path by path, which
    loads leave sensitive fields out. The code side is open as drift gap P9.5: `stream`,
    `selective-reload` and the MCP server's `start_load` have no gate, and `cdc-start` and
    `kafka-start` gate only with `--govern`.

### D. Hardening (one PR)

12. Hardening batch, *test* where noted: DLQ files and the catalog directory created
    0700/0600 (`dlq.py:23,40`, `catalog.py:306`, `governed.keep_version`) *test*;
    `openProjectDatabase` (`index.html:2487-2491`) accepts only `http(s):` *test*;
    MCP `validate_mapping` / `diff_mappings` / `create_project` read any
    path and echo content in validation errors — jail them like `_jailed_save_path`
    *test*; gitignore `*.p8`, `*.pem`, `*.key`, `secret.key`, `catalog.json` *test*;
    constant-time bearer comparison (`ui/server.py:279`); CI `permissions:` block and
    SHA-pinned actions; delete or bind-parameterise the uncalled
    `temporal/queries.py:43-47`. (The `scrub_dsn_credentials` gaps listed here were closed
    in 0.22.0.)

### E. Consolidations that need design (ordered after the PRs that touch the same code)

13. **One `_key` rule for bulk, streaming and CDC.** The rule is now written once
    (`keys.row_key`, #108, 0.12.0), but its inputs still differ: bulk receives psycopg's typed values,
    CDC the decoder's text. For a numeric + `timestamptz` primary key the same row gets
    `1.50_2020-01-01%2000:00:00+00:00` from bulk and `1.5_2020-01-01%2000:00:00+00`
    from CDC (executed with each path's input types; not yet against a live
    replication slot), so a CDC delete misses and an update duplicates. Canonicalise
    on the CDC side so existing graphs keep their keys. *Test.*
14. **MCP `start_load` shares the Studio's load orchestration.** `mcp_server.py:676-741`
    ignores the project's linked target and credentials, and skips `validate_config`,
    the sensitivity gate and the DLQ, all of which the Studio load applies
    (`ui/server.py:1881-2019`). Move `_resolve_target` (`ui/server.py:309`) to
    `CatalogManager.resolve_target` and share one load function, keeping 0.12.0's
    control-plane checks (target binding, the gate on migrations, the key check).
    *Test.* **After PR #106**, which edits these functions.
15. **The Snowflake URL parser moves to RSA.** r2g's (`connectors/snowflake.py:382`) and
    RSA's (`connectors/snowflake.py:463`) have drifted both ways: r2g refuses
    `authenticator=externalbrowser` without a password and validates `include_views`;
    RSA accepts the first and ignores the second. `suggest-keys` uses RSA's, snapshot /
    stream / cdc-start use r2g's, so an SSO source passes one and fails the other.
    (RSA's `_safe_connection_error` scrubs URLs since RSA 0.16.) **RSA work first**,
    then r2g imports it. *Test* (differential, both parsers on the same URLs) until then.

### F. Judgment calls (no unit until decided)

16. `generate-import --on-duplicate` defaults to `ignore` (`main.py:457`); the library,
    `generate-csv-import`, `stream`, `selective-reload` and the Studio default to
    `replace`. Align, or document why.
17. The CLI and the MCP server require a database name (2026-12-26; they defaulted to
    `_system`). Still defaulting to it: the Studio API's project and target requests
    (`ui/server.py`: `ProjectCreateRequest`, `TargetCreateRequest`), whose loads the Studio
    refuses, and the library (`CatalogManager`, `ArangoWriter`, the script generators).
    Undecided: whether the CLI and MCP refuse `_system` when it is named, as the Studio does.
18. Repository URLs name `arango-solutions-org/r2g-arango` — done in 0.20.0 (#196); the
    issue templates and marketing pages followed on 2026-12-26.
19. `CHANGELOG.md:81` says 0.11.1 needs Polars ≥1.41.1; `pyproject.toml:55` allows
    `polars>=1.0.0`. Raise the floor (a dependency move) or reword.
20. **PRD restructuring.** The 2026-12-26 audit re-checked the stale prose below and
    proposed a patch for each item through `/prd-sync`; they await a decision. Line
    numbers and sizes are from 2026-11-22; the file is now 1,302 lines and 336k characters:
    - stale status prose, proposed via `/prd-sync` as `OUTDATED-PRD` patches, not
      edited directly: header Version 0.1.0 and Status cell (`:8,10`), roadmap overview
      stopping at Phase 6 (`:86`), §6 "P6.7, planned" against row P6.7 Done
      (`:1205` vs `:202`), Phase 12 heading "P12.1 shipped" (`:1041`), superseded
      single-label text in P13.3 (`:1113`), encryption "AES-256 or OS keychain"
      (`:271`) against Fernet (`:186,353`), the reference to `PRD-gemini.md` /
      `PRD-notebooklm.md`, which are not in the repository (`:1280`). P14.15's
      release (0.11.1, not the 0.12.0 the release commit stamped) is corrected in
      PR #104;
    - one Status cell per requirement from a fixed list — 62 rows have none
      (P5.1–8, P5d.1–5, P8.1–8, P9.1–9, P10.1–8, P11.1–10, P12.2–8), and P12.7 still
      says "due 2026-07-24";
    - bloat: the file is 1,280 lines but 259k characters (longest line 5,728). The
      Document history (`:1213-1280`, 46k characters) repeats `CHANGELOG.md`; phasing
      and research narrative (~28k characters at `:550-587, 688-740, 779-823, 855-930,
      998-1022, 1145-1153`) belongs in the matching plans. Then add a size budget in
      characters to unit 10's test;
    - split the omnibus rows (P6.16, P12.1, P6.4, P12.12, P12.13) into child markers,
      updating code citations and the drift ledger together.

### G. Follow-ups from the security work (0.12.0)

21. **The Studio's `hash` and `tokenize` masks load** — done. `validate_config` refused
    `MD5`/`SHA512`, which only ArangoDB evaluated, so neither mask could be loaded; r2g now
    evaluates both with ArangoDB's digests (an integration test compares them).
22. **Keys built from sensitive columns are refused, not hidden.** Under a control
    plane, 0.12.0 refuses a load that would write a sensitive column into a key; the
    remedy is a key overlay. Hashing such keys (a keyed hash, so the graph stays
    joinable) would let those loads through, but every key builder must agree: bulk,
    streaming, CDC, and the CSV-direct scripts, which build keys inside `arangoimport`.
    Design first: #126.
23. **A migration is checked on everything its reloads rewrite** — done (#124). Its
    policy items named only what changed, while a reload rewrote the starting table's
    documents and other edges, and dropped edge collections other tables share.
24. **The key check refuses more than it must** — done. Under a control plane, a dry
    run was checked even though it writes no key, and a migration checked the whole
    mapping, so a sensitive-key table the migration left out blocked an unrelated
    reload. Applied loads still check every included table. Applied migrations now use
    unit 23's reload-table write set and refuse only when a reload would write the
    sensitive key.

---

### H. Found by the 2026-12-26 documentation audit

25. **A join table mapped as an edge collection loads nothing.** The Studio can switch a join
    table's collection to an edge collection. The loaders write only `document` collections
    and the mapping's `edges`, and `EdgeTransformer.for_join_table` has no caller, so the
    table's rows are skipped and `validate-config` calls the mapping valid (run with
    `transform-all`; `stream` by reading). Load it through `for_join_table`, or refuse the
    mapping until that exists. Drift gap P5e.3.3. *Test.* **First of the open units: it
    loses data without an error.**

## 4. Belongs elsewhere

- **relational-schema-analyzer:** unit 15 (Snowflake URL parser, authenticator policy,
  `include_views`, URL scrubbing in `_safe_connection_error`).
- **argos** (the control-plane deployment): unit 3 needs `r2g target add --project` for
  its seeded project, and its maintainers have been told. Unit 6 changes where `secrets`
  looks under `R2G_CATALOG_DIR`, which that deployment sets.
- **contextual-data-fabric** pins r2g only as the Forge generator, which 0.12.0 did not
  change.

## 5. Deliberately not proposed

- **SSRF blocking in local mode** — connecting to the endpoint the user names is the
  product.
- **Rate limiting** — the Studio is a local tool; revisit if a shared control-plane
  deployment needs it.
- **Importing RSA's byte-identical copies** (`topo_sort.py`, `naming.py`, the MySQL and
  SQL Server URL parsers, three CSV helpers) — none has drifted (a 38,198-word
  differential on `naming` found 0 mismatches); swapping them is churn until one does.
- **A coverage-only push** — 87% clears the 80% gate. `main.py` (69%) is the one large
  gap, and units 6, 8 and 9 add tests exactly where this audit found defects in it.
- **Marketing copies** of the supported-engine list (`docs/marketing/`).
- **147 PRD markers never cited in code** — informational; citing is not required.
