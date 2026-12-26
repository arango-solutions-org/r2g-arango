# Contributing to r2g

Thanks for your interest in improving `r2g`. This document covers how to set
up a development environment, the conventions the project follows, and the
workflow for landing changes.

## Contributor License Agreement

We welcome bug fixes and patches from contributors outside Arango. Before we can
accept a pull request, you must have signed the applicable agreement:

- [Individual Contributor License Agreement](https://arango.ai/contributor-license)
- [Corporate Contributor License Agreement](https://arango.ai/corporate-cla), if you
  contribute on behalf of your employer

These are the same agreements as for ArangoDB itself. To sign, fill in and sign the
agreement, then email a scan of it as a PDF to
[cla@arangodb.com](mailto:cla@arangodb.com). The agreement itself lists the fax and
postal alternatives. Sign before you open the pull request, and mention in the pull
request that you have sent it. We cannot merge a pull request from a contributor who
has not signed.

## Code of Conduct

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). By
participating you agree to uphold its terms. Report unacceptable behaviour
to the maintainers (see [SECURITY.md](SECURITY.md) for the contact channel).

## Ways to contribute

- **Report a bug** — open an issue using the *Bug report* template. Include
  the smallest reproduction you can; CLI invocations, schema fragments, and
  stack traces are gold.
- **Request a feature** — open an issue using the *Feature request*
  template. Explain the use case before the proposed implementation.
- **Improve documentation** — typo fixes, clearer examples, and additional
  walk-throughs are very welcome.
- **Send a pull request** — see the workflow below.

## Development setup

Requirements:

- Python 3.10+
- Optional: Docker (for integration tests against PostgreSQL / MySQL / SQL Server / ClickHouse + ArangoDB)

```bash
git clone https://github.com/arango-solutions-org/r2g-arango.git
cd r2g-arango
python -m venv .venv && source .venv/bin/activate
pip install -e ".[test,dev,ui]"
```

Optional extras:

- `pip install -e ".[snowflake]"` — Snowflake source support.
- `pip install -e ".[kafka]"` — Kafka CDC consumer.
- `pip install -e ".[mcp]"` — MCP server for AI agent integration.
- `pip install -e ".[all,test,dev]"` — everything, as CI installs it. The unit suite needs this
  to import every connector. The README lists
  [all the extras](README.md#extras-matrix).

## Running tests

```bash
# Unit tests only (fast, no Docker needed)
pytest tests/ -m "not integration"

# Lint
ruff check src/ tests/

# Full suite, including integration tests
# Requires PostgreSQL / MySQL / SQL Server / ClickHouse + ArangoDB reachable per tests/integration/conftest.py
pytest tests/ -v

# Type checking
mypy src/r2g
```

`docker-compose.yml` provisions the integration-test backends (PostgreSQL,
MySQL, SQL Server, ClickHouse, ArangoDB). PostgreSQL and MySQL are seeded from
`docker/`; the SQL Server schema is seeded by the test fixture (the image has
no init-script hook):

```bash
docker compose up -d --wait        # start all five
PG_CONN=postgresql://r2g:r2g_test_2026@localhost:5432/northwind \
MYSQL_CONN=mysql://r2g:r2g_test_2026@localhost:3306/shop \
MSSQL_CONN='mssql://sa:r2g_Test_2026!@localhost:1433/shop' \
CLICKHOUSE_DSN=clickhouse://r2g:r2g_test_2026@localhost:8124/forge \
ARANGO_ENDPOINT=http://localhost:8540 ARANGO_PASSWORD=r2g_test_2026 \
  pytest tests/integration/ -m integration
docker compose down -v             # tear down + drop volumes
```

Integration tests skip automatically when a backend is unreachable, so the
default `pytest tests/ -m "not integration"` run needs no Docker.

The OpenMetadata catalog e2e (`tests/integration/test_openmetadata_e2e.py`) is
**not** part of `docker-compose.yml` — OpenMetadata's stack (server + DB +
search engine) is heavy and best started from its own
[official quickstart](https://docs.open-metadata.org/latest/quickstart). Point
the tests at it and they un-skip:

```bash
OPENMETADATA_ENDPOINT=http://localhost:8585 OPENMETADATA_TOKEN=<jwt> \
  pytest tests/integration/test_openmetadata_e2e.py -m integration
```

## Coding conventions

- **Style** — `ruff` enforces formatting and lint (`E`, `F`, `I`, `W`
  rule sets, 120-character line length, target Python 3.10).
- **Types** — public APIs are typed; new code should follow the same
  convention. `from __future__ import annotations` is used throughout.
- **Logging** — use `r2g.log.get_logger(__name__)` with structured kwargs,
  never `print` for runtime output.
- **CLI** — new commands go in `src/r2g/main.py` using Typer, or in a module of
  their own for a new group (`src/r2g/bundle_cli.py`); keep flags consistent with
  existing commands (long form preferred, `--kebab-case`).
- **Tests** — every new code path needs a unit test in `tests/`. Integration
  tests live under `tests/integration/` and are auto-marked.
- **Docs** — user-visible changes update `README.md` and, if scope or
  roadmap shifts, `docs/PRD.md`. Add a `CHANGELOG.md` entry under
  *Unreleased*.
- **Docs match the code** — `tests/test_docs_consistency.py` checks the commands,
  options, environment variables, extras, paths and links the documents name. A new
  command, extra or variable fails it until `README.md` covers it.
- **Diagrams** — a diagram in a document is a `mermaid` block or an image
  file, never a picture drawn with characters in a code block. An image
  file gets one italic sentence under it, as a paragraph of its own, as
  its caption. `tests/test_docs_diagrams.py` holds this; the diagrams that
  predate it are counted in `tests/docs_diagram_baseline.json`. Fix one and
  lower its count in the same pull request. The file holds counts, so
  review refuses what the test cannot see: a count raised, an entry added
  for anything but a document that moved, a new drawing that replaces an
  old one in the same document, and a block given a label instead of
  being redrawn.

## Pull request workflow

1. Fork the repo and create a topic branch (`git checkout -b my-change`).
2. Make focused commits with clear messages. Squash trivial fix-ups before
   review.
3. Run `ruff check src/ tests/` and `pytest tests/ -m "not integration"`
   locally. Both must pass.
4. Open a pull request against `main` using the PR template. Link any
   issues the change addresses.
5. CI runs lint, type checking, the unit-test matrix on Python 3.10 / 3.11 / 3.12,
   and the integration tests.
   Fix any failures before requesting review.
6. A maintainer will review. Expect a round or two of feedback; be ready
   to push follow-up commits to the same branch.

## Commit messages

Short, imperative subject (≤ 72 chars), followed by a blank line and a
body explaining *why* if it isn't obvious. Examples:

```
Add --since-column flag for incremental streaming

Allows callers to override the auto-detected timestamp column when
the source table has multiple plausible candidates.
```

## Reporting security issues

Do **not** open a public issue for security problems. See
[SECURITY.md](SECURITY.md).
