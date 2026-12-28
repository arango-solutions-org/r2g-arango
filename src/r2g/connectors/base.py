"""Abstraction over relational source connectors.

R2G started as a PostgreSQL-only tool; `PostgresConnector` was the single
concrete implementation with a hand-rolled constructor signature. PRD
Phase 6 (Snowflake) calls out an explicit "source abstraction layer"
(P6.5) so the schema-reader, dump, and streaming paths can accept other
relational sources behind a common interface.

Shared vs. local
----------------

The source-agnostic *helpers* were extracted to ``relational-schema-analyzer``
(RSA) and are byte-identical there, so r2g imports the single shared definitions
rather than duplicating them:

- `expand_env_vars`, `normalize_source_type`, `is_postgresql` / `is_mysql` /
  `is_sqlserver`, `serialize_rows` — the source-type/credential helpers used
  across the CLI, UI, and MCP paths.

What stays **local to r2g** (and why):

- `SourceConnector` — the structural `Protocol` every connector satisfies
  (introspect via :meth:`~SourceConnector.get_schema`, bulk-read via
  :meth:`~SourceConnector.open_session`). Kept local because its
  :meth:`~SourceConnector.get_schema` is typed to r2g's ``Schema`` subclass (RSA's
  identical protocol returns the ``PhysicalSchema`` base), which r2g's callers
  (snapshotting, classification annotate, schema diff) rely on.
- `SUPPORTED_SOURCE_TYPES` — r2g's registry includes ``kafka`` (an r2g-only
  connector) and ``delta`` (a root of Delta Lake tables, read only by change
  capture so far), and omits RSA's analysis-only ``duckdb`` / ``databricks`` sources.
- `create_source_connector` — the factory dispatches to r2g's concrete
  connectors (including ``kafka``) and their bulk-read sessions, which drive
  r2g's data-migration path and are intentionally kept local (see
  ``docs/internal/DESIGN-rsa-compat-layer.md``, Stage 2 close-out).
"""

from __future__ import annotations

import csv
import re
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

# Source-agnostic helpers are shared with RSA (byte-identical; verified by the
# connector test suite). Re-exported here so the historical
# ``from r2g.connectors.base import ...`` import path is unchanged.
from relational_schema_analyzer.connectors.base import is_mysql as is_mysql
from relational_schema_analyzer.connectors.base import is_postgresql as is_postgresql
from relational_schema_analyzer.connectors.base import is_sqlserver as is_sqlserver
from relational_schema_analyzer.connectors.base import normalize_source_type as normalize_source_type
from relational_schema_analyzer.connectors.base import serialize_rows as serialize_rows

from r2g.connectors.session import SourceSession

# r2g's own, not relational-schema-analyzer's, which reads any variable (GHSA-x2gx-2jrj-249f).
from r2g.env_refs import EnvRefError
from r2g.env_refs import expand_env_vars as expand_env_vars
from r2g.types import Schema


@runtime_checkable
class SourceConnector(Protocol):
    """Structural interface every R2G source connector must satisfy.

    Identical in shape to ``relational_schema_analyzer.connectors.base.SourceConnector``
    but kept local so :meth:`get_schema` is typed to r2g's ``Schema`` subclass
    (whose byte-stable serialization the snapshot/catalog paths depend on) rather
    than RSA's ``PhysicalSchema`` base.
    """

    connection_string: str
    schema_name: str

    def get_schema(self) -> Schema:
        """Introspect the upstream source and return a populated :class:`Schema`."""
        ...

    def open_session(self) -> SourceSession:
        """Open a bulk-read session with consistent-snapshot semantics.

        Each call returns a fresh session; callers are expected to call
        :meth:`SourceSession.close` when done. Parallel workers each
        obtain their own session so they do not contend for a single
        cursor.
        """
        ...


def quote_double(name: str) -> str:
    """Quote an identifier with double quotes, doubling any embedded double quote.

    The ANSI form PostgreSQL and Snowflake share. Table and column names reach
    queries from introspection, so the source decides them: a name like
    ``x"; DROP TABLE t; --`` must stay one identifier, never end it.
    """
    return '"' + name.replace('"', '""') + '"'


def quote_backtick(name: str) -> str:
    """Quote a ClickHouse identifier with backticks, escaping ``\\`` and the backtick.

    ClickHouse reads backslash escapes inside a quoted identifier, so the backslash
    is escaped first; otherwise a name ending in ``\\`` would escape the closing quote.
    """
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def execute_since(
    cur: Any,
    select_from: str,
    quote: Callable[[str], str],
    since_column: str | None,
    since_value: str | None,
) -> None:
    """Run ``select_from``, keeping only rows whose ``since_column`` is at least ``since_value``.

    With no column or no value the query runs unfiltered and without parameters, as before.
    """
    if since_column and since_value is not None:
        cur.execute(f"{select_from} WHERE {quote(since_column)} >= %s", (since_value,))  # noqa: S608
    else:
        cur.execute(select_from)


def fetch_in_batches(cur: Any, size: int) -> Iterator[Any]:
    """Yield a cursor's rows, fetched ``size`` at a time (at least one)."""
    size = max(1, size)
    while rows := cur.fetchmany(size):
        yield from rows


def check_null_marker(marker: str, delimiter: str = ",") -> str:
    """``marker`` if a CSV dump can write it for NULL and a reader can find it again.

    A reader compares it with the whole field, so it must be written as it stands:
    printable ASCII, with nothing CSV would quote or an editor would trim. An empty
    marker is the default dump, where NULL and an empty string can look alike.
    """
    if (
        not marker
        or marker != marker.strip()
        or not (marker.isascii() and marker.isprintable())
        or '"' in marker
        or "," in marker
        or delimiter in marker
    ):
        raise ValueError(
            f"{marker!r} cannot stand for NULL in a CSV dump: use printable ASCII text with "
            "no comma, double quote or surrounding space, such as __NULL__"
        )
    return marker


def marker_in_data(out_path: Path, marker: str) -> ValueError:
    """The refusal of a table that holds ``marker`` as text; removes the dump it was found in.

    The import tool compares fields after unquoting, so that text would load as null.
    """
    out_path.unlink(missing_ok=True)
    return ValueError(
        f"table {out_path.stem} holds the text {marker!r} itself, which would load as NULL; "
        "no file was written for it. Choose another null marker for the whole dump."
    )


def refuse_marker_in_copy(out_path: Path, marker: str) -> None:
    """Refuse a PostgreSQL ``COPY ... CSV`` file in which a value equals ``marker``.

    ``COPY`` writes NULL as the bare marker and quotes a value that equals it. A quote
    inside a quoted field is always doubled, so ``"marker"`` between separators or line
    ends can only be such a value, on any line of a field that spans several.
    """
    quoted = b'"' + marker.encode("ascii") + b'"'
    field = re.compile(rb"(?:^|,)" + re.escape(quoted) + rb"(?:,|\r?\n?$)")
    with out_path.open("rb") as f:
        found = any(quoted in line and field.search(line) for line in f)
    if found:
        raise marker_in_data(out_path, marker)


def csv_fields(row: Iterable[Any], null: str, out_path: Path) -> list[Any]:
    """``row`` with NULL as ``null``; a value whose text is a non-empty ``null`` is refused."""
    values = list(row)
    if null and any(v is not None and str(v) == null for v in values):
        raise marker_in_data(out_path, null)
    return [null if v is None else v for v in values]


def write_rows_csv(
    out_path: Path,
    columns: list[str],
    rows: Iterable[Any],
    *,
    header: bool = True,
    null_value: str | None = None,
) -> int:
    """Write ``rows`` to ``out_path`` as CSV and return how many were written.

    NULL becomes an empty field, or ``null_value`` where one is given; a value whose
    text is ``null_value`` is then refused. Lines end in ``\\n``; the parent directory
    is created.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    null = "" if null_value is None else check_null_marker(null_value)
    total = 0
    with out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        if header:
            writer.writerow(columns)
        for row in rows:
            writer.writerow(csv_fields(row, null, out_path))
            total += 1
    return total


def table_output_file(out_dir: Path, table: str, suffix: str = ".csv") -> Path:
    """The file a dump of ``table`` is written to, refusing names that leave ``out_dir``.

    Table names come from the source, so a name such as ``../../x`` would otherwise
    write outside the directory the operator chose.
    """
    if not table or table in (".", "..") or any(c in table for c in ("/", "\\", "\0")):
        raise ValueError(f"table name {table!r} cannot be used as a file name")
    return Path(out_dir) / f"{table}{suffix}"


SUPPORTED_SOURCE_TYPES: tuple[str, ...] = (
    "postgresql",
    "mysql",
    "sqlserver",
    "snowflake",
    "clickhouse",
    "csv",
    "kafka",
    "delta",
)

#: The catalog source type for Delta Lake tables under one root (r2g-arango#145).
DELTA_SOURCE_TYPE = "delta"


class SourceNotLoadable(ValueError):
    """The source type is registered, but nothing can be loaded or introspected from it yet."""


def require_connection_string(connection_string: str | None, source_type: str | None) -> None:
    """Refuse an empty connection string with the reason.

    An offline source (``source add --offline``) is stored with no connection
    string. Anything that would read from it directly fails here, naming why,
    instead of inside a database driver.
    """
    if not (connection_string or "").strip():
        raise ValueError(
            f"This {source_type or 'source'} source has no connection string. A source "
            "registered with --offline has no connection: its snapshots are read from a "
            "schema file, and nothing can be read from it directly."
        )


def create_source_connector(
    source_type: str,
    connection_string: str,
    schema_name: str = "public",
    *,
    source_params: dict | None = None,
) -> SourceConnector:
    """Return a connector matching ``source_type``.

    Concrete classes are imported lazily so that users who never touch a
    given source type do not pay for its optional dependency. Unknown /
    unsupported types raise :class:`ValueError`; missing optional deps
    raise :class:`ImportError` with a pip-install hint.

    ``source_params`` carries type-specific configuration (e.g. CSV
    ``delimiter`` / ``has_header`` / ``null_values``, Kafka ``schema_registry_url`` /
    ``topic``). Snowflake accepts ``include_views`` so curated mappings can
    reconcile view-backed entities without hiding the setting in a URL.
    PostgreSQL ignores it.

    A ``delta`` source raises :class:`SourceNotLoadable`: only change capture reads it.
    """
    try:
        return _create_source_connector(
            source_type, connection_string, schema_name, source_params=source_params
        )
    except (SourceNotLoadable, EnvRefError):  # neither repeats a value
        raise
    except ValueError as e:
        # A connector parses its connection string as it is built (a URL's port, say), and
        # Python's parser repeats what it cannot read: a mistyped password would reach the
        # message, the log and the Studio's and MCP's error responses.
        from r2g.security import redact, secrets_in

        conn = connection_string or ""
        raise ValueError(redact(str(e), secrets_in(
            conn, expand_env_vars(conn), source_type=normalize_source_type(source_type),
        ))) from None


def _create_source_connector(
    source_type: str,
    connection_string: str,
    schema_name: str = "public",
    *,
    source_params: dict | None = None,
) -> SourceConnector:

    key = normalize_source_type(source_type)
    params = source_params or {}
    if key == DELTA_SOURCE_TYPE:
        raise SourceNotLoadable(
            "A delta source is read only by `r2g cdc-start --source`, which keeps a copy "
            "current from its tables' change data feed. Reading its schema and loading or "
            "dumping its tables are not built yet (r2g-arango#145)."
        )
    require_connection_string(connection_string, key)
    # Resolve the $VAR / ${VAR} references R2G_ENV_REFS lists, so the
    # catalog never has to store secrets and imported sources connect cleanly.
    connection_string = expand_env_vars(connection_string)
    if key == "postgresql":
        from r2g.connectors.postgres import PostgresConnector

        return PostgresConnector(connection_string, schema_name=schema_name)
    if key == "mysql":
        from r2g.connectors.mysql import MySQLConnector

        return MySQLConnector(connection_string, schema_name=schema_name)
    if key == "sqlserver":
        from r2g.connectors.mssql import SQLServerConnector

        return SQLServerConnector(connection_string, schema_name=schema_name)
    if key == "snowflake":
        from r2g.connectors.snowflake import SnowflakeConnector

        include_views = params.get("include_views")
        return SnowflakeConnector(
            connection_string,
            schema_name=schema_name,
            include_views=(
                bool(include_views) if include_views is not None else None
            ),
        )
    if key == "clickhouse":
        from r2g.connectors.clickhouse import ClickHouseConnector

        return ClickHouseConnector(connection_string, schema_name=schema_name)
    if key == "csv":
        from r2g.connectors.csv_source import CsvConnector, null_values_param

        return CsvConnector(
            connection_string,
            schema_name=schema_name,
            delimiter=params.get("delimiter", ","),
            has_header=bool(params.get("has_header", True)),
            null_values=null_values_param(params),
        )
    if key == "kafka":
        from r2g.connectors.kafka_source import KafkaConnector

        return KafkaConnector(
            connection_string,
            schema_registry_url=params.get("schema_registry_url", ""),
            topic=params.get("topic", ""),
            subject=params.get("subject"),
            schema_name=schema_name,
        )
    raise ValueError(
        f"Unsupported source type '{source_type}'. "
        f"Expected one of: {', '.join(SUPPORTED_SOURCE_TYPES)}."
    )
