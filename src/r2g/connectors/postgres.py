"""PostgreSQL source connector.

Provides:

- :class:`PostgresConnector` — schema introspection (the original scope).
- :class:`PostgresSession` — the Phase 6 slice 3 bulk-read session
  (consistent-snapshot transaction, server-side cursor streaming,
  ``COPY TO STDOUT`` CSV export). Both the streaming pipeline and the
  ``source dump`` CLI now consume PG through this interface.

PG has two fast paths we care about:

1. ``SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`` — gives a
   point-in-time snapshot for the session's lifetime across every
   table read, matching what ``StreamingPipeline`` has required since
   day one.
2. ``COPY <table> TO STDOUT WITH CSV HEADER`` — 10-100x faster than
   row-by-row fetches for export. We route ``dump_table_to_csv``
   through it.
"""

from __future__ import annotations

import os
from collections import OrderedDict
from pathlib import Path
from typing import Any, Iterator, Optional

import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row

from r2g.connectors.base import check_null_marker, refuse_marker_in_copy
from r2g.env_refs import ENV_REFS_ENV, may_read
from r2g.security import connection_error, same_type_error, secrets_in
from r2g.types import Column, ForeignKey, Schema, Table


def copy_csv_sql(
    schema_name: str, table: str, *, header: bool = True, null_value: str | None = None
) -> sql.Composed:
    """``COPY ... TO STDOUT`` as CSV, writing NULL as ``null_value`` or an empty field.

    With a ``null_value``, follow it with
    :func:`r2g.connectors.base.refuse_marker_in_copy` on the file it wrote.
    """
    options: sql.Composable = sql.SQL("CSV HEADER" if header else "CSV")
    if null_value is not None:
        options = sql.SQL("{} NULL {}").format(options, sql.Literal(check_null_marker(null_value)))
    return sql.SQL("COPY {} TO STDOUT WITH {}").format(sql.Identifier(schema_name, table), options)


def _fk_dedupe_key(fk: ForeignKey) -> tuple:
    return (tuple(fk.columns), fk.foreign_table, tuple(fk.foreign_columns))


def annotate_partition_metadata(
    schema: Schema, partition_rows: list[dict[str, Any]]
) -> None:
    """Tag partitioned parents / children and roll child FKs up to the parent.

    *partition_rows* are rows of ``(table_name, is_partitioned, parent_name)``
    where ``parent_name`` is the *immediate* inheritance parent (or ``None``).
    PostgreSQL stores a partition's FK constraints on the child, not the
    partitioned parent, so to model the parent as one collection we union the
    declared FKs of every descendant onto the root parent (deduplicated). This
    also repairs partitions that are individually missing a constraint, since a
    sibling supplies the same FK definition.

    Pure and mutating: operates on the already-built ``schema`` in place so it
    can be unit-tested without a live database.
    """
    immediate_parent: dict[str, Optional[str]] = {}
    partitioned: set[str] = set()
    for row in partition_rows:
        name = row["table_name"]
        immediate_parent[name] = row.get("parent_name")
        if row.get("is_partitioned"):
            partitioned.add(name)

    def root_parent(name: str) -> Optional[str]:
        """Walk inheritance up to the top-level partitioned table."""
        seen: set[str] = set()
        cur = immediate_parent.get(name)
        root: Optional[str] = None
        while cur and cur not in seen:
            seen.add(cur)
            root = cur
            cur = immediate_parent.get(cur)
        return root

    # Classify every table, then aggregate child FKs onto each root parent.
    rolled_up: dict[str, list[ForeignKey]] = {}
    for name, table in schema.tables.items():
        table.is_partitioned = name in partitioned
        root = root_parent(name)
        # A table is a partition child only if it ultimately descends from a
        # partitioned parent (guards against plain table inheritance).
        if root is not None and root in partitioned:
            table.partition_of = root
            rolled_up.setdefault(root, []).extend(table.foreign_keys)

    for parent_name, child_fks in rolled_up.items():
        parent = schema.tables.get(parent_name)
        if parent is None:
            continue
        seen = {_fk_dedupe_key(fk) for fk in parent.foreign_keys}
        for fk in child_fks:
            key = _fk_dedupe_key(fk)
            if key not in seen:
                seen.add(key)
                parent.foreign_keys.append(fk)


#: What names a server in a PostgreSQL connection string.
_PG_SERVER_KEYS = frozenset({"host", "hostaddr", "port"})


class RefusedByR2g(psycopg.OperationalError):
    """r2g refused the connection string. The text repeats none of it, so it is not masked."""

    masked = True


def pg_connect(connection_string: str, **kwargs: Any) -> "psycopg.Connection[Any]":
    """``psycopg.connect``, except that a string without a password that names its own
    server is not given one meant for another.

    Whoever adds a source chooses the server, and libpq fills in a missing password from:

    - ``PGPASSWORD``: used only when ``R2G_ENV_REFS`` lists it.
    - a ``pg_service.conf`` service: a string that names both a service and a server is
      refused, and a service from ``PGSERVICE`` gives no password to a string's own server.
    - the password file: libpq looks a password up by ``host`` and sends it to
      ``hostaddr``, and ``passfile`` names any file, so a string with either is refused.

    An empty password makes libpq skip the first two and still read the operator's password
    file, by the host it connects to. An entry for any host (``*``) goes to any host.
    """
    try:
        given = psycopg.conninfo.conninfo_to_dict(connection_string)
    except psycopg.Error:
        return psycopg.connect(connection_string, **kwargs)  # refuses it in the same way
    env_password = os.environ.get("PGPASSWORD")
    withheld = False
    if not given.get("password"):  # an empty one still reads the password file
        own_server = bool(_PG_SERVER_KEYS & given.keys())
        if own_server and "service" in given:
            raise RefusedByR2g(
                "The connection string names both a service and a server (host, hostaddr or "
                "port), so the service's password could go to another server. Give one of "
                "them, or a password."
            )
        if by_address := sorted({"hostaddr", "passfile"} & given.keys()):
            raise RefusedByR2g(
                f"The connection string has no password and sets {' and '.join(by_address)}, so "
                "a password from a password file could go to another server. Give the password "
                "(it may be a $VAR), or connect by host alone. If the login needs no password "
                "(a client certificate, say), any text will do: password=unused."
            )
        withheld = bool(env_password) and not may_read("PGPASSWORD")
        if withheld:
            kwargs["password"] = ""
        elif own_server and os.environ.get("PGSERVICE"):
            kwargs["password"] = env_password or ""
    try:
        return psycopg.connect(connection_string, **kwargs)
    except psycopg.Error as err:
        if not withheld or "password" not in str(err):
            raise
        raise same_type_error(
            type(err)(f"{str(err).strip()} (PGPASSWORD is set but was not used: "
                      f"{ENV_REFS_ENV} does not list it)"),
            secrets_in(connection_string, source_type="postgresql"),
        ) from None


def preview_table_rows(
    connection_string: str,
    schema_name: str,
    table_name: str,
    limit: int,
) -> list[dict]:
    """Return up to ``limit`` rows from ``schema_name.table_name`` as JSON-safe dicts.

    Both identifiers are bound through psycopg's ``sql.Identifier`` so they are
    never string-interpolated into SQL. Callers MUST still validate
    ``table_name`` against a trusted schema snapshot first — this guards against
    quoting bugs, not against previewing an arbitrary table. Shared by the UI
    and MCP preview endpoints.
    """
    from r2g.connectors.base import require_connection_string, serialize_rows

    # An empty string would make psycopg connect to the environment's default
    # database (PGHOST, the local socket), not refuse.
    require_connection_string(connection_string, "postgresql")
    query = sql.SQL("SELECT * FROM {}.{} LIMIT %s").format(
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
    )
    try:
        conn = pg_connect(connection_string, row_factory=dict_row)
    except Exception as err:
        raise connection_error(
            "Failed to connect to PostgreSQL", err, secrets_in(connection_string, source_type="postgresql")
        ) from None
    with conn:
        with conn.cursor() as cur:
            cur.execute(query, (limit,))
            rows = cur.fetchall()
    return serialize_rows(rows)


class PostgresConnector:
    def __init__(self, connection_string: str, schema_name: str = "public") -> None:
        from r2g.connectors.base import require_connection_string

        # Built directly by StreamingPipeline's pg_conn_string shim, not only by the
        # factory; an empty string would connect to the environment's default database.
        require_connection_string(connection_string, "postgresql")
        self.connection_string = connection_string
        self.schema_name = schema_name

    def get_schema(self) -> Schema:
        """Connect to PostgreSQL and inspect the schema.

        Returns a Schema object populated with tables, columns, PKs, and FKs.
        """
        schema = Schema()

        try:
            with pg_connect(self.connection_string, row_factory=dict_row) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT table_name
                        FROM information_schema.tables
                        WHERE table_schema = %s
                          AND table_type = 'BASE TABLE';
                        """,
                        (self.schema_name,),
                    )
                    tables = cur.fetchall()

                    for t in tables:
                        table_name = t["table_name"]
                        schema.tables[table_name] = self._process_table(cur, table_name)

                    cur.execute(
                        """
                        SELECT
                            c.relname               AS table_name,
                            (c.relkind = 'p')       AS is_partitioned,
                            parent.relname          AS parent_name
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                        LEFT JOIN pg_class parent ON parent.oid = i.inhparent
                        WHERE n.nspname = %s
                          AND c.relkind IN ('r', 'p');
                        """,
                        (self.schema_name,),
                    )
                    partition_rows = cur.fetchall()

        except Exception as e:
            # ``from None``: the driver's exception would otherwise print in any traceback,
            # unmasked (#118). Without it the raise also chained implicitly.
            raise connection_error(
                "Failed to fetch schema from PostgreSQL", e,
                secrets_in(self.connection_string, source_type="postgresql"),
            ) from None

        annotate_partition_metadata(schema, partition_rows)
        return schema

    def open_session(self) -> "PostgresSession":
        """Open a REPEATABLE READ read-only session for streaming / dumps."""
        return PostgresSession(self.connection_string, schema_name=self.schema_name)

    def _process_table(self, cur: "psycopg.Cursor[dict[str, Any]]", table_name: str) -> Table:
        cur.execute(
            """
            SELECT column_name, data_type, is_nullable
            FROM information_schema.columns
            WHERE table_schema = %s AND table_name = %s
            ORDER BY ordinal_position;
            """,
            (self.schema_name, table_name),
        )
        columns_data = cur.fetchall()

        # pg_catalog, not information_schema: that hides a table's constraints from
        # a login that has only SELECT on it, so a read-only login would see no key.
        cur.execute(
            """
            SELECT a.attname AS column_name
            FROM pg_constraint c
            JOIN pg_class cr ON c.conrelid = cr.oid
            JOIN pg_namespace nr ON cr.relnamespace = nr.oid
            CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS u(col, ord)
            JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = u.col
            WHERE c.contype = 'p'
              AND nr.nspname = %s
              AND cr.relname = %s
            ORDER BY u.ord;
            """,
            (self.schema_name, table_name),
        )
        pks = [row["column_name"] for row in cur.fetchall()]
        if not {c["column_name"] for c in columns_data}.issuperset(pks):
            # The login may not read a column of the key, so no row could be keyed by it.
            pks = []

        columns = []
        for c in columns_data:
            columns.append(
                Column(
                    name=c["column_name"],
                    data_type=c["data_type"],
                    is_nullable=(c["is_nullable"] == "YES"),
                    is_primary_key=(c["column_name"] in pks),
                )
            )

        # pg_catalog gives correct positional pairing for composite FKs
        cur.execute(
            """
            SELECT
                a.attname  AS column_name,
                cf.relname AS foreign_table_name,
                af.attname AS foreign_column_name,
                c.conname  AS constraint_name
            FROM pg_constraint c
            JOIN pg_class cr ON c.conrelid = cr.oid
            JOIN pg_namespace nr ON cr.relnamespace = nr.oid
            JOIN pg_class cf ON c.confrelid = cf.oid
            CROSS JOIN LATERAL unnest(c.conkey, c.confkey)
                WITH ORDINALITY AS u(local_col, ref_col, ord)
            JOIN pg_attribute a  ON a.attrelid = c.conrelid  AND a.attnum = u.local_col
            JOIN pg_attribute af ON af.attrelid = c.confrelid AND af.attnum = u.ref_col
            WHERE c.contype = 'f'
              AND nr.nspname = %s
              AND cr.relname = %s
            ORDER BY c.conname, u.ord;
            """,
            (self.schema_name, table_name),
        )
        fks_data = cur.fetchall()

        grouped: OrderedDict[str, dict] = OrderedDict()
        for fk in fks_data:
            cname = fk["constraint_name"]
            if cname not in grouped:
                grouped[cname] = {
                    "columns": [],
                    "foreign_table": fk["foreign_table_name"],
                    "foreign_columns": [],
                    "constraint_name": cname,
                }
            grouped[cname]["columns"].append(fk["column_name"])
            grouped[cname]["foreign_columns"].append(fk["foreign_column_name"])

        fks = [ForeignKey(**v) for v in grouped.values()]

        return Table(
            name=table_name,
            columns=columns,
            primary_key=pks,
            foreign_keys=fks,
            schema_name=self.schema_name,
        )


class PostgresSession:
    """Bulk-read session for :class:`PostgresConnector`.

    Holds a single autocommit=False connection with ``REPEATABLE READ``
    isolation for consistent snapshots across every table read during
    a pipeline pass. Each instance owns its connection; call
    :meth:`close` when done.
    """

    def __init__(self, connection_string: str, *, schema_name: str = "public") -> None:
        self.connection_string = connection_string
        self.schema_name = schema_name
        self._conn: Optional["psycopg.Connection[dict[str, Any]]"] = None

    @property
    def connection(self) -> "psycopg.Connection[dict[str, Any]]":
        if self._conn is None:
            try:
                self._conn = pg_connect(
                    self.connection_string,
                    row_factory=dict_row,
                    autocommit=False,
                )
            except Exception as err:
                raise connection_error(
                    "Failed to connect to PostgreSQL", err, secrets_in(self.connection_string, source_type="postgresql")
                ) from None
            self._conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return self._conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def __enter__(self) -> "PostgresSession":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def count_rows(
        self,
        table: str,
        *,
        since_column: Optional[str] = None,
        since_value: Optional[str] = None,
    ) -> int:
        qualified = sql.Identifier(self.schema_name, table)
        conn = self.connection
        with conn.cursor(row_factory=tuple_row) as cur:
            if since_column and since_value is not None:
                cur.execute(
                    sql.SQL("SELECT count(*) FROM {} WHERE {} >= %s").format(
                        qualified, sql.Identifier(since_column)
                    ),
                    (since_value,),
                )
            else:
                cur.execute(sql.SQL("SELECT count(*) FROM {}").format(qualified))
            row = cur.fetchone()
            return int(row[0]) if row else 0

    def stream_rows(
        self,
        table: str,
        *,
        batch_size: int = 10_000,
        since_column: Optional[str] = None,
        since_value: Optional[str] = None,
    ) -> Iterator[dict[str, Any]]:
        qualified = sql.Identifier(self.schema_name, table)
        cursor_name = f"r2g_{table}"  # psycopg quotes a server cursor's name itself
        conn = self.connection
        with conn.cursor(name=cursor_name, row_factory=dict_row) as cur:
            cur.itersize = max(1, batch_size)
            if since_column and since_value is not None:
                cur.execute(
                    sql.SQL("SELECT * FROM {} WHERE {} >= %s").format(
                        qualified, sql.Identifier(since_column)
                    ),
                    (since_value,),
                )
            else:
                cur.execute(sql.SQL("SELECT * FROM {}").format(qualified))
            yield from cur

    def dump_table_to_csv(
        self,
        table: str,
        out_path: Path,
        *,
        header: bool = True,
        null_value: str | None = None,
    ) -> int:
        """Export *table* via ``COPY TO STDOUT WITH CSV``.

        Uses the server-side fast path rather than Python-level row
        fetching. Returns the number of data rows written (i.e.
        excluding the header). NULL is written as ``null_value`` where one is
        given, and a table holding that text as a value is refused.
        """
        copy_sql = copy_csv_sql(self.schema_name, table, header=header, null_value=null_value)
        out_path = Path(out_path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self.connection
        with out_path.open("wb") as f:
            with conn.cursor() as cur:
                with cur.copy(copy_sql) as copy:
                    for chunk in copy:
                        f.write(chunk)
        if null_value is not None:
            refuse_marker_in_copy(out_path, null_value)
        with out_path.open("rb") as f:
            total = sum(1 for _ in f)
        return max(0, total - (1 if header else 0))


__all__ = ["PostgresConnector", "PostgresSession"]
