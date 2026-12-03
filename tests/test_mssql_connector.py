from __future__ import annotations

import sys
import types

import pytest

from r2g.connectors.mssql import SQLServerConnector, _parse_mssql_url

# ── URL parsing ──────────────────────────────────────────────────────────


class TestParseMssqlUrl:
    def test_full_url_parses_every_field(self):
        kw = _parse_mssql_url("mssql://svc:hunter2@db.host:1444/shop")
        assert kw["user"] == "svc"
        assert kw["password"] == "hunter2"
        assert kw["server"] == "db.host"
        assert kw["port"] == 1444
        assert kw["database"] == "shop"

    def test_default_port_is_1433(self):
        assert _parse_mssql_url("mssql://u:p@h/db")["port"] == 1433

    def test_sqlserver_scheme_accepted(self):
        assert _parse_mssql_url("sqlserver://u:p@h/db")["database"] == "db"

    def test_driver_suffix_scheme_tolerated(self):
        assert _parse_mssql_url("mssql+pymssql://u:p@h/db")["server"] == "h"

    def test_percent_encoded_password_is_decoded(self):
        assert _parse_mssql_url("mssql://u:a%40b%2Fc@h/db")["password"] == "a@b/c"

    def test_wrong_scheme_rejected(self):
        with pytest.raises(ValueError, match="mssql:// or sqlserver://"):
            _parse_mssql_url("postgresql://u:p@h/db")

    def test_missing_database_rejected(self):
        with pytest.raises(ValueError, match="database"):
            _parse_mssql_url("mssql://u:p@h")

    def test_missing_user_rejected(self):
        with pytest.raises(ValueError, match="user and host"):
            _parse_mssql_url("mssql://:p@h/db")

    def test_blank_rejected(self):
        with pytest.raises(ValueError):
            _parse_mssql_url("")


class TestSqlServerConnectorInit:
    def test_schema_defaults_to_dbo(self):
        conn = SQLServerConnector("mssql://u:p@h/shop")
        assert conn.schema_name == "dbo"
        assert conn._database == "shop"

    def test_public_sentinel_folds_to_dbo(self):
        # `source snapshot` passes the PG default "public"; SQL Server uses dbo.
        assert SQLServerConnector("mssql://u:p@h/shop", schema_name="public").schema_name == "dbo"

    def test_explicit_schema_is_kept(self):
        assert SQLServerConnector("mssql://u:p@h/shop", schema_name="sales").schema_name == "sales"


# ── Fake pymssql driver ──────────────────────────────────────────────────


class _FakeCursor:
    def __init__(self, db: dict, as_dict: bool = False) -> None:
        self._db = db
        self._as_dict = as_dict
        self._rows: list = []
        self.description = None

    def execute(self, sql, params=None):
        s = " ".join(sql.upper().split())
        if "INFORMATION_SCHEMA.TABLES" in s:
            self._rows = [{"TABLE_NAME": t} for t in self._db["tables"]]
        elif "INFORMATION_SCHEMA.COLUMNS" in s:
            self._rows = self._db["columns"][params[1]]
        elif "PRIMARY KEY" in s:
            self._rows = [{"COLUMN_NAME": c} for c in self._db["pks"].get(params[1], [])]
        elif "SYS.FOREIGN_KEYS" in s:
            self._rows = self._db["fks"].get(params[1], [])
        elif "COUNT(*)" in s:
            self._rows = [(self._db.get("count", 0),)]
        else:
            self._rows = []

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class _FakeConnection:
    def __init__(self, db: dict) -> None:
        self._db = db
        self.closed = False

    def cursor(self, as_dict: bool = False):
        return _FakeCursor(self._db, as_dict=as_dict)

    def close(self):
        self.closed = True


def _install_fake_pymssql(monkeypatch, connect_fn):
    mod = types.ModuleType("pymssql")
    mod.connect = connect_fn
    monkeypatch.setitem(sys.modules, "pymssql", mod)


def _sample_db() -> dict:
    return {
        "tables": ["users", "orders", "order_items"],
        "columns": {
            "users": [
                {"COLUMN_NAME": "id", "DATA_TYPE": "INT", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "name", "DATA_TYPE": "NVARCHAR", "IS_NULLABLE": "YES"},
                {"COLUMN_NAME": "is_active", "DATA_TYPE": "BIT", "IS_NULLABLE": "NO"},
            ],
            "orders": [
                {"COLUMN_NAME": "order_id", "DATA_TYPE": "bigint", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "user_id", "DATA_TYPE": "int", "IS_NULLABLE": "NO"},
            ],
            "order_items": [
                {"COLUMN_NAME": "order_id", "DATA_TYPE": "bigint", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "product_id", "DATA_TYPE": "int", "IS_NULLABLE": "NO"},
            ],
        },
        "pks": {
            "users": ["id"],
            "orders": ["order_id"],
            "order_items": ["order_id", "product_id"],
        },
        "fks": {
            "orders": [
                {
                    "constraint_name": "fk_orders_user",
                    "column_name": "user_id",
                    "foreign_table_name": "users",
                    "foreign_column_name": "id",
                },
            ],
        },
    }


class TestIntrospection:
    def test_get_schema_tables_columns_pks(self, monkeypatch):
        captured = {}

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return _FakeConnection(_sample_db())

        _install_fake_pymssql(monkeypatch, fake_connect)
        schema = SQLServerConnector("mssql://svc:x@h:1433/shop").get_schema()

        assert set(schema.tables) == {"users", "orders", "order_items"}
        users = schema.tables["users"]
        assert users.primary_key == ["id"]
        assert next(c for c in users.columns if c.name == "name").data_type == "nvarchar"
        assert captured["database"] == "shop"
        assert captured["server"] == "h"

    def test_bit_is_translated_to_boolean(self, monkeypatch):
        _install_fake_pymssql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        schema = SQLServerConnector("mssql://u:p@h/shop").get_schema()
        is_active = next(c for c in schema.tables["users"].columns if c.name == "is_active")
        assert is_active.data_type == "boolean"

    def test_composite_pk_order_preserved(self, monkeypatch):
        _install_fake_pymssql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        schema = SQLServerConnector("mssql://u:p@h/shop").get_schema()
        assert schema.tables["order_items"].primary_key == ["order_id", "product_id"]

    def test_foreign_key_grouped(self, monkeypatch):
        _install_fake_pymssql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        schema = SQLServerConnector("mssql://u:p@h/shop").get_schema()
        fks = schema.tables["orders"].foreign_keys
        assert len(fks) == 1
        assert fks[0].columns == ["user_id"]
        assert fks[0].foreign_table == "users"
        assert fks[0].foreign_columns == ["id"]


class TestSession:
    def test_count_rows(self, monkeypatch):
        db = _sample_db()
        db["count"] = 7
        _install_fake_pymssql(monkeypatch, lambda **kw: _FakeConnection(db))
        session = SQLServerConnector("mssql://u:p@h/shop").open_session()
        assert session.count_rows("users") == 7
        session.close()

    def test_qualified_uses_brackets(self, monkeypatch):
        _install_fake_pymssql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        session = SQLServerConnector("mssql://u:p@h/shop", schema_name="sales").open_session()
        assert session._qualified("users") == "[sales].[users]"


# ── Bulk reads: pin the SQL, parameters and CSV bytes ────────────────────


class _TableCursor:
    """A pymssql cursor over one table: logs each execute and serves rows by ``fetchmany``."""

    def __init__(self, columns: list[str], rows: list[tuple], log: list, as_dict: bool) -> None:
        self._columns, self._all, self._log, self._as_dict = columns, rows, log, as_dict
        self._rows: list = []
        self.description = None
        self.fetch_sizes: list[int] = []
        self.closed = False

    def execute(self, sql, params=None):
        self._log.append((sql, params))
        self.description = [(c,) for c in self._columns]
        self._rows = [(len(self._all),)] if "COUNT(*)" in sql else list(self._all)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchmany(self, size):
        self.fetch_sizes.append(size)
        chunk, self._rows = self._rows[:size], self._rows[size:]
        return [dict(zip(self._columns, r)) for r in chunk] if self._as_dict else chunk

    def close(self):
        self.closed = True


class _TableConnection:
    def __init__(self, columns: list[str], rows: list[tuple]) -> None:
        self._columns, self._rows = columns, rows
        self.log: list = []
        self.cursors: list[_TableCursor] = []

    def cursor(self, as_dict: bool = False):
        c = _TableCursor(self._columns, self._rows, self.log, as_dict)
        self.cursors.append(c)
        return c

    def commit(self):
        pass

    def close(self):
        pass


def _table_session(monkeypatch, rows=((1, "Alice"), (2, "Bob, Jr."), (3, None))):
    conn = _TableConnection(["id", "name"], list(rows))
    _install_fake_pymssql(monkeypatch, lambda **kw: conn)
    return SQLServerConnector("mssql://u:p@h/shop").open_session(), conn


class TestSessionBulkReads:
    def test_count_rows_without_since_sends_no_parameters(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        assert session.count_rows("users") == 3
        assert conn.log == [("SELECT COUNT(*) FROM [dbo].[users]", None)]
        assert all(c.closed for c in conn.cursors)

    def test_count_rows_since_filters_on_the_quoted_column(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated]at", since_value="2026-01-01")
        assert conn.log == [("SELECT COUNT(*) FROM [dbo].[users] WHERE [updated]]at] >= %s", ("2026-01-01",))]

    def test_count_rows_since_column_without_value_is_unfiltered(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated_at", since_value=None)
        assert conn.log == [("SELECT COUNT(*) FROM [dbo].[users]", None)]

    def test_stream_rows_yields_dicts_in_batches(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        rows = list(session.stream_rows("users", batch_size=2))
        assert rows == [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob, Jr."}, {"id": 3, "name": None}]
        assert conn.log == [("SELECT * FROM [dbo].[users]", None)]
        assert conn.cursors[0].fetch_sizes == [2, 2, 2]
        assert conn.cursors[0].closed

    def test_stream_rows_since_and_a_zero_batch_size(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        assert len(list(session.stream_rows("users", batch_size=0, since_column="id", since_value="2"))) == 3
        assert conn.log == [("SELECT * FROM [dbo].[users] WHERE [id] >= %s", ("2",))]
        assert conn.cursors[0].fetch_sizes[0] == 1

    def test_dump_table_to_csv_writes_header_rows_and_empty_nulls(self, monkeypatch, tmp_path):
        session, conn = _table_session(monkeypatch)
        out = tmp_path / "nested" / "users.csv"
        assert session.dump_table_to_csv("users", out) == 3
        assert out.read_bytes() == b'id,name\n1,Alice\n2,"Bob, Jr."\n3,\n'
        assert conn.log == [("SELECT * FROM [dbo].[users]", None)]
        assert conn.cursors[0].fetch_sizes[0] == 10_000
        assert conn.cursors[0].closed

    def test_dump_table_to_csv_without_header_and_with_no_rows(self, monkeypatch, tmp_path):
        session, _ = _table_session(monkeypatch)
        out = tmp_path / "users.csv"
        assert session.dump_table_to_csv("users", out, header=False) == 3
        assert out.read_bytes() == b'1,Alice\n2,"Bob, Jr."\n3,\n'
        empty, _ = _table_session(monkeypatch, rows=())
        assert empty.dump_table_to_csv("users", out) == 0
        assert out.read_bytes() == b"id,name\n"

    def test_identifier_quoting_doubles_closing_brackets(self):
        from r2g.connectors.mssql import _quote_ident

        assert _quote_ident("a]b") == "[a]]b]"
        assert _quote_ident("x; DROP TABLE t") == "[x; DROP TABLE t]"

    def test_an_empty_since_value_still_filters(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated_at", since_value="")
        assert conn.log == [("SELECT COUNT(*) FROM [dbo].[users] WHERE [updated_at] >= %s", ("",))]
