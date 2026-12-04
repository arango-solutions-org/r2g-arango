from __future__ import annotations

import sys
import types

import pytest

from r2g.connectors.mysql import MySQLConnector, _parse_mysql_url

# ── URL parsing ──────────────────────────────────────────────────────────


class TestParseMysqlUrl:
    def test_full_url_parses_every_field(self):
        kw = _parse_mysql_url("mysql://svc:hunter2@db.host:3307/shop")
        assert kw["user"] == "svc"
        assert kw["password"] == "hunter2"
        assert kw["host"] == "db.host"
        assert kw["port"] == 3307
        assert kw["database"] == "shop"
        assert kw["charset"] == "utf8mb4"

    def test_default_port_is_3306(self):
        assert _parse_mysql_url("mysql://u:p@h/db")["port"] == 3306

    def test_mariadb_scheme_accepted(self):
        kw = _parse_mysql_url("mariadb://u:p@h/db")
        assert kw["database"] == "db"

    def test_charset_query_param_honored(self):
        kw = _parse_mysql_url("mysql://u:p@h/db?charset=latin1")
        assert kw["charset"] == "latin1"

    def test_percent_encoded_password_is_decoded(self):
        kw = _parse_mysql_url("mysql://u:a%40b%2Fc@h/db")
        assert kw["password"] == "a@b/c"

    def test_wrong_scheme_rejected(self):
        with pytest.raises(ValueError, match="mysql:// or mariadb://"):
            _parse_mysql_url("postgresql://u:p@h/db")

    def test_missing_database_rejected(self):
        with pytest.raises(ValueError, match="database"):
            _parse_mysql_url("mysql://u:p@h")

    def test_missing_user_rejected(self):
        with pytest.raises(ValueError, match="user and host"):
            _parse_mysql_url("mysql://:p@h/db")

    def test_blank_rejected(self):
        with pytest.raises(ValueError):
            _parse_mysql_url("")


class TestMysqlConnectorInit:
    def test_schema_name_defaults_to_url_database(self):
        conn = MySQLConnector("mysql://u:p@h/shop")
        assert conn.schema_name == "shop"

    def test_explicit_schema_overrides_url_database(self):
        conn = MySQLConnector("mysql://u:p@h/shop", schema_name="analytics")
        assert conn.schema_name == "analytics"
        assert conn._connect_params["database"] == "analytics"

    def test_public_sentinel_falls_back_to_url_database(self):
        # `source snapshot` passes the PG default "public"; MySQL ignores it.
        conn = MySQLConnector("mysql://u:p@h/shop", schema_name="public")
        assert conn.schema_name == "shop"


# ── Fake pymysql driver ──────────────────────────────────────────────────


class _FakeCursor:
    def __init__(self, db: dict, executed: list) -> None:
        self._db = db
        self._executed = executed
        self._rows: list = []
        self.description = None

    def execute(self, sql, params=None):
        self._executed.append(" ".join(sql.upper().split()))
        s = " ".join(sql.upper().split())
        if "INFORMATION_SCHEMA.TABLES" in s:
            self._rows = [{"TABLE_NAME": t} for t in self._db["tables"]]
        elif "INFORMATION_SCHEMA.COLUMNS" in s:
            self._rows = self._db["columns"][params[1]]
        elif "CONSTRAINT_NAME = 'PRIMARY'" in s:
            self._rows = [{"COLUMN_NAME": c} for c in self._db["pks"].get(params[1], [])]
        elif "REFERENCED_TABLE_NAME IS NOT NULL" in s:
            self._rows = self._db["fks"].get(params[1], [])
        elif "COUNT(*)" in s:
            self._rows = [(self._db.get("count", 0),)]
        else:
            self._rows = []

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass


class _FakeConnection:
    def __init__(self, db: dict) -> None:
        self._db = db
        self.executed: list = []
        self.closed = False
        self.committed = False

    def cursor(self, cursorclass=None):
        return _FakeCursor(self._db, self.executed)

    def commit(self):
        self.committed = True

    def close(self):
        self.closed = True


def _install_fake_pymysql(monkeypatch, connect_fn):
    mod = types.ModuleType("pymysql")
    cursors = types.ModuleType("pymysql.cursors")
    cursors.DictCursor = type("DictCursor", (), {})
    cursors.SSDictCursor = type("SSDictCursor", (), {})
    cursors.SSCursor = type("SSCursor", (), {})
    mod.cursors = cursors
    mod.connect = connect_fn
    monkeypatch.setitem(sys.modules, "pymysql", mod)
    monkeypatch.setitem(sys.modules, "pymysql.cursors", cursors)


def _sample_db() -> dict:
    return {
        "tables": ["users", "orders"],
        "columns": {
            "users": [
                {"COLUMN_NAME": "id", "DATA_TYPE": "INT", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "name", "DATA_TYPE": "VARCHAR", "IS_NULLABLE": "YES"},
            ],
            "orders": [
                {"COLUMN_NAME": "order_id", "DATA_TYPE": "bigint", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "product_id", "DATA_TYPE": "bigint", "IS_NULLABLE": "NO"},
                {"COLUMN_NAME": "user_id", "DATA_TYPE": "int", "IS_NULLABLE": "YES"},
            ],
        },
        "pks": {"users": ["id"], "orders": ["order_id", "product_id"]},
        "fks": {
            "orders": [
                {
                    "COLUMN_NAME": "user_id",
                    "REFERENCED_TABLE_NAME": "users",
                    "REFERENCED_COLUMN_NAME": "id",
                    "CONSTRAINT_NAME": "fk_orders_user",
                },
            ],
        },
    }


class TestIntrospection:
    def test_get_schema_populates_tables_columns_pks_fks(self, monkeypatch):
        captured = {}

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return _FakeConnection(_sample_db())

        _install_fake_pymysql(monkeypatch, fake_connect)

        schema = MySQLConnector("mysql://svc:xxx@h:3306/shop").get_schema()

        assert set(schema.tables) == {"users", "orders"}
        users = schema.tables["users"]
        assert [c.name for c in users.columns] == ["id", "name"]
        assert users.primary_key == ["id"]
        assert next(c for c in users.columns if c.name == "id").is_primary_key is True
        assert next(c for c in users.columns if c.name == "name").is_nullable is True
        # DATA_TYPE is normalized to lowercase
        assert next(c for c in users.columns if c.name == "id").data_type == "int"
        # connection used the parsed params + DictCursor
        assert captured["database"] == "shop"
        assert captured["host"] == "h"

    def test_composite_pk_preserved_in_order(self, monkeypatch):
        _install_fake_pymysql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        schema = MySQLConnector("mysql://u:p@h/shop").get_schema()
        assert schema.tables["orders"].primary_key == ["order_id", "product_id"]

    def test_foreign_key_grouped(self, monkeypatch):
        _install_fake_pymysql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        schema = MySQLConnector("mysql://u:p@h/shop").get_schema()
        fks = schema.tables["orders"].foreign_keys
        assert len(fks) == 1
        assert fks[0].columns == ["user_id"]
        assert fks[0].foreign_table == "users"
        assert fks[0].foreign_columns == ["id"]


class TestSession:
    def test_consistent_snapshot_transaction_started(self, monkeypatch):
        conn_box = {}

        def fake_connect(**kwargs):
            c = _FakeConnection(_sample_db())
            conn_box["conn"] = c
            return c

        _install_fake_pymysql(monkeypatch, fake_connect)

        session = MySQLConnector("mysql://u:p@h/shop").open_session()
        _ = session.connection  # triggers connect + snapshot setup
        executed = conn_box["conn"].executed
        assert any("REPEATABLE READ" in s for s in executed)
        assert any("START TRANSACTION WITH CONSISTENT SNAPSHOT" in s for s in executed)
        session.close()
        assert conn_box["conn"].committed is True
        assert conn_box["conn"].closed is True

    def test_count_rows(self, monkeypatch):
        db = _sample_db()
        db["count"] = 42
        _install_fake_pymysql(monkeypatch, lambda **kw: _FakeConnection(db))
        session = MySQLConnector("mysql://u:p@h/shop").open_session()
        assert session.count_rows("users") == 42
        session.close()

    def test_qualified_uses_backticks(self, monkeypatch):
        _install_fake_pymysql(monkeypatch, lambda **kw: _FakeConnection(_sample_db()))
        session = MySQLConnector("mysql://u:p@h/shop").open_session()
        assert session._qualified("users") == "`shop`.`users`"


# ── Bulk reads: pin the SQL, parameters, cursor class and CSV bytes ──────


class _TableCursor:
    """A pymysql cursor over one table: logs each execute and iterates its rows."""

    def __init__(self, columns: list[str], rows: list[tuple], log: list, as_dict: bool) -> None:
        self._columns, self._all, self._log, self._as_dict = columns, rows, log, as_dict
        self._rows: list = []
        self.description = None
        self.closed = False

    def execute(self, sql, params=None):
        self._log.append((sql, params))
        self.description = [(c,) for c in self._columns]
        self._rows = [(len(self._all),)] if "COUNT(*)" in sql else list(self._all)

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def __iter__(self):
        for r in self._rows:
            yield dict(zip(self._columns, r)) if self._as_dict else r

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.closed = True
        return False


class _TableConnection:
    def __init__(self, columns: list[str], rows: list[tuple]) -> None:
        self._columns, self._rows = columns, rows
        self.log: list = []
        self.cursors: list[_TableCursor] = []
        self.cursor_classes: list[str] = []

    def cursor(self, cursorclass=None):
        name = getattr(cursorclass, "__name__", "default")
        self.cursor_classes.append(name)
        c = _TableCursor(self._columns, self._rows, self.log, as_dict=name == "SSDictCursor")
        self.cursors.append(c)
        return c

    def commit(self):
        pass

    def close(self):
        pass


def _table_session(monkeypatch, rows=((1, "Alice"), (2, "Bob, Jr."), (3, None))):
    conn = _TableConnection(["id", "name"], list(rows))
    _install_fake_pymysql(monkeypatch, lambda **kw: conn)
    session = MySQLConnector("mysql://u:p@h/shop").open_session()
    _ = session.connection
    conn.log.clear()  # drop the snapshot statements; pin only the reads
    conn.cursor_classes.clear()
    conn.cursors.clear()
    return session, conn


class TestSessionBulkReads:
    def test_count_rows_without_since_sends_no_parameters(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        assert session.count_rows("users") == 3
        assert conn.log == [("SELECT COUNT(*) FROM `shop`.`users`", None)]
        assert all(c.closed for c in conn.cursors)

    def test_count_rows_since_filters_on_the_quoted_column(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated`at", since_value="2026-01-01")
        assert conn.log == [("SELECT COUNT(*) FROM `shop`.`users` WHERE `updated``at` >= %s", ("2026-01-01",))]

    def test_count_rows_since_column_without_value_is_unfiltered(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated_at", since_value=None)
        assert conn.log == [("SELECT COUNT(*) FROM `shop`.`users`", None)]

    def test_stream_rows_uses_an_unbuffered_dict_cursor(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        rows = list(session.stream_rows("users", since_column="id", since_value="1"))
        assert rows == [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob, Jr."}, {"id": 3, "name": None}]
        assert conn.cursor_classes == ["SSDictCursor"]
        assert conn.log == [("SELECT * FROM `shop`.`users` WHERE `id` >= %s", ("1",))]
        assert conn.cursors[0].closed

    def test_dump_table_to_csv_uses_an_unbuffered_cursor(self, monkeypatch, tmp_path):
        session, conn = _table_session(monkeypatch)
        out = tmp_path / "nested" / "users.csv"
        assert session.dump_table_to_csv("users", out) == 3
        assert out.read_bytes() == b'id,name\n1,Alice\n2,"Bob, Jr."\n3,\n'
        assert conn.cursor_classes == ["SSCursor"]
        assert conn.log == [("SELECT * FROM `shop`.`users`", None)]
        assert conn.cursors[0].closed

    def test_dump_table_to_csv_without_header_and_with_no_rows(self, monkeypatch, tmp_path):
        session, _ = _table_session(monkeypatch)
        out = tmp_path / "users.csv"
        assert session.dump_table_to_csv("users", out, header=False) == 3
        assert out.read_bytes() == b'1,Alice\n2,"Bob, Jr."\n3,\n'
        empty, _ = _table_session(monkeypatch, rows=())
        assert empty.dump_table_to_csv("users", out) == 0
        assert out.read_bytes() == b"id,name\n"

    def test_identifier_quoting_doubles_backticks(self):
        from r2g.connectors.mysql import _quote_ident

        assert _quote_ident("a`b") == "`a``b`"
        assert _quote_ident("a\\") == "`a\\`"  # MySQL takes no backslash escapes here, unlike ClickHouse

    def test_an_empty_since_value_still_filters(self, monkeypatch):
        session, conn = _table_session(monkeypatch)
        session.count_rows("users", since_column="updated_at", since_value="")
        assert conn.log == [("SELECT COUNT(*) FROM `shop`.`users` WHERE `updated_at` >= %s", ("",))]
