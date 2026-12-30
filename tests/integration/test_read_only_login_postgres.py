"""A login that can only read sees the same keys as the owner."""

from __future__ import annotations

import uuid

import pytest

from r2g.connectors.postgres import PostgresConnector

from .conftest import PG_CONN, requires_pg

pytestmark = requires_pg


@pytest.fixture
def reader_dsn():
    """A throwaway database with keyed tables, and a login with SELECT alone."""
    import psycopg
    from psycopg.conninfo import make_conninfo

    name = f"r2g_reader_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(PG_CONN, autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        try:
            admin.execute(f"CREATE ROLE {name} LOGIN PASSWORD '{name}'")
            with psycopg.connect(make_conninfo(PG_CONN, dbname=name)) as conn:
                conn.execute(
                    "CREATE TABLE orders (id int PRIMARY KEY, note text);"
                    "CREATE TABLE lines (sku text, line int, order_id int REFERENCES orders,"
                    " PRIMARY KEY (order_id, line));"
                    "CREATE TABLE notes (body text);"
                    f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {name}"
                )
            yield make_conninfo(PG_CONN, dbname=name, user=name, password=name)
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")
            admin.execute(f"DROP ROLE IF EXISTS {name}")


def test_a_read_only_login_sees_the_keys(reader_dsn):
    tables = PostgresConnector(reader_dsn).get_schema().tables
    assert {name: table.primary_key for name, table in tables.items()} == {
        "orders": ["id"],
        "lines": ["order_id", "line"],  # as declared, not as the columns are ordered
        "notes": [],
    }
    assert [c.name for c in tables["lines"].columns if c.is_primary_key] == ["line", "order_id"]
    assert [fk.foreign_table for fk in tables["lines"].foreign_keys] == ["orders"]
