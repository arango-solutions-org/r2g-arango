"""``--null-value`` against a live PostgreSQL: the rules the unit tests assume of ``COPY``.

``COPY`` writes NULL as the bare marker, and an empty string as a bare empty field, no
longer as ``""``. It quotes a value that equals the marker, which is how one is found.
"""

from __future__ import annotations

import uuid

import pytest
from typer.testing import CliRunner

from r2g.input.dump_reader import DumpReader
from r2g.main import app

from .conftest import PG_CONN, requires_pg

MARKER = "__NULL__"


@pytest.fixture
def pg_schema():
    import psycopg
    from psycopg import sql

    name = f"r2g_null_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(PG_CONN, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        conn.execute(sql.SQL("CREATE TABLE {} (id int PRIMARY KEY, a text, n int)").format(
            sql.Identifier(name, "t")))
        conn.cursor().executemany(
            sql.SQL("INSERT INTO {} VALUES (%s, %s, %s)").format(sql.Identifier(name, "t")),
            [(1, None, None), (2, "", 7), (3, "true", 8), (4, 'say "__NULL__", twice', 9)],
        )
    try:
        yield name
    finally:
        with psycopg.connect(PG_CONN, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


def _dump_with_the_cli(schema: str, out_dir) -> None:
    result = CliRunner().invoke(app, [
        "dump-tables", "--conn", PG_CONN, "--schema", schema, "-o", str(out_dir), "--null-value", MARKER,
    ])
    if result.exit_code:
        raise ValueError(" ".join(result.output.split()))


def _dump_with_a_session(schema: str, out_dir) -> None:
    from r2g.connectors.postgres import PostgresSession

    session = PostgresSession(PG_CONN, schema_name=schema)
    try:
        session.dump_table_to_csv("t", out_dir / "t.csv", null_value=MARKER)
    finally:
        session.close()


@requires_pg
@pytest.mark.parametrize("dump", [_dump_with_the_cli, _dump_with_a_session])
def test_null_is_the_marker_and_a_value_equal_to_it_is_refused(dump, pg_schema, tmp_path):
    import psycopg
    from psycopg import sql

    dump(pg_schema, tmp_path)
    assert (tmp_path / "t.csv").read_text(encoding="utf-8") == (
        'id,a,n\n1,__NULL__,__NULL__\n2,,7\n3,true,8\n4,"say ""__NULL__"", twice",9\n'
    )
    rows = DumpReader(str(tmp_path / "t.csv"), null_marker=MARKER).read_rows()
    assert [(r["a"], r["n"]) for r in rows] == [
        (None, None), ("", 7), ("true", 8), ('say "__NULL__", twice', 9)]

    with psycopg.connect(PG_CONN, autocommit=True) as conn:
        conn.execute(sql.SQL("INSERT INTO {} VALUES (5, %s, 1)").format(
            sql.Identifier(pg_schema, "t")), (MARKER,))
    with pytest.raises(ValueError, match="holds the text"):
        dump(pg_schema, tmp_path)
    assert not (tmp_path / "t.csv").exists()
