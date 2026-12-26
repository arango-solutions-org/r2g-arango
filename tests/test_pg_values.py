"""One row has one key, whichever path wrote it.

``stream`` keys a document with ``str()`` of the value the driver returns. Capture and
``transform-all`` start from text, and made another key for the same row. The live half, every
type through every path, is tests/integration/test_pg_capture_live.py.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest

from r2g.keys import row_key
from r2g.pg_values import key_value, pg_value
from r2g.transformers.edge_transformer import EdgeTransformer
from r2g.types import CollectionMapping, Column, EdgeDefinition, MappingConfig, Schema, Table

IST = timezone(timedelta(hours=5, minutes=30))
CASES = [  # type, PostgreSQL's text, what the driver returns
    ("numeric(10,2)", "1.50", Decimal("1.50")),
    ("numeric", "0.00000001", Decimal("0.00000001")),  # str() is 1E-8
    ("numeric", "12345678901234567890.123456789", Decimal("12345678901234567890.123456789")),
    ("double precision", "1", 1.0),
    ("double precision", "1e+20", 1e20),
    ("real", "1.1", 1.1),
    ("boolean", "t", True),
    ("boolean", "false", False),
    ("timestamp with time zone", "2026-01-02 03:04:05+00",
     datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
    ("timestamp(3) with time zone", "2026-01-02 03:04:05.5+05:30",
     datetime(2026, 1, 2, 3, 4, 5, 500000, tzinfo=IST)),
    ("timestamp without time zone", "2026-01-02 03:04:05.25",
     datetime(2026, 1, 2, 3, 4, 5, 250000)),
    ("timestamp", "2026-01-02 03:04:05", datetime(2026, 1, 2, 3, 4, 5)),
    ("time without time zone", "03:04:05.5", time(3, 4, 5, 500000)),
    ("date", "2026-01-02", date(2026, 1, 2)),
    ("interval", "1 day 02:00:00", timedelta(days=1, hours=2)),
    ("bytea", "\\xdead", b"\xde\xad"),
    ("uuid", "00000000-0000-0000-0000-000000000001", uuid.UUID(int=1)),
    ("integer", "7", 7),
    ("text", "1.50", "1.50"),
]


@pytest.mark.parametrize("data_type, text, loaded", CASES)
def test_text_gives_the_key_the_drivers_value_gives(data_type, text, loaded):
    if data_type == "interval":
        pytest.importorskip("psycopg")
    table = Table(name="t", primary_key=["k"], columns=[
        Column(name="k", data_type=data_type, is_primary_key=True)])
    keyless = Table(name="t", primary_key=[], columns=table.columns)
    for t in (table, keyless):
        want = row_key(t, {"k": loaded}, "_", key_fields=None)
        assert row_key(t, {"k": text}, "_", key_fields=None) == want
        # A dump from another engine holds str() of the driver's value: it must not change.
        assert row_key(t, {"k": str(loaded)}, "_", key_fields=None) == want
    child = Table(name="c", primary_key=["id"], columns=[
        Column(name="id", data_type="integer", is_primary_key=True),
        Column(name="k", data_type=data_type)])
    edge = EdgeTransformer(EdgeDefinition(edge_collection="e", from_collection="c", to_collection="t",
                                          from_field="k", to_field="k"), child)
    assert edge.transform_row({"id": 1, "k": text})["_to"] == "t/" + row_key(
        table, {"k": loaded}, "_", key_fields=None)


@pytest.mark.parametrize("data_type, text", [
    ("timestamp", "infinity"), ("timestamp", "02/01/2026 03:04:05"), ("numeric", "n/a"),
    ("double precision", ""), ("bytea", "abc"), ("time", "1:02:03"), ("mood", "happy"),
    ("character(3)", "US "), ("integer", " 7"), ("json", '{"a": 1}')])
def test_what_does_not_read_as_the_type_stays_as_it_is(data_type, text):
    assert key_value(text, data_type) == text


def test_the_forms_debezium_writes():
    assert key_value("2026-01-02T03:04:05Z", "timestamp with time zone") == "2026-01-02 03:04:05+00:00"
    assert key_value("2026-01-02T03:04:05.500000Z", "timestamptz") == "2026-01-02 03:04:05.500000+00:00"
    assert key_value("2026-01-02T03:04:05.000Z", "timestamptz") == "2026-01-02 03:04:05+00:00"


def test_a_whole_number_in_a_json_dump_of_a_float_column():
    assert str(key_value(1, "double precision")) == "1.0" and str(key_value(1, "integer")) == "1"


def test_an_array_of_a_type_the_driver_does_not_know_stays_text():
    pytest.importorskip("psycopg")
    assert pg_value("{a,b}", "mood[]") == "{a,b}"
    assert pg_value("{a,b}", "character varying(5)[]") == ["a", "b"]


def test_wal2json_values_are_read_as_their_types():
    from r2g.cdc.parsers import Wal2JsonParser

    (evt,) = Wal2JsonParser().parse_message(
        '{"change": [{"kind": "insert", "schema": "public", "table": "t", '
        '"columnnames": ["n", "f", "b", "z"], '
        '"columntypes": ["numeric(30,9)", "double precision", "bytea", "bytea"], '
        '"columnvalues": [12345678901234567890.123456780, 1, "dead", null]}]}')
    assert repr(evt.new_row) == repr(
        {"n": Decimal("12345678901234567890.123456780"), "f": 1.0, "b": b"\xde\xad", "z": None})


def test_a_csv_direct_script_names_the_keys_it_writes_differently():
    from r2g.generators.arangoimport import CsvImportGenerator

    def table(name: str, data_type: str) -> Table:
        return Table(name=name, primary_key=["k"], columns=[
            Column(name="k", data_type=data_type, is_primary_key=True, is_nullable=False)])

    schema = Schema(tables={n: table(n, t) for n, t in {
        "flag": "boolean", "at": "timestamp with time zone", "f": "double precision",
        "ok_int": "integer", "ok_text": "text", "ok_num": "numeric(10,2)"}.items()})
    config = MappingConfig(collections={
        n: CollectionMapping(source_table=n, target_collection=n) for n in schema.tables})
    gen = CsvImportGenerator(config, schema, "http://h:8529", "db", "root", "", ".")
    (warning,) = gen.text_conversion_warnings()
    assert "flag.k, at.k, f.k." in warning and "ok_" not in warning


def test_transform_all_reads_a_decimal_key_with_every_digit(tmp_path):
    from r2g.input.dump_reader import DumpReader

    table = Table(name="t", primary_key=["k"], columns=[
        Column(name="k", data_type="numeric(10,2)", is_primary_key=True)])
    (tmp_path / "t.csv").write_text("k\n1.50\n2.00\n", encoding="utf-8")
    rows = DumpReader(str(tmp_path / "t.csv"), table=table).read_dataframe().to_dicts()
    assert [row_key(table, r, "_", key_fields=None) for r in rows] == ["1.50", "2.00"]
