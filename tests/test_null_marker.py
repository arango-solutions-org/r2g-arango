"""``--null-value``: NULL written as a marker, so arangox loads nullable text exactly.

A plain CSV dump writes NULL as an empty field. Typed ``string`` that loads as ``""``,
and untyped it stays null but text such as ``true`` turns into a boolean, so neither
is right for a nullable text column. With a marker both are: the dump writes it, the
script names it, and text equal to it is refused, since it would load as null.
"""

from __future__ import annotations

import datetime
import shlex
import subprocess

import pytest
from test_csv_import_generator import ecommerce_config, ecommerce_schema  # noqa: F401
from typer.testing import CliRunner

from r2g.config import ConfigManager
from r2g.connectors.base import check_null_marker, refuse_marker_in_copy, write_rows_csv
from r2g.connectors.csv_source import CsvConnector
from r2g.connectors.postgres import copy_csv_sql
from r2g.data_validator import validate_data
from r2g.generators.arangoimport import CsvImportGenerator
from r2g.input.dump_reader import DumpReader
from r2g.main import app
from r2g.types import Column, ForeignKey, Schema, Table

MARKER = "__NULL__"
runner = CliRunner()


class TestTheMarker:
    @pytest.mark.parametrize("marker", ["__NULL__", "\\N", "NULL", "-", "a b", "$(x)"])
    def test_plain_text_is_accepted(self, marker):
        assert check_null_marker(marker) == marker

    @pytest.mark.parametrize("marker", ["", " ", " x", "x ", "a,b", 'a"b', "a\nb", "a\tb", "é", "\x00"])
    def test_text_csv_would_quote_or_a_reader_would_miss_is_refused(self, marker):
        with pytest.raises(ValueError, match="cannot stand for NULL"):
            check_null_marker(marker)

    def test_the_files_own_delimiter_is_refused(self):
        with pytest.raises(ValueError, match="cannot stand for NULL"):
            check_null_marker("a|b", "|")


class TestRowsWrittenByR2g:
    """MySQL, SQL Server and Snowflake dumps."""

    def test_null_and_empty_text_are_told_apart(self, tmp_path):
        out = tmp_path / "t.csv"
        rows = [(1, None, ""), (2, "true", "00789")]
        assert write_rows_csv(out, ["id", "a", "b"], rows, null_value=MARKER) == 2
        assert out.read_text() == "id,a,b\n1,__NULL__,\n2,true,00789\n"

    def test_without_a_marker_nothing_changes(self, tmp_path):
        out = tmp_path / "t.csv"
        write_rows_csv(out, ["id", "a"], [(1, None), (2, MARKER)])
        assert out.read_text() == "id,a\n1,\n2,__NULL__\n"

    @pytest.mark.parametrize(
        ("marker", "value"),
        [(MARKER, MARKER), ("7", 7), ("2026-12-28", datetime.date(2026, 12, 28))],
    )
    def test_a_value_that_reads_as_the_marker_is_refused_and_leaves_no_file(self, tmp_path, marker, value):
        out = tmp_path / "orders.csv"
        with pytest.raises(ValueError, match="table orders holds the text"):
            write_rows_csv(out, ["id", "a"], [("a", "fine"), ("b", value)], null_value=marker)
        assert not out.exists()


class TestClickHouse:
    @staticmethod
    def _session(monkeypatch, rows):
        from r2g.connectors.clickhouse import ClickHouseSession

        session = ClickHouseSession.__new__(ClickHouseSession)
        monkeypatch.setattr(session, "stream_rows", lambda table: iter(rows), raising=False)
        return session

    def test_marker(self, monkeypatch, tmp_path):
        session = self._session(monkeypatch, [{"id": 1, "a": None}, {"id": 2, "a": ""}])
        out = tmp_path / "t.csv"
        assert session.dump_table_to_csv("t", out, null_value=MARKER) == 2
        assert out.read_text() == "id,a\n1,__NULL__\n2,\n"

    def test_collision(self, monkeypatch, tmp_path):
        session = self._session(monkeypatch, [{"id": 1, "a": MARKER}])
        with pytest.raises(ValueError, match="holds the text"):
            session.dump_table_to_csv("t", tmp_path / "t.csv", null_value=MARKER)
        assert not (tmp_path / "t.csv").exists()


class TestPostgresCopy:
    def test_the_marker_is_a_quoted_literal(self):
        assert copy_csv_sql("public", "t").as_string(None) == (
            'COPY "public"."t" TO STDOUT WITH CSV HEADER'
        )
        assert copy_csv_sql("public", "t", null_value="it's").as_string(None) == (
            'COPY "public"."t" TO STDOUT WITH CSV HEADER NULL \'it\'\'s\''
        )

    @pytest.mark.parametrize("body", [
        '1,"__NULL__",x',              # the whole field, between separators
        '1,x,"__NULL__"',              # at the end of a line
        '"__NULL__",x,y',              # at its start
        '1,"two\nlines","__NULL__"',   # after a field that spans lines
    ])
    def test_a_quoted_marker_is_a_value(self, tmp_path, body):
        out = tmp_path / "t.csv"
        out.write_text(f"a,b,c\n{body}\n", encoding="utf-8")
        with pytest.raises(ValueError, match="table t holds the text"):
            refuse_marker_in_copy(out, MARKER)
        assert not out.exists()

    @pytest.mark.parametrize("body", [
        "1,__NULL__,x",                       # NULL itself
        '1,"say ""__NULL__"" now",x',         # the marker, quoted inside a value
        '1,"a,""__NULL__"",b",x',             # the same, next to commas
        '1,"line\n""__NULL__""\nline",x',     # alone on a line of a value
        '1,"x__NULL__",y',                    # part of a value
    ])
    def test_a_bare_or_embedded_marker_is_not(self, tmp_path, body):
        out = tmp_path / "t.csv"
        out.write_text(f"a,b,c\n{body}\n", encoding="utf-8")
        refuse_marker_in_copy(out, MARKER)
        assert out.exists()


class TestCsvSource:
    @staticmethod
    def _dump(tmp_path, body, marker=MARKER, **kwargs):
        src = tmp_path / "src"
        src.mkdir()
        (src / "t.csv").write_text(body, encoding="utf-8")
        out = tmp_path / "out" / "t.csv"
        with CsvConnector(str(src), **kwargs).open_session() as session:
            session.dump_table_to_csv("t", out, null_value=marker)
        return out

    @pytest.mark.parametrize("null_values", [["\\N"], []])
    def test_nulls_get_the_marker_and_other_text_is_kept(self, tmp_path, null_values):
        out = self._dump(tmp_path, 'id,a\n1,\n2,""\n3,00789\n4,"x, y"\n', null_values=null_values)
        assert out.read_text(encoding="utf-8") == 'id,a\n1,__NULL__\n2,""\n3,00789\n4,"x, y"\n'

    def test_the_sources_own_marker_is_replaced(self, tmp_path):
        assert self._dump(tmp_path, "id,a\n1,\\N\n").read_text(encoding="utf-8") == "id,a\n1,__NULL__\n"

    def test_collision(self, tmp_path):
        with pytest.raises(ValueError, match="table t holds the text"):
            self._dump(tmp_path, "id,a\n1,__NULL__\n2,\n")
        assert not (tmp_path / "out" / "t.csv").exists()


class TestTheScript:
    @staticmethod
    def _generator(config, schema, null_value=MARKER, loader="arangox"):
        return CsvImportGenerator(config, schema, loader=loader, null_value=null_value, database="graphdb")

    def test_arangoimport_is_refused(self, ecommerce_config, ecommerce_schema):  # noqa: F811
        with pytest.raises(ValueError, match="needs --loader arangox"):
            self._generator(ecommerce_config, ecommerce_schema, loader="arangoimport")

    def test_a_marker_that_cannot_be_written_is_refused(self, ecommerce_config, ecommerce_schema):  # noqa: F811
        with pytest.raises(ValueError, match="cannot stand for NULL"):
            self._generator(ecommerce_config, ecommerce_schema, null_value="a\nrm -rf /")

    def test_nullable_text_is_typed_and_no_longer_warned_about(
        self, ecommerce_config, ecommerce_schema  # noqa: F811
    ):
        plain = self._generator(ecommerce_config, ecommerce_schema, null_value=None)
        marked = self._generator(ecommerce_config, ecommerce_schema)
        assert "notes=string" not in plain._datatype_flags("orders")
        assert "notes=string" in marked._datatype_flags("orders")
        assert plain.nullable_text_columns() and not marked.nullable_text_columns()
        assert "--null-value" in plain.text_conversion_warnings()[0]
        assert not marked.text_conversion_warnings()

    @pytest.mark.parametrize("marker", [MARKER, "\\N", "-", "-999", "it's", "$(touch x)", "@HOME@"])
    def test_every_import_names_the_marker_as_one_word(
        self, ecommerce_config, ecommerce_schema, marker  # noqa: F811
    ):
        gen = self._generator(ecommerce_config, ecommerce_schema, null_value=marker)
        specs = (*gen.build_document_specs(), *gen.build_edge_specs())
        assert specs
        for spec in specs:
            words = shlex.split(spec.command.replace(" \\\n    ", " "))
            assert words.count(f"--null-value={marker}") == 1
        script = gen.render_script()
        assert f"The CSV files must hold {marker} for NULL" in script
        assert subprocess.run(["bash", "-n"], input=script, text=True).returncode == 0

    def test_without_a_marker_the_script_does_not_mention_one_in_a_command(
        self, ecommerce_config, ecommerce_schema  # noqa: F811
    ):
        gen = self._generator(ecommerce_config, ecommerce_schema, null_value=None)
        assert all("--null-value" not in s.command for s in gen.build_document_specs())


def _people() -> Schema:
    return Schema(tables={"people": Table(
        name="people",
        columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="nick", data_type="text", is_nullable=True),
            Column(name="boss", data_type="integer", is_nullable=True),
        ],
        primary_key=["id"],
        foreign_keys=[ForeignKey(column="boss", foreign_table="people", foreign_column="id",
                                 constraint_name="fk_boss")],
    )})


class TestTheOtherReaders:
    """The JSONL path and the pre-flight check read the same files."""

    @pytest.fixture
    def files(self, tmp_path):
        schema = _people()
        dumps = tmp_path / "dumps"
        dumps.mkdir()
        (dumps / "people.csv").write_text('id,nick,boss\n1,__NULL__,__NULL__\n2,"",1\n', encoding="utf-8")
        (tmp_path / "schema.json").write_text(schema.model_dump_json(), encoding="utf-8")
        ConfigManager.save_config(ConfigManager.generate_default_config(schema), str(tmp_path / "map.yaml"))
        return tmp_path

    def test_transform_all(self, files):
        result = runner.invoke(app, [
            "transform-all", "--schema", str(files / "schema.json"), "--config", str(files / "map.yaml"),
            "--input-dir", str(files / "dumps"), "--output-dir", str(files / "out"), "--null-value", MARKER,
        ])
        assert result.exit_code == 0, result.output
        written = {p.name: p.read_text() for p in (files / "out").glob("*.jsonl")}
        assert MARKER not in "".join(written.values())
        # Blank text in a nullable column is null on this path, marker or not (NodeTransformer).
        assert written["people.jsonl"].count('"nick": null') == 2
        (edges,) = [text for name, text in written.items() if name != "people.jsonl"]
        assert len(edges.splitlines()) == 1

    @pytest.mark.parametrize("command", ["transform-nodes", "transform-edges"])
    def test_one_table(self, files, command):
        out = files / "one.jsonl"
        result = runner.invoke(app, [
            command, "--schema", str(files / "schema.json"), "--config", str(files / "map.yaml"),
            "--table", "people", "--input", str(files / "dumps" / "people.csv"),
            "--output", str(out), "--null-value", MARKER,
        ])
        assert result.exit_code == 0, result.output
        assert out.read_text() and MARKER not in out.read_text()

    @pytest.mark.parametrize("empty", ["", '""'])
    def test_an_empty_string_in_a_required_column_stays_one(self, tmp_path, empty):
        """PostgreSQL writes it bare when NULL has a marker; r2g's CSV-source dump quotes it."""
        table = Table(name="t", primary_key=["id"], columns=[
            Column(name="id", data_type="integer", is_nullable=False, is_primary_key=True),
            Column(name="code", data_type="text", is_nullable=False),
            Column(name="n", data_type="integer", is_nullable=True),
        ])
        path = tmp_path / "t.csv"
        path.write_text(f"id,code,n\n1,{empty},__NULL__\n2,007,5\n", encoding="utf-8")
        reader = DumpReader(str(path), table=table, null_marker=MARKER)
        wanted = [{"id": 1, "code": "", "n": None}, {"id": 2, "code": "007", "n": 5}]
        assert list(reader.read_rows()) == wanted
        assert [row for chunk in reader.read_chunks(1) for row in chunk.to_dicts()] == wanted

    def test_validate_data(self, files):
        config = ConfigManager.load_config(str(files / "map.yaml"))
        assert validate_data(_people(), config, files / "dumps", null_value=MARKER).is_clean
        assert not validate_data(_people(), config, files / "dumps").is_clean

    @pytest.mark.parametrize(("extra", "said"), [
        (["--null-value", MARKER], "needs --loader arangox"),
        (["--loader", "arangox", "--null-value", "a,b"], "cannot stand for NULL"),
    ])
    def test_generate_csv_import_refuses(self, files, extra, said):
        out = files / "import.sh"
        result = runner.invoke(app, [
            "generate-csv-import", "--schema", str(files / "schema.json"), "--config", str(files / "map.yaml"),
            "--data-dir", str(files / "dumps"), "--output", str(out), "--database", "graphdb", *extra,
        ], env={"COLUMNS": "400"})
        assert result.exit_code != 0
        assert said in " ".join(result.output.split())
        assert not out.exists()
