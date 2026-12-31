"""A CSV header's doubled quote is one quote in the column name (#216).

In CSV a quoted field writes one ``"`` as ``""``. Polars undoes that in values
but not in the header, so r2g named the column ``odd ""name""``. Every reader
of a CSV file, the CSV source's and the dump reader a database export goes
through, must give the name as the file means it, and all of them must agree.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from r2g.connectors.csv_source import CsvConnector, CsvSession
from r2g.fk_inference import CsvValueSampler
from r2g.input.dump_reader import DumpReader, header_renames, overrides_for_polars
from r2g.types import Column, Table

ODD = 'odd "name"'
# Polars's name for it, and how a CSV header writes it: quoted, quote doubled.
POLARS_ODD = 'odd ""name""'
ODD_CSV = '"odd ""name"""'


def _write(folder: Path, name: str, text: str, encoding: str = "utf-8") -> Path:
    path = folder / name
    path.write_bytes(text.encode(encoding))
    return path


# ── The helper ──────────────────────────────────────────────────────


class TestHeaderRenames:
    def test_a_doubled_quote_is_one_quote(self, tmp_path):
        path = _write(tmp_path, "t.csv", f"id,{ODD_CSV},plain\n1,a,x\n")
        assert header_renames(path) == {POLARS_ODD: ODD}

    def test_nothing_to_rename_is_empty(self, tmp_path):
        plain = _write(tmp_path, "plain.csv", "id,name\n1,a\n")
        assert header_renames(plain) == {}

    def test_a_file_without_a_header_row_is_left_alone(self, tmp_path):
        path = _write(tmp_path, "t.csv", f"{ODD_CSV},b\n1,2\n")
        assert header_renames(path, has_header=False) == {}

    def test_a_repeated_name_keeps_the_suffix_polars_gives_it(self, tmp_path):
        path = _write(tmp_path, "t.csv", f"{ODD_CSV},a,a,{ODD_CSV}\n1,2,3,4\n")
        assert header_renames(path) == {
            POLARS_ODD: ODD,
            f"{POLARS_ODD}_duplicated_0": f"{ODD}_duplicated_0",
        }

    def test_a_doubled_quote_outside_quotes_is_kept(self, tmp_path):
        """Only a quoted field escapes quotes; ``a""b`` unquoted has two quote characters."""
        path = _write(tmp_path, "t.csv", 'id,a""b\n1,2\n')
        assert header_renames(path) == {}

    def test_other_delimiters_byte_order_marks_and_line_breaks(self, tmp_path):
        tab = _write(tmp_path, "t.tsv", f"id\t{ODD_CSV}\n1\t2\n")
        assert header_renames(tab, separator="\t") == {POLARS_ODD: ODD}
        bom = _write(tmp_path, "bom.csv", f"\ufeffid,{ODD_CSV}\n1,2\n")
        assert header_renames(bom) == {POLARS_ODD: ODD}
        broken = _write(tmp_path, "nl.csv", 'id,"two ""line""\nname"\n1,2\n')
        assert header_renames(broken) == {'two ""line""\nname': 'two "line"\nname'}

    def test_a_rename_that_would_repeat_a_name_is_not_made(self, tmp_path):
        """Polars cannot hold two columns with one name, so its own names stand."""
        path = _write(tmp_path, "t.csv", '"a""b",a"b\n1,2\n')
        assert header_renames(path) == {}

    def test_an_unreadable_or_missing_file_is_empty(self, tmp_path):
        assert header_renames(tmp_path / "missing.csv") == {}
        latin = _write(tmp_path, "latin.csv", f"id,{ODD_CSV},caf\u00e9\n1,2,3\n", encoding="latin-1")
        assert header_renames(latin) == {}

    def test_overrides_are_keyed_by_the_names_polars_reads(self):
        renames = {POLARS_ODD: ODD}
        overrides = {ODD: pl.String, "id": pl.String}
        assert overrides_for_polars(renames, overrides) == {POLARS_ODD: pl.String, "id": pl.String}
        assert overrides_for_polars({}, overrides) == overrides


# ── The CSV source ──────────────────────────────────────────────────


@pytest.fixture
def folder(tmp_path):
    _write(
        tmp_path,
        "people.csv",
        f"id,{ODD_CSV},team,updated\n1,x,10,2026-01-01\n2,y,10,2026-02-01\n3,x,20,2026-03-01\n",
    )
    _write(tmp_path, "teams.csv", f"{ODD_CSV}\nx\ny\nz\n")
    return tmp_path


class TestCsvSource:
    def test_the_schema_has_the_name(self, folder):
        schema = CsvConnector(str(folder)).get_schema()
        people = schema.tables["people"]
        assert [c.name for c in people.columns] == ["id", ODD, "team", "updated"]
        assert people.primary_key == ["id"]
        assert [c.name for c in schema.tables["teams"].columns] == [ODD]

    def test_a_wide_number_column_with_a_quoted_name_is_text_under_that_name(self, tmp_path):
        """The re-read of a too-large whole number keys on Polars's name, then renames."""
        big = "10000000000000000001"
        _write(tmp_path, "t.csv", f"id,{ODD_CSV}\n1,{big}\n")
        table = CsvConnector(str(tmp_path)).get_schema().tables["t"]
        assert [(c.name, c.data_type) for c in table.columns][1] == (ODD, "text")
        assert next(iter(CsvSession(str(tmp_path)).stream_rows("t"))) == {"id": 1, ODD: big}

    def test_the_session_streams_and_counts_under_the_name(self, folder):
        session = CsvSession(str(folder))
        rows = list(session.stream_rows("people"))
        assert rows[0]["id"] == 1 and rows[0][ODD] == "x"
        assert POLARS_ODD not in rows[0]
        assert session.count_rows("people") == 3

    def test_since_finds_a_column_by_the_name(self, tmp_path):
        _write(tmp_path, "t.csv", 'id,"since ""at"""\n1,2026-01-01\n2,2026-03-01\n')
        session = CsvSession(str(tmp_path))
        since = dict(since_column='since "at"', since_value="2026-02-01")
        assert session.count_rows("t", **since) == 1
        assert [r["id"] for r in session.stream_rows("t", **since)] == [2]

    def test_a_dump_writes_the_header_as_the_file_did(self, folder, tmp_path):
        """With null markers the dump is rewritten; Polars's name would double the quotes again."""
        out = tmp_path / "out" / "people.csv"
        assert CsvSession(str(folder)).dump_table_to_csv("people", out) == 3
        assert out.read_text().splitlines()[0] == f"id,{ODD_CSV},team,updated"
        assert DumpReader(str(out)).read_dataframe().columns == ["id", ODD, "team", "updated"]


# ── A database export's dump ────────────────────────────────────────


class TestDumpReader:
    @pytest.fixture
    def dump(self, tmp_path):
        return _write(tmp_path, "t.csv", f"id,{ODD_CSV}\n1,007\n2,008\n")

    @pytest.fixture
    def table(self):
        """The source declares the column as text, so ``007`` must keep its zeros."""
        columns = [Column(name="id", data_type="integer"), Column(name=ODD, data_type="text")]
        return Table(name="t", columns=columns, primary_key=["id"], foreign_keys=[])

    def test_rows_carry_the_name_and_the_declared_type(self, dump, table):
        reader = DumpReader(str(dump), table=table)
        assert list(reader.read_rows()) == [{"id": 1, ODD: "007"}, {"id": 2, ODD: "008"}]
        assert reader.row_count() == 2

    def test_chunks_carry_the_name_and_the_declared_type(self, dump, table):
        chunks = list(DumpReader(str(dump), table=table).read_chunks(1))
        assert [c.row(0, named=True) for c in chunks] == [{"id": 1, ODD: "007"}, {"id": 2, ODD: "008"}]

    def test_a_file_without_a_header_row_reads_as_before(self, tmp_path):
        path = _write(tmp_path, "t.csv", f"1,{ODD_CSV}\n")
        assert list(DumpReader(str(path), has_header=False).read_rows()) == [{"0": 1, "1": ODD}]


# ── The value sampler ───────────────────────────────────────────────


class TestCsvValueSampler:
    """r2g's sampler builds on RSA's, which may still read Polars's names."""

    def test_the_sampler_finds_columns_by_the_name(self, folder):
        sampler = CsvValueSampler(str(folder), limit=1000)
        assert sampler("people", ODD, "teams", ODD) == 1.0
        assert sampler.distinct_ratio("people", ODD) == pytest.approx(2 / 3)
        assert sampler.sample_values("people", ODD) == ["x", "y"]
        assert sampler.group_single_valued("people", [ODD], "team") == pytest.approx(0.5)

    def test_a_plain_header_reads_as_before(self, tmp_path):
        _write(tmp_path, "a.csv", "id,code\n1,x\n2,y\n")
        sampler = CsvValueSampler(str(tmp_path), limit=1000)
        assert sampler.sample_values("a", "code") == ["x", "y"]
        assert sampler.sample_values("missing", "code") == []


# ── The arangoimport command ────────────────────────────────────────


def test_a_csv_direct_rename_names_the_column_as_arangoimport_reads_it(folder):
    """arangoimport (3.12) reads the header as ``odd "name"``, so ``--translate``
    must use that name: given Polars's name it matched nothing and renamed nothing."""
    import shlex

    from r2g.generators.arangoimport import CsvImportGenerator
    from r2g.types import CollectionMapping, MappingConfig

    schema = CsvConnector(str(folder)).get_schema()
    # A mapping renames a column by the name the schema reports, as Studio offers it.
    source = schema.tables["people"].columns[1].name
    config = MappingConfig(
        collections={
            "people": CollectionMapping(
                source_table="people", target_collection="people", field_mappings={source: "label"}
            )
        },
        edges=[],
    )
    specs = CsvImportGenerator(config, schema, data_dir=str(folder), database="graphdb").build_document_specs()
    args = shlex.split(specs[0].command.replace("\\\n", " "))
    translations = [args[i + 1] for i, arg in enumerate(args) if arg == "--translate"]
    assert f"{ODD}=label" in translations
