"""What a CSV file that cannot be read says must not repeat the file's values.

After an unclosed quote Polars quotes the whole rest of the file in its error, so a
classified column reached logs, load history and the API.
"""

from __future__ import annotations

import polars as pl
import pytest
from structlog.testing import capture_logs

from r2g.connectors import csv_source
from r2g.connectors.csv_source import CsvConnector, rows_since
from r2g.fk_inference import CsvValueSampler
from r2g.input import dump_reader
from r2g.input.dump_reader import DumpReader, polars_problem

OPEN_QUOTE = 'id,name,ssn\n1,Ann,111-SECRET\n2,"Bo,222-SECRET\n3,Cy,333-SECRET\n'


@pytest.fixture
def folder(tmp_path):
    (tmp_path / "people.csv").write_text(OPEN_QUOTE)
    return tmp_path


READS = {
    "whole": lambda d: DumpReader(d / "people.csv").read_dataframe(),
    "chunks": lambda d: list(DumpReader(d / "people.csv").read_chunks(2)),
    "snapshot": lambda d: CsvConnector(str(d)).get_schema(),
    "stream": lambda d: list(CsvConnector(str(d)).open_session().stream_rows("people")),
    "since": lambda d: CsvConnector(str(d)).open_session().count_rows(
        "people", since_column="id", since_value="1"),
    "dump": lambda d: CsvConnector(str(d)).open_session().dump_table_to_csv(
        "people", d / "out.txt"),
}


class _Log:
    def __init__(self):
        self.lines: list[str] = []

    def __getattr__(self, _level):
        return lambda event, **kw: self.lines.append(f"{event} {kw}")


@pytest.mark.parametrize("read", READS.values(), ids=READS)
def test_an_unclosed_quote_names_the_column_and_no_value(folder, monkeypatch, read):
    log = _Log()
    monkeypatch.setattr(dump_reader, "logger", log)
    monkeypatch.setattr(csv_source, "logger", log)
    with pytest.raises(Exception) as caught:
        read(folder)
    assert "column 'name' (column number 2)" in str(caught.value)
    said = str(caught.value) + "".join(log.lines)
    assert "SECRET" not in said and "Bo" not in said


def test_the_sampler_logs_no_value(folder, monkeypatch):
    from r2g import fk_inference

    log = _Log()
    monkeypatch.setattr(fk_inference, "logger", log)
    with capture_logs() as all_logs:  # whichever module logs it
        assert CsvValueSampler(str(folder)).sample_values("people", "name") == []
    assert "csv_sampler_read_failed" in log.lines[0] and "'name'" in log.lines[0]
    assert "SECRET" not in f"{log.lines}{all_logs}"


def test_a_value_that_does_not_convert_is_not_repeated():
    frame = pl.DataFrame({"ssn": ["111-SECRET", "222-SECRET"]})
    with pytest.raises(pl.exceptions.PolarsError) as caught:
        frame.select(pl.col("ssn").cast(pl.Int64))
    assert "SECRET" in str(caught.value)  # what Polars itself says
    assert polars_problem(caught.value) == "could not convert a value in column 'ssn'"


@pytest.mark.parametrize("text", [
    "something new: 111-SECRET",
    # A value shaped like the place names the wrong column, never the value's own text
    # beyond a column name: the last place in the message is Polars's.
    "could not parse `x at column 'SECRET' (column number 9)` as dtype `i64` "
    "at column 'n' (column number 2)",
])
def test_wording_it_does_not_know_gives_no_text(text):
    assert "SECRET" not in polars_problem(pl.exceptions.ComputeError(text))


def test_messages_without_a_value_are_kept():
    ragged = "found more fields than defined in 'Schema'\n\nConsider ..."
    assert polars_problem(pl.exceptions.ComputeError(ragged)) == (
        "found more fields than defined in 'Schema'")


def test_rows_since_still_filters():
    frame = pl.DataFrame({"n": [1, 2, 3]})
    assert rows_since(frame, "n", "2")["n"].to_list() == [2, 3]
