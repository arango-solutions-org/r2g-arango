from __future__ import annotations

import csv
import inspect
import re
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Collection, Dict, Generator, Iterator, Mapping, Optional, Sequence

import polars as pl

from r2g.log import get_logger
from r2g.types import Table

logger = get_logger(__name__)

# Integer types wider than 64 bits. Polars infers one for a column of whole
# numbers when a value does not fit a 64-bit integer. Absent from old Polars,
# which fails on such a value instead.
_WIDE_INTEGER_TYPES = tuple(
    t for t in (getattr(pl, "Int128", None), getattr(pl, "UInt128", None)) if t is not None
)


def wide_integer_columns(schema: Mapping[str, Any]) -> list[str]:
    """Columns of whole numbers too large for a 64-bit integer.

    r2g reads these as text. ArangoDB stores a number above the 64-bit range
    as a double, so its low digits are lost (``10000000000000000001`` comes
    back as ``1e+19``), and such a column usually holds identifiers. Read as
    a number, a value past 128 bits also fails to parse at all.
    """
    return [name for name, dtype in schema.items() if dtype in _WIDE_INTEGER_TYPES]


def text_overrides(columns: Sequence[str]) -> dict[str, Any]:
    """``schema_overrides`` that read ``columns`` as text, as written in the file."""
    return {name: pl.String for name in columns}


_DUPLICATE_SUFFIX = re.compile(r"_duplicated_\d+")

#: Polars messages that hold no value from the file, repeated as they are.
_VALUE_FREE = (
    "found more fields than defined in 'Schema'",
    "invalid utf-8 sequence",
    "empty CSV",
)
_VALUE_FREE_MARK = "_r2g_value_free"
_PARSE_PLACE = re.compile(r"at column '([^'\n]*)' \(column number (\d+)\)")
_CAST_PLACE = re.compile(r"failed in column '([^'\n]*)' for \d+ out of \d+ values")


def polars_problem(err: Exception, known: Collection[str] = ()) -> str:
    """What a Polars error says is wrong, without the file's values.

    Polars repeats what it could not read. After an unclosed quote that is the
    whole rest of the file, classified columns included, and the message goes to
    logs, load history and the API. So only the kind of problem and the column's
    number are taken from it, and any wording not known here gives just the error's
    type. The column's name is given only when it is one of ``known``: a file without
    the header it was said to have has its first row's values for names.
    """
    text = str(err)
    if getattr(err, _VALUE_FREE_MARK, False):  # already said by without_file_values
        return text
    for message in _VALUE_FREE:
        if text.startswith(message):
            return message
    # The value comes before the place in one message and after it in the other.
    parse = _PARSE_PLACE.findall(text) if text.startswith("could not parse ") else []
    if parse:
        column, number = parse[-1]
        named = f" ('{column}')" if column in known else ""
        return (
            f"could not parse a value in column number {number}{named}; "
            "look for an unclosed or stray quote, or a value of another type"
        )
    cast = _CAST_PLACE.search(text) if text.startswith("conversion from ") else None
    if cast:
        column = cast.group(1)
        return "could not convert a value " + (
            f"in column '{column}'" if column in known else "to its column's type")
    return f"Polars could not read it ({type(err).__name__})"


@contextmanager
def without_file_values() -> Iterator[None]:
    """Re-raise a Polars error as the same type, saying only :func:`polars_problem`."""
    try:
        yield
    except pl.exceptions.PolarsError as err:
        said = type(err)(polars_problem(err))
        setattr(said, _VALUE_FREE_MARK, True)
        raise said from None


def header_renames(path: str | Path, separator: str = ",", has_header: bool = True) -> dict[str, str]:
    """The renames that give a CSV file's columns their real names (#216).

    In CSV a quoted field writes one ``"`` as ``""``. Polars undoes that in
    values but not in the header: the quoted header field ``odd ""name""``
    becomes that column name, doubled quotes and all, instead of
    ``odd "name"``. This reads the header row with Python's ``csv`` module
    and maps each such Polars name to the real one, keeping the
    ``_duplicated_<n>`` suffix Polars gives a repeated name.

    Read with Polars's own names and rename the result: ``schema_overrides``
    then keys on the names Polars uses, as everywhere else in r2g. Renaming
    during the read with ``new_columns`` is not safe here, because on Polars
    1.44 ``read_csv`` matches ``schema_overrides`` to the old names and
    ``scan_csv`` to the new ones, and a key that matches nothing is ignored
    without an error.

    Empty when there is nothing to rename: no header, no quote in it, a
    header the two readers split differently, or a rename that would give two
    columns one name. An unquoted ``a""b`` keeps both quotes, as CSV says.
    """
    if not has_header:
        return {}
    try:
        with open(path, newline="", encoding="utf-8-sig") as handle:
            fields = next(csv.reader(handle, delimiter=separator), None)
    except (OSError, UnicodeDecodeError, csv.Error):
        return {}
    if not fields or not any('"' in field for field in fields):
        return {}
    try:
        polars_names = pl.read_csv(str(path), separator=separator, has_header=True, n_rows=0).columns
    except Exception:  # noqa: BLE001 - the caller's own read reports the file's problem
        return {}
    if len(polars_names) != len(fields):
        return {}
    renames: dict[str, str] = {}
    for polars_name, field in zip(polars_names, fields):
        escaped = field.replace('"', '""')
        if escaped != field and polars_name.startswith(escaped):
            rest = polars_name[len(escaped) :]
            if not rest or _DUPLICATE_SUFFIX.fullmatch(rest):
                renames[polars_name] = field + rest
    names = [renames.get(name, name) for name in polars_names]
    if len(set(names)) != len(names):
        # Polars cannot hold two columns with one name; its own names stand.
        logger.warning("csv_header_names_collide", file=Path(path).name)
        return {}
    return renames


def overrides_for_polars(renames: Mapping[str, str], overrides: Mapping[str, Any]) -> dict[str, Any]:
    """``overrides`` keyed by real column names, re-keyed by the names Polars reads."""
    if not renames:
        return dict(overrides)
    back = {real: name for name, real in renames.items()}
    return {back.get(name, name): value for name, value in overrides.items()}


#: The Polars read option that keeps a bare empty text field as ``""``. Polars 1.44
#: turned ``missing_utf8_is_empty_string=True`` into ``empty_string_is_null=False``.
_EMPTY_FIELD_IS_TEXT: dict[str, bool] = (
    {"empty_string_is_null": False}
    if "empty_string_is_null" in inspect.signature(pl.read_csv).parameters
    else {"missing_utf8_is_empty_string": True}
)


class DumpReader:
    def __init__(
        self,
        file_path: str,
        delimiter: str = ",",
        has_header: bool = True,
        null_values: Optional[Sequence[str]] = None,
        table: Optional[Table] = None,
        secrets: Sequence[str] = (),
        null_marker: Optional[str] = None,
    ):
        self.file_path = Path(file_path)
        #: Masked in what is logged: a CSV source's path may hold a filled-in value.
        self._secrets = tuple(secrets)
        self.delimiter = delimiter
        self.has_header = has_header
        # The source's text columns are read as text: inferred, a text zip ``00789`` became
        # the number 789 and a text key ``007`` the key ``7``, unlike a live read of the same row.
        self.text_columns: dict[str, Any] = {}
        if table is not None:
            from r2g.config import pg_type_to_json_type
            from r2g.pg_values import is_decimal

            # So is a decimal with a fraction: inferred, a key 1.50 became 1.5.
            self.text_columns = text_overrides([
                c.name for c in table.columns
                if (kind := pg_type_to_json_type(c.data_type)) == "string"
                or (kind == "float" and is_decimal(c.data_type))
            ])
        # Text that reads as null besides an unquoted empty field, which Polars
        # already reads as null. None or empty adds nothing.
        self.null_values = tuple(null_values or ())
        # The ``--null-value`` the file was dumped with. Such a dump writes only NULL
        # as the marker, and PostgreSQL writes an empty string in it as a bare empty
        # field, so in a text column that field is "" and not null.
        self.null_marker = null_marker

    def _logged(self, err: Exception) -> dict[str, str]:
        from r2g.security import redact

        return {
            "path": redact(str(self.file_path), self._secrets) if self._secrets else str(self.file_path),
            "error": redact(str(err), self._secrets) if self._secrets else str(err),
        }

    def _csv_path(self) -> str:
        return str(self.file_path)

    def _header_renames(self) -> dict[str, str]:
        """Polars name -> real name for the file's header (#216); see :func:`header_renames`."""
        return header_renames(self.file_path, self.delimiter, self.has_header)

    def _polars_csv_kwargs(self, renames: Optional[Mapping[str, str]] = None) -> dict[str, Any]:
        """Read options, with ``schema_overrides`` keyed by the names Polars reads.

        ``text_columns`` holds the table's real column names; ``renames`` maps
        the file's Polars names to those (:meth:`_header_renames`).
        """
        kwargs: dict[str, Any] = {
            "separator": self.delimiter,
            "has_header": self.has_header,
            # Type each column from the whole file, as the CSV source's
            # snapshot does. Polars' default looks at the first 100 rows only
            # and then fails on a later value that does not fit (text in a
            # column that began with whole numbers).
            "infer_schema_length": None,
        }
        if self.null_values:
            kwargs["null_values"] = list(self.null_values)
        if self.null_marker is not None:
            kwargs["null_values"] = [*self.null_values, self.null_marker]
            kwargs.update(_EMPTY_FIELD_IS_TEXT)
        if self.text_columns:
            kwargs["schema_overrides"] = overrides_for_polars(renames or {}, self.text_columns)
        return kwargs

    def _with_text(self, kwargs: dict[str, Any], columns: Sequence[str]) -> dict[str, Any]:
        overrides = {**kwargs.get("schema_overrides", {}), **text_overrides(columns)}
        return {**kwargs, "schema_overrides": overrides}

    def read_dataframe(self) -> pl.DataFrame:
        if not self.file_path.exists():
            raise FileNotFoundError(f"Dump file not found: {self.file_path}")
        renames = self._header_renames()
        path, kwargs = self._csv_path(), self._polars_csv_kwargs(renames)
        try:
            with without_file_values():
                try:
                    frame = pl.read_csv(path, **kwargs)
                    wide = wide_integer_columns(frame.schema)
                except pl.exceptions.ComputeError:
                    # A whole number past 128 bits does not parse as the integer
                    # Polars inferred for its column. Any other failure is real.
                    wide = wide_integer_columns(pl.scan_csv(path, **kwargs).collect_schema())
                    if not wide:
                        raise
                if wide:
                    # Rare, so the second read is paid only by a file that needs it.
                    frame = pl.read_csv(path, **self._with_text(kwargs, wide))
                return frame.rename(renames) if renames else frame
        except Exception as e:
            logger.error("error_reading_dump", **self._logged(e))
            raise

    def row_count(self) -> int:
        if not self.file_path.exists():
            raise FileNotFoundError(f"Dump file not found: {self.file_path}")
        try:
            with without_file_values():
                lf = pl.scan_csv(self._csv_path(), **self._polars_csv_kwargs(self._header_renames()))
                return int(lf.select(pl.len()).collect().item())
        except Exception as e:
            logger.error("error_counting_rows", **self._logged(e))
            raise

    def read_chunks(self, chunk_size: int) -> Iterator[pl.DataFrame]:
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        if not self.file_path.exists():
            raise FileNotFoundError(f"Dump file not found: {self.file_path}")
        try:
            with without_file_values():
                renames = self._header_renames()
                path, kwargs = self._csv_path(), self._polars_csv_kwargs(renames)
                lf = pl.scan_csv(path, **kwargs)
                wide = wide_integer_columns(lf.collect_schema())
                if wide:
                    lf = pl.scan_csv(path, **self._with_text(kwargs, wide))
                if renames:
                    lf = lf.rename(renames)
                yield from lf.collect_batches(chunk_size=chunk_size)
        except Exception as e:
            logger.error("error_reading_chunks", **self._logged(e))
            raise

    def read_rows(self) -> Generator[Dict[str, Any], None, None]:
        df = self.read_dataframe()
        if self.has_header:
            for row in df.iter_rows(named=True):
                yield dict(row)
        else:
            for values in df.iter_rows(named=False):
                yield {str(i): val for i, val in enumerate(values)}
