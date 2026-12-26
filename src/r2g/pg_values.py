"""Read PostgreSQL's text form of a value as the value the driver returns for it.

``stream`` gets typed values from the driver; change capture and dump files carry text. A
document's key is made with ``str(value)``, so a value left as text gave the same row two
keys: ``1.5`` and ``1.50``, or ``2026-01-02 03:04:05+00`` and ``2026-01-02 03:04:05+00:00``.
An update then wrote a second document, and a delete found none. ``stream`` sets the form
and the other paths follow it.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from decimal import Decimal
from functools import lru_cache
from typing import Any

from r2g.pg_arrays import parse_pg_array

#: A date and time, or a time of day, with the parts PostgreSQL shortens. ``T`` and ``Z``
#: are how Debezium writes them. A one-digit hour is not PostgreSQL's: it is how Python
#: writes the duration a MySQL ``time`` is read as, which must stay as it is.
_TIME = re.compile(
    r"(?:(\d{4,}-\d\d-\d\d)[ T])?(\d\d:\d\d:\d\d)(?:\.(\d{1,6}))?(Z|[+-]\d\d(?::\d\d){0,2})?$")


@lru_cache(maxsize=None)
def base_type(data_type: str) -> str:
    """*data_type* in lower case, without its length or precision."""
    return " ".join(re.sub(r"\([^)]*\)", " ", data_type).lower().split())


def _time(text: str) -> str:
    """``str()`` of the date or time *text* names: six digits of a fraction, or none, and
    minutes in the offset. The offset stays the session's, as the driver keeps it."""
    m = _TIME.match(text)
    if m is None:
        return text  # infinity, BC, or another DateStyle
    day, clock, fraction, offset = m.groups()
    if fraction and int(fraction):
        clock += "." + fraction.ljust(6, "0")
    if offset == "Z":
        offset = "+00:00"
    elif offset and len(offset) == 3:
        offset += ":00"
    return (f"{day} " if day else "") + clock + (offset or "")


def _bytea(text: str) -> Any:
    return bytes.fromhex(text[2:]) if text.startswith("\\x") else text


_INTEGERS = ("smallint", "integer", "bigint", "int2", "int4", "int8", "oid")
_READERS: dict[str, Callable[[str], Any]] = {
    **dict.fromkeys(_INTEGERS, int),
    **dict.fromkeys(("numeric", "decimal", "number"), Decimal),
    **dict.fromkeys(("real", "double precision", "float4", "float8", "float", "double"), float),
    **dict.fromkeys(("boolean", "bool"),
                    lambda text: {"t": True, "true": True, "f": False, "false": False}.get(
                        text.lower(), text)),
    **dict.fromkeys(("json", "jsonb"), json.loads),
    **dict.fromkeys(
        [f"{name}{zone}" for name in ("timestamp", "time")
         for zone in ("", " without time zone", " with time zone", "tz")], _time),
    "bytea": _bytea,
}


@lru_cache(maxsize=None)
def _driver_reader(base: str) -> Callable[[str], Any] | None:
    """psycopg's own reader of a type; None for one it returns as text, or without psycopg
    (transform-all reads files and does not need it)."""
    try:
        import psycopg
        from psycopg.pq import Format
    except ImportError:
        return None
    info = psycopg.adapters.types.get(base)
    loader = info and psycopg.adapters.get_loader(info.oid, Format.TEXT)
    if not info or not loader:
        return None
    load = loader(info.oid, None).load

    def read(text: str) -> Any:
        try:
            return load(text.encode())
        except psycopg.DataError as err:
            raise ValueError(str(err)) from err

    return read


def is_decimal(data_type: str) -> bool:
    return _READERS.get(base_type(data_type)) is Decimal


def key_differs_from_text(data_type: str) -> bool:
    """Whether a key made from a value of this type can differ from the value's own text."""
    base = base_type(data_type)
    return base in _READERS and base not in _INTEGERS and not is_decimal(base) and base != "json"


def pg_value(text: str, data_type: str) -> Any:
    """The value the driver returns for *text* in a column of *data_type*, or *text* itself
    for a type it returns as text and for anything that does not read as the type."""
    base = base_type(data_type)
    try:
        if base.endswith("[]"):
            element = base.removesuffix("[]").strip()
            if element not in _READERS and _driver_reader("text") and not _driver_reader(element):
                return text  # an array of a type the driver does not know, such as an enum
            items = parse_pg_array(text, element)
            return text if items is None else items
        if base in _READERS:
            return _READERS[base](text)
        reader = _driver_reader(base)
        return text if reader is None else reader(text)
    except (ValueError, ArithmeticError):
        return text


def key_value(value: Any, data_type: str) -> Any:
    """*value* as ``stream`` puts it in a document key.

    Only text is read, and only as a type whose text can differ from ``str()`` of what the
    driver returns, which an integer's does not.
    ``json`` is left alone: PostgreSQL's driver returns an object for it and MySQL's returns
    the text, and a column does not say which source it came from.
    """
    base = base_type(data_type)
    if isinstance(value, int) and not isinstance(value, bool):  # JSON writes 1.0 as 1
        return float(value) if _READERS.get(base) is float else value
    if not isinstance(value, str) or base == "json" or base in _INTEGERS:
        return value
    return pg_value(value, data_type)
