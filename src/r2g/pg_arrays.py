"""Read PostgreSQL's text form of an array, ``{1,NULL,"a,b"}``.

A driver that knows the type returns a list already. Change capture and dump files carry
the text, which has to be decoded to the same list, or one column holds ``[1, 2]`` after a
load and ``["1", "2"]`` after an update.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any

#: One token: a brace, a comma, a quoted element, or a bare one.
_TOKEN = re.compile(r'\s*(?:([{},])|"((?:[^"\\]|\\.)*)"|((?:[^{},"\\]|\\.)+))', re.DOTALL)
#: Bounds are printed only when an array does not start at 1: ``[0:1]={a,b}``.
_BOUNDS = re.compile(r"^(?:\[[+-]?\d+:[+-]?\d+\])+=")

_ELEMENTS: dict[str, Callable[[str], Any]] = {
    **dict.fromkeys(("smallint", "integer", "bigint", "int2", "int4", "int8", "oid"), int),
    **dict.fromkeys(("numeric", "real", "double precision", "float4", "float8"), float),
    **dict.fromkeys(("boolean", "bool"), lambda text: text in ("t", "true")),
    **dict.fromkeys(("json", "jsonb"), json.loads),
}


def parse_pg_array(text: str, element_type: str | None = None) -> list[Any] | None:
    """The list *text* stands for, nested as the array is; None when it is not an array.

    Elements are read as *element_type* (``integer``, ``numeric(10,2)``); without one, or
    for a type with no JSON form of its own, they stay text. An unquoted ``NULL`` is None.
    """
    convert = _ELEMENTS.get(re.sub(r"\(.*?\)", "", element_type or "").strip(), str)
    body = _BOUNDS.sub("", text.strip())
    stack: list[list[Any]] = []
    pos = 0
    while pos < len(body):
        m = _TOKEN.match(body, pos)
        if m is None:
            return None
        pos = m.end()
        brace, quoted, bare = m.groups()
        if brace == "{":
            level: list[Any] = []
            if stack:
                stack[-1].append(level)
            stack.append(level)
        elif not stack:
            return None
        elif brace == "}":
            closed = stack.pop()
            if not stack:
                return closed if pos == len(body) else None
        elif brace == ",":
            continue
        elif quoted is None and bare.strip().upper() == "NULL":
            stack[-1].append(None)
        else:
            raw = quoted if quoted is not None else bare.strip()
            try:
                stack[-1].append(convert(re.sub(r"\\(.)", r"\1", raw, flags=re.DOTALL)))
            except ValueError:
                return None
    return None
