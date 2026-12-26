"""PostgreSQL's text form of an array, decoded to the list a typed read returns."""

from __future__ import annotations

import pytest

from r2g.pg_arrays import parse_pg_array


@pytest.mark.parametrize("text, element, expected", [
    ("{}", "integer", []),
    ("{1,NULL,2}", "integer", [1, None, 2]),
    ("{1.50,2}", "numeric(10,2)", [1.5, 2.0]),
    ("{t,f}", "boolean", [True, False]),
    ("{{1,2},{3,4}}", "integer", [[1, 2], [3, 4]]),
    ("[0:1]={7,8}", "integer", [7, 8]),
    ('{a,"b c",NULL,"NULL","x,y","{z}",""}', "text", ["a", "b c", None, "NULL", "x,y", "{z}", ""]),
    (r'{"q\"x","back\\slash"}', "text", ['q"x', "back\\slash"]),
    ('{"{\\"a\\": 1}"}', "jsonb", [{"a": 1}]),
    ("{1,2}", None, ["1", "2"]),  # a dump file does not say the element type
])
def test_decodes(text, element, expected):
    assert parse_pg_array(text, element) == expected


@pytest.mark.parametrize("text", ["", "plain", "{1,2", "1,2}", "{1}x", "{1}{2}", '{"open}', '{"a": 1}'])
def test_anything_else_is_not_an_array(text):
    assert parse_pg_array(text, "integer") is None
