"""``docs/PRD.md`` is read as tables and cited by marker (``P6.14``), so its tables
must render and its markers must resolve.

A blank line inside a table, or one cell too many, makes GitHub show the rows as
plain text or drop the last cell, which is where a requirement's status is.
"""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LINES = (ROOT / "docs" / "PRD.md").read_text(encoding="utf-8").splitlines()

MARKER = r"P\d+[a-z]?(?:\.\d+)+"
#: Changelog-like rows at the end, which name a marker many times over.
HISTORY = LINES.index("## Document history")


def _cells(row: str) -> int:
    """GitHub splits a row at every unescaped pipe, inside code spans too."""
    return len(re.findall(r"(?<!\\)\|", row.strip())) - 1


def _tables() -> list[list[tuple[int, str]]]:
    tables: list[list[tuple[int, str]]] = []
    fenced = False
    previous = ""
    for number, line in enumerate(LINES, 1):
        if line.lstrip().startswith("```"):
            fenced = not fenced
        elif not fenced and line.startswith("|"):
            if not previous.startswith("|"):
                tables.append([])
            tables[-1].append((number, line))
        previous = line
    return tables


def _defined() -> list[str]:
    return [m[1] for line in LINES[:HISTORY] if (m := re.match(rf"\| (?:\*\*)?({MARKER})\b", line))]


def test_every_table_has_a_header() -> None:
    """A blank line in a table leaves the rows after it with none."""
    headless = [
        table[0][0]
        for table in _tables()
        if len(table) < 2 or not re.fullmatch(r"\|(?:\s*:?-+:?\s*\|)+\s*", table[1][1])
    ]
    assert not headless, f"docs/PRD.md: these lines start a table without a header row: {headless}"


def test_every_row_has_as_many_cells_as_its_header() -> None:
    wrong = [
        f"line {number}: {_cells(row)} cells, header has {_cells(table[0][1])}"
        for table in _tables()
        for number, row in table
        if _cells(row) != _cells(table[0][1])
    ]
    assert not wrong, "\n".join(wrong)


def test_each_requirement_is_defined_once() -> None:
    markers = _defined()
    assert len(markers) > 200
    assert not [m for m, n in Counter(markers).items() if n > 1]


def test_every_marker_the_code_cites_is_defined() -> None:
    defined = set(_defined())
    missing: dict[str, str] = {}
    for folder in ("src", "tests"):
        for path in sorted((ROOT / folder).rglob("*.py")):
            for marker in re.findall(rf"\b{MARKER}\b", path.read_text(encoding="utf-8")):
                if marker not in defined:
                    missing.setdefault(marker, str(path.relative_to(ROOT)))
    assert not missing


def test_every_citation_names_lines_that_exist() -> None:
    """Whether the line still holds what the row says is /prd-sync's check."""
    lengths: dict[str, int | None] = {}
    wrong = []
    for number, line in enumerate(LINES, 1):
        for name, start, end in re.findall(r"`([\w./-]+\.\w+):(\d+)(?:-(\d+))?`", line):
            if "/" not in name:
                continue
            path = ROOT / name
            if name not in lengths:
                lengths[name] = (
                    len(path.read_text(encoding="utf-8").splitlines()) if path.is_file() else None
                )
            length = lengths[name]
            if length is None or int(end or start) > length:
                wrong.append(f"line {number}: {name}:{end or start}")
    assert not wrong, "\n".join(wrong)
