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


#: A file, or a line of one with the text that line holds: ``src/a.py:12` (`name`)``.
#: ``:12`` alone is a line of the file named last in the same row.
REFERENCE = re.compile(
    r"`(?P<file>[\w./-]+\.(?:\w+(?=:\d)|py|js|html|json|md|sh|toml|ya?ml))?"
    r"(?::(?P<start>\d+)(?:-(?P<end>\d+))?)?`"
    r"(?: \(`(?P<symbol>[^`]+)`)?"
)


def _stale(lines: list[str], root: Path) -> tuple[int, list[str]]:
    """How many references ``lines`` hold, and what is wrong with each that is wrong."""
    files: dict[str, list[str]] = {}
    checked, wrong = 0, []
    for number, line in enumerate(lines, 1):
        named = ""
        for ref in REFERENCE.finditer(line):
            named = ref["file"] or named
            if ref["start"] is None:
                continue
            checked += 1
            start, end, symbol = int(ref["start"]), int(ref["end"] or ref["start"]), ref["symbol"]
            where = f"line {number}: {named or '(no file named before it)'}:{start}"
            if named not in files:
                path = root / named
                files[named] = path.read_text(encoding="utf-8").splitlines() if path.is_file() else []
            text = files[named]
            if not 1 <= start <= end <= len(text):
                wrong.append(f"{where} does not exist")
            elif symbol is None:
                wrong.append(f"{where} does not say what is there; write `{named}:{start}` (`name`)")
            elif not any(symbol in held for held in text[start - 1 : end]):
                now = [n for n, held in enumerate(text, 1) if symbol in held]
                nearest = sorted(now, key=lambda n: abs(n - start))[:3]
                wrong.append(f"{where} does not hold `{symbol}`; the nearest lines that do: {nearest}")
    return checked, wrong


def test_every_reference_points_at_what_it_names() -> None:
    """Code that moves takes the PRD's line numbers with it, in the same change.

    Release 0.26.0 left 48 references behind, and the next change to the same files
    moved some of them again, still wrong. A reference can pass by chance, where its
    line holds the same text for another reason, so work out the new numbers from what
    moved rather than from the lines listed here.
    """
    checked, wrong = _stale(LINES, ROOT)
    assert checked > 600, f"only {checked} references found: has their form changed?"
    assert not wrong, "docs/PRD.md:\n" + "\n".join(wrong)


def test_the_reference_check_finds_each_kind_of_mistake(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text("one\ntwo\nthree\n")
    good = "| `a.py:2` (`two`), `:1-3` (`three`), see `a.py` | `a.py:3` (`three`) |"
    assert _stale([good], tmp_path) == (3, [])
    for row, message in [
        ("`a.py:1` (`two`)", "does not hold `two`; the nearest lines that do: [2]"),
        ("`a.py:2` (`two`), `:1` (`three`)", "a.py:1 does not hold `three`"),
        ("`a.py:2`", "does not say what is there"),
        ("`a.py:4` (`two`)", "a.py:4 does not exist"),
        ("`a.py:3-2` (`two`)", "a.py:3 does not exist"),
        ("`gone.py:1` (`one`)", "gone.py:1 does not exist"),
        ("`gone.cfg:1` (`one`)", "gone.cfg:1 does not exist"),
        ("`:1` (`one`)", "(no file named before it):1 does not exist"),
    ]:
        _, wrong = _stale([row], tmp_path)
        assert len(wrong) == 1 and message in wrong[0], (row, wrong)
