"""Which R2RML mapping filled a collection: read it, hash it, check it covers the load.

A consumer that serves a concept from an ArangoDB copy (the contextual data fabric's
ADR-0014) must know the copy was loaded from the mapping its live query uses. The
loader is given that R2RML file, checks that every table, column and foreign-key join
it is about to write appears in it, and records the file's SHA-256 on each collection
it fills (r2g-arango#144, PRD P6.18).

The hash is over the file's bytes, exactly as read, because that is what the consumer
hashes. The file is parsed from the same bytes, so what is checked is what is hashed.

What is checked follows what :func:`r2g.r2rml.mapping_to_r2rml` emits:

* each entity collection's source table appears as an ``rr:tableName``;
* each column the loader writes to that collection is referenced by one of the
  table's TriplesMaps (``rr:column``, a placeholder in ``rr:template``, or an
  ``rr:child`` of one of its joins);
* each foreign-key edge between two entity collections appears as an
  ``rr:joinCondition`` from the child table's TriplesMap to the parent table's.

An edge whose endpoint is not an entity collection is not in the R2RML (the exporter
skips it too), so it is reported as unchecked, never as covered. Computed fields
(``field_expressions``) are not in the R2RML either; the columns they read are not
required.
"""

from __future__ import annotations

import hashlib
from collections.abc import Collection, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Dict, FrozenSet, List, Optional, Set, Tuple

from r2g.types import DEFAULT_SQL_SCHEMA, EdgeDefinition, MappingConfig, Schema

if TYPE_CHECKING:
    from rdflib.term import Node

R2RML_NS = "http://www.w3.org/ns/r2rml#"

#: A table name as parts (``("sales", "orders")``), delimiters removed, with a leading
#: default schema dropped so ``"public"."orders"`` and ``orders`` are the same table.
TableName = Tuple[str, ...]

#: ``(child table, child column, parent table, parent column)``.
Join = Tuple[TableName, str, TableName, str]


class MappingProvenanceError(ValueError):
    """The R2RML cannot be read, or does not cover what the loader would write.

    The message names the file and every problem found, so one run reports them all.
    """


@dataclass(frozen=True)
class R2RMLReference:
    """An R2RML file as a loader checks and records it."""

    path: str
    #: SHA-256 of the file's bytes, lowercase hex.
    sha256: str
    #: Columns each table's TriplesMaps reference, over all of them.
    columns: Dict[TableName, FrozenSet[str]]
    joins: FrozenSet[Join]


@dataclass(frozen=True)
class Coverage:
    """The result of a passing coverage check."""

    #: Collections the R2RML covers; the loader records the hash on these.
    covered: Tuple[str, ...]
    #: Collections the loader writes that the R2RML cannot express (an edge to or
    #: from a non-entity collection). They get no hash.
    unchecked: Tuple[str, ...]


# -- identifiers -----------------------------------------------------------------


def _split_identifier(text: str) -> List[str]:
    """Split a possibly qualified SQL identifier on dots outside double quotes.

    A delimited part loses its quotes and has doubled quotes undone; an undelimited
    part is kept as written (no case folding: r2g writes physical names verbatim).
    """
    parts: List[str] = []
    current: List[str] = []
    quoted = False
    i = 0
    while i < len(text):
        ch = text[i]
        if quoted:
            if ch == '"':
                if i + 1 < len(text) and text[i + 1] == '"':
                    current.append('"')
                    i += 2
                    continue
                quoted = False
            else:
                current.append(ch)
        elif ch == '"':
            quoted = True
        elif ch == ".":
            parts.append("".join(current))
            current = []
        else:
            current.append(ch)
        i += 1
    if quoted:
        raise ValueError(f"unterminated quoted identifier in {text!r}")
    parts.append("".join(current))
    if any(not p for p in parts):
        raise ValueError(f"empty identifier part in {text!r}")
    return parts


def table_name(text: str) -> TableName:
    """Normalize an ``rr:tableName`` or :meth:`Table.qualified_name` for comparison."""
    parts = _split_identifier(text.strip())
    if len(parts) == 2 and parts[0] == DEFAULT_SQL_SCHEMA:
        parts = parts[1:]
    return tuple(parts)


def column_name(text: str) -> str:
    """Normalize a column reference: a delimited identifier loses its quotes."""
    parts = _split_identifier(text.strip())
    if len(parts) != 1:
        # A column reference is one identifier; a dot inside quotes is part of it.
        raise ValueError(f"not a single column name: {text!r}")
    return parts[0]


def template_columns(template: str) -> List[str]:
    """The column names in an ``rr:template`` (R2RML 7.4): ``{name}``, ``\\`` escapes."""
    names: List[str] = []
    current: Optional[List[str]] = None
    i = 0
    while i < len(template):
        ch = template[i]
        if ch == "\\" and i + 1 < len(template):
            if current is not None:
                current.append(template[i + 1])
            i += 2
            continue
        if ch == "{":
            if current is not None:
                raise ValueError(f"nested '{{' in template {template!r}")
            current = []
        elif ch == "}":
            if current is None:
                raise ValueError(f"unmatched '}}' in template {template!r}")
            names.append(column_name("".join(current)))
            current = None
        elif current is not None:
            current.append(ch)
        i += 1
    if current is not None:
        raise ValueError(f"unterminated '{{' in template {template!r}")
    return names


# -- reading ---------------------------------------------------------------------


def read_r2rml(path: Path | str) -> R2RMLReference:
    """Read, hash and index an R2RML file.

    Raises:
        MappingProvenanceError: the file cannot be read or parsed as Turtle, defines no
            TriplesMap, or has a TriplesMap whose logical table is an ``rr:sqlQuery``,
            an R2RML view, or names no table (none of those can be checked against
            the tables a loader reads).
    """
    import rdflib  # runtime dependency; imported here to keep `import r2g` light

    path = Path(path)
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise MappingProvenanceError(
            f"R2RML {path}: cannot read: {exc.strerror or exc}"
        ) from None
    digest = hashlib.sha256(data).hexdigest()

    graph = rdflib.Graph()
    try:
        graph.parse(data=data, format="turtle", publicID=path.resolve().as_uri())
    except Exception as exc:  # rdflib raises several parser exception types
        raise MappingProvenanceError(f"R2RML {path}: not valid Turtle: {exc}") from None

    rr = rdflib.Namespace(R2RML_NS)
    triples_maps = sorted(set(graph.subjects(rr.logicalTable, None)), key=str)
    if not triples_maps:
        raise MappingProvenanceError(f"R2RML {path}: defines no TriplesMap (no rr:logicalTable)")

    problems: List[str] = []
    table_of: Dict[Node, TableName] = {}
    for tm in triples_maps:
        logical = graph.value(tm, rr.logicalTable)
        if logical is None:  # unreachable: tm was found by its rr:logicalTable
            problems.append(f"TriplesMap {tm} has no logical table")
            continue
        if graph.value(logical, rr.sqlQuery) is not None:
            problems.append(
                f"TriplesMap {tm} reads an rr:sqlQuery, whose columns cannot be checked"
            )
            continue
        name = graph.value(logical, rr.tableName)
        if name is None:
            problems.append(f"TriplesMap {tm} has a logical table with no rr:tableName")
            continue
        try:
            table_of[tm] = table_name(str(name))
        except ValueError as exc:
            problems.append(f"TriplesMap {tm}: rr:tableName {str(name)!r}: {exc}")

    columns: Dict[TableName, Set[str]] = {t: set() for t in table_of.values()}
    joins: Set[Join] = set()

    def term_map_columns(node: Node, where: str) -> List[str]:
        found: List[str] = []
        col = graph.value(node, rr.column)
        if col is not None:
            try:
                found.append(column_name(str(col)))
            except ValueError as exc:
                problems.append(f"{where}: rr:column {str(col)!r}: {exc}")
        tpl = graph.value(node, rr.template)
        if tpl is not None:
            try:
                found.extend(template_columns(str(tpl)))
            except ValueError as exc:
                problems.append(f"{where}: {exc}")
        return found

    for mapped, table in table_of.items():
        where = f"TriplesMap {mapped}"
        cols = columns[table]
        for sm in graph.objects(mapped, rr.subjectMap):
            cols.update(term_map_columns(sm, where))
            for gm in graph.objects(sm, rr.graphMap):
                cols.update(term_map_columns(gm, where))
        for pom in graph.objects(mapped, rr.predicateObjectMap):
            for pm in graph.objects(pom, rr.predicateMap):
                cols.update(term_map_columns(pm, where))
            for gm in graph.objects(pom, rr.graphMap):
                cols.update(term_map_columns(gm, where))
            for om in graph.objects(pom, rr.objectMap):
                parent_tm = graph.value(om, rr.parentTriplesMap)
                if parent_tm is None:
                    cols.update(term_map_columns(om, where))
                    continue
                parent = table_of.get(parent_tm)
                if parent is None:
                    problems.append(
                        f"{where}: rr:parentTriplesMap {parent_tm} is not a TriplesMap "
                        f"with a table"
                    )
                    continue
                for jc in graph.objects(om, rr.joinCondition):
                    child_col, parent_col = graph.value(jc, rr.child), graph.value(jc, rr.parent)
                    if child_col is None or parent_col is None:
                        problems.append(f"{where}: a join condition lacks rr:child or rr:parent")
                        continue
                    try:
                        child_name, parent_name = column_name(str(child_col)), column_name(
                            str(parent_col)
                        )
                    except ValueError as exc:
                        problems.append(f"{where}: join condition: {exc}")
                        continue
                    cols.add(child_name)
                    columns.setdefault(parent, set()).add(parent_name)
                    joins.add((table, child_name, parent, parent_name))

    if problems:
        raise MappingProvenanceError(
            f"R2RML {path} cannot be checked:\n" + "\n".join(f"  - {p}" for p in problems)
        )
    return R2RMLReference(
        path=str(path),
        sha256=digest,
        columns={t: frozenset(c) for t, c in columns.items()},
        joins=frozenset(joins),
    )


# -- coverage --------------------------------------------------------------------


def _display(table: TableName) -> str:
    return ".".join(table)


def check_coverage(
    reference: R2RMLReference,
    config: MappingConfig,
    schema: Schema,
    *,
    collections: Optional[Collection[str]] = None,
) -> Coverage:
    """Check that ``reference`` covers what a load of ``config`` writes.

    Args:
        reference: the R2RML, from :func:`read_r2rml`.
        config: the mapping the loader runs.
        schema: the source schema the loader reads (supplies columns and table names).
        collections: the target collections this run writes, when it writes fewer than
            the whole mapping (a table filter, change capture on some objects). ``None``
            checks them all.

    Returns:
        The covered collections, which get the hash, and the unchecked ones.

    Raises:
        MappingProvenanceError: naming every table, column and join the R2RML lacks.
    """
    # Imported here: r2g.csi imports heavily, and this module is imported by loaders.
    from r2g.csi import is_entity_collection
    from r2g.r2rml import _mapped_columns

    def in_scope(name: str) -> bool:
        return collections is None or name in collections

    problems: List[str] = []
    covered: List[str] = []
    unchecked: List[str] = []
    entity_table: Dict[str, TableName] = {}

    for cm in config.collections.values():
        if not is_entity_collection(cm):
            continue
        table = schema.tables.get(cm.source_table)
        if table is None:
            if in_scope(cm.target_collection):
                problems.append(
                    f"collection {cm.target_collection}: source table {cm.source_table!r} "
                    f"is not in the schema"
                )
            continue
        name = table_name(table.qualified_name())
        entity_table[cm.source_table] = name
        if not in_scope(cm.target_collection):
            continue
        present = reference.columns.get(name)
        if present is None:
            problems.append(
                f"collection {cm.target_collection}: table {_display(name)} is not in the R2RML"
            )
            continue
        missing = sorted(
            {source for source, _, _ in _mapped_columns(cm, table)} - set(present)
        )
        if missing:
            problems.append(
                f"collection {cm.target_collection}: column(s) {', '.join(missing)} of "
                f"{_display(name)} are not in the R2RML"
            )
            continue
        covered.append(cm.target_collection)

    for cm in config.collections.values():
        if not is_entity_collection(cm) and in_scope(cm.target_collection):
            unchecked.append(cm.target_collection)

    for edge in config.edges:
        if not in_scope(edge.edge_collection):
            continue
        child, parent = entity_table.get(edge.from_collection), entity_table.get(
            edge.to_collection
        )
        if child is None or parent is None:
            unchecked.append(edge.edge_collection)
            continue
        missing_joins = [
            f"{_display(child)}.{c} -> {_display(parent)}.{p}"
            for c, p in zip(edge.from_fields, edge.to_fields)
            if (child, c, parent, p) not in reference.joins
        ]
        if missing_joins:
            problems.append(
                f"edge collection {edge.edge_collection}: join(s) {'; '.join(missing_joins)} "
                f"are not in the R2RML"
            )
            continue
        covered.append(edge.edge_collection)

    if problems:
        raise MappingProvenanceError(
            f"R2RML {reference.path} does not cover this load:\n"
            + "\n".join(f"  - {p}" for p in sorted(problems))
        )
    return Coverage(
        covered=tuple(sorted(set(covered))),
        unchecked=tuple(sorted(set(unchecked) - set(covered))),
    )


def hashed_collections(
    coverage: Coverage,
    config: MappingConfig,
    writes: Mapping[str, AbstractSet[str]],
) -> FrozenSet[str]:
    """The physical collections that get the mapping's hash.

    Args:
        coverage: from :func:`check_coverage`, in the mapping's collection names.
        config: the mapping; its ``graph_layout`` decides the physical names (under
            ``lpg`` every table's nodes share one collection and every edge another).
        writes: per source table this run reads, the physical collections it writes
            (``ChangeEventTransformer.collections_for_table``).

    A collection gets the hash only when **every** write into it is covered: a
    shared LPG collection with one unchecked writer gets none, since part of its
    content was not loaded through the R2RML. A write this function cannot attribute
    to a covered entity or edge counts as not covered.
    """
    lpg = config.lpg if config.graph_layout == "lpg" else None
    covered = set(coverage.covered)
    by_table = {cm.source_table: cm for cm in config.collections.values()}
    edges_by_table: Dict[str, List[EdgeDefinition]] = {}
    for edge in config.edges:
        edges_by_table.setdefault(edge.from_collection, []).append(edge)

    ok: Dict[str, bool] = {}

    def note(collection: str, is_covered: bool) -> None:
        ok[collection] = ok.get(collection, True) and is_covered

    for table, physical in writes.items():
        attributed: Dict[str, bool] = {}
        cm = by_table.get(table)
        if cm is not None:
            from r2g.csi import is_entity_collection

            if is_entity_collection(cm):
                node = lpg.node_collection if lpg is not None else cm.target_collection
                attributed[node] = attributed.get(node, True) and cm.target_collection in covered
            else:
                rows = lpg.edge_collection if lpg is not None else cm.target_collection
                attributed[rows] = False
        for edge in edges_by_table.get(table, []):
            name = lpg.edge_collection if lpg is not None else edge.edge_collection
            attributed[name] = attributed.get(name, True) and edge.edge_collection in covered
        for collection in physical:
            note(collection, attributed.get(collection, False))
    return frozenset(c for c, good in ok.items() if good)
