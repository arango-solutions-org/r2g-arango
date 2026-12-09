"""Which R2RML mapping filled a collection: read it, hash it, check it matches the load.

A consumer that serves a concept from an ArangoDB copy (the contextual data fabric's
ADR-0014) must know the copy holds what the R2RML its live query uses would give. The
loader is given that R2RML file, checks that the load and the file agree, and records
the file's SHA-256 on each collection it fills (r2g-arango#144, PRD P6.18).

The hash is over the file's bytes, exactly as read, because that is what the consumer
hashes. The file is parsed from the same bytes, so what is checked is what is hashed.

For each entity collection in the run, the check requires, both ways:

* its source table appears as an ``rr:tableName``;
* **the columns the loader writes as properties are exactly the table's property
  columns in the R2RML** (``rr:column`` object maps). A column the R2RML maps that
  the load leaves out (an excluded field, one the sensitivity gate removed) would come
  back empty from the copy, so it is refused; so is a loaded column the R2RML does not
  map;
* no loaded property is replaced by a computed value (a mask, or any field expression
  whose target is a mapped property), since the R2RML maps the raw column, and no
  loaded column is converted to another JSON type by ``type_overrides``;
* no object map is built from an ``rr:template`` or an ``rr:constant``: the copy
  stores columns, so it holds no such property;
* the subject IRI is built from the table's primary key columns, in key order, which
  is how the loader keys its documents (a table without one is not checked here);

and for each foreign-key edge between two entity collections:

* ``from_fields`` and ``to_fields`` are non-empty and the same length, and
  ``to_fields`` is the parent's primary key in key order, which is what the loader
  points the edge at;
* one ``rr:parentTriplesMap`` reference from the child table to the parent table has
  exactly those column pairs as its join conditions; and every such reference from a
  table in the run is an edge the run writes.

An edge whose endpoint is not an entity collection is not in the R2RML (the exporter
skips it too), so it is reported as unchecked, never as covered. Columns read only by a
computed field that adds a new property are not required.

R2RML allows one ``rr:logicalTable``, ``rr:tableName``, ``rr:column`` or
``rr:template`` per map; a file with more than one is refused rather than read by
picking one.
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
#: Only lowercase ``public`` is dropped: Snowflake's ``PUBLIC`` is kept, since in
#: PostgreSQL a quoted ``"PUBLIC"`` is another schema. A table in ``public`` literally
#: named ``a.b`` reads like table ``b`` in schema ``a``, because
#: :meth:`Table.qualified_name` leaves a ``public`` table's name unquoted.
TableName = Tuple[str, ...]

#: One ``rr:parentTriplesMap`` reference: ``(child table, parent table, the set of
#: (child column, parent column) join-condition pairs)``.
Reference = Tuple[TableName, TableName, FrozenSet[Tuple[str, str]]]


class MappingProvenanceError(ValueError):
    """The R2RML cannot be read, or does not match what the loader would write.

    The message names the file and every problem found, so one run reports them all.
    """


@dataclass(frozen=True)
class R2RMLReference:
    """An R2RML file as a loader checks and records it."""

    path: str
    #: SHA-256 of the file's bytes, lowercase hex.
    sha256: str
    #: Per table, the columns its TriplesMaps give as property values (``rr:column``
    #: object maps), over all of the table's TriplesMaps.
    property_columns: Dict[TableName, FrozenSet[str]]
    #: Per table, the columns of each TriplesMap's subject, in template order; ``()``
    #: for a constant subject.
    subject_columns: Dict[TableName, FrozenSet[Tuple[str, ...]]]
    references: FrozenSet[Reference]
    #: Per table, object maps a copy cannot hold: built from an ``rr:template`` or an
    #: ``rr:constant`` rather than one stored column.
    computed_objects: Dict[TableName, FrozenSet[str]]


@dataclass(frozen=True)
class Coverage:
    """The result of a passing coverage check, in the mapping's collection names.

    Under the LPG layout these are not the physical collections, which every table
    shares; the caller maps them to physical names before recording a hash.
    """

    #: Collections the R2RML covers.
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
            TriplesMap, has a TriplesMap whose logical table is an ``rr:sqlQuery``, an
            R2RML view or names no table, gives a map more than one value where R2RML
            allows one, or names a parent that is not a TriplesMap with a table.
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

    def one(node: Node, prop: Node, where: str) -> Optional[Node]:
        """The single value R2RML allows for ``prop`` on ``node``, or ``None``."""
        values = list(graph.objects(node, prop))
        if len(values) > 1:
            problems.append(
                f"{where}: {len(values)} values for {str(prop).rsplit('#', 1)[-1]}, "
                f"where R2RML allows one"
            )
            return None
        return values[0] if values else None

    table_of: Dict[Node, TableName] = {}
    for tm in triples_maps:
        where = f"TriplesMap {tm}"
        logical = one(tm, rr.logicalTable, where)
        if logical is None:
            continue
        if graph.value(logical, rr.sqlQuery) is not None:
            problems.append(f"{where} reads an rr:sqlQuery, whose columns cannot be checked")
            continue
        before = len(problems)
        name = one(logical, rr.tableName, where)
        if name is None:
            if len(problems) == before:  # none, rather than several
                problems.append(f"{where} has a logical table with no rr:tableName")
            continue
        try:
            table_of[tm] = table_name(str(name))
        except ValueError as exc:
            problems.append(f"{where}: rr:tableName {str(name)!r}: {exc}")

    def term_map_columns(node: Node, where: str) -> List[str]:
        """The columns a term map reads, in order (its column, or its template's)."""
        found: List[str] = []
        col = one(node, rr.column, where)
        if col is not None:
            try:
                found.append(column_name(str(col)))
            except ValueError as exc:
                problems.append(f"{where}: rr:column {str(col)!r}: {exc}")
        tpl = one(node, rr.template, where)
        if tpl is not None:
            try:
                found.extend(template_columns(str(tpl)))
            except ValueError as exc:
                problems.append(f"{where}: {exc}")
        return found

    properties: Dict[TableName, Set[str]] = {t: set() for t in table_of.values()}
    subjects: Dict[TableName, Set[Tuple[str, ...]]] = {t: set() for t in table_of.values()}
    computed: Dict[TableName, Set[str]] = {t: set() for t in table_of.values()}
    references: Set[Reference] = set()

    for mapped, table in table_of.items():
        where = f"TriplesMap {mapped}"
        subject_map = one(mapped, rr.subjectMap, where)
        # A constant subject (``rr:subject``, or a subject map with ``rr:constant``)
        # reads no column: every row gets one IRI.
        subjects[table].add(
            tuple(term_map_columns(subject_map, where)) if subject_map is not None else ()
        )
        for pom in graph.objects(mapped, rr.predicateObjectMap):
            if any(True for _ in graph.objects(pom, rr.object)):
                computed[table].add("an rr:object constant")
            for om in graph.objects(pom, rr.objectMap):
                parent_tm = graph.value(om, rr.parentTriplesMap)
                if parent_tm is None:
                    if graph.value(om, rr.column) is not None:
                        properties[table].update(term_map_columns(om, where))
                    else:
                        tpl = graph.value(om, rr.template)
                        const = graph.value(om, rr.constant)
                        computed[table].add(
                            f"rr:template {str(tpl)!r}" if tpl is not None
                            else f"rr:constant {str(const)!r}" if const is not None
                            else "an object map with no column"
                        )
                    continue
                parent = table_of.get(parent_tm)
                if parent is None:
                    problems.append(
                        f"{where}: rr:parentTriplesMap {parent_tm} is not a TriplesMap "
                        f"with a table"
                    )
                    continue
                pairs: Set[Tuple[str, str]] = set()
                for jc in graph.objects(om, rr.joinCondition):
                    child_col = one(jc, rr.child, where)
                    parent_col = one(jc, rr.parent, where)
                    if child_col is None or parent_col is None:
                        problems.append(f"{where}: a join condition lacks rr:child or rr:parent")
                        continue
                    try:
                        pairs.add((column_name(str(child_col)), column_name(str(parent_col))))
                    except ValueError as exc:
                        problems.append(f"{where}: join condition: {exc}")
                references.add((table, parent, frozenset(pairs)))

    if problems:
        raise MappingProvenanceError(
            f"R2RML {path} cannot be checked:\n" + "\n".join(f"  - {p}" for p in problems)
        )
    return R2RMLReference(
        path=str(path),
        sha256=digest,
        property_columns={t: frozenset(c) for t, c in properties.items()},
        subject_columns={t: frozenset(s) for t, s in subjects.items()},
        references=frozenset(references),
        computed_objects={t: frozenset(c) for t, c in computed.items()},
    )


# -- coverage --------------------------------------------------------------------


def _display(table: TableName) -> str:
    return ".".join(table)


def _pairs(pairs: FrozenSet[Tuple[str, str]]) -> str:
    return ", ".join(f"{c} = {p}" for c, p in sorted(pairs))


def check_coverage(
    reference: R2RMLReference,
    config: MappingConfig,
    schema: Schema,
    *,
    collections: Optional[Collection[str]] = None,
) -> Coverage:
    """Check that ``reference`` and a load of ``config`` agree (see the module docstring).

    Args:
        reference: the R2RML, from :func:`read_r2rml`.
        config: the mapping the loader runs, after any governance has been applied to
            it, since that is what is written.
        schema: the source schema the loader reads (supplies columns, keys and names).
        collections: the mapping's collection names this run writes, when it writes
            fewer than the whole mapping (a table filter, change capture on some
            objects). ``None`` checks them all. A name the mapping does not have is
            refused, and so is a bare string. A run that writes a table must also
            name the edge collections sourced from it: a reference the R2RML has from
            that table to an edge the run does not write is refused, since the copy
            would answer that relationship empty.

    Returns:
        The covered collections and the unchecked ones.

    Raises:
        MappingProvenanceError: naming every disagreement found.
        TypeError: ``collections`` is a string.
    """
    # Imported here: r2g.csi imports heavily, and this module is imported by loaders.
    from r2g.config import pg_type_to_json_type
    from r2g.csi import is_entity_collection
    from r2g.r2rml import _mapped_columns

    if isinstance(collections, str):
        raise TypeError("collections must be a collection of names, not a string")
    known = {cm.target_collection for cm in config.collections.values()} | {
        e.edge_collection for e in config.edges
    }
    if collections is not None:
        strangers = sorted(set(collections) - known)
        if strangers:
            raise MappingProvenanceError(
                f"R2RML {reference.path}: not collections of this mapping: "
                f"{', '.join(strangers)} (give target or edge collection names, not tables)"
            )

    def in_scope(name: str) -> bool:
        return collections is None or name in collections

    problems: List[str] = []
    covered: List[str] = []
    unchecked: List[str] = []
    entity_table: Dict[str, TableName] = {}
    keys: Dict[str, List[str]] = {}
    tables_in_run: Set[TableName] = set()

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
        keys[cm.source_table] = list(cm.key_fields or table.primary_key or [])
        if not in_scope(cm.target_collection):
            continue
        tables_in_run.add(name)
        where = f"collection {cm.target_collection}"
        present = reference.property_columns.get(name)
        if present is None:
            problems.append(f"{where}: table {_display(name)} is not in the R2RML")
            continue
        mapped = _mapped_columns(cm, table)
        loaded = {source for source, _, _ in mapped}
        found: List[str] = []
        extra = sorted(loaded - set(present))
        if extra:
            found.append(
                f"{where}: column(s) {', '.join(extra)} of {_display(name)} are loaded but "
                f"not in the R2RML"
            )
        missing = sorted(set(present) - loaded)
        if missing:
            found.append(
                f"{where}: the R2RML maps column(s) {', '.join(missing)} of "
                f"{_display(name)}, which this load does not write (excluded fields, or "
                f"removed by the sensitivity gate); the copy would answer them empty"
            )
        prop_of = {prop: source for source, prop, _ in mapped}
        shadowed = sorted(
            prop_of[fe.target]
            for fe in cm.field_expressions
            if fe.target in prop_of
            # A pass-through with no sources reads the property's own name as a column.
            and not (fe.is_identity and (fe.sources or [fe.target]) == [prop_of[fe.target]])
        )
        if shadowed:
            found.append(
                f"{where}: column(s) {', '.join(shadowed)} of {_display(name)} are written as "
                f"computed values (a mask or another field expression), not the column the "
                f"R2RML maps"
            )
        columns_by_name = {c.name: c for c in table.columns}
        converted = sorted(
            f"{source} ({pg_type_to_json_type(columns_by_name[source].data_type)} -> "
            f"{config.type_overrides[source]})"
            for source in loaded
            if source in config.type_overrides and source in columns_by_name
            and config.type_overrides[source]
            != pg_type_to_json_type(columns_by_name[source].data_type)
        )
        if converted:
            found.append(
                f"{where}: column(s) {', '.join(converted)} of {_display(name)} are converted "
                f"by type_overrides, so the copy holds values of another type than the "
                f"column the R2RML maps"
            )
        for computed_object in sorted(reference.computed_objects.get(name, ())):
            found.append(
                f"{where}: the R2RML gives {_display(name)} a property from {computed_object}, "
                f"which a copy does not store"
            )
        pk = keys[cm.source_table]
        if pk:
            for subject in sorted(reference.subject_columns.get(name, ())):
                if subject != tuple(pk):
                    found.append(
                        f"{where}: the R2RML builds its subject IRI from "
                        f"({', '.join(subject) or 'no column'}), but the load keys "
                        f"documents by ({', '.join(pk)}), in that order"
                    )
        if found:
            problems.extend(found)
            continue
        covered.append(cm.target_collection)

    for cm in config.collections.values():
        if not is_entity_collection(cm) and in_scope(cm.target_collection):
            unchecked.append(cm.target_collection)

    written: Set[Reference] = set()
    for edge in config.edges:
        if not in_scope(edge.edge_collection):
            continue
        where = f"edge collection {edge.edge_collection}"
        child, parent = entity_table.get(edge.from_collection), entity_table.get(
            edge.to_collection
        )
        if child is None or parent is None:
            unchecked.append(edge.edge_collection)
            continue
        if not edge.from_fields or len(edge.from_fields) != len(edge.to_fields):
            problems.append(
                f"{where}: from_fields ({', '.join(edge.from_fields)}) and to_fields "
                f"({', '.join(edge.to_fields)}) must be non-empty and the same length"
            )
            continue
        ref: Reference = (child, parent, frozenset(zip(edge.from_fields, edge.to_fields)))
        written.add(ref)  # reported here if wrong, not again as an unwritten join
        parent_key = keys.get(edge.to_collection, [])
        if list(edge.to_fields) != parent_key:
            problems.append(
                f"{where}: points at ({', '.join(edge.to_fields)}) of {_display(parent)}, but "
                f"the loader points an edge at the parent's primary key "
                f"({', '.join(parent_key) or 'none'}), so the copy's edges would not match"
            )
            continue
        if ref not in reference.references:
            problems.append(
                f"{where}: no R2RML reference joins {_display(child)} to {_display(parent)} on "
                f"exactly ({_pairs(ref[2])})"
            )
            continue
        covered.append(edge.edge_collection)

    for ref in sorted(reference.references, key=lambda r: (r[0], r[1], sorted(r[2]))):
        if ref[0] in tables_in_run and ref not in written:
            problems.append(
                f"the R2RML joins {_display(ref[0])} to {_display(ref[1])} on "
                f"({_pairs(ref[2])}), which this load does not write as an edge; the copy "
                f"would answer that relationship empty"
            )

    if problems:
        raise MappingProvenanceError(
            f"R2RML {reference.path} does not match this load:\n"
            + "\n".join(f"  - {p}" for p in sorted(problems))
        )
    # A name is covered only when every writer into it is: two edge definitions may
    # share one edge collection, and one unchecked writer leaves the name unchecked.
    return Coverage(
        covered=tuple(sorted(set(covered) - set(unchecked))),
        unchecked=tuple(sorted(set(unchecked))),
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
    edges_by_table: Dict[str, List[EdgeDefinition]] = {}
    for edge in config.edges:
        edges_by_table.setdefault(edge.from_collection, []).append(edge)

    ok: Dict[str, bool] = {}

    def note(collection: str, is_covered: bool) -> None:
        ok[collection] = ok.get(collection, True) and is_covered

    from r2g.config import table_collections
    from r2g.csi import is_entity_collection

    for table, physical in writes.items():
        attributed: Dict[str, bool] = {}
        # Every collection the change-capture transformer writes the table's rows to
        # (r2g-arango#179): a table mapped to two collections writes both.
        for cm in table_collections(config, table):
            if is_entity_collection(cm):
                node = lpg.node_collection if lpg is not None else cm.target_collection
                attributed[node] = attributed.get(node, True) and cm.target_collection in covered
            else:
                # The change-capture transformer writes a non-entity table's rows to
                # its node collection (``DeltaTransformer._node_collection``).
                rows = lpg.node_collection if lpg is not None else cm.target_collection
                attributed[rows] = False
        for edge in edges_by_table.get(table, []):
            name = lpg.edge_collection if lpg is not None else edge.edge_collection
            attributed[name] = attributed.get(name, True) and edge.edge_collection in covered
        for collection in physical:
            note(collection, attributed.get(collection, False))
    return frozenset(c for c, good in ok.items() if good)
