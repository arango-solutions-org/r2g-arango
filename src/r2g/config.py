from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, Literal, Set

import yaml

from r2g.expressions import ExpressionError, compile_expression
from r2g.keys import approved_keys, row_key_columns
from r2g.naming import unique_edge_collection_name
from r2g.types import (
    RESERVED_ATTRIBUTES,
    CollectionMapping,
    EdgeDefinition,
    MappingConfig,
    Schema,
    Table,
)

DEFAULT_TYPE_MAP: Dict[str, str] = {
    "integer": "integer",
    "int": "integer",
    "int4": "integer",
    "int8": "integer",
    "int2": "integer",
    "bigint": "integer",
    "smallint": "integer",
    "serial": "integer",
    "bigserial": "integer",
    "smallserial": "integer",
    "oid": "integer",
    "numeric": "float",
    "decimal": "float",
    "real": "float",
    "float4": "float",
    "float8": "float",
    "double precision": "float",
    "money": "string",
    "boolean": "boolean",
    "bool": "boolean",
    "json": "object",
    "jsonb": "object",
    "uuid": "string",
    "text": "string",
    "varchar": "string",
    "character varying": "string",
    "char": "string",
    "character": "string",
    "bpchar": "string",
    "name": "string",
    "bytea": "string",
    "date": "string",
    "time": "string",
    "time without time zone": "string",
    "time with time zone": "string",
    "timetz": "string",
    "timestamp": "string",
    "timestamp without time zone": "string",
    "timestamp with time zone": "string",
    "timestamptz": "string",
    "interval": "string",
    "inet": "string",
    "cidr": "string",
    "macaddr": "string",
    "macaddr8": "string",
    "xml": "string",
    "point": "string",
    "line": "string",
    "lseg": "string",
    "box": "string",
    "path": "string",
    "polygon": "string",
    "circle": "string",
    "tsvector": "string",
    "tsquery": "string",
    "bit": "string",
    "bit varying": "string",
    "varbit": "string",
    # MySQL / MariaDB integer + text + blob variants (DATA_TYPE base names).
    "tinyint": "integer",
    "mediumint": "integer",
    "year": "integer",
    "tinytext": "string",
    "mediumtext": "string",
    "longtext": "string",
    "tinyblob": "string",
    "blob": "string",
    "mediumblob": "string",
    "longblob": "string",
    "enum": "string",
    "set": "string",
    # SQL Server variants (DATA_TYPE names). `bit` is boolean in SQL Server but
    # a bit-string in PostgreSQL, so the conflict is resolved in the connector
    # rather than here. `tinyint`/`smallmoney`/`money`/`real` are already mapped.
    "nvarchar": "string",
    "nchar": "string",
    "ntext": "string",
    "datetime2": "string",
    "smalldatetime": "string",
    "datetimeoffset": "string",
    "uniqueidentifier": "string",
    "smallmoney": "string",
    "image": "string",
    "number": "float",
    "fixed": "float",
    "float": "float",
    "double": "float",
    "float32": "float",
    "float64": "float",
    "binary": "string",
    "varbinary": "string",
    "string": "string",
    "datetime": "string",
    "timestamp_ltz": "string",
    "timestamp_ntz": "string",
    "timestamp_tz": "string",
    "variant": "object",
    "object": "object",
    "array": "array",
    "geography": "object",
    "geometry": "object",
    "vector": "array",
    # ClickHouse variants (base names after ``Nullable(…)`` / ``LowCardinality(…)``
    # are stripped by ``connectors.clickhouse._clean_type``). Without these the
    # unsigned/sized integer families fall through to the ``"string"`` default,
    # which silently breaks JSON-level type comparisons — notably the P6.7
    # cross-source shared-key type-compatibility gate, where a ClickHouse
    # ``UInt64`` key would look incompatible with a PostgreSQL ``bigint``.
    # ``Int8``/``Int4``/``Int2``, ``Float32``/``Float64``, ``Bool``, ``String``,
    # ``UUID``, ``Date``, ``DateTime``, and ``Decimal`` are already covered above.
    "uint8": "integer",
    "uint16": "integer",
    "uint32": "integer",
    "uint64": "integer",
    "uint128": "integer",
    "uint256": "integer",
    "int16": "integer",
    "int32": "integer",
    "int64": "integer",
    "int128": "integer",
    "int256": "integer",
    "decimal32": "float",
    "decimal64": "float",
    "decimal128": "float",
    "decimal256": "float",
    "date32": "string",
    "datetime64": "string",
    "fixedstring": "string",
    "enum8": "string",
    "enum16": "string",
    "ipv4": "string",
    "ipv6": "string",
    "map": "object",
    "tuple": "object",
}


def _base_pg_type_name(pg_type: str) -> str:
    t = pg_type.strip().lower()
    if "(" in t:
        t = t.split("(", 1)[0].strip()
    return t


def _is_array_pg_type(pg_type: str) -> bool:
    s = pg_type.strip().lower()
    return "[]" in s or s.startswith("array") or s.endswith("[]")


#: Fixed-point types whose declared scale tells a whole number from a decimal.
#: Every Snowflake integer is ``NUMBER(38,0)`` (recorded as ``number(38,0)``,
#: r2g-arango#24), and ``numeric(10)`` has scale 0 by the SQL standard.
_FIXED_POINT_TYPES = frozenset({"number", "numeric", "decimal", "fixed"})
#: ClickHouse's sized decimals take the scale as their only argument.
_SCALE_ONLY_DECIMALS = frozenset({"decimal32", "decimal64", "decimal128", "decimal256"})
_SIZED_TYPE = re.compile(r"\s*([a-z0-9_ ]+?)\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)\s*")


def _declared_scale(pg_type: str) -> int | None:
    """The scale a fixed-point type declares, or None when it declares none.

    A bare ``number`` / ``numeric`` / ``decimal`` declares no scale, so its
    values may carry a fraction and it stays a float.
    """
    m = _SIZED_TYPE.fullmatch(pg_type.lower())
    if m is None:
        return None
    base, first, second = m.groups()
    if base in _SCALE_ONLY_DECIMALS:
        return int(first) if second is None else None
    if base in _FIXED_POINT_TYPES:
        return int(second) if second is not None else 0
    return None


def pg_type_to_json_type(pg_type: str) -> str:
    if _is_array_pg_type(pg_type):
        return "array"
    # A fixed-point column with scale 0 holds whole numbers. Mapped to float, the
    # load converted each value to a double, which cannot hold a whole number
    # above 2**53: a 64-bit id silently lost its last digits.
    if _declared_scale(pg_type) == 0:
        return "integer"
    base = _base_pg_type_name(pg_type)
    if base in DEFAULT_TYPE_MAP:
        return DEFAULT_TYPE_MAP[base]
    return "string"


def _is_likely_join_table(table: Table) -> bool:
    """Heuristic: a join table has exactly 2 FKs and no non-FK, non-PK data columns
    (or only typical junction metadata like quantity, created_at, etc.)."""
    if len(table.foreign_keys) != 2:
        return False
    fk_cols: set[str] = set()
    for fk in table.foreign_keys:
        fk_cols.update(fk.columns)
    pk_cols = set(table.primary_key)
    structural = fk_cols | pk_cols
    data_cols = [c for c in table.columns if c.name not in structural]
    if not data_cols:
        return True
    _JUNCTION_META = {"quantity", "qty", "count", "sort_order", "position", "rank",
                      "created_at", "updated_at", "created", "updated"}
    return all(c.name.lower() in _JUNCTION_META for c in data_cols)


def validate_config(
    schema: Schema, config: MappingConfig, *, for_load: bool = False,
) -> list[str]:
    """Validate a mapping config against a schema, returning a list of issues.

    Checks that every collection references a known table, every edge
    references valid collections and columns, and field lists only name
    columns that exist in the source table. ``for_load`` adds what only a load
    refuses (:func:`unloaded_tables`).
    """
    issues: list[str] = unloaded_tables(config) if for_load else []
    issues += engine_issues(config)
    col_names_by_table: dict[str, set[str]] = {
        name: {c.name for c in table.columns} for name, table in schema.tables.items()
    }
    collection_tables = set()

    for key, cm in config.collections.items():
        src = cm.source_table
        if src not in schema.tables:
            issues.append(f"Collection '{key}': source_table '{src}' not found in schema")
            continue
        collection_tables.add(src)
        cols = col_names_by_table[src]
        for fm_src, fm_tgt in cm.field_mappings.items():
            if fm_src not in cols:
                issues.append(
                    f"Collection '{key}': field_mapping source '{fm_src}' "
                    f"is not a column in table '{src}'"
                )
            if fm_tgt in RESERVED_ATTRIBUTES:
                issues.append(
                    f"Collection '{key}': field_mapping target '{fm_tgt}' is a "
                    f"reserved ArangoDB attribute and cannot be used"
                )
        for ef in cm.exclude_fields:
            if ef not in cols:
                issues.append(
                    f"Collection '{key}': exclude_field '{ef}' "
                    f"is not a column in table '{src}'"
                )
        if cm.include_fields is not None:
            for incl in cm.include_fields:
                if incl not in cols:
                    issues.append(
                        f"Collection '{key}': include_field '{incl}' "
                        f"is not a column in table '{src}'"
                    )

        for fx in cm.field_expressions:
            if fx.target in RESERVED_ATTRIBUTES:
                issues.append(
                    f"Collection '{key}': expression target '{fx.target}' is a "
                    f"reserved ArangoDB attribute and cannot be used"
                )
            for s in fx.sources:
                if s not in cols:
                    issues.append(
                        f"Collection '{key}': expression for '{fx.target}' "
                        f"references source '{s}' which is not a column in table '{src}'"
                    )
            if fx.engine == "aql" and fx.expression.strip():
                try:
                    compiled = compile_expression(fx.expression)
                except ExpressionError as err:
                    issues.append(
                        f"Collection '{key}': expression for '{fx.target}' is invalid: {err}"
                    )
                    continue
                for ref in compiled.references:
                    if ref not in cols:
                        issues.append(
                            f"Collection '{key}': expression for '{fx.target}' "
                            f"references @{ref} which is not a column in table '{src}'"
                        )

    for key, cm in config.collections.items():
        src = cm.source_table
        # A selected identity (key_fields, #157) keys the documents instead.
        if src in schema.tables and not schema.tables[src].primary_key and not cm.key_fields:
            issues.append(
                f"Collection '{key}': source table '{src}' has no primary key; "
                f"documents are keyed by all column values; identical rows "
                f"collapse to one document"
            )

    for idx, edge in enumerate(config.edges):
        label = edge.edge_collection or f"edges[{idx}]"
        if edge.from_collection not in schema.tables:
            issues.append(
                f"Edge '{label}': from_collection '{edge.from_collection}' "
                f"not found in schema"
            )
        else:
            src_cols = col_names_by_table[edge.from_collection]
            for ff in edge.from_fields:
                if ff not in src_cols:
                    issues.append(
                        f"Edge '{label}': from_field '{ff}' "
                        f"is not a column in table '{edge.from_collection}'"
                    )
        if edge.to_collection not in schema.tables:
            issues.append(
                f"Edge '{label}': to_collection '{edge.to_collection}' "
                f"not found in schema"
            )
        else:
            tgt_cols = col_names_by_table[edge.to_collection]
            for tf in edge.to_fields:
                if tf not in tgt_cols:
                    issues.append(
                        f"Edge '{label}': to_field '{tf}' "
                        f"is not a column in table '{edge.to_collection}'"
                    )

    issues.extend(unreachable_edges(schema, config))
    return issues


class UnreachableEdgeError(ValueError):
    """A mapping would load edges that point at no document (r2g-arango#154)."""


def selected_keys(config: MappingConfig) -> dict[str, list[str]]:
    """Each source table's selected identity (``CollectionMapping.key_fields``), for the
    tables whose document mapping selects one (r2g-arango#157). A table absent here is
    keyed by its primary key, or by every column without one."""
    out: dict[str, list[str]] = {}
    for cm in config.collections.values():
        if cm.collection_type == "document" and cm.key_fields:
            out.setdefault(cm.source_table, list(cm.key_fields))
    return out


def loader_key(schema: Schema, config: MappingConfig, table_name: str) -> list[str]:
    """The columns ``table_name``'s documents are keyed by under ``config``, in order."""
    return row_key_columns(schema.tables[table_name],
                           key_fields=selected_keys(config).get(table_name))


def key_field_issues(schema: Schema, config: MappingConfig) -> list[str]:
    """Selected identities a load could not honour (P6.13, r2g-arango#157).

    ``key_fields`` must be an approved key of its table, the primary key or one of its
    UNIQUE keys, in that key's column order, because two rows sharing a value of anything
    else would collapse into one document. Every document mapping of one table must agree
    on it, and an edge collection has no identity of its own to select.
    """
    out: list[str] = []
    chosen: dict[str, tuple[str, list[str]]] = {}
    for name, cm in config.collections.items():
        if not cm.key_fields:
            continue
        if cm.collection_type != "document":
            out.append(f"Collection '{name}' selects key_fields, but it is an edge collection; "
                       "only a document collection has an identity to select")
            continue
        table = schema.tables.get(cm.source_table)
        if table is None:
            continue
        key = list(cm.key_fields)
        approved = approved_keys(table)
        if key not in approved:
            choices = "; ".join(f"({', '.join(k)})" for k in approved) or "none"
            out.append(
                f"Collection '{name}' keys {cm.source_table} by ({', '.join(key)}), which is "
                f"not its primary key or one of its UNIQUE keys (approved: {choices}); rows "
                "sharing a value would collapse into one document")
    # Every document mapping of one table keys it alike. A mapping without key_fields
    # keys it by its primary key, or every column, so it disagrees with one that selects
    # another identity: edges would point at one collection's keys and miss the other's.
    for name, cm in config.collections.items():
        if cm.collection_type != "document" or cm.source_table not in schema.tables:
            continue
        key = list(cm.key_fields)
        earlier = chosen.setdefault(cm.source_table, (name, key))
        if earlier[1] != key:
            def shown(k: list[str]) -> str:
                return f"({', '.join(k)})" if k else "its default key (no key_fields)"
            out.append(
                f"Collections '{earlier[0]}' and '{name}' key {cm.source_table} by "
                f"{shown(earlier[1])} and {shown(key)}; one table has one identity")
    return out


def insert_only_tables(config: MappingConfig) -> frozenset[str]:
    """The source tables whose mappings are insert-only (P6.21): change capture carries
    their inserts and ignores their updates and deletes."""
    return frozenset(cm.source_table for cm in config.collections.values() if cm.insert_only)


def insert_only_issues(schema: Schema, config: MappingConfig) -> list[str]:
    """Insert-only settings change capture could not honour (P6.21): every mapping of one
    table must agree, because one table has one change stream."""
    out: list[str] = []
    first: dict[str, tuple[str, bool]] = {}
    for name, cm in config.collections.items():
        if cm.source_table not in schema.tables:
            continue
        earlier = first.setdefault(cm.source_table, (name, cm.insert_only))
        if earlier[1] != cm.insert_only:
            def shown(flag: bool) -> str:
                return "insert-only" if flag else "not insert-only"
            out.append(
                f"Collections '{earlier[0]}' and '{name}' map {cm.source_table} as "
                f"{shown(earlier[1])} and {shown(cm.insert_only)}; every mapping of one "
                "table must agree, because one table has one change stream")
    return out


class AmbiguousEdgeEndError(UnreachableEdgeError):
    """A relationship's end names a table the mapping maps to several collections and
    does not say which one it uses, or names a collection not mapped from it (#176)."""


EdgeEnd = Literal["from", "to"]


def table_collections(config: MappingConfig, table: str) -> list[CollectionMapping]:
    """The collections ``table`` is mapped to that a relationship can start or end at:
    its document collections, or every mapping of it when it has none."""
    found = [cm for cm in config.collections.values() if cm.source_table == table]
    return [cm for cm in found if cm.collection_type == "document"] or found


def _end_of(edge: EdgeDefinition, end: EdgeEnd) -> tuple[str, str | None, str]:
    if end == "from":
        return edge.from_collection, edge.from_target_collection, "from_target_collection"
    return edge.to_collection, edge.to_target_collection, "to_target_collection"


def edge_end_collections(
    config: MappingConfig, edge: EdgeDefinition, end: EdgeEnd
) -> list[CollectionMapping]:
    """The collections ``edge``'s ``end`` uses: the one it names in
    ``from_target_collection`` / ``to_target_collection``, else every collection its
    table is mapped to. More than one only for a mapping :func:`edge_end_problems`
    refuses, which a permission check reads as every one counting (#176)."""
    table, named, _ = _end_of(edge, end)
    found = table_collections(config, table)
    if named:
        return [cm for cm in found if cm.target_collection == named]
    return found


def _edge_end_problem(config: MappingConfig, edge: EdgeDefinition, end: EdgeEnd) -> str | None:
    table, named, field = _end_of(edge, end)
    found = table_collections(config, table)
    names = [cm.target_collection for cm in found]
    label = (f"Relationship '{edge.edge_collection}' "
             f"({edge.from_collection} -> {edge.to_collection})")
    if named:
        if named in names:
            return None
        mapped = f"it is mapped to {', '.join(names)}" if names else "it is not mapped"
        return (f"{label} sets {field} to '{named}', which is not a collection mapped "
                f"from {table}; {mapped}")
    if len(names) > 1:
        return (f"{label}: the mapping maps {table} to {len(names)} collections "
                f"({', '.join(names)}), so the relationship must say which one it uses; "
                f"set {field} to one of them")
    return None


def edge_end_problems(config: MappingConfig) -> list[str]:
    """Relationship ends that do not resolve to exactly one collection (r2g-arango#176):
    the end's table is mapped to more than one collection and the relationship does not
    name one, or it names a collection not mapped from that table."""
    out: list[str] = []
    for edge in config.edges:
        for end in ("from", "to"):
            problem = _edge_end_problem(config, edge, end)
            if problem:
                out.append(problem)
    return out


def edge_end_mapping(
    config: MappingConfig, edge: EdgeDefinition, end: EdgeEnd
) -> CollectionMapping | None:
    """The collection mapping ``edge``'s ``end`` resolves to, the one rule every reader
    of the mapping uses (r2g-arango#176). None when the end's table is not mapped, where
    callers use the name as written, as they always have. Raises
    :class:`AmbiguousEdgeEndError` for an end :func:`edge_end_problems` reports, rather
    than picking one."""
    problem = _edge_end_problem(config, edge, end)
    if problem:
        raise AmbiguousEdgeEndError(problem)
    found = edge_end_collections(config, edge, end)
    return found[0] if found else None


def edge_end_collection(config: MappingConfig, edge: EdgeDefinition, end: EdgeEnd) -> str | None:
    """The name of the collection :func:`edge_end_mapping` resolves ``end`` to."""
    cm = edge_end_mapping(config, edge, end)
    return cm.target_collection if cm is not None else None


def unreachable_edges(schema: Schema, config: MappingConfig) -> list[str]:
    """Edges a load would write pointing at no document (r2g-arango#154).

    An edge's ``_to`` is built from the child row's ``from_fields`` values, joined in
    order, and its target's documents are keyed by their loader key (the identity the
    mapping selected, else the primary key in key order, else every column). So an edge
    reaches its target only when its
    ``to_fields`` are exactly that key, in that order: one that targets another UNIQUE
    key, or names a composite key's columns in another order, does not. A join table
    mapped as an edge collection builds ``_from`` and ``_to`` from its two foreign keys
    the same way, so each must reference its parent's loader key. No edge is resolved
    any other way yet, so such a mapping is refused rather than loaded.

    It also carries the other mapping faults every load must refuse: selected identities
    a load could not honour (:func:`key_field_issues`), soft-delete settings it could
    not honour (:func:`r2g.soft_delete.soft_delete_issues`, P6.20) and insert-only
    settings that disagree for one table (:func:`insert_only_issues`, P6.21).
    """
    from r2g.soft_delete import soft_delete_issues

    out: list[str] = (key_field_issues(schema, config) + edge_end_problems(config)
                      + soft_delete_issues(schema, config) + insert_only_issues(schema, config))
    selected = selected_keys(config)
    for edge in config.edges:
        target = schema.tables.get(edge.to_collection)
        if target is None or edge.from_collection not in schema.tables or not edge.to_fields:
            continue
        key = row_key_columns(target, key_fields=selected.get(edge.to_collection))
        if list(edge.to_fields) != key:
            label = edge.edge_collection
            out.append(
                f"Edge '{label}' points at {edge.to_collection} by "
                f"({', '.join(edge.to_fields)}), but {edge.to_collection}'s documents are "
                f"keyed by ({', '.join(key)}); its edges would point at no document. "
                f"Point it at ({', '.join(key)}), or leave it out"
            )
    for name, cm in config.collections.items():
        table = schema.tables.get(cm.source_table)
        if cm.collection_type != "edge" or table is None or len(table.foreign_keys) != 2:
            continue
        for fk in table.foreign_keys:
            parent = schema.tables.get(fk.foreign_table)
            if parent is None:
                continue
            key = row_key_columns(parent, key_fields=selected.get(fk.foreign_table))
            if list(fk.foreign_columns) != key:
                out.append(
                    f"Join table '{cm.source_table}' (edge collection '{name}') points at "
                    f"{fk.foreign_table} by ({', '.join(fk.foreign_columns)}), but "
                    f"{fk.foreign_table}'s documents are keyed by ({', '.join(key)}); its "
                    "edges would point at no document. Map it as documents, or leave it out"
                )
    return out


def unloaded_tables(config: MappingConfig) -> list[str]:
    """Tables mapped with ``collection_type: edge``, whose rows no load writes.

    The exports read that setting as "a link, not a class" and leave the table out, so
    a mapping made only to be exported may use it, and ``validate_config`` accepts it. A
    load is refused: it wrote nothing for the table and reported success.
    """
    return [
        f"Collection '{name}' maps {cm.source_table} with collection_type: edge, which only the "
        "exports use; a load would leave out its rows. Set collection_type: document (each "
        "row becomes a document with an edge for each relationship in the mapping), or "
        "remove the collection"
        for name, cm in config.collections.items() if cm.collection_type == "edge"
    ]


def engine_issues(config: MappingConfig) -> list[str]:
    """Every field expression in a language no load can run (PRD P5c.1.4).

    Loading the source value instead is not an option: an expression that hashes a
    column would then load it in clear."""
    return [
        f"Collection '{cm.target_collection}': the expression for '{fx.target}' is written "
        f"for {fx.engine}, which r2g cannot run; write it for aql"
        for cm in config.collections.values() for fx in cm.field_expressions
        if fx.engine != "aql" and fx.expression.strip()
    ]


def refuse_unreachable_edges(schema: Schema, config: MappingConfig) -> None:
    """Raise :class:`UnreachableEdgeError` naming every edge that would point at no
    document, every selected identity a load could not honour (:func:`key_field_issues`)
    every soft-delete setting it could not honour (P6.20) and every insert-only setting
    that disagrees for one table (P6.21), every table it would leave out
    (:func:`unloaded_tables`) and every expression it cannot run (:func:`engine_issues`).
    Every load path calls this; ``validate_config`` reports the same with ``for_load``."""
    problems = unreachable_edges(schema, config) + unloaded_tables(config) + engine_issues(config)
    if problems:
        raise UnreachableEdgeError("; ".join(problems))


class ConfigManager:
    """Load, save, and synthesize table-to-graph mapping configuration."""

    @staticmethod
    def edge_ends(config: MappingConfig, edge: EdgeDefinition) -> tuple[str, str]:
        """The collections ``edge`` starts and ends at.

        Edge ``from_collection`` / ``to_collection`` reference *source-table*
        keys; this resolves them to the collection names that actually hold the
        data, so renames don't break edge endpoints, through the one rule every
        reader uses (:func:`edge_end_collection`, r2g-arango#176). An end whose
        table is not mapped keeps the name as written. Shared by the named-graph
        builder and every edge-transformer construction site.
        """
        return (
            edge_end_collection(config, edge, "from") or edge.from_collection,
            edge_end_collection(config, edge, "to") or edge.to_collection,
        )

    @staticmethod
    def graph_edge_definitions(config: MappingConfig) -> list[dict[str, Any]]:
        """Build ArangoDB named-graph edge definitions from a mapping config.

        Resolves ``from_collection`` / ``to_collection`` (which are *source-table*
        keys on the edge) to the corresponding ``target_collection`` names, so
        the named graph references the collections that actually hold the data
        even after collections are renamed.
        """
        if config.graph_layout == "lpg":
            # One edge collection, both endpoints the one node collection: any
            # type may connect to any type, with the constraint carried by the
            # edge's `type` / endpoint-label fields rather than by the schema.
            from r2g.lpg import graph_edge_definition

            return [graph_edge_definition(config.lpg)]
        # One definition per edge collection: relationships that share one get the union of
        # their endpoints, as ArangoDB refuses two definitions of a collection (ERR 1920).
        defs: dict[str, dict[str, Any]] = {}
        for edge in config.edges:
            d = defs.setdefault(edge.edge_collection, {
                "edge_collection": edge.edge_collection,
                "from_vertex_collections": [],
                "to_vertex_collections": [],
            })
            for key, name in zip(("from_vertex_collections", "to_vertex_collections"),
                                 ConfigManager.edge_ends(config, edge)):
                if name not in d[key]:
                    d[key].append(name)
        return list(defs.values())

    @staticmethod
    def generate_default_config(
        schema: Schema,
        source_schema: str = "public",
        expand_partitions: bool = False,
    ) -> MappingConfig:
        collections: Dict[str, CollectionMapping] = {}
        edges: list[EdgeDefinition] = []
        edge_collection_names: Set[str] = set()

        def _is_partition_child(table) -> bool:
            # Collapse partition children into their parent by default: the
            # parent (which carries the rolled-up FKs from introspection) is the
            # single logical collection and a query against it returns every
            # partition's rows. ``expand_partitions`` opts back into per-shard
            # collections.
            return bool(getattr(table, "partition_of", None)) and not expand_partitions

        for table_name, table in schema.tables.items():
            if _is_partition_child(table):
                continue
            is_join = _is_likely_join_table(table)
            collections[table_name] = CollectionMapping(
                source_table=table_name,
                target_collection=table_name,
                collection_type="document",
                is_join_table=is_join,
            )

        for table_name, table in schema.tables.items():
            if _is_partition_child(table):
                continue
            for fk in table.foreign_keys:
                edge_name = unique_edge_collection_name(
                    table_name, fk.foreign_table, fk.columns, edge_collection_names
                )
                edges.append(
                    EdgeDefinition(
                        edge_collection=edge_name,
                        from_collection=table_name,
                        to_collection=fk.foreign_table,
                        from_fields=fk.columns,
                        to_fields=fk.foreign_columns,
                    )
                )

        return MappingConfig(
            source_schema=source_schema,
            collections=collections,
            edges=edges,
        )

    @staticmethod
    def load_config(path: str | Path) -> MappingConfig:
        p = Path(path)
        with p.open("r", encoding="utf-8") as f:
            data: Any = yaml.safe_load(f)
        if data is None:
            return MappingConfig()
        if not isinstance(data, dict):
            raise ValueError(f"Mapping config must be a YAML mapping, got {type(data).__name__}")
        return MappingConfig.model_validate(data)

    @staticmethod
    def dump_config(config: MappingConfig) -> str:
        """The text :meth:`save_config` writes for ``config``."""
        return yaml.safe_dump(
            config.model_dump(mode="python"),
            default_flow_style=False,
            allow_unicode=True,
            sort_keys=False,
        )

    @staticmethod
    def save_config(config: MappingConfig, path: str | Path) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("w", encoding="utf-8") as f:
            f.write(ConfigManager.dump_config(config))
