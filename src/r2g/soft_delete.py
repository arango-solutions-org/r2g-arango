"""Soft deletes: a source that marks a deleted row with a flag (PRD P6.20, issue #65).

Some sources never delete a row. They set a boolean column such as ``IS_DELETED`` and
keep the row. A mapping says so per collection with
:class:`~r2g.types.SoftDelete`: the flag column, and what the copy does with a flagged
row.

* ``delete`` (the default): a flagged row has no document and no edges in the copy. A
  bulk load leaves the row out and removes what an earlier load wrote for it, so an
  incremental load, or one onto an existing copy, ends as change capture would. Change
  capture deletes the document and its edges when the flag is set and writes them again
  when it is cleared.
* ``keep``: the document stays and carries the flag, for a consumer to filter on. Rows
  are loaded and changes applied as for any table; the mapping must write the flag.

Every mapping of one table must agree, because a row's edges are the table's, not one
collection's. The flag must be boolean; text a boolean column reads as true counts as
true (:func:`~r2g.transformers.node_transformer.coerce_boolean`), and null or empty is
false.

A CSV-direct import cannot leave rows out, so it refuses a table set to ``delete``
(:mod:`r2g.generators.arangoimport`).
"""

from __future__ import annotations

from typing import Any

from r2g.config import pg_type_to_json_type
from r2g.transformers.node_transformer import coerce_boolean
from r2g.types import CollectionMapping, MappingConfig, Schema, SoftDelete


def table_soft_deletes(config: MappingConfig) -> dict[str, SoftDelete]:
    """Each source table's soft-delete setting, from the first of its mappings that sets
    one (:func:`soft_delete_issues` refuses mappings of one table that disagree)."""
    out: dict[str, SoftDelete] = {}
    for cm in config.collections.values():
        if cm.soft_delete is not None:
            out.setdefault(cm.source_table, cm.soft_delete)
    return out


def is_flagged(value: Any) -> bool:
    """Whether a flag column's value marks its row deleted: true, read as a boolean
    column is read. Null is not, and neither is empty text, which reads as false."""
    return value is not None and coerce_boolean(value)


class SoftDeletes:
    """The rows a mapping keeps out of the copy: those of a table set to ``delete``
    whose flag is true."""

    def __init__(self, config: MappingConfig) -> None:
        self._columns = {
            table: sd.column
            for table, sd in table_soft_deletes(config).items()
            if sd.action == "delete"
        }

    def __bool__(self) -> bool:
        return bool(self._columns)

    @property
    def tables(self) -> frozenset[str]:
        """The tables set to ``delete``."""
        return frozenset(self._columns)

    def drops(self, table: str, row: dict[str, Any] | None) -> bool:
        """Whether *row* of *table* is deleted at the source and has no place in the copy."""
        column = self._columns.get(table)
        return column is not None and row is not None and is_flagged(row.get(column))


def _writes_column(cm: CollectionMapping, column: str) -> bool:
    """Whether a document of *cm* carries *column*'s value (as ``NodeTransformer`` builds it)."""
    if cm.include_fields is not None and column not in cm.include_fields:
        return False
    if column in cm.exclude_fields:
        return False
    target = cm.field_mappings.get(column, column)
    return all(fx.target != target for fx in cm.field_expressions)


def soft_delete_issues(schema: Schema, config: MappingConfig) -> list[str]:
    """Soft-delete settings a load or change capture could not honour.

    The flag must be a boolean column of the table; under ``keep`` a document collection
    must write it, since the document is all a consumer sees; and every mapping of one
    table must agree, because a flagged row's edges belong to the table.
    """
    out: list[str] = []
    first: dict[str, tuple[str, SoftDelete | None]] = {}
    for name, cm in config.collections.items():
        table = schema.tables.get(cm.source_table)
        if table is None:
            continue
        earlier = first.setdefault(cm.source_table, (name, cm.soft_delete))
        if earlier[1] != cm.soft_delete:
            def shown(sd: SoftDelete | None) -> str:
                return "no soft delete" if sd is None else f"{sd.column} ({sd.action})"
            out.append(
                f"Collections '{earlier[0]}' and '{name}' treat deleted rows of "
                f"{cm.source_table} differently: {shown(earlier[1])} and "
                f"{shown(cm.soft_delete)}; every mapping of one table must agree")
        sd = cm.soft_delete
        if sd is None:
            continue
        column = next((c for c in table.columns if c.name == sd.column), None)
        if column is None:
            out.append(
                f"Collection '{name}': soft_delete column '{sd.column}' is not a column "
                f"in table '{cm.source_table}'")
            continue
        json_type = config.type_overrides.get(column.name) or pg_type_to_json_type(
            column.data_type)
        if json_type != "boolean":
            out.append(
                f"Collection '{name}': soft_delete column '{sd.column}' is "
                f"{column.data_type}, not boolean; a soft-delete flag must be a boolean "
                "column")
        if sd.action == "keep":
            if cm.collection_type != "document":
                out.append(
                    f"Collection '{name}' keeps soft-deleted rows flagged, but it is an "
                    "edge collection, which does not carry the flag; use action "
                    "'delete'")
            elif not _writes_column(cm, sd.column):
                out.append(
                    f"Collection '{name}' keeps soft-deleted rows flagged, but its "
                    f"documents leave out '{sd.column}', so nothing would show they are "
                    "deleted; write the column, or use action 'delete'")
    return out
