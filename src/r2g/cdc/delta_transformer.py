"""Transform CDC ChangeEvents into ArangoDB deltas.

Reuses the existing NodeTransformer and EdgeTransformer to produce
properly typed, correctly keyed documents and edges from row-level
change events.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import Any, Literal

from r2g.cdc.models import (
    ArangoDelta,
    ArangoOperation,
    ChangeEvent,
    ChangeOperation,
)
from r2g.keys import UnkeyableRowError, row_key, row_key_columns
from r2g.log import get_logger
from r2g.soft_delete import SoftDeletes
from r2g.transformers.edge_transformer import EdgeTransformer
from r2g.transformers.node_transformer import NodeTransformer
from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig, Schema

logger = get_logger(__name__)

_OP_MAP = {
    ChangeOperation.INSERT: ArangoOperation.INSERT,
    ChangeOperation.UPDATE: ArangoOperation.REPLACE,
    ChangeOperation.DELETE: ArangoOperation.DELETE,
}


@dataclass(frozen=True)
class OwnedScope:
    """The documents one source table writes into one collection.

    ``match_field``/``match_value`` select them inside a shared (LPG)
    collection; ``None`` means the whole collection is the table's.
    ``shared_with`` lists other source tables that also write to the
    collection without any field telling their documents apart.
    ``key_holds_row`` says some of the keys are whole rows, which no log may show.
    """

    collection: str
    is_edge: bool
    match_field: str | None = None
    match_value: str | None = None
    shared_with: tuple[str, ...] = ()
    key_holds_row: bool = False


class DeltaTransformer:
    """Convert a stream of ChangeEvents into ArangoDeltas.

    For each change event the transformer:
    1. Looks up every collection the source table is mapped to.
    2. Transforms the row through NodeTransformer once per collection, so a
       table mapped to two collections keeps both current, as the bulk and
       streaming loads fill both (r2g-arango#179).
    3. Finds all edges sourced from the affected table and builds
       edge deltas through EdgeTransformer.

    On DELETE the transformer emits delete operations for the document in
    each collection and any edges that originated from the deleted row.
    On UPDATE the document and edges are written for the new row, and what the old row
    had and the new one does not is deleted: the edge of a foreign key that changed or
    became NULL, and the document and edges of a key that changed. The old row says what
    that is where the source sends it. PostgreSQL does not send an old foreign key without
    ``REPLICA IDENTITY FULL``, so the document's other edges are then deleted instead
    (``DELETE_EDGES_FROM``).

    A row the mapping soft-deletes (P6.20: its table's flag column is true and the
    mapping's action is ``delete``) is carried as a DELETE whatever the operation, so
    setting the flag deletes the document and its edges, and clearing it writes them
    again as an update of a missing document does.
    """

    def __init__(
        self,
        schema: Schema,
        config: MappingConfig,
    ) -> None:
        self.schema = schema
        self.config = config
        # Target layout (P13.9). In the LPG layout every delta is written to the
        # one shared node or edge collection and the type travels in the
        # document, exactly as the streaming load does — so a CDC stream keeps
        # the graph in the same shape the initial load produced. Indexes are
        # provisioned by that initial load; CDC only ensures the collections.
        self._lpg = config.lpg if config.graph_layout == "lpg" else None
        from r2g.config import table_collections

        # Every collection a table is mapped to, in mapping order (r2g-arango#179).
        # Keyed by table alone, the last mapping used to win, so a change reached
        # only one of a table's collections and the others went stale.
        self._cms_by_table: dict[str, list[CollectionMapping]] = {
            table: table_collections(config, table)
            for table in dict.fromkeys(cm.source_table for cm in config.collections.values())
        }
        #: Rows deleted at the source by a flag rather than a DELETE (P6.20).
        self.soft_deletes = SoftDeletes(config)
        #: Tables whose rows never change once written (P6.21): the handler carries
        #: their inserts only.
        from r2g.config import insert_only_tables

        self.insert_only: frozenset[str] = insert_only_tables(config)
        self._warned_mixed: set[tuple[str, str]] = set()
        self._warned_shared: set[tuple[str, str]] = set()
        self._edges_by_source: dict[str, list[EdgeDefinition]] = {}
        for edge in config.edges:
            self._edges_by_source.setdefault(edge.from_collection, []).append(edge)

    def _build_node_transformer(
        self, table_name: str, cm: CollectionMapping
    ) -> NodeTransformer | None:
        table_def = self.schema.tables.get(table_name)
        if table_def is None:
            return None
        return NodeTransformer(
            table_def,
            collection_mapping=cm,
            key_separator=self.config.key_separator,
            type_overrides=self.config.type_overrides,
            lpg=self._lpg,
        )

    def key_holds_row(self, table_name: str, edge: EdgeDefinition | None = None) -> bool:
        """Whether a key built from *table_name* is a whole row: the table has no identity,
        or an edge from it points at one that has none."""
        def no_identity(name: str) -> bool:
            table = self.schema.tables.get(name)
            return (table is not None and not table.primary_key
                    and not any(cm.key_fields for cm in self._cms_by_table.get(name, ())))
        return no_identity(table_name) or (edge is not None and no_identity(edge.to_collection))

    def _build_edge_transformer(
        self, table_name: str, edge_def: EdgeDefinition
    ) -> EdgeTransformer | None:
        table_def = self.schema.tables.get(table_name)
        if table_def is None:
            return None
        from r2g.config import edge_end_mapping, selected_keys

        # Each end through the one rule every reader uses (r2g-arango#176): the
        # collection the relationship names, where its table is mapped more than once.
        ends = [edge_end_mapping(self.config, edge_def, end) for end in ("from", "to")]
        return EdgeTransformer(
            edge_def,
            table_def,
            key_separator=self.config.key_separator,
            source_key_fields=selected_keys(self.config).get(edge_def.from_collection),
            from_name=ends[0].target_collection if ends[0] is not None else None,
            to_name=ends[1].target_collection if ends[1] is not None else None,
            # Full endpoint label sets, matching what the node documents carry
            # (P13.13) — a CDC-written edge must be filterable identically to a
            # bulk-loaded one, or the two paths disagree on the same graph.
            from_labels=ends[0].labels if ends[0] is not None else None,
            to_labels=ends[1].labels if ends[1] is not None else None,
            lpg=self._lpg,
        )

    def _node_collection(self, cm: CollectionMapping) -> str:
        """Where a document delta is written for this mapping."""
        return self._lpg.node_collection if self._lpg is not None else cm.target_collection

    def _edge_collection(self, edge_def: EdgeDefinition) -> str:
        """Where an edge delta is written for this edge definition."""
        return self._lpg.edge_collection if self._lpg is not None else edge_def.edge_collection

    def collections_for_table(self, table_name: str) -> set[str]:
        """Every collection a change to *table_name* can write to.

        The table's document collections plus the edge collections of edges
        sourced from it, in the target layout (one shared pair under LPG).
        Empty when the table is not mapped.
        """
        cms = self._cms_by_table.get(table_name)
        if not cms:
            return set()
        names = {self._node_collection(cm) for cm in cms}
        for edge_def in self._edges_by_source.get(table_name, []):
            names.add(self._edge_collection(edge_def))
        return names

    def owned_scopes(self, table_name: str) -> list[OwnedScope]:
        """Where the documents *table_name* produces live, and how to tell them apart.

        Used to resync a table: every document in a scope that the table's
        current rows no longer produce is one whose row is gone. Under LPG
        each node and edge records its source table (``LpgConfig.source_field``),
        so the shared collections are matched on it. Under the ``pg`` layout a
        collection belongs to the table outright, unless the mapping has
        another table writing to the same collection; ``shared_with`` names
        those, and such a scope cannot be swept safely. A table mapped to
        several collections owns one document scope in each.
        """
        cms = self._cms_by_table.get(table_name)
        if not cms:
            return []
        edge_defs = self._edges_by_source.get(table_name, [])

        def holds_row(edges: Sequence[EdgeDefinition]) -> bool:
            return any(self.key_holds_row(table_name, e) for e in edges)

        rows_as_keys = self.key_holds_row(table_name)
        if self._lpg is not None:
            scopes = [OwnedScope(self._lpg.node_collection, False, self._lpg.source_field,
                                 table_name, key_holds_row=rows_as_keys)]
            if edge_defs:
                scopes.append(
                    OwnedScope(self._lpg.edge_collection, True, self._lpg.source_field,
                               table_name, key_holds_row=holds_row(edge_defs))
                )
            return scopes

        scopes = []
        for target in dict.fromkeys(cm.target_collection for cm in cms):
            others = sorted({
                c.source_table for c in self.config.collections.values()
                if c.target_collection == target and c.source_table != table_name
            })
            scopes.append(OwnedScope(target, False, shared_with=tuple(others),
                                     key_holds_row=rows_as_keys))
        for coll in sorted({e.edge_collection for e in edge_defs}):
            writers = {
                e.from_collection for e in self.config.edges
                if e.edge_collection == coll and e.from_collection != table_name
            } | {
                c.source_table for c in self.config.collections.values()
                if c.is_join_table and c.target_collection == coll
            }
            scopes.append(OwnedScope(
                coll, True, shared_with=tuple(sorted(writers)),
                key_holds_row=holds_row([e for e in edge_defs if e.edge_collection == coll])))
        return scopes

    def _document_key_from_row(
        self, table_name: str, row: dict[str, Any], cm: CollectionMapping
    ) -> str | None:
        table_def = self.schema.tables.get(table_name)
        if table_def is None:
            return None
        key_fields = cm.key_fields
        if (not key_fields and not table_def.primary_key
                and any(c.name not in row for c in table_def.columns)):
            # A keyless table is keyed by every column, so only the full old row
            # (Postgres: REPLICA IDENTITY FULL) can address its document.
            return None
        try:
            key = row_key(table_def, row, self.config.key_separator, key_fields=key_fields)
        except UnkeyableRowError as exc:  # the old row lacks the selected identity
            raise UnkeyableRowError(
                f"{table_name}: the old row does not carry its identity "
                f"({', '.join(key_fields or ())}): {exc}") from None
        except ValueError:  # a key column missing from the old row
            return None
        if self._lpg is not None:
            # This key is built here rather than by NodeTransformer (a delete
            # carries only the old row), so the label namespace has to be
            # applied here too. Without it a DELETE would address ``nodes/42``
            # instead of ``nodes/Account_42`` — deleting nothing, or, if another
            # table happens to own that key, the wrong document. Deletes are
            # idempotent, so the miss would leave no trace.
            key = f"{cm.target_collection}{self.config.key_separator}{key}"
        return key

    def transform(self, event: ChangeEvent) -> list[ArangoDelta]:
        """Produce zero or more ArangoDeltas from a single ChangeEvent.

        One document delta per collection the table is mapped to, then the
        edge deltas of the relationships sourced from it.
        """
        deltas: list[ArangoDelta] = []
        table_name = event.table_name

        cms = self._cms_by_table.get(table_name)
        if not cms:
            logger.debug("cdc_skip_unmapped_table", table=table_name)
            return deltas

        arango_op = _OP_MAP[event.operation]

        if event.is_delete:
            self._emit_deletes(deltas, table_name, cms, event.old_row or {})
        elif self.soft_deletes.drops(table_name, event.new_row):
            # Deleted at the source (P6.20). Addressed by the new row, which is whole,
            # and by the old row too, so an update that set the flag and changed the key
            # or a foreign key leaves nothing behind.
            self._emit_deletes(deltas, table_name, cms, event.new_row or {})
            if event.is_update:
                old = event.old_row or {}
                if not self._is_whole(table_name, old):
                    self._emit_other_edge_deletes(deltas, table_name, event.new_row or {})
                try:
                    self._emit_deletes(deltas, table_name, cms, old)
                except UnkeyableRowError:  # it does not say which document it had
                    pass
            return _distinct(deltas)
        else:
            row = event.new_row or {}
            removals: list[ArangoDelta] = []
            for cm in cms:
                node_xform = self._build_node_transformer(table_name, cm)
                if node_xform is None:
                    return deltas
                self._require_key_columns(table_name, cm, event.unsent_columns)
                doc = node_xform.transform_row(row)  # UnkeyableRowError: a NULL identity
                keep = self._keep_unsent(table_name, node_xform, event.unsent_columns)
                key = doc.get("_key")
                was = self._key_before(table_name, event, cm)
                moved_from = was if was != key else None
                deltas.append(ArangoDelta(
                    operation=arango_op,
                    collection=self._node_collection(cm),
                    document={k: v for k, v in doc.items() if k not in keep},
                    key=key,
                    keep_fields=sorted(keep),
                    key_holds_row=self.key_holds_row(table_name),
                    may_be_new=moved_from is not None,
                    moved_from=moved_from,
                ))
                if moved_from is not None:
                    removals.append(ArangoDelta(
                        operation=ArangoOperation.DELETE,
                        collection=self._node_collection(cm),
                        key=moved_from,
                        key_holds_row=self.key_holds_row(table_name),
                        vacated=True,
                    ))
            self._emit_edge_upserts(deltas, removals, table_name, event, arango_op)
            # Removed last, so that a crash leaves too much rather than too little.
            written = {(d.collection, d.effective_key) for d in deltas}
            deltas += [d for d in _distinct(removals)
                       if (d.collection, d.effective_key) not in written]

        return deltas

    def _key_before(self, table_name: str, event: ChangeEvent, cm: CollectionMapping) -> str | None:
        """The key an UPDATE's document had, where the old row says."""
        if not event.is_update or not event.old_row:
            return None
        try:
            return self._document_key_from_row(table_name, event.old_row, cm)
        except UnkeyableRowError:  # a NULL identity, which has no document, or none sent
            return None

    def _require_key_columns(
        self, table_name: str, cm: CollectionMapping, unsent: Sequence[str],
    ) -> None:
        """Refuse a row whose key is made from a column the source did not send."""
        keyed_by = row_key_columns(self.schema.tables[table_name], key_fields=cm.key_fields)
        missing = [c for c in keyed_by if c in unsent]
        if missing:
            raise UnkeyableRowError(
                f"{table_name}: the source did not send {', '.join(missing)}, a large value "
                "that did not change, and the document's key is made from it. ALTER TABLE ... "
                "REPLICA IDENTITY FULL makes PostgreSQL send it.")

    def _keep_unsent(
        self, table_name: str, node_xform: NodeTransformer, unsent: Sequence[str],
    ) -> set[str]:
        """The fields to leave as the stored document has them (see ``keep_fields``)."""
        if not unsent:
            return set()
        keep, mixed = node_xform.fields_from(unsent)
        for field in sorted(mixed):
            if (table_name, field) not in self._warned_mixed:
                self._warned_mixed.add((table_name, field))
                logger.warning(
                    "cdc_expression_not_recomputed", table=table_name, field=field,
                    unsent=sorted(unsent),
                    detail="it reads a large value the source did not send, so an update keeps "
                           "its stored value; REPLICA IDENTITY FULL makes PostgreSQL send it",
                )
        return keep

    def _is_whole(self, table_name: str, row: dict[str, Any]) -> bool:
        """Whether *row* carries every column."""
        table_def = self.schema.tables.get(table_name)
        return table_def is not None and all(c.name in row for c in table_def.columns)

    def _emit_deletes(
        self,
        deltas: list[ArangoDelta],
        table_name: str,
        cms: list[CollectionMapping],
        row: dict[str, Any],
    ) -> None:
        """Deletes of the documents and outbound edges *row* addresses."""
        for cm in cms:
            doc_key = self._document_key_from_row(table_name, row, cm)
            if doc_key:
                deltas.append(ArangoDelta(
                    operation=ArangoOperation.DELETE,
                    collection=self._node_collection(cm),
                    key=doc_key,
                    key_holds_row=self.key_holds_row(table_name),
                ))
        self._emit_edge_deletes(deltas, table_name, row)

    def _edge_transformers(self, table_name: str) -> Iterator[tuple[EdgeDefinition, EdgeTransformer]]:
        for edge_def in self._edges_by_source.get(table_name, []):
            edge_xform = self._build_edge_transformer(table_name, edge_def)
            if edge_xform is not None:
                yield edge_def, edge_xform

    def _emit_edge_upserts(
        self,
        deltas: list[ArangoDelta],
        removals: list[ArangoDelta],
        table_name: str,
        event: ChangeEvent,
        op: ArangoOperation,
    ) -> None:
        """Add the new row's edges to *deltas*, and the deletes of the edges an UPDATE's
        old row had to *removals*."""
        row, old = event.new_row or {}, event.old_row or {}
        written: dict[str, list[str]] = {}
        #: Per collection and document, a relationship whose old edge is not known.
        unknown: dict[tuple[str, str], EdgeDefinition] = {}
        unsent: set[str] = set()
        for edge_def, edge_xform in self._edge_transformers(table_name):
            collection = self._edge_collection(edge_def)
            edge_doc = edge_xform.transform_row(row)
            key = edge_doc["_key"] if edge_doc is not None else None
            if key is not None:
                written.setdefault(collection, []).append(key)
            before = key
            if event.is_update:
                identity = set(self._identity_columns(edge_xform))
                targets = set(edge_def.from_fields)
                if identity | targets <= old.keys():
                    old_doc = edge_xform.transform_row(old)
                    before = old_doc["_key"] if old_doc is not None else None
                    if before is not None and before != key:
                        removals.append(ArangoDelta(
                            operation=ArangoOperation.DELETE, collection=collection,
                            is_edge=True, key=before, vacated=True,
                            key_holds_row=self.key_holds_row(table_name, edge_def),
                        ))
                elif identity <= old.keys() and (
                        was := _ref(edge_xform, old)) != _ref(edge_xform, row):
                    before = None
                    if was is not None:
                        self._append_other_edges(removals, edge_def, was)
                elif not targets <= identity:  # else both ends are the key, which is the same
                    before = None
                    now = _ref(edge_xform, row)
                    if targets & set(event.unsent_columns):
                        unsent.add(collection)  # the edge it still has is not known either
                    elif now is not None:
                        unknown.setdefault((collection, now), edge_def)
            if edge_doc is not None:
                deltas.append(ArangoDelta(
                    operation=ArangoOperation.REPLACE if op == ArangoOperation.REPLACE
                    else ArangoOperation.INSERT,
                    collection=collection,
                    is_edge=True,
                    document=edge_doc,
                    key=key,
                    key_holds_row=self.key_holds_row(table_name, edge_def),
                    may_be_new=before != key,
                ))
        for (collection, now), edge_def in unknown.items():
            if collection not in unsent:
                self._append_other_edges(removals, edge_def, now, written.get(collection, []))

    def _identity_columns(self, edge_xform: EdgeTransformer) -> list[str]:
        """The columns the edge's source document is keyed by."""
        return row_key_columns(edge_xform.source_table, key_fields=edge_xform.source_key_fields)

    def _emit_edge_deletes(
        self,
        deltas: list[ArangoDelta],
        table_name: str,
        row: dict[str, Any],
    ) -> None:
        """Deletes of the edges *row* has; of all its document's, if it lacks a foreign key."""
        for edge_def, edge_xform in self._edge_transformers(table_name):
            identity = set(self._identity_columns(edge_xform))
            if identity | set(edge_def.from_fields) <= row.keys():
                edge_doc = edge_xform.transform_row(row)
                if edge_doc is not None:
                    deltas.append(ArangoDelta(
                        operation=ArangoOperation.DELETE,
                        collection=self._edge_collection(edge_def),
                        is_edge=True,
                        key=edge_doc.get("_key"),
                        key_holds_row=self.key_holds_row(table_name, edge_def),
                    ))
            elif identity <= row.keys() and (ref := _ref(edge_xform, row)) is not None:
                self._append_other_edges(deltas, edge_def, ref)

    def _append_other_edges(
        self, deltas: list[ArangoDelta], edge_def: EdgeDefinition, ref: str,
        keep: Sequence[str] = (),
    ) -> None:
        """Add the delete of the edges leaving document *ref*, except *keep*.

        Not where another table writes edges from the same documents into the same
        collection (``pg`` layout): nothing on such an edge says whose it is.
        """
        if self._lpg is None:
            others = {
                e.from_collection for e in self._edges_from(edge_def.edge_collection)
                if e.from_collection != edge_def.from_collection
                and self._from_name(e) == self._from_name(edge_def)
            }
            if others:
                warned = (edge_def.from_collection, edge_def.edge_collection)
                if warned not in self._warned_shared:
                    self._warned_shared.add(warned)
                    logger.warning(
                        "cdc_old_edges_kept", table=edge_def.from_collection,
                        collection=edge_def.edge_collection, shared_with=sorted(others),
                        detail="the source did not send the old foreign key, and these edges "
                               "cannot be told from the other tables'; REPLICA IDENTITY FULL "
                               "makes PostgreSQL send it",
                    )
                return
        deltas.append(ArangoDelta(
            operation=ArangoOperation.DELETE_EDGES_FROM,
            collection=self._edge_collection(edge_def),
            is_edge=True,
            from_ref=ref,
            key_holds_row=self.key_holds_row(edge_def.from_collection, edge_def),
            keep_keys=list(keep),
            match={self._lpg.source_field: edge_def.from_collection} if self._lpg else {},
        ))

    def _edges_from(self, edge_collection: str) -> list[EdgeDefinition]:
        return [e for e in self.config.edges if e.edge_collection == edge_collection]

    def _from_name(self, edge_def: EdgeDefinition) -> str:
        """The collection of the documents the edge leaves."""
        return self._end_name(edge_def, "from")

    def _end_name(self, edge_def: EdgeDefinition, end: Literal["from", "to"]) -> str:
        from r2g.config import edge_end_mapping

        cm = edge_end_mapping(self.config, edge_def, end)
        if cm is not None:
            return cm.target_collection
        return edge_def.from_collection if end == "from" else edge_def.to_collection

    def document_collections(self) -> set[str]:
        """The collections that the mapping's tables are written to."""
        return {self._node_collection(cm) for cm in self.config.collections.values()}

    def relationships(self) -> list[tuple[str, str, str]]:
        """Each relationship's edge collection, and the collections its edges lead from and to."""
        return [(self._edge_collection(e), self._end_name(e, "from"), self._end_name(e, "to"))
                for e in self.config.edges]

    def _emit_other_edge_deletes(
        self, deltas: list[ArangoDelta], table_name: str, row: dict[str, Any],
    ) -> None:
        """Deletes of every edge leaving *row*'s document, whatever its foreign keys say."""
        for edge_def, edge_xform in self._edge_transformers(table_name):
            ref = _ref(edge_xform, row)
            if ref is not None:
                self._append_other_edges(deltas, edge_def, ref)


def _ref(edge_xform: EdgeTransformer, row: dict[str, Any]) -> str | None:
    """The ``_from`` of *row*'s edges, or None when the row has no key."""
    try:
        return edge_xform.source_ref(row)
    except ValueError:
        return None


def _distinct(deltas: list[ArangoDelta]) -> list[ArangoDelta]:
    """*deltas* without repeats, in order."""
    seen: set[tuple[str, str, bool, str | None]] = set()
    out = []
    for d in deltas:
        ident = (d.collection, d.effective_key, d.is_edge, d.from_ref)
        if ident not in seen:
            seen.add(ident)
            out.append(d)
    return out
