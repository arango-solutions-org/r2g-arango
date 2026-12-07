"""What a change to a mapping touches, and the class that governs each part (P14.9, P14.10).

Under a control plane every change is checked against the policy on an ontology class:

* a table on its own class; a column on its table's class; a relationship on the class of
  the table it starts from. A property term on a column or relationship records meaning and
  does not change the check;
* changing a table's class is checked on the old class and the new one;
* a table that names no class, and every mapping-wide setting, on the project-wide rules
  (a check with no term).

A save is compared with the saved mapping **in full**: every field of every table and
relationship, and every mapping-wide setting, through the model's own serialised form, so a
field added to the model later is compared without anyone listing it here. The reload diff
(:mod:`r2g.mapping_diff`) plans migrations and is not used for this: it does not see field
expressions, extra labels, collection type, join tables, shared keys, the naming convention
or the graph layout.

Loads and migrations are checked on what they write: each table whose rows they write, on its
class, and each relationship, on its start table's class; a load that drops its collections,
on everything each dropped collection holds. A load ends by declaring the named graph over every
relationship of the mapping, which also creates, empty, any collection the graph names and the
database lacks: that step is checked on the project-wide rules when it changes something, and
only then.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from r2g.types import CollectionMapping, EdgeDefinition, MappingConfig

#: The term of a check that falls under the project-wide rules.
PROJECT_WIDE = None


@dataclass(frozen=True)
class Item:
    """One part of a mapping that a change touches."""

    #: Where in the mapping: ``collections/<key>``, ``edges/<edge>(<from> -> <to>)`` or
    #: ``mapping/<setting>``.
    where: str
    #: The classes it is checked on, in order; None is the project-wide rules.
    terms: tuple[str | None, ...]
    #: What differs, for the reason shown and the record: field names, or ``added`` and
    #: ``removed``; for a load or migration, what it does there.
    what: tuple[str, ...]


def _dump(model: Any) -> Any:
    return model.model_dump(mode="json")


def _differing(old: dict[str, Any] | None, new: dict[str, Any] | None) -> tuple[str, ...]:
    if old is None:
        return ("added",)
    if new is None:
        return ("removed",)
    return tuple(sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k)))


def _unique(terms: Iterable[str | None]) -> tuple[str | None, ...]:
    return tuple(dict.fromkeys(terms))


def edge_where(edge: EdgeDefinition) -> str:
    """A relationship's full identity: two relationships may share an edge collection,
    and two may differ only in the collection an end uses (``table[collection]``, only
    where one is named, so an identity written before r2g-arango#176 is unchanged)."""
    def end(table: str, named: str | None) -> str:
        return f"{table}[{named}]" if named else table

    return (f"edges/{edge.edge_collection}("
            f"{end(edge.from_collection, edge.from_target_collection)}."
            f"{','.join(edge.from_fields)} -> "
            f"{end(edge.to_collection, edge.to_target_collection)}."
            f"{','.join(edge.to_fields)})")


def start_classes(config: MappingConfig, edge: EdgeDefinition) -> tuple[str | None, ...]:
    """The classes a relationship starts from, by the rule every reader of the mapping
    uses (r2g-arango#176): the collection it names, where its table is mapped more than
    once. A mapping that leaves that unnamed is refused at load; until then every
    collection of the table counts, so a change is never checked against too few."""
    from r2g.config import edge_end_collections

    found = edge_end_collections(config, edge, "from")
    if not found and edge.from_collection in config.collections:
        found = [config.collections[edge.from_collection]]
    return _unique(c.term for c in found) if found else (PROJECT_WIDE,)


def save_changes(saved: MappingConfig | None, new: MappingConfig) -> list[Item]:
    """Every difference between ``saved`` (None: nothing saved yet) and ``new``."""
    old = saved if saved is not None else MappingConfig()
    items: list[Item] = []

    old_d, new_d = _dump(old), _dump(new)
    for key in sorted((set(old_d) | set(new_d)) - {"collections", "edges"}):
        if old_d.get(key) != new_d.get(key):
            items.append(Item(f"mapping/{key}", (PROJECT_WIDE,), (key,)))

    def siblings(config: MappingConfig, tables: set[str], key: str) -> list[str | None]:
        """The classes of the other collections mapped from ``tables``."""
        return [c.term for k, c in config.collections.items()
                if c.source_table in tables and k != key]

    for key in sorted(set(old.collections) | set(new.collections)):
        o: CollectionMapping | None = old.collections.get(key)
        n: CollectionMapping | None = new.collections.get(key)
        od = None if o is None else _dump(o)
        nd = None if n is None else _dump(n)
        if od == nd:
            continue
        # A collection reads its source table's rows, so a change to one is also
        # checked under every class the table is mapped to, before and after. Without
        # that, a second collection added on another class's table under one's own
        # class would be approved on that class alone, and the owner's next load would
        # write the table's rows into it (r2g-arango#179 follow-up).
        tables = {c.source_table for c in (o, n) if c is not None}
        terms = _unique([*([o.term] if o is not None else []),
                         *([n.term] if n is not None else []),
                         *siblings(old, tables, key), *siblings(new, tables, key)])
        items.append(Item(f"collections/{key}", terms, _differing(od, nd)))

    def by_identity(config: MappingConfig) -> dict[str, list[EdgeDefinition]]:
        out: dict[str, list[EdgeDefinition]] = {}
        for edge in config.edges:
            out.setdefault(edge_where(edge), []).append(edge)
        return out

    old_e, new_e = by_identity(old), by_identity(new)
    for where in sorted(set(old_e) | set(new_e)):
        before = sorted(json.dumps(_dump(e), sort_keys=True) for e in old_e.get(where, []))
        after = sorted(json.dumps(_dump(e), sort_keys=True) for e in new_e.get(where, []))
        if before == after:
            continue
        terms = _unique([*(t for e in old_e.get(where, []) for t in start_classes(old, e)),
                         *(t for e in new_e.get(where, []) for t in start_classes(new, e))])
        if len(before) == 1 and len(after) == 1:
            what = _differing(json.loads(before[0]), json.loads(after[0]))
        else:
            what = _differing(json.loads(before[0]) if before else None,
                              json.loads(after[0]) if after else None)
        items.append(Item(where, terms, what))
    return items


def load_items(config: MappingConfig, include: Iterable[str] | None = None,
               exclude: Iterable[str] | None = None, *, drop: bool = False) -> list[Item]:
    """What a load writes: each table it loads, and each relationship starting from one,
    filtered as the load filters them (by source table). A load that drops its collections
    first also removes what every other table wrote there, so with ``drop`` each collection
    it may drop is checked on everything that collection holds (in the labelled-property-graph
    layout, the shared collections: every class). The pipeline drops only a collection whose
    every writer is in the load and keeps the rest, so this set is a superset of what it
    drops: the check errs toward checking more."""
    tables, edges = _loaded(config, include, exclude)
    items = [Item(f"collections/{key}", (c.term,), ("load",)) for key, c in tables]
    items += [Item(edge_where(e), start_classes(config, e), ("load",))
              for e in edges]
    if drop:
        if config.graph_layout == "lpg":  # dropped whatever the load includes
            dropped = {config.lpg.node_collection, config.lpg.edge_collection}
        else:
            dropped = {c.target_collection for _, c in tables} | {e.edge_collection
                                                                  for e in edges}
        items += [Item(f"collections/{name}", written_by(name, config), ("drop",))
                  for name in sorted(dropped)]
    return items


def _loaded(config: MappingConfig, include: Iterable[str] | None,
            exclude: Iterable[str] | None,
            ) -> tuple[list[tuple[str, CollectionMapping]], list[EdgeDefinition]]:
    """The tables and relationships a load writes, filtered as the load filters them: an
    empty ``include`` means every table, as it does to the pipeline."""
    inc = set(include) if include else None
    exc = set(exclude or ())

    def loads(table: str) -> bool:
        return (inc is None or table in inc) and table not in exc

    tables = [(key, c) for key, c in sorted(config.collections.items()) if loads(c.source_table)]
    return tables, [e for e in config.edges if loads(e.from_collection)]


def load_collections(config: MappingConfig, include: Iterable[str] | None = None,
                     exclude: Iterable[str] | None = None) -> set[str]:
    """The database collections a load writes rows into."""
    if config.graph_layout == "lpg":
        return {config.lpg.node_collection, config.lpg.edge_collection}
    tables, edges = _loaded(config, include, exclude)
    return {c.target_collection for _, c in tables} | {e.edge_collection for e in edges}


@dataclass(frozen=True)
class GraphState:
    """What a load's target holds now: the named graph's edge definitions (None when there
    is no such graph) and the names of its collections."""

    declared: list[dict[str, Any]] | None
    collections: frozenset[str]


def _definitions(defs: Iterable[dict[str, Any]]) -> set[tuple[str, tuple[str, ...],
                                                             tuple[str, ...]]]:
    return {(d["edge_collection"], tuple(sorted(d["from_vertex_collections"])),
             tuple(sorted(d["to_vertex_collections"]))) for d in defs}


def graph_items(config: MappingConfig, state: GraphState | None,
                writes: set[str]) -> list[Item]:
    """What a load's last step changes. It declares the named graph over every relationship
    of the mapping, and the database then creates, empty, each collection the graph names and
    it lacks. That is the project's layout rather than any one class's data, so it is checked
    on the project-wide rules, and only when it changes something: a new graph, one declared
    differently, or a collection created that the load does not itself write. ``state`` None
    means the target could not be read, and is checked as a change."""
    from r2g.config import ConfigManager

    wanted = ConfigManager.graph_edge_definitions(config)
    if state is None:
        what = ["graph: the target database could not be read"]
    else:
        what = []
        if state.declared is None:
            what.append("graph: new")
        elif _definitions(state.declared) != _definitions(wanted):
            what.append("graph: declared differently")
        named = {n for d in wanted for n in (d["edge_collection"], *d["from_vertex_collections"],
                                              *d["to_vertex_collections"])}
        created = sorted(named - state.collections - writes)
        if created:
            what.append("creates, empty: " + ", ".join(created))
    return [Item("graph", (PROJECT_WIDE,), tuple(what))] if what else []


def written_by(name: str, *configs: MappingConfig) -> tuple[str | None, ...]:
    """The classes of what a database collection holds, in any of ``configs``: tables
    loaded into it, relationships stored in it, or, in the labelled-property-graph layout,
    everything. Project-wide when nothing in the mappings writes it (the named graph)."""
    terms: list[str | None] = []
    for config in configs:
        lpg = config.graph_layout == "lpg"
        for c in config.collections.values():
            if c.target_collection == name or (lpg and name == config.lpg.node_collection):
                terms.append(c.term)
        for e in config.edges:
            if e.edge_collection == name or (lpg and name == config.lpg.edge_collection):
                terms.extend(start_classes(config, e))
    return _unique(terms) if terms else (PROJECT_WIDE,)


def migration_reload_tables(
    actions: Iterable[Any],
    config: MappingConfig,
) -> set[str]:
    """Source tables whose rows a migration reloads.

    This is the same write set :func:`migration_items` uses for policy checks.
    Keeping it here prevents the sensitive-key guard from independently guessing
    which tables a reload writes.
    """
    tables: set[str] = set()
    for action in actions:
        if action.action_type == "reload_collection":
            tables.update(
                collection.source_table
                for collection in config.collections.values()
                if collection.target_collection == action.collection
            )
        elif action.action_type == "reload_edge":
            tables.update(
                edge.from_collection
                for edge in config.edges
                if edge.edge_collection == action.collection
            )
    return tables


def migration_items(actions: Iterable[Any], old: MappingConfig, new: MappingConfig) -> list[Item]:
    """What a migration writes: each collection its plan touches, on the classes of what
    the collection holds before or after; and, for a reload, everything the reload writes.

    A reload runs the load pipeline for the tables it reloads (``SelectiveReloader``), so
    it rewrites every collection and relationship those tables write, not only the one
    the plan names: reloading one edge rewrites its starting table's documents and the
    table's other relationships, and reloading a collection drops and rewrites the
    relationships starting from it. Those are checked as a load of those tables is."""
    actions = list(actions)
    by_collection: dict[str, list[str]] = {}
    for action in actions:
        by_collection.setdefault(action.collection or "", []).append(action.action_type)
    items = [Item(f"collections/{name}" if name else "graph",
                  written_by(name, old, new) if name else (PROJECT_WIDE,),
                  tuple(dict.fromkeys(kinds)))
             for name, kinds in sorted(by_collection.items())]
    for action in actions:
        new_name = (action.params or {}).get("new_name")
        if action.action_type == "rename_collection" and new_name and \
                new_name != action.collection:
            # A rename is checked on what the collection holds afterwards too, under its
            # new name: a migration may rename a collection and change its class.
            items.append(Item(f"collections/{new_name}", written_by(new_name, new),
                              ("rename_collection",)))
            continue
        if action.action_type not in {"reload_collection", "reload_edge"}:
            continue
        tables = migration_reload_tables([action], new)
        drop = action.action_type == "reload_collection"
        if tables:  # an empty include is every table; a reload of none writes nothing
            items += _by_database_collection(
                load_items(new, include=sorted(tables), drop=drop), new)
    return _merged(items)


def _by_database_collection(items: list[Item], config: MappingConfig) -> list[Item]:
    """``load_items`` names a table it loads by its mapping key; a migration's items name
    database collections, so a reload's loads are named by the collection they write,
    and a renamed table's reload is recorded where it happens."""
    out = []
    for item in items:
        key = item.where.removeprefix("collections/")
        cm = config.collections.get(key) if item.what == ("load",) else None
        if cm is not None:
            name = (config.lpg.node_collection if config.graph_layout == "lpg"
                    else cm.target_collection)
            item = Item(f"collections/{name}", item.terms, item.what)
        out.append(item)
    return out


def _merged(items: list[Item]) -> list[Item]:
    """One item per place, its classes and what is done there gathered in order."""
    out: dict[str, Item] = {}
    for item in items:
        had = out.get(item.where)
        out[item.where] = item if had is None else Item(
            item.where, _unique([*had.terms, *item.terms]),
            tuple(dict.fromkeys([*had.what, *item.what])))
    return list(out.values())
