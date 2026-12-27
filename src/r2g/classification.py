"""Sensitivity lattice + mosaic recomputation (PRD Phase 9a).

r2g is a migration tool, not a runtime authorization engine. This module is the
deterministic *data-model thread* that lets r2g carry governance metadata across
the relational→graph boundary:

- a small ordered **sensitivity lattice** (``public < internal < confidential <
  restricted``),
- a configurable **tag/tier FQN → level** map (defaults for common OpenMetadata
  tags, overridable per project),
- ``max_sensitivity`` / ``exceeds_threshold`` helpers, and
- **mosaic recomputation**: the sensitivity of a graph entity assembled from
  several source columns (a vertex, an edge, a fan-in property) is the *max* of
  its contributors — never blindly inherited — because denormalization can
  reveal a combined picture no single column did.

It operates purely on already-annotated :class:`~r2g.types.Schema` columns and a
:class:`~r2g.types.MappingConfig`; it performs no I/O and never enforces access.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Collection, Iterable, Optional

from pydantic import BaseModel, Field

from r2g.log import get_logger
from r2g.naming import edge_collection_name as _edge_name
from r2g.types import Classification, CollectionMapping, EdgeDefinition, MappingConfig, Schema

if TYPE_CHECKING:
    from r2g.config import EdgeEnd

logger = get_logger(__name__)

# Ordered low→high. Index is the rank; comparisons use the rank.
SENSITIVITY_ORDER: tuple[str, ...] = ("public", "internal", "confidential", "restricted")

_RANK: dict[str, int] = {level: i for i, level in enumerate(SENSITIVITY_ORDER)}

# Lowest level (no signal). Used when nothing maps.
PUBLIC: str = SENSITIVITY_ORDER[0]

# Default tag/tier FQN prefix → lattice level. Matched case-insensitively as a
# dotted-prefix (so ``PII.Sensitive`` matches ``pii``). Org-specific; overridable
# per call. Longest matching prefix wins.
DEFAULT_TAG_LEVELS: dict[str, str] = {
    "pii": "restricted",
    "phi": "restricted",
    "personaldata.sensitivepersonal": "restricted",
    "personaldata.special": "restricted",
    "personaldata": "confidential",
    "sensitive": "confidential",
    "confidential": "confidential",
    "restricted": "restricted",
    "tier.tier1": "confidential",
    "tier.tier2": "internal",
    "tier.tier3": "internal",
    "tier.tier4": "public",
    "tier.tier5": "public",
    "internal": "internal",
    "public": "public",
}


def sensitivity_rank(level: str) -> int:
    """Rank of a lattice level (unknown levels rank as ``public``)."""
    return _RANK.get(level.lower(), 0)


def normalize_level(level: str) -> str:
    """Canonicalize a level string to a known lattice level (else ``public``)."""
    low = level.lower()
    return low if low in _RANK else PUBLIC


def max_sensitivity(levels: Iterable[str]) -> str:
    """Return the highest level among ``levels`` (the mosaic rollup rule)."""
    best = PUBLIC
    best_rank = 0
    for lvl in levels:
        r = sensitivity_rank(lvl)
        if r > best_rank:
            best, best_rank = normalize_level(lvl), r
    return best


def exceeds_threshold(level: str, threshold: str) -> bool:
    """True when ``level`` is at or above ``threshold`` on the lattice."""
    return sensitivity_rank(level) >= sensitivity_rank(threshold)


def _level_for_fqn(fqn: str, tag_levels: dict[str, str]) -> Optional[str]:
    """Map a single tag/tier FQN to a level via longest matching dotted-prefix."""
    low = fqn.strip().lower()
    if not low:
        return None
    best: Optional[str] = None
    best_len = -1
    for prefix, level in tag_levels.items():
        # Match exact or as a dotted prefix ("pii" matches "pii.sensitive").
        if (low == prefix or low.startswith(prefix + ".")) and len(prefix) > best_len:
            best, best_len = level, len(prefix)
    return best


def annotate_schema(
    schema: Schema,
    classifications: dict[str, dict[str, Classification]],
    *,
    keep_higher: bool = False,
) -> int:
    """Stamp ``Column.classification`` onto a schema from a resolved map.

    Mutates ``schema`` in place, merging ``classifications`` (table → column →
    :class:`Classification`) onto matching columns. Tables/columns absent from
    the map are left untouched. Returns the number of columns annotated so the
    caller can report coverage.

    A name is matched without regard to case, unless it is exactly another column's: a
    catalog may write ``ssn`` for Snowflake's ``SSN``, and a classification that finds no
    column is a sensitive column every gate takes for a public one. The highest of those
    found counts. Classified names that still match nothing are logged.

    ``keep_higher`` leaves a column whose present level is higher as it is.
    """
    def rank(clf: Optional[Classification]) -> int:
        return sensitivity_rank(tier_of(clf))

    annotated = 0
    used: set[tuple[str, str]] = set()
    for table_name, table in schema.tables.items():
        columns = {c.name for c in table.columns}
        tables = _entries_for(table_name, classifications, schema.tables)
        for column in table.columns:
            found = [(t, c) for t in tables for c in _entries_for(column.name, classifications[t], columns)]
            used.update(found)
            given = [clf for t, c in found if not (clf := classifications[t][c]).is_empty]
            if not given:
                continue
            highest = max(given, key=rank)
            if keep_higher and rank(highest) <= rank(column.classification):
                continue
            column.classification = highest
            annotated += 1
    unmatched = sorted(
        f"{table}.{column}" for table, col_map in classifications.items()
        for column, clf in col_map.items() if not clf.is_empty and (table, column) not in used
    )
    if unmatched and not keep_higher:  # once, when they are first applied
        logger.warning("classifications_match_no_column", count=len(unmatched), names=unmatched[:20])
    return annotated


def _entries_for(name: str, entries: Iterable[str], names: Collection[str]) -> list[str]:
    """Each entry that is ``name``, or differs from it only in case and is not exactly
    another of ``names``. ``name`` itself comes first."""
    low = name.casefold()
    return sorted((e for e in entries if e == name or (e.casefold() == low and e not in names)),
                  key=lambda e: e != name)


def tier_of(
    classification: Optional[Classification],
    *,
    tag_levels: Optional[dict[str, str]] = None,
) -> str:
    """Map a column/asset classification to a lattice level (``public`` if none).

    Considers every tag FQN and the tier FQN; returns the max matched level.
    Unmapped tags contribute nothing (they do not silently escalate), which keeps
    the result predictable and overridable.
    """
    if classification is None:
        return PUBLIC
    levels_map = tag_levels or DEFAULT_TAG_LEVELS
    candidates: list[str] = []
    for fqn in classification.tags:
        lvl = _level_for_fqn(fqn, levels_map)
        if lvl:
            candidates.append(lvl)
    if classification.tier:
        lvl = _level_for_fqn(classification.tier, levels_map)
        if lvl:
            candidates.append(lvl)
    return max_sensitivity(candidates) if candidates else PUBLIC


# ── Mosaic recomputation over a mapping ──────────────────────────────


class MosaicLevels(BaseModel):
    """Recomputed entity sensitivity levels for a mapping.

    ``collections`` and ``edges`` are keyed by source-table / edge-collection
    name; ``fields`` is keyed ``"collection.property"``. Every value is a lattice
    level (max of contributing source columns).
    """

    collections: dict[str, str] = Field(default_factory=dict)
    edges: dict[str, str] = Field(default_factory=dict)
    fields: dict[str, str] = Field(default_factory=dict)

    def above(self, threshold: str) -> dict[str, str]:
        """Return the ``fields`` entries at or above ``threshold``."""
        return {k: v for k, v in self.fields.items() if exceeds_threshold(v, threshold)}


def sensitive_columns(
    schema: "Schema",
    *,
    threshold: str = "confidential",
    tag_levels: Optional[dict[str, str]] = None,
) -> frozenset[str]:
    """Columns at/above ``threshold``, as ``{"table.column", ...}`` (Phase 9).

    The single definition of "must not be value-sampled", so the sampling gate
    and the load gate answer the same question the same way. Never a bare column name:
    it would also stand for the columns of that name in every other table.

    Value sampling reads real rows to compute a statistic (FK value-overlap,
    functional-dependency ratios). Those statistics do not carry the values off
    the machine the way LLM sampling does, but reading regulated columns at all
    is a policy decision, so it follows the same default-deny-with-escape-hatch
    rule the loader uses: excluded unless the caller explicitly allows it.
    """
    out: set[str] = set()
    for tname, table in schema.tables.items():
        for col in table.columns:
            level = tier_of(col.classification, tag_levels=tag_levels)
            if exceeds_threshold(level, threshold):
                out.add(f"{tname}.{col.name}")
    return frozenset(out)


def _column_levels(schema: Schema, tag_levels: dict[str, str]) -> dict[str, dict[str, str]]:
    """Per-table ``{column: level}`` from annotated schema columns."""
    out: dict[str, dict[str, str]] = {}
    for tname, table in schema.tables.items():
        out[tname] = {c.name: tier_of(c.classification, tag_levels=tag_levels) for c in table.columns}
    return out


def _kept_columns(table_cols: dict[str, str], cm: CollectionMapping) -> list[str]:
    """Columns that survive a collection mapping's include/exclude lists."""
    names = list(table_cols.keys())
    if cm.include_fields is not None:
        names = [n for n in names if n in set(cm.include_fields)]
    if cm.exclude_fields:
        excl = set(cm.exclude_fields)
        names = [n for n in names if n not in excl]
    return names


def recompute_mosaic(
    config: MappingConfig,
    schema: Schema,
    *,
    tag_levels: Optional[dict[str, str]] = None,
) -> MosaicLevels:
    """Recompute entity sensitivity over a mapping (the mosaic = max rule).

    - A **property** level is the max over its source columns: a fan-in
      ``FieldExpression`` (several sources → one property) takes the max of those
      sources; a plain kept column takes its own level.
    - A **collection** level is the max over the property levels it carries.
    - An **edge** level is the max over the from/to endpoint columns it joins on
      plus the endpoint collection levels.
    """
    levels_map = tag_levels or DEFAULT_TAG_LEVELS
    col_levels = _column_levels(schema, levels_map)
    result = MosaicLevels()
    # Per target collection: a table mapped to several collections carries a level for
    # each, and an edge takes the level of the collection its end uses (r2g-arango#179).
    by_collection: dict[str, str] = {}

    def higher(table: dict[str, str], key: str, level: str) -> None:
        """Keep the higher level where two entries share a key, whatever the order."""
        table[key] = max_sensitivity([table.get(key, PUBLIC), level])

    for cm in config.collections.values():
        table_cols = col_levels.get(cm.source_table, {})
        if not table_cols:
            continue
        prop_levels: list[str] = []

        # Fan-in / expression properties: max of declared sources.
        expr_targets: set[str] = set()
        for fx in cm.field_expressions:
            sources = fx.sources or ([fx.target] if fx.target in table_cols else [])
            lvl = max_sensitivity(table_cols.get(s, PUBLIC) for s in sources)
            higher(result.fields, f"{cm.source_table}.{fx.target}", lvl)
            prop_levels.append(lvl)
            expr_targets.add(fx.target)

        # Plain kept columns (not already covered by an expression target).
        for col in _kept_columns(table_cols, cm):
            if col in expr_targets:
                continue
            lvl = table_cols.get(col, PUBLIC)
            higher(result.fields, f"{cm.source_table}.{col}", lvl)
            prop_levels.append(lvl)

        level = max_sensitivity(prop_levels)
        higher(by_collection, cm.target_collection, level)
        # Keyed by source table: the highest of the table's collections.
        higher(result.collections, cm.source_table, level)

    from r2g.config import edge_end_collections

    def end_level(edge: EdgeDefinition, end: EdgeEnd, table: str) -> str:
        """The named collection's level; every candidate's highest while it is unnamed."""
        found = edge_end_collections(config, edge, end)
        if not found:
            return result.collections.get(table, PUBLIC)
        return max_sensitivity([by_collection.get(c.target_collection, PUBLIC) for c in found])

    for edge in config.edges:
        contributors: list[str] = [
            end_level(edge, "from", edge.from_collection),
            end_level(edge, "to", edge.to_collection),
        ]
        from_cols = col_levels.get(edge.from_collection, {})
        to_cols = col_levels.get(edge.to_collection, {})
        contributors.extend(from_cols.get(f, PUBLIC) for f in edge.from_fields)
        contributors.extend(to_cols.get(f, PUBLIC) for f in edge.to_fields)
        label = edge.edge_collection or _edge_name(edge.from_collection, edge.to_collection)
        result.edges[label] = max_sensitivity(contributors)

    return result


# ── Classification drift (PRD Phase 9c, re-sync) ─────────────────────────────


class ClassificationDelta(BaseModel):
    """One column whose lattice level changed between two classification maps."""

    table: str
    column: str
    old_level: str
    new_level: str

    @property
    def escalated(self) -> bool:
        return sensitivity_rank(self.new_level) > sensitivity_rank(self.old_level)

    @property
    def direction(self) -> str:
        return "escalated" if self.escalated else "de-escalated"


def diff_classifications(
    old: dict[str, dict[str, Classification]],
    new: dict[str, dict[str, Classification]],
    *,
    tag_levels: Optional[dict[str, str]] = None,
) -> list[ClassificationDelta]:
    """Return the per-column lattice-level changes from ``old`` to ``new``.

    Both inputs are ``table → column → Classification`` maps (e.g. an old vs new
    ``SourceConfig.classifications``). Only columns whose *lattice level* changed
    are reported; tag/owner churn that does not move the level is ignored. A
    column missing on a side is treated as ``public`` (no signal). Sorted by
    table then column for stable output.
    """
    deltas: list[ClassificationDelta] = []
    tables = set(old) | set(new)
    for table in tables:
        old_cols = old.get(table, {})
        new_cols = new.get(table, {})
        for column in set(old_cols) | set(new_cols):
            old_level = tier_of(old_cols.get(column), tag_levels=tag_levels)
            new_level = tier_of(new_cols.get(column), tag_levels=tag_levels)
            if old_level != new_level:
                deltas.append(
                    ClassificationDelta(
                        table=table,
                        column=column,
                        old_level=old_level,
                        new_level=new_level,
                    )
                )
    deltas.sort(key=lambda d: (d.table, d.column))
    return deltas
