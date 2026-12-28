"""Conflict resolution for CDC delta application.

When applying CDC deltas to ArangoDB, several conflict scenarios arise:

- INSERT on an existing _key (duplicate/replay)
- REPLACE on a missing _key (late delete crossed with update)
- Edge referencing a deleted vertex (orphan edge)
- Out-of-order events (stale overwrite)

This module provides configurable policies to handle these scenarios.
"""

from __future__ import annotations

from collections.abc import Sequence
from enum import Enum
from typing import Any

from pydantic import BaseModel

from r2g.log import get_logger

logger = get_logger(__name__)


class ConflictPolicy(str, Enum):
    """How to handle write conflicts during CDC application."""

    SOURCE_WINS = "source_wins"
    """PostgreSQL is the source of truth.  INSERT becomes upsert
    (overwrite=True); REPLACE falls back to insert if missing;
    DELETE is idempotent.  This is the safest default."""

    LAST_WRITE_WINS = "last_write_wins"
    """Reject an insert, update or delete whose log position (LSN) is
    older than the one the stored document was last written from, kept
    in its ``_r2g_lsn`` field.  A document without one (bulk loaded, say)
    accepts any change, and a deleted document leaves no position behind."""

    LOG_AND_SKIP = "log_and_skip"
    """Log every conflict as a warning and skip the failing
    write.  Useful for monitoring conflict frequency before
    choosing a stricter policy."""

    FAIL = "fail"
    """Raise an error on the first conflict.  Suitable for
    pipelines where conflicts indicate a bug that must be fixed."""


class ConflictType(str, Enum):
    INSERT_DUPLICATE = "insert_duplicate"
    REPLACE_MISSING = "replace_missing"
    DELETE_MISSING = "delete_missing"
    STALE_OVERWRITE = "stale_overwrite"
    ORPHAN_EDGE = "orphan_edge"


class ConflictEvent(BaseModel):
    """Record of a detected conflict."""

    conflict_type: ConflictType
    collection: str
    key: str = ""
    policy: ConflictPolicy
    resolved: bool = False
    resolution: str = ""
    details: str = ""


class ConflictLog:
    """Accumulates conflict events during a CDC session."""

    def __init__(self) -> None:
        self.events: list[ConflictEvent] = []
        self._counts: dict[ConflictType, int] = {}

    def record(self, event: ConflictEvent) -> None:
        self.events.append(event)
        self._counts[event.conflict_type] = (
            self._counts.get(event.conflict_type, 0) + 1
        )

    @property
    def total(self) -> int:
        return len(self.events)

    def counts(self) -> dict[str, int]:
        return {k.value: v for k, v in self._counts.items()}

    def summary(self) -> dict[str, Any]:
        return {
            "total_conflicts": self.total,
            "by_type": self.counts(),
        }


def _position(lsn: str) -> int | None:
    """*lsn* as a number, or None when it is not a PostgreSQL log position.

    PostgreSQL writes it as two hexadecimal halves (``0/16B3748``) and Debezium as the
    same 64 bits in decimal. As text, ``0/10000000`` sorts before ``0/9000000``.
    """
    high, slash, low = lsn.partition("/")
    try:
        return (int(high, 16) << 32) + int(low, 16) if slash else int(lsn)
    except ValueError:
        return None


class ConflictResolver:
    """Applies conflict resolution policy to CDC write operations.

    The resolver wraps ArangoWriter operations and intercepts
    exceptions that indicate a conflict scenario, then resolves
    them according to the configured policy.
    """

    def __init__(
        self,
        policy: ConflictPolicy = ConflictPolicy.SOURCE_WINS,
    ) -> None:
        self.policy = policy
        self.log = ConflictLog()
        self._warned_no_position = False

    def resolve_insert(
        self,
        writer: Any,
        collection: str,
        document: dict[str, Any],
        lsn: str | None = None,
        shown_key: str | None = None,
    ) -> bool:
        """Attempt an INSERT, resolving duplicates per policy. ``shown_key`` is the key
        as a log may show it (:attr:`ArangoDelta.shown_key`)."""
        shown = document.get("_key") if shown_key is None else shown_key
        if self.policy == ConflictPolicy.LAST_WRITE_WINS:
            document = self._stamp_lsn(document, lsn)
        try:
            writer.insert_document(collection, document)
            return True
        except Exception as exc:
            if not self._is_duplicate_error(exc):
                raise

            conflict = ConflictEvent(
                conflict_type=ConflictType.INSERT_DUPLICATE,
                collection=collection,
                key=document.get("_key", ""),
                policy=self.policy,
                details=str(exc),
            )

            if self.policy == ConflictPolicy.SOURCE_WINS:
                writer.replace_document(collection, document)
                conflict.resolved = True
                conflict.resolution = "upsert (replaced existing)"
                self.log.record(conflict)
                logger.info(
                    "conflict_resolved_upsert",
                    collection=collection,
                    key=shown,
                )
                return True

            if self.policy == ConflictPolicy.LAST_WRITE_WINS:
                stale = self._is_stale(writer, collection, document.get("_key"), lsn, shown)
                if not stale:
                    writer.replace_document(collection, document)
                conflict.resolved = True
                conflict.resolution = "skipped (stale LSN)" if stale else "overwritten (newer LSN)"
                self.log.record(conflict)
                return not stale

            if self.policy == ConflictPolicy.LOG_AND_SKIP:
                conflict.resolved = True
                conflict.resolution = "skipped"
                self.log.record(conflict)
                logger.warning(
                    "conflict_skipped",
                    type="insert_duplicate",
                    collection=collection,
                    key=shown,
                )
                return False

            # FAIL policy
            self.log.record(conflict)
            raise

    def resolve_replace(
        self,
        writer: Any,
        collection: str,
        document: dict[str, Any],
        lsn: str | None = None,
        keep_fields: Sequence[str] = (),
        shown_key: str | None = None,
        may_be_new: bool = False,
    ) -> bool:
        """Attempt a REPLACE, resolving missing documents per policy.

        *keep_fields* keep the stored document's values: the source did not send them.
        With *may_be_new* a missing document is what the change expects, such as the edge
        for a foreign key that just changed: it is inserted under every policy, and is not
        a conflict.
        *shown_key* is the key as a log may show it.
        """
        shown = document.get("_key") if shown_key is None else shown_key
        if self.policy == ConflictPolicy.LAST_WRITE_WINS:
            if self._skip_stale(writer, collection, document.get("_key"), lsn, shown):
                return False
            document = self._stamp_lsn(document, lsn)
        try:
            if keep_fields:
                writer.replace_document(collection, document, keep_fields=keep_fields)
            else:
                writer.replace_document(collection, document)
            return True
        except Exception as exc:
            if not self._is_not_found_error(exc):
                raise
            if may_be_new:
                writer.insert_document(collection, document)
                return True

            conflict = ConflictEvent(
                conflict_type=ConflictType.REPLACE_MISSING,
                collection=collection,
                key=document.get("_key", ""),
                policy=self.policy,
                details=str(exc),
            )

            if self.policy in (ConflictPolicy.SOURCE_WINS, ConflictPolicy.LAST_WRITE_WINS):
                writer.insert_document(collection, document)
                if keep_fields:
                    logger.warning(
                        "cdc_document_incomplete", collection=collection,
                        key=shown, missing_fields=list(keep_fields),
                        detail="the document was missing and the source did not send these "
                               "large values; reload the table",
                    )
                conflict.resolved = True
                conflict.resolution = "inserted (was missing)"
                self.log.record(conflict)
                return True

            if self.policy == ConflictPolicy.LOG_AND_SKIP:
                conflict.resolved = True
                conflict.resolution = "skipped (target missing)"
                self.log.record(conflict)
                logger.warning(
                    "conflict_skipped",
                    type="replace_missing",
                    collection=collection,
                    key=shown,
                )
                return False

            self.log.record(conflict)
            raise

    def resolve_delete(
        self,
        writer: Any,
        collection: str,
        key: str,
        lsn: str | None = None,
        shown_key: str | None = None,
    ) -> bool:
        """Attempt a DELETE, resolving missing documents per policy.

        The writer ignores a missing document, so a delete is already
        idempotent and conflicts here are rare: deleting a row that is
        already gone counts as applied.  Under ``last_write_wins`` a
        delete older than the stored document is skipped: the row was
        written again after it.  *shown_key* is the key as a log may show it.
        """
        if self.policy == ConflictPolicy.LAST_WRITE_WINS and self._skip_stale(
            writer, collection, key, lsn, key if shown_key is None else shown_key,
        ):
            return False
        writer.delete_document(collection, key)
        return True

    # ------------------------------------------------------------------
    # LWW helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _stamp_lsn(
        document: dict[str, Any], lsn: str | None
    ) -> dict[str, Any]:
        """Inject ``_r2g_lsn`` into the document for LWW tracking."""
        if lsn is not None:
            document = {**document, "_r2g_lsn": lsn}
        return document

    def _is_stale(
        self, writer: Any, collection: str, key: str | None, lsn: str | None, shown: str | None,
    ) -> bool:
        """Whether the stored document was written from a later position than *lsn*."""
        position = _position(lsn) if lsn is not None else None
        if position is None:
            if not self._warned_no_position:
                self._warned_no_position = True
                logger.warning(
                    "cdc_change_without_position", collection=collection, key=shown, lsn=lsn,
                    detail="last_write_wins cannot tell whether such a change is out of date, "
                           "so it is applied; logged once",
                )
            return False
        existing = writer.get_document(collection, key) if key is not None else None
        stored = (existing or {}).get("_r2g_lsn")
        stored_position = _position(stored) if stored is not None else None
        return stored_position is not None and position < stored_position

    def _skip_stale(
        self, writer: Any, collection: str, key: str | None, lsn: str | None, shown: str | None,
    ) -> bool:
        """Whether an update or delete is out of date; records and logs it if so."""
        if not self._is_stale(writer, collection, key, lsn, shown):
            return False
        self.log.record(ConflictEvent(
            conflict_type=ConflictType.STALE_OVERWRITE, collection=collection, key=key or "",
            policy=self.policy, resolved=True, resolution="skipped (stale LSN)",
        ))
        logger.warning("conflict_skipped", type="stale_overwrite", collection=collection, key=shown, lsn=lsn)
        return True

    # ------------------------------------------------------------------
    # Error classification
    # ------------------------------------------------------------------

    @staticmethod
    def _is_duplicate_error(exc: Exception) -> bool:
        msg = str(exc).lower()
        return "unique constraint" in msg or "1210" in msg or "conflict" in msg

    @staticmethod
    def _is_not_found_error(exc: Exception) -> bool:
        msg = str(exc).lower()
        return "not found" in msg or "1202" in msg or "document not found" in msg
