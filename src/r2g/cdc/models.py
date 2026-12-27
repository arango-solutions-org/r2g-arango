"""CDC event models for PostgreSQL logical replication changes.

A ChangeEvent represents a single row-level mutation captured via
logical decoding (pgoutput).  The event carries enough context to
reconstruct the ArangoDB delta without re-querying PostgreSQL.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from r2g.keys import shown_key
from r2g.security import error_number

# A validation error repeats what it was given, and these are given rows.
_NO_VALUES_IN_ERRORS = ConfigDict(hide_input_in_errors=True)


class ChangeOperation(str, Enum):
    INSERT = "INSERT"
    UPDATE = "UPDATE"
    DELETE = "DELETE"


class ChangeEvent(BaseModel):
    """A single row-level change from PostgreSQL logical replication.

    Attributes:
        operation: The DML operation type.
        schema_name: PostgreSQL schema (e.g. "public").
        table_name: Source table that emitted the change.
        new_row: Column values after the change (INSERT/UPDATE).
        old_row: Column values before the change (UPDATE/DELETE).
                 Requires REPLICA IDENTITY FULL for non-PK columns.
        lsn: PostgreSQL Log Sequence Number for ordering.
        timestamp: Wall-clock time of the transaction commit.
        transaction_id: PostgreSQL transaction ID (xid) for grouping.
        unsent_columns: Columns of an UPDATE whose value the source did not send,
            because it is large and did not change. They are absent from new_row.
    """

    model_config = _NO_VALUES_IN_ERRORS

    operation: ChangeOperation
    schema_name: str = "public"
    table_name: str
    new_row: Optional[Dict[str, Any]] = None
    old_row: Optional[Dict[str, Any]] = None
    lsn: Optional[str] = None
    timestamp: Optional[datetime] = None
    transaction_id: Optional[int] = None
    unsent_columns: List[str] = Field(default_factory=list)

    @property
    def is_insert(self) -> bool:
        return self.operation == ChangeOperation.INSERT

    @property
    def is_update(self) -> bool:
        return self.operation == ChangeOperation.UPDATE

    @property
    def is_delete(self) -> bool:
        return self.operation == ChangeOperation.DELETE

    @property
    def effective_row(self) -> Dict[str, Any]:
        """Return the row data to use for transformation.

        For INSERT/UPDATE this is new_row; for DELETE this is old_row.
        """
        if self.operation == ChangeOperation.DELETE:
            return self.old_row or {}
        return self.new_row or {}


class ArangoOperation(str, Enum):
    """Target operation to apply against ArangoDB."""

    INSERT = "INSERT"
    REPLACE = "REPLACE"
    DELETE = "DELETE"
    DELETE_EDGES_FROM = "DELETE_EDGES_FROM"
    """Delete the edges leaving one document, except those named."""


class ArangoDelta(BaseModel):
    """A single mutation to apply to ArangoDB.

    Produced by the DeltaTransformer from a ChangeEvent. ``keep_fields`` are the fields of
    a REPLACE that ``document`` lacks because the source did not send what they are made
    from; the write keeps the stored document's values for them. ``key_holds_row`` says the
    key is a whole row's values, so a log shows only :attr:`shown_key`.

    An UPDATE that changes a key moves its row to another document: ``moved_from`` is the
    key it had, and ``vacated`` marks the DELETE of that document or of an edge the old row
    had. ``may_be_new`` says a REPLACE may find nothing to replace, which is then no conflict.

    A DELETE_EDGES_FROM is what an update does when the source did not send the old foreign
    key. It deletes the edges whose ``_from`` is ``from_ref`` and whose fields equal
    ``match``, except ``keep_keys``.
    """

    model_config = _NO_VALUES_IN_ERRORS

    operation: ArangoOperation
    collection: str
    is_edge: bool = False
    document: Dict[str, Any] = Field(default_factory=dict)
    key: Optional[str] = None
    keep_fields: List[str] = Field(default_factory=list)
    may_be_new: bool = False
    moved_from: Optional[str] = None
    vacated: bool = False
    from_ref: Optional[str] = None
    keep_keys: List[str] = Field(default_factory=list)
    match: Dict[str, str] = Field(default_factory=dict)
    key_holds_row: bool = False

    @property
    def shown_key(self) -> str:
        """The key, for a log."""
        return shown_key(self.effective_key, holds_row=self.key_holds_row)

    def shown_error(self, err: Exception) -> str:
        """``err`` for a log. ArangoDB's errors name keys: this one, that of the document a
        unique index found, or an edge's ends."""
        return error_number(err) if self.key_holds_row else str(err)

    @property
    def effective_key(self) -> str:
        """Return the document _key, from explicit key or document body."""
        return self.key or self.document.get("_key", "")


class TransactionBatch(BaseModel):
    """A group of ArangoDeltas from a single PostgreSQL transaction.

    Deltas within a batch should be applied atomically (or at minimum
    in order) to maintain consistency.
    """

    model_config = _NO_VALUES_IN_ERRORS

    transaction_id: Optional[int] = None
    lsn: Optional[str] = None
    deltas: list[ArangoDelta] = Field(default_factory=list)
    source_events: int = 0
