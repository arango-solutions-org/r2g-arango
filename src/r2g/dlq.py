"""Dead-letter queue for failed ingestion records."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from r2g.log import get_logger

logger = get_logger(__name__)


def without_document(detail: str) -> str:
    """ArangoDB's text for a document it rejected, without the document it quotes: the
    position and the reason are left. For text that leaves this machine."""
    return detail.partition(", offending document:")[0]


def _owner_only(path: str, flags: int) -> int:
    fd = os.open(path, flags, 0o600)
    if hasattr(os, "fchmod"):  # not on Windows; the mode above is only for a new file
        os.fchmod(fd, 0o600)
    return fd


class DeadLetterQueue:
    """Writes failed records to a JSONL file for later inspection."""

    def __init__(self, load_id: str, dlq_dir: str | Path | None = None) -> None:
        if dlq_dir is None:
            self._dir = Path.home() / ".r2g" / "dlq"
        else:
            self._dir = Path(dlq_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._path = self._dir / f"{load_id}.jsonl"
        self._count = 0

    def record_failure(
        self,
        collection: str,
        row: dict[str, Any],
        error: str,
        source_table: str | None = None,
        detail: str | None = None,
    ) -> None:
        """Keep ``row`` and why it failed. ``detail`` is text that may repeat the row's
        values: it is kept in the file, and callers of the API do not get it."""
        entry = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "collection": collection,
            "source_table": source_table or collection,
            "error": error,
            "row": row,
        }
        if detail:
            entry["detail"] = detail
        # It holds source rows, so it is its owner's only, as catalog.json is.
        with open(self._path, "a", encoding="utf-8", opener=_owner_only) as f:
            f.write(json.dumps(entry, default=str) + "\n")
        self._count += 1

    @property
    def count(self) -> int:
        return self._count

    @property
    def path(self) -> Path:
        """The file this load's rejected rows are kept in."""
        return self._path

    def read_errors(self, limit: int = 50, offset: int = 0) -> list[dict[str, Any]]:
        if not self._path.exists():
            return []
        entries: list[dict[str, Any]] = []
        with self._path.open("r", encoding="utf-8") as f:
            for i, line in enumerate(f):
                if i < offset:
                    continue
                if len(entries) >= limit:
                    break
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
        return entries

    @classmethod
    def list_dlq_files(cls, dlq_dir: str | Path | None = None) -> list[str]:
        d = Path(dlq_dir) if dlq_dir else Path.home() / ".r2g" / "dlq"
        if not d.exists():
            return []
        return [p.stem for p in d.glob("*.jsonl")]
