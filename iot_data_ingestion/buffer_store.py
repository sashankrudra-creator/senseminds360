"""Lightweight SQLite store-and-forward buffer for offline MQTT resilience."""

from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
from typing import Iterator


class LocalBufferStore:
    """Persists unsent MQTT payloads locally when the broker or LAN is unreachable."""

    def __init__(self, db_path: Path, max_rows: int = 10000) -> None:
        self.db_path = db_path
        self.max_rows = max_rows
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.db_path, timeout=5.0)) as conn:
            with conn:
                yield conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )

    def enqueue(self, topic: str, payload: str) -> None:
        """Save a message to disk and trim the oldest entries if max_rows is exceeded."""
        now = datetime.now(timezone.utc).isoformat()
        with self._connect() as conn:
            conn.execute(
                "INSERT INTO pending_messages (topic, payload, created_at) VALUES (?, ?, ?)",
                (topic, payload, now),
            )
            conn.execute(
                """
                DELETE FROM pending_messages
                WHERE id NOT IN (
                    SELECT id FROM pending_messages ORDER BY id DESC LIMIT ?
                )
                """,
                (self.max_rows,),
            )

    def peek_batch(self, limit: int = 50) -> list[tuple[int, str, str]]:
        """Return up to `limit` oldest buffered (id, topic, payload) rows."""
        with self._connect() as conn:
            cursor = conn.execute(
                "SELECT id, topic, payload FROM pending_messages ORDER BY id ASC LIMIT ?",
                (limit,),
            )
            return list(cursor.fetchall())

    def delete_ids(self, row_ids: list[int]) -> None:
        """Remove messages that have been successfully published."""
        if not row_ids:
            return
        placeholders = ",".join("?" for _ in row_ids)
        with self._connect() as conn:
            conn.execute(
                f"DELETE FROM pending_messages WHERE id IN ({placeholders})",
                row_ids,
            )

    def count(self) -> int:
        """Return the number of messages currently waiting in the local buffer."""
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) FROM pending_messages").fetchone()
            return int(row[0]) if row else 0
