"""Database persistence layer for SenseMinds 360 v1 (gas.device, gas.reading, gas.processing_batch)."""

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import Any, Iterator, Protocol
from uuid import UUID

from validator import (
    CanonicalReading,
    deterministic_device_id,
)

UPSERT_DEVICE_PG = """
INSERT INTO gas.device (device_id, site_code, plant_tag, gas_code, unit_code, enabled)
VALUES (%s, %s, %s, %s, %s, TRUE)
ON CONFLICT DO NOTHING;
"""

SELECT_DEVICE_PG = """
SELECT device_id FROM gas.device
WHERE site_code = %s AND plant_tag = %s AND enabled = TRUE;
"""

INSERT_READING_PG = """
INSERT INTO gas.reading (
    event_id, device_id, slot_at, capture_at, value, quality, reason_code, raw_words
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING;
"""

SELECT_EXISTING_READING_PG = """
SELECT event_id, value, quality, reason_code
FROM gas.reading
WHERE event_id = %s OR (device_id = %s AND slot_at = %s)
LIMIT 1;
"""

UPSERT_DEVICE_SQLITE = """
INSERT INTO gas_device (device_id, site_code, plant_tag, gas_code, unit_code, enabled)
VALUES (?, ?, ?, ?, ?, 1)
ON CONFLICT DO NOTHING;
"""

SELECT_DEVICE_SQLITE = """
SELECT device_id FROM gas_device
WHERE site_code = ? AND plant_tag = ? AND enabled = 1;
"""

INSERT_READING_SQLITE = """
INSERT INTO gas_reading (
    event_id, device_id, slot_at, capture_at, value, quality, reason_code, raw_words
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT DO NOTHING;
"""

SELECT_EXISTING_READING_SQLITE = """
SELECT event_id, value, quality, reason_code
FROM gas_reading
WHERE event_id = ? OR (device_id = ? AND slot_at = ?)
LIMIT 1;
"""


class DatabaseError(RuntimeError):
    """Raised when the backing database cannot complete an operation."""


class ReadingRepository(Protocol):
    """Persistence contract for the three v1 gas tables."""

    def ensure_schema(self) -> None: ...
    def insert_canonical_reading(self, reading: CanonicalReading) -> str: ...
    def query_readings(
        self,
        site_code: str,
        window_from: datetime,
        window_to: datetime,
        device_ids: list[UUID] | None = None,
        limit: int = 5000,
    ) -> list[dict[str, Any]]: ...
    def list_devices(self, site_code: str | None = None) -> list[dict[str, Any]]: ...
    def close(self) -> None: ...


def _to_utc_iso(ts: datetime | str | None) -> str | None:
    if ts is None:
        return None
    if isinstance(ts, str):
        ts = datetime.fromisoformat(ts)
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _decimal_str(val: Decimal | float | str | None) -> str | None:
    if val is None:
        return None
    return f"{Decimal(str(val)):.6f}"


def _values_equal(existing_val: Any, new_val: Decimal | None) -> bool:
    if existing_val is None and new_val is None:
        return True
    if existing_val is None or new_val is None:
        return False
    return Decimal(str(existing_val)).quantize(Decimal("0.000001")) == new_val.quantize(Decimal("0.000001"))


def _hold_conflict(conflict_path: Path, existing: tuple, reading: CanonicalReading) -> None:
    record = {
        "held_at": datetime.now(timezone.utc).isoformat(),
        "existing_event_id": str(existing[0]),
        "existing_value": str(existing[1]) if existing[1] is not None else None,
        "existing_quality": existing[2],
        "existing_reason_code": existing[3],
        "incoming_event_id": str(reading.event_id),
        "site_code": reading.site_code,
        "plant_tag": reading.plant_tag,
        "slot_at": reading.slot_at.astimezone(timezone.utc).isoformat(),
        "incoming_value": str(reading.value) if reading.value is not None else None,
        "incoming_quality": reading.quality,
        "incoming_reason_code": reading.reason_code,
    }
    conflict_path.parent.mkdir(parents=True, exist_ok=True)
    with conflict_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record) + "\n")


class PostgresRepository:
    """PostgreSQL repository implementing gas.device, gas.reading, and gas.processing_batch."""

    def __init__(
        self,
        dsn: str,
        schema_path: Path | None = None,
        conflict_log_path: Path | None = None,
    ) -> None:
        self.dsn = dsn
        base_dir = Path(__file__).resolve().parent
        self.schema_path = schema_path or (base_dir / "schema.sql")
        self.conflict_log_path = conflict_log_path or (base_dir / "conflict_review.jsonl")
        self._conn = None
        self._device_cache: dict[tuple[str, str], UUID] = {}

    def _import_psycopg(self):
        try:
            import psycopg  # type: ignore
        except ImportError as exc:
            raise DatabaseError(
                "psycopg is not installed. Run: pip install \"psycopg[binary]>=3.2.0\""
            ) from exc
        return psycopg

    def _get_connection(self):
        psycopg = self._import_psycopg()
        if self._conn is None or self._conn.closed:
            try:
                self._conn = psycopg.connect(self.dsn, connect_timeout=5, autocommit=True)
            except Exception as exc:
                self._conn = None
                raise DatabaseError(f"PostgreSQL connection failed: {exc}") from exc
        return self._conn

    @contextmanager
    def _cursor(self) -> Iterator:
        psycopg = self._import_psycopg()
        conn = self._get_connection()
        try:
            with conn.cursor() as cur:
                yield cur
        except psycopg.OperationalError as exc:
            self.close()
            raise DatabaseError(f"PostgreSQL operational error: {exc}") from exc
        except Exception as exc:
            raise DatabaseError(f"PostgreSQL query error: {exc}") from exc

    def ensure_schema(self) -> None:
        sql = self.schema_path.read_text(encoding="utf-8")
        with self._cursor() as cur:
            cur.execute(sql)

    def _resolve_device_id(self, reading: CanonicalReading) -> UUID:
        cache_key = (reading.site_code, reading.plant_tag)
        cached = self._device_cache.get(cache_key)
        if cached is not None:
            return cached

        with self._cursor() as cur:
            cur.execute(SELECT_DEVICE_PG, (reading.site_code, reading.plant_tag))
            row = cur.fetchone()
            if row is None:
                new_id = deterministic_device_id(reading.site_code, reading.plant_tag)
                cur.execute(
                    UPSERT_DEVICE_PG,
                    (new_id, reading.site_code, reading.plant_tag, reading.gas_code, reading.unit_code),
                )
                cur.execute(SELECT_DEVICE_PG, (reading.site_code, reading.plant_tag))
                row = cur.fetchone()
            if row is None:
                raise DatabaseError(f"Unable to resolve gas.device for {cache_key}")
            device_id = row[0] if isinstance(row[0], UUID) else UUID(str(row[0]))
            self._device_cache[cache_key] = device_id
            return device_id

    def insert_canonical_reading(self, reading: CanonicalReading) -> str:
        """Insert a reading into gas.reading; returns 'inserted', 'duplicate', or 'conflict_held'."""
        device_id = self._resolve_device_id(reading)
        slot_utc = reading.slot_at.astimezone(timezone.utc)
        capture_utc = reading.capture_at.astimezone(timezone.utc) if reading.capture_at else None

        with self._cursor() as cur:
            cur.execute(
                INSERT_READING_PG,
                (
                    reading.event_id,
                    device_id,
                    slot_utc,
                    capture_utc,
                    reading.value,
                    reading.quality,
                    reading.reason_code,
                    reading.raw_words,
                ),
            )
            if cur.rowcount > 0:
                return "inserted"

            cur.execute(SELECT_EXISTING_READING_PG, (reading.event_id, device_id, slot_utc))
            existing = cur.fetchone()

        if existing is not None and (
            _values_equal(existing[1], reading.value)
            and existing[2] == reading.quality
            and existing[3] == reading.reason_code
        ):
            return "duplicate"

        if existing is not None:
            _hold_conflict(self.conflict_log_path, existing, reading)
        return "conflict_held"

    def query_readings(
        self,
        site_code: str,
        window_from: datetime,
        window_to: datetime,
        device_ids: list[UUID] | None = None,
        limit: int = 5000,
    ) -> list[dict[str, Any]]:
        """Query gas.reading joined with gas.device for GET /api/v1/gas/readings."""
        sql = """
            SELECT
                r.event_id,
                r.device_id,
                d.site_code,
                d.plant_tag,
                r.slot_at,
                r.capture_at,
                d.gas_code,
                d.unit_code,
                r.value,
                r.quality,
                r.reason_code
            FROM gas.reading r
            JOIN gas.device d ON d.device_id = r.device_id
            WHERE d.site_code = %s
              AND r.slot_at >= %s
              AND r.slot_at < %s
        """
        params: list[Any] = [
            site_code,
            window_from.astimezone(timezone.utc),
            window_to.astimezone(timezone.utc),
        ]
        if device_ids:
            sql += " AND r.device_id = ANY(%s)"
            params.append(device_ids)
        sql += " ORDER BY r.slot_at ASC, d.plant_tag ASC LIMIT %s"
        params.append(limit)

        with self._cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()

        return [
            {
                "event_id": str(row[0]),
                "device_id": str(row[1]),
                "site_code": row[2],
                "plant_tag": row[3],
                "slot_at": _to_utc_iso(row[4]),
                "capture_at": _to_utc_iso(row[5]),
                "gas_code": row[6],
                "unit_code": row[7],
                "value": _decimal_str(row[8]),
                "quality": row[9],
                "reason_code": row[10],
            }
            for row in rows
        ]

    def list_devices(self, site_code: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT device_id, site_code, plant_tag, gas_code, unit_code, enabled FROM gas.device"
        params: list[Any] = []
        if site_code:
            sql += " WHERE site_code = %s"
            params.append(site_code)
        sql += " ORDER BY site_code, plant_tag"
        with self._cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
        return [
            {
                "device_id": str(r[0]),
                "site_code": r[1],
                "plant_tag": r[2],
                "gas_code": r[3],
                "unit_code": r[4],
                "enabled": bool(r[5]),
            }
            for r in rows
        ]

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None


class SQLiteRepository:
    """SQLite dev/test repository mirroring gas.device, gas.reading, and gas.processing_batch."""

    def __init__(self, db_path: Path, conflict_log_path: Path | None = None) -> None:
        self.db_path = db_path
        self.conflict_log_path = conflict_log_path or (db_path.parent / "conflict_review.jsonl")
        self._conn = sqlite3.connect(self.db_path, timeout=5.0, check_same_thread=False)
        self._device_cache: dict[tuple[str, str], UUID] = {}

    def ensure_schema(self) -> None:
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS gas_device (
                    device_id  TEXT PRIMARY KEY,
                    site_code  TEXT NOT NULL,
                    plant_tag  TEXT NOT NULL,
                    gas_code   TEXT NOT NULL,
                    unit_code  TEXT NOT NULL,
                    enabled    INTEGER NOT NULL DEFAULT 1
                )
                """
            )
            self._conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS uq_gas_device_active_site_tag
                ON gas_device (site_code, plant_tag)
                WHERE enabled = 1
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS gas_reading (
                    event_id     TEXT PRIMARY KEY,
                    device_id    TEXT NOT NULL REFERENCES gas_device(device_id),
                    slot_at      TEXT NOT NULL,
                    capture_at   TEXT,
                    value        TEXT,
                    quality      TEXT NOT NULL CHECK (quality IN ('VALID', 'FAILED', 'STALE', 'UNVERIFIED')),
                    reason_code  TEXT,
                    raw_words    TEXT,
                    UNIQUE (device_id, slot_at)
                )
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_gas_reading_device_slot
                ON gas_reading (device_id, slot_at DESC)
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS gas_processing_batch (
                    batch_id           TEXT PRIMARY KEY,
                    site_code          TEXT NOT NULL,
                    window_from        TEXT NOT NULL,
                    window_to          TEXT NOT NULL,
                    input_event_ids    TEXT NOT NULL,
                    processor_version  TEXT NOT NULL,
                    status             TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
                    result             TEXT,
                    updated_at         TEXT NOT NULL DEFAULT (datetime('now'))
                )
                """
            )

    def _resolve_device_id(self, reading: CanonicalReading) -> UUID:
        cache_key = (reading.site_code, reading.plant_tag)
        cached = self._device_cache.get(cache_key)
        if cached is not None:
            return cached

        row = self._conn.execute(SELECT_DEVICE_SQLITE, cache_key).fetchone()
        if row is None:
            new_id = deterministic_device_id(reading.site_code, reading.plant_tag)
            with self._conn:
                self._conn.execute(
                    UPSERT_DEVICE_SQLITE,
                    (str(new_id), reading.site_code, reading.plant_tag, reading.gas_code, reading.unit_code),
                )
            row = self._conn.execute(SELECT_DEVICE_SQLITE, cache_key).fetchone()
        if row is None:
            raise DatabaseError(f"Unable to resolve gas_device for {cache_key}")
        device_id = UUID(str(row[0]))
        self._device_cache[cache_key] = device_id
        return device_id

    def insert_canonical_reading(self, reading: CanonicalReading) -> str:
        device_id = self._resolve_device_id(reading)
        slot_iso = _to_utc_iso(reading.slot_at)
        capture_iso = _to_utc_iso(reading.capture_at)
        val_str = _decimal_str(reading.value)
        raw_str = json.dumps(reading.raw_words) if reading.raw_words is not None else None

        try:
            with self._conn:
                cur = self._conn.execute(
                    INSERT_READING_SQLITE,
                    (
                        str(reading.event_id),
                        str(device_id),
                        slot_iso,
                        capture_iso,
                        val_str,
                        reading.quality,
                        reading.reason_code,
                        raw_str,
                    ),
                )
                if cur.rowcount > 0:
                    return "inserted"
        except sqlite3.Error as exc:
            raise DatabaseError(f"SQLite insert failed: {exc}") from exc

        existing = self._conn.execute(
            SELECT_EXISTING_READING_SQLITE,
            (str(reading.event_id), str(device_id), slot_iso),
        ).fetchone()

        if existing is not None and (
            _values_equal(existing[1], reading.value)
            and existing[2] == reading.quality
            and existing[3] == reading.reason_code
        ):
            return "duplicate"

        if existing is not None:
            _hold_conflict(self.conflict_log_path, existing, reading)
        return "conflict_held"

    def query_readings(
        self,
        site_code: str,
        window_from: datetime,
        window_to: datetime,
        device_ids: list[UUID] | None = None,
        limit: int = 5000,
    ) -> list[dict[str, Any]]:
        sql = """
            SELECT
                r.event_id,
                r.device_id,
                d.site_code,
                d.plant_tag,
                r.slot_at,
                r.capture_at,
                d.gas_code,
                d.unit_code,
                r.value,
                r.quality,
                r.reason_code
            FROM gas_reading r
            JOIN gas_device d ON d.device_id = r.device_id
            WHERE d.site_code = ?
              AND r.slot_at >= ?
              AND r.slot_at < ?
        """
        params: list[Any] = [
            site_code,
            _to_utc_iso(window_from),
            _to_utc_iso(window_to),
        ]
        if device_ids:
            placeholders = ",".join("?" for _ in device_ids)
            sql += f" AND r.device_id IN ({placeholders})"
            params.extend(str(d) for d in device_ids)
        sql += " ORDER BY r.slot_at ASC, d.plant_tag ASC LIMIT ?"
        params.append(limit)

        rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "event_id": r[0],
                "device_id": r[1],
                "site_code": r[2],
                "plant_tag": r[3],
                "slot_at": r[4],
                "capture_at": r[5],
                "gas_code": r[6],
                "unit_code": r[7],
                "value": r[8],
                "quality": r[9],
                "reason_code": r[10],
            }
            for r in rows
        ]

    def list_devices(self, site_code: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT device_id, site_code, plant_tag, gas_code, unit_code, enabled FROM gas_device"
        params: list[Any] = []
        if site_code:
            sql += " WHERE site_code = ?"
            params.append(site_code)
        sql += " ORDER BY site_code, plant_tag"
        rows = self._conn.execute(sql, params).fetchall()
        return [
            {
                "device_id": r[0],
                "site_code": r[1],
                "plant_tag": r[2],
                "gas_code": r[3],
                "unit_code": r[4],
                "enabled": bool(r[5]),
            }
            for r in rows
        ]

    def count(self) -> int:
        row = self._conn.execute("SELECT COUNT(*) FROM gas_reading").fetchone()
        return int(row[0]) if row else 0

    def close(self) -> None:
        self._conn.close()


def create_repository(
    db_backend: str,
    database_url: str | None,
    sqlite_db_path: Path,
) -> ReadingRepository:
    """Instantiate the configured storage repository and ensure its schema exists."""
    backend = db_backend.lower()
    if backend == "postgres":
        if not database_url:
            raise DatabaseError("DB_BACKEND=postgres requires DATABASE_URL to be set.")
        repo: ReadingRepository = PostgresRepository(database_url)
    elif backend == "sqlite":
        repo = SQLiteRepository(sqlite_db_path)
    else:
        raise DatabaseError(f"Unsupported DB_BACKEND: {db_backend}")

    repo.ensure_schema()
    return repo
