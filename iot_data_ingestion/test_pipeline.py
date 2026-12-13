"""Unit and integration tests for gas.* persistence, conflict handling, and FastAPI."""

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from uuid import uuid4

from fastapi.testclient import TestClient

from api import create_app
from buffer_store import LocalBufferStore
from db import DatabaseError, SQLiteRepository
from raspberryfile import SQLiteOutbox
from subscriber import IngestionStats, persist_reading
from validator import (
    CanonicalReading,
    transmitter_to_canonical,
    validate_any_reading,
)


def make_gcb4_payload(
    instrument_id: str = "VSP1/EM/OTM-075",
    gas_type: str = "OXYGEN",
    value: float = 20.9,
    unit: str = "%VOL",
    status: str = "ONLINE",
    timestamp: str = "2026-12-09T11:00:15+05:30",
    reading_id: str | None = None,
) -> dict:
    return {
        "reading_id": reading_id or str(uuid4()),
        "sensor_id": 1 if gas_type == "OXYGEN" else 10,
        "modbus_slave_id": 1 if gas_type == "OXYGEN" else 10,
        "instrument_id": instrument_id,
        "instrument_name": "Oxygen Transmitter" if gas_type == "OXYGEN" else "LEL Transmitter",
        "record_id": "VSP1/INS/000935",
        "location": "GCB4",
        "gas_type": gas_type,
        "value": value,
        "unit": unit,
        "status": status,
        "timestamp": timestamp,
    }


class FailingRepo:
    """Test double that simulates a temporary PostgreSQL outage."""

    def __init__(self, fail: bool = True) -> None:
        self.fail = fail
        self.saved: dict[tuple[str, str], CanonicalReading] = {}

    def ensure_schema(self) -> None:
        pass

    def insert_canonical_reading(self, reading: CanonicalReading) -> str:
        if self.fail:
            raise DatabaseError("simulated connection drop")
        key = (reading.plant_tag, reading.slot_at.isoformat())
        existing = self.saved.get(key)
        if existing is None:
            self.saved[key] = reading
            return "inserted"
        if existing.value == reading.value and existing.quality == reading.quality:
            return "duplicate"
        return "conflict_held"

    def query_readings(self, site_code, window_from, window_to, device_ids=None, limit=5000):
        return []

    def list_devices(self, site_code=None):
        return []

    def close(self) -> None:
        pass


class TestGasV1DatabaseAndSpool(unittest.TestCase):
    """Verifies gas.device, gas.reading, retry/conflict rules, and DB-outage spool."""

    def test_valid_zero_retry_and_conflict_held(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            conflict_log = Path(tmp) / "conflicts.jsonl"
            repo = SQLiteRepository(Path(tmp) / "v1.db", conflict_log_path=conflict_log)
            repo.ensure_schema()
            try:
                rid = str(uuid4())
                tr = validate_any_reading(
                    make_gcb4_payload(
                        instrument_id="VSP1/EM/LELT-011",
                        gas_type="LEL",
                        value=0.0,
                        unit="%LEL",
                        reading_id=rid,
                    )
                )
                assert tr is not None
                canonical = transmitter_to_canonical(tr)
                self.assertEqual(canonical.gas_code, "UNCONFIRMED")
                self.assertEqual(canonical.unit_code, "PCT_LEL")
                self.assertEqual(canonical.value, Decimal("0.000000"))

                # First insert succeeds, identical retry returns duplicate
                self.assertEqual(repo.insert_canonical_reading(canonical), "inserted")
                self.assertEqual(repo.insert_canonical_reading(canonical), "duplicate")

                # Conflicting value in the same minute is held for review
                tr_conflict = validate_any_reading(
                    make_gcb4_payload(
                        instrument_id="VSP1/EM/LELT-011",
                        gas_type="LEL",
                        value=25.0,
                        unit="%LEL",
                        timestamp="2026-12-09T11:00:45+05:30",
                    )
                )
                assert tr_conflict is not None
                self.assertEqual(
                    repo.insert_canonical_reading(transmitter_to_canonical(tr_conflict)),
                    "conflict_held",
                )
                self.assertTrue(conflict_log.exists())
                self.assertEqual(repo.count(), 1)
            finally:
                repo.close()

    def test_db_outage_spools_and_acks_only_after_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            spool = LocalBufferStore(Path(tmp) / "spool.db")
            repo = FailingRepo(fail=True)
            stats = IngestionStats()
            acks: list[str] = []

            rid1 = str(uuid4())
            r1 = validate_any_reading(make_gcb4_payload(reading_id=rid1))
            assert r1 is not None

            persist_reading(
                r1, "iot/gcb4/1/readings", repo, spool, stats,
                ack_fn=lambda r: acks.append(getattr(r, "reading_id", "")),
            )
            self.assertEqual(spool.count(), 1)
            self.assertEqual(stats.db_buffered, 1)
            self.assertEqual(acks, [])

            # Recovery: next reading flushes r1 first and sends both ACKs
            repo.fail = False
            rid2 = str(uuid4())
            r2 = validate_any_reading(
                make_gcb4_payload(timestamp="2026-12-09T11:01:15+05:30", reading_id=rid2)
            )
            assert r2 is not None
            persist_reading(
                r2, "iot/gcb4/1/readings", repo, spool, stats,
                ack_fn=lambda r: acks.append(getattr(r, "reading_id", "")),
            )
            self.assertEqual(spool.count(), 0)
            self.assertEqual(stats.persisted, 2)
            self.assertEqual(acks, [rid1, rid2])

    def test_lel_alarm_thresholds(self) -> None:
        for val, expected in [
            (0.0, "NORMAL"),
            (5.5, "ELEVATED"),
            (20.0, "LOW_ALARM"),
            (40.0, "HIGH_ALARM"),
            (100.0, "CRITICAL_LEL"),
        ]:
            validated = validate_any_reading(
                make_gcb4_payload(instrument_id="VSP1/EM/LELT-011", gas_type="LEL", value=val, unit="%LEL")
            )
            assert validated is not None
            self.assertEqual(validated.alarm_state, expected)


class TestGasReadingsAPI(unittest.TestCase):
    """Verifies GET /api/v1/gas/readings response schema and UTC filtering."""

    def test_get_readings_returns_decimal_strings_and_utc_iso(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = SQLiteRepository(Path(tmp) / "api.db")
            repo.ensure_schema()
            try:
                tr_o2 = validate_any_reading(
                    make_gcb4_payload(
                        instrument_id="VSP1/EM/OTM-075",
                        gas_type="OXYGEN",
                        value=20.75,
                        unit="%VOL",
                        timestamp="2026-12-09T05:30:10Z",
                    )
                )
                tr_lel = validate_any_reading(
                    make_gcb4_payload(
                        instrument_id="VSP1/EM/LELT-011",
                        gas_type="LEL",
                        value=0.0,
                        unit="%LEL",
                        timestamp="2026-12-09T05:30:15Z",
                    )
                )
                assert tr_o2 is not None and tr_lel is not None
                c_o2 = transmitter_to_canonical(tr_o2)
                c_lel = transmitter_to_canonical(tr_lel)
                repo.insert_canonical_reading(c_o2)
                repo.insert_canonical_reading(c_lel)

                client = TestClient(create_app(repo=repo))
                resp = client.get(
                    "/api/v1/gas/readings",
                    params={
                        "site": "GCB4",
                        "from": "2026-12-09T05:30:00Z",
                        "to": "2026-12-09T05:31:00Z",
                    },
                )
                self.assertEqual(resp.status_code, 200)
                rows = resp.json()
                self.assertEqual(len(rows), 2)
                by_tag = {r["plant_tag"]: r for r in rows}

                self.assertEqual(by_tag["VSP1/EM/OTM-075"]["gas_code"], "O2")
                self.assertEqual(by_tag["VSP1/EM/OTM-075"]["unit_code"], "VOL_PCT")
                self.assertEqual(by_tag["VSP1/EM/OTM-075"]["value"], "20.750000")
                self.assertEqual(by_tag["VSP1/EM/OTM-075"]["slot_at"], "2026-12-09T05:30:00Z")
                self.assertNotIn("raw_words", by_tag["VSP1/EM/OTM-075"])

                self.assertEqual(by_tag["VSP1/EM/LELT-011"]["gas_code"], "UNCONFIRMED")
                self.assertEqual(by_tag["VSP1/EM/LELT-011"]["value"], "0.000000")

                # Filter by single device_id
                o2_device_id = by_tag["VSP1/EM/OTM-075"]["device_id"]
                resp_filtered = client.get(
                    "/api/v1/gas/readings",
                    params={
                        "site": "GCB4",
                        "device_id": o2_device_id,
                        "from": "2026-12-09T05:30:00Z",
                        "to": "2026-12-09T05:31:00Z",
                    },
                )
                self.assertEqual(resp_filtered.status_code, 200)
                self.assertEqual(len(resp_filtered.json()), 1)

                # Invalid window returns 400
                bad = client.get(
                    "/api/v1/gas/readings",
                    params={
                        "site": "GCB4",
                        "from": "2026-12-09T05:31:00Z",
                        "to": "2026-12-09T05:30:00Z",
                    },
                )
                self.assertEqual(bad.status_code, 400)
            finally:
                repo.close()


class TestPiOutboxImmediateReset(unittest.TestCase):
    """Verifies SQLiteOutbox.reset_pending_timers makes un-ACKed rows immediately due."""

    def test_reset_pending_timers_clears_resend_delay(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            outbox = SQLiteOutbox(Path(tmp) / "outbox.db")
            rid = outbox.enqueue("iot/gcb4/1/readings", make_gcb4_payload())
            self.assertEqual(len(outbox.due()), 1)
            outbox.mark_sent(rid)
            # Marked sent just now -> not due under 30s timer
            self.assertEqual(len(outbox.due()), 0)
            # Reconnect / subscriber_ready resets timers -> immediately due
            self.assertEqual(outbox.reset_pending_timers(), 1)
            self.assertEqual(len(outbox.due()), 1)


if __name__ == "__main__":
    unittest.main()
