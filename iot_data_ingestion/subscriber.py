"""MQTT subscriber, validation, and gas.* PostgreSQL ingestion service."""

import argparse
from dataclasses import dataclass
from datetime import timezone
from decimal import Decimal
import json
import os
import threading
import time
from typing import Callable
from uuid import NAMESPACE_URL, uuid5

from buffer_store import LocalBufferStore
from config import create_mqtt_client, load_config, setup_logging
from db import DatabaseError, ReadingRepository, create_repository
from validator import (
    CanonicalReading,
    SensorData,
    TransmitterReading,
    transmitter_to_canonical,
    validate_any_reading,
)

logger = setup_logging("iot.subscriber")

STATUS_TOPIC_WILDCARDS = ("iot/gas_analyzer/+/status", "iot/gcb4/+/status")
GCB4_TOPIC_WILDCARD = "iot/gcb4/+/readings"
DEFAULT_SITE_CODE = os.getenv("SITE_CODE", "GCB4")


@dataclass
class IngestionStats:
    """Tracks message validation and persistence outcomes."""

    validated: int = 0
    rejected: int = 0
    persisted: int = 0
    duplicates_ignored: int = 0
    conflicts_held: int = 0
    db_buffered: int = 0


def _to_canonical_list(
    validated: SensorData | TransmitterReading,
    site_code: str = DEFAULT_SITE_CODE,
) -> list[CanonicalReading]:
    if isinstance(validated, TransmitterReading):
        return [transmitter_to_canonical(validated, site_code=site_code)]

    capture_utc = validated.timestamp.astimezone(timezone.utc)
    slot_utc = capture_utc.replace(second=0, microsecond=0)
    unit_code = "PPM" if validated.unit.upper() == "PPM" else validated.unit.upper()
    records: list[CanonicalReading] = []
    for gas_name, gas_val in validated.readings.model_dump().items():
        plant_tag = f"{validated.device_id}/{gas_name}"
        event_id = uuid5(NAMESPACE_URL, f"gas.reading:{site_code}:{plant_tag}:{capture_utc.isoformat()}")
        records.append(
            CanonicalReading(
                event_id=event_id,
                site_code=site_code,
                plant_tag=plant_tag,
                gas_code=gas_name,
                unit_code=unit_code,
                slot_at=slot_utc,
                capture_at=capture_utc,
                value=Decimal(str(gas_val)).quantize(Decimal("0.000001")),
                quality="VALID",
                reason_code=None,
            )
        )
    return records


def _log_alarm_if_needed(validated: SensorData | TransmitterReading) -> None:
    if not isinstance(validated, TransmitterReading):
        return
    if validated.alarm_state == "CRITICAL_LEL":
        logger.critical(
            "CRITICAL LEL ALARM (>=100%% LEL / 4.0%% H2): %s at %s = %s %s",
            validated.instrument_id,
            validated.location,
            validated.value,
            validated.unit,
        )
    elif validated.alarm_state == "HIGH_ALARM":
        logger.error(
            "HIGH ALARM (>=40%% LEL / 1.6%% H2 - local+remote hooter): %s at %s = %s %s",
            validated.instrument_id,
            validated.location,
            validated.value,
            validated.unit,
        )
    elif validated.alarm_state == "LOW_ALARM":
        logger.warning(
            "LOW ALARM (>=20%% LEL / 0.8%% H2 - local hooter): %s at %s = %s %s",
            validated.instrument_id,
            validated.location,
            validated.value,
            validated.unit,
        )


def flush_db_spool(
    repo: ReadingRepository,
    db_spool: LocalBufferStore,
    stats: IngestionStats,
    ack_fn: Callable[[SensorData | TransmitterReading], None] | None = None,
) -> None:
    """Replay readings saved during a temporary database outage."""
    while db_spool.count() > 0:
        batch = db_spool.peek_batch(limit=50)
        if not batch:
            break
        flushed_ids: list[int] = []
        for row_id, _topic, payload in batch:
            validated = validate_any_reading(json.loads(payload))
            if validated is None:
                flushed_ids.append(row_id)
                continue
            try:
                for canonical in _to_canonical_list(validated):
                    outcome = repo.insert_canonical_reading(canonical)
                    if outcome == "inserted":
                        stats.persisted += 1
                    elif outcome == "duplicate":
                        stats.duplicates_ignored += 1
                    else:
                        stats.conflicts_held += 1
                if ack_fn is not None:
                    ack_fn(validated)
                flushed_ids.append(row_id)
            except DatabaseError as exc:
                logger.warning("DB still unavailable while flushing spool: %s", exc)
                break
        if flushed_ids:
            db_spool.delete_ids(flushed_ids)
        if len(flushed_ids) < len(batch):
            break


def persist_reading(
    validated_data: SensorData | TransmitterReading,
    topic: str,
    repo: ReadingRepository,
    db_spool: LocalBufferStore,
    stats: IngestionStats,
    ack_fn: Callable[[SensorData | TransmitterReading], None] | None = None,
) -> None:
    """Persist validated readings into gas.device/gas.reading, spooling locally if DB fails."""
    _log_alarm_if_needed(validated_data)

    if db_spool.count() > 0:
        flush_db_spool(repo, db_spool, stats, ack_fn=ack_fn)

    try:
        for canonical in _to_canonical_list(validated_data):
            outcome = repo.insert_canonical_reading(canonical)
            if outcome == "inserted":
                stats.persisted += 1
                logger.info(
                    "Stored [%s/%s @ %s] value=%s quality=%s",
                    canonical.site_code,
                    canonical.plant_tag,
                    canonical.slot_at.isoformat(),
                    canonical.value,
                    canonical.quality,
                )
            elif outcome == "duplicate":
                stats.duplicates_ignored += 1
                logger.info(
                    "Duplicate retry ignored (%s/%s @ %s)",
                    canonical.site_code,
                    canonical.plant_tag,
                    canonical.slot_at.isoformat(),
                )
            else:
                stats.conflicts_held += 1
                logger.warning(
                    "Conflicting value held for review (%s/%s @ %s)",
                    canonical.site_code,
                    canonical.plant_tag,
                    canonical.slot_at.isoformat(),
                )
        if ack_fn is not None:
            ack_fn(validated_data)
    except DatabaseError as exc:
        db_spool.enqueue(topic, validated_data.model_dump_json())
        stats.db_buffered += 1
        logger.error(
            "Database write failed (%s); spooled reading locally (pending=%d)",
            exc,
            db_spool.count(),
        )


def run_subscriber(max_messages: int | None = None) -> IngestionStats:
    """Connect to local Mosquitto, subscribe, validate, and persist readings."""
    cfg = load_config()
    repo = create_repository(cfg.db_backend, cfg.database_url, cfg.sqlite_db_path)
    db_spool = LocalBufferStore(cfg.db_buffer_db_path)
    stats = IngestionStats()
    stop_event = threading.Event()
    logger.info("Database backend ready: %s (schema=gas.*)", cfg.db_backend)

    def send_commit_ack(reading: SensorData | TransmitterReading) -> None:
        if isinstance(reading, TransmitterReading) and reading.reading_id:
            ack = json.dumps({"reading_id": reading.reading_id, "status": "committed"})
            client.publish(cfg.ack_topic, ack, qos=1, retain=False)
            logger.info("Sent commit ACK for reading_id=%s on %s", reading.reading_id, cfg.ack_topic)

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            logger.info("Subscriber connected to Mosquitto at %s:%s", cfg.broker, cfg.port)
            subscriptions = [(cfg.topic, cfg.qos), (GCB4_TOPIC_WILDCARD, cfg.qos)]
            for status_topic in STATUS_TOPIC_WILDCARDS:
                subscriptions.append((status_topic, 1))
            client.subscribe(subscriptions)
            ready_msg = json.dumps({"status": "subscriber_ready"})
            client.publish(cfg.ack_topic, ready_msg, qos=1, retain=False)
            logger.info("Published subscriber_ready wake-up signal on %s", cfg.ack_topic)
        else:
            logger.error("Subscriber connection failed: reason_code=%s", reason_code)

    def on_subscribe(client, userdata, mid, reason_code_list, properties):
        logger.info("Subscriptions active (%s, %s): %s", cfg.topic, GCB4_TOPIC_WILDCARD, reason_code_list)

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
        if reason_code == 0:
            logger.info("Subscriber disconnected cleanly.")
        else:
            logger.warning("Subscriber disconnected unexpectedly (rc=%s); will retry.", reason_code)

    def on_message(client, userdata, message):
        try:
            raw_text = message.payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            stats.rejected += 1
            logger.warning("Rejected non-UTF-8 payload on %s: %s", message.topic, exc)
            return

        if message.topic.endswith("/status"):
            logger.info("Device status [%s]: %s", message.topic, raw_text)
            return

        try:
            data = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            stats.rejected += 1
            logger.warning("Rejected malformed JSON on %s: %s", message.topic, exc)
            return

        validated_data = validate_any_reading(data)
        if validated_data is None:
            stats.rejected += 1
            logger.warning("Rejected invalid sensor payload on %s", message.topic)
            return

        stats.validated += 1
        persist_reading(
            validated_data,
            message.topic,
            repo,
            db_spool,
            stats,
            ack_fn=send_commit_ack,
        )

        if max_messages is not None and stats.validated >= max_messages:
            stop_event.set()

    # Persistent session (clean_session=False) ensures Mosquitto queues QoS 1
    # messages while this subscriber is temporarily restarting.
    client = create_mqtt_client(
        client_id="iot_subscriber_sashank_001",
        cfg=cfg,
        clean_session=False,
    )
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    logger.info("Connecting subscriber to %s:%s...", cfg.broker, cfg.port)
    client.connect_async(cfg.broker, cfg.port, keepalive=60)
    client.loop_start()

    try:
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
        time.sleep(0.5)
    except KeyboardInterrupt:
        logger.info("Subscriber stopped by user.")
    finally:
        client.loop_stop()
        client.disconnect()
        repo.close()
        logger.info("Ingestion summary: %s", stats)

    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Gas analyzer MQTT subscriber")
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Optional number of valid messages to process before exiting",
    )
    args = parser.parse_args()
    run_subscriber(max_messages=args.max_messages)


if __name__ == "__main__":
    main()
