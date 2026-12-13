
"""Gas analyzer MQTT publisher (simulated or RS-485 Modbus) with LWT & SQLite buffer."""

import argparse
from datetime import datetime, timezone
import json
import random
import time

import paho.mqtt.client as mqtt

from buffer_store import LocalBufferStore
from config import create_mqtt_client, load_config, setup_logging

logger = setup_logging("iot.publisher")


def build_simulated_reading(device_id: str) -> dict:
    """Generate one simulated gas analyzer reading payload."""
    return {
        "device_id": device_id,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "readings": {
            "CO": round(random.uniform(1, 20), 2),
            "H2S": round(random.uniform(0.1, 10), 2),
            "NO2": round(random.uniform(0.1, 5), 2),
            "SO2": round(random.uniform(0.1, 8), 2),
        },
        "unit": "ppm",
    }


def publish_payload(client: mqtt.Client, topic: str, payload: str, qos: int) -> bool:
    """Publish a single JSON string and wait for broker acknowledgement."""
    if not client.is_connected():
        return False
    try:
        info = client.publish(topic, payload, qos=qos)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning("Publish returned error rc=%s", info.rc)
            return False
        info.wait_for_publish(timeout=5.0)
        return info.is_published()
    except (RuntimeError, ValueError) as exc:
        logger.warning("Publish failed while waiting for ack: %s", exc)
        return False


def flush_buffer(client: mqtt.Client, buffer_store: LocalBufferStore, qos: int) -> int:
    """Replay locally buffered messages in FIFO order once connected."""
    flushed = 0
    while client.is_connected():
        batch = buffer_store.peek_batch(limit=50)
        if not batch:
            break
        sent_ids: list[int] = []
        for row_id, topic, payload in batch:
            if not publish_payload(client, topic, payload, qos):
                break
            sent_ids.append(row_id)
        if sent_ids:
            buffer_store.delete_ids(sent_ids)
            flushed += len(sent_ids)
        if len(sent_ids) < len(batch):
            break
    if flushed:
        logger.info("Flushed %d buffered message(s) to broker", flushed)
    return flushed


def run_publisher(max_messages: int | None = None) -> None:
    """Connect to local Mosquitto and publish readings continuously."""
    cfg = load_config()
    buffer_store = LocalBufferStore(cfg.buffer_db_path)
    logger.info("Publisher sensor source: simulated random readings")

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            logger.info("Publisher connected to Mosquitto at %s:%s", cfg.broker, cfg.port)
            client.publish(cfg.status_topic, "online", qos=1, retain=True)
        else:
            logger.error("Publisher connection failed: reason_code=%s", reason_code)

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
        if reason_code == 0:
            logger.info("Publisher disconnected cleanly.")
        else:
            logger.warning("Publisher disconnected unexpectedly (rc=%s); will retry.", reason_code)

    client = create_mqtt_client(
        client_id=f"iot_publisher_{cfg.device_id.lower()}",
        cfg=cfg,
        clean_session=True,
    )
    client.will_set(cfg.status_topic, payload="offline", qos=1, retain=True)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    client.connect_async(cfg.broker, cfg.port, keepalive=60)
    client.loop_start()

    # Give the initial connection up to 5 seconds before entering the loop.
    deadline = time.monotonic() + 5.0
    while not client.is_connected() and time.monotonic() < deadline:
        time.sleep(0.1)

    sent_count = 0
    try:
        while max_messages is None or sent_count < max_messages:
            if buffer_store.count() > 0:
                flush_buffer(client, buffer_store, cfg.qos)

            reading = build_simulated_reading(cfg.device_id)
            payload = json.dumps(reading)
            if publish_payload(client, cfg.topic, payload, cfg.qos):
                logger.info("Published to %s (qos=%d): %s", cfg.topic, cfg.qos, payload)
                sent_count += 1
            else:
                buffer_store.enqueue(cfg.topic, payload)
                logger.warning(
                    "Broker unavailable; buffered reading locally (pending=%d)",
                    buffer_store.count(),
                )

            if max_messages is not None and sent_count >= max_messages:
                break
            time.sleep(cfg.publish_interval_sec)

    except KeyboardInterrupt:
        logger.info("Publisher stopped by user.")
    finally:
        if client.is_connected():
            info = client.publish(cfg.status_topic, "offline", qos=1, retain=True)
            try:
                info.wait_for_publish(timeout=2.0)
            except Exception:
                pass
        client.loop_stop()
        client.disconnect()


def main() -> None:
    parser = argparse.ArgumentParser(description="Gas analyzer MQTT publisher")
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Optional number of live messages to publish before exiting",
    )
    args = parser.parse_args()
    run_publisher(max_messages=args.max_messages)


if __name__ == "__main__":
    main()
