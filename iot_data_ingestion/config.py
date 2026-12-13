"""Shared configuration and logging setup for the IoT MQTT ingestion pipeline."""

from dataclasses import dataclass
import logging
import os
from pathlib import Path

import paho.mqtt.client as mqtt

BASE_DIR = Path(__file__).resolve().parent


@dataclass(frozen=True)
class MQTTConfig:
    """Configuration values loaded from environment variables with local defaults."""

    broker: str
    port: int
    topic: str
    status_topic: str
    ack_topic: str
    qos: int
    device_id: str
    publish_interval_sec: float
    sensor_source: str
    username: str | None
    password: str | None
    tls_ca_certs: str | None
    buffer_db_path: Path
    db_backend: str
    database_url: str | None
    sqlite_db_path: Path
    db_buffer_db_path: Path


def load_config() -> MQTTConfig:
    """Load MQTT and database settings from environment variables."""
    qos = int(os.getenv("MQTT_QOS", "1"))
    if qos not in (0, 1, 2):
        raise ValueError(f"MQTT_QOS must be 0, 1, or 2; got {qos}")

    device_id = os.getenv("DEVICE_ID", "GAS_001")
    database_url = os.getenv("DATABASE_URL") or None
    default_backend = "postgres" if database_url else "sqlite"

    return MQTTConfig(
        broker=os.getenv("MQTT_BROKER", "127.0.0.1"),
        port=int(os.getenv("MQTT_PORT", "1883")),
        topic=os.getenv("MQTT_TOPIC", f"iot/gas_analyzer/{device_id}/readings"),
        status_topic=os.getenv("MQTT_STATUS_TOPIC", f"iot/gas_analyzer/{device_id}/status"),
        ack_topic=os.getenv("MQTT_ACK_TOPIC", "iot/gcb4/ack"),
        qos=qos,
        device_id=device_id,
        publish_interval_sec=float(os.getenv("PUBLISH_INTERVAL_SEC", "5.0")),
        sensor_source=os.getenv("SENSOR_SOURCE", "simulated").lower(),
        username=os.getenv("MQTT_USERNAME") or None,
        password=os.getenv("MQTT_PASSWORD") or None,
        tls_ca_certs=os.getenv("MQTT_TLS_CA_CERTS") or None,
        buffer_db_path=Path(os.getenv("BUFFER_DB_PATH", str(BASE_DIR / "buffer.db"))),
        db_backend=os.getenv("DB_BACKEND", default_backend).lower(),
        database_url=database_url,
        sqlite_db_path=Path(os.getenv("SQLITE_DB_PATH", str(BASE_DIR / "readings_dev.db"))),
        db_buffer_db_path=Path(os.getenv("DB_BUFFER_DB_PATH", str(BASE_DIR / "db_retry_buffer.db"))),
    )


def setup_logging(name: str) -> logging.Logger:
    """Configure consistent timestamped console logging."""
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    return logging.getLogger(name)


def create_mqtt_client(
    client_id: str,
    cfg: MQTTConfig,
    clean_session: bool = True,
) -> mqtt.Client:
    """Build a Paho MQTT v2 client with consistent auth, TLS, and reconnect backoff."""
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        clean_session=clean_session,
        protocol=mqtt.MQTTv311,
    )
    if cfg.username:
        client.username_pw_set(cfg.username, cfg.password)
    if cfg.tls_ca_certs:
        client.tls_set(ca_certs=cfg.tls_ca_certs)
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    return client
