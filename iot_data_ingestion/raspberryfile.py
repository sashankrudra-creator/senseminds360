#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GCB-4 RS485/Modbus RTU -> MQTT gateway with durable SQLite outbox.
Compatible with Raspberry Pi OS Buster / Python 3.7 and paho-mqtt 1.6.1 (plus 2.x).

A reading is NOT removed from SQLite when the MQTT broker acknowledges QoS 1.
It is removed only after the backend publishes an application-level ACK to
ACK_TOPIC after committing that reading to its database.

Immediate single-attempt flush behavior:
- Uses portable _wait_for_puback() (compatible with paho-mqtt 1.6.1, which lacks
  wait_for_publish(timeout=...)) before marking a row as sent; silent drops
  leave last_sent_at=0 so all rows remain immediately due.
- Flushes all due rows in a loop as soon as MQTT reconnects OR when the backend
  publishes {"status": "subscriber_ready"} on ACK_TOPIC.
"""
import argparse
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import logging
import os
import random
import sqlite3
import threading
import time
import uuid
from pathlib import Path
from typing import Optional, List

import paho.mqtt.client as mqtt

logger = logging.getLogger("iot.gcb4_gateway")
BAUDRATE = 9600
DISCOVERY_TIMEOUT = 0.30
READ_TIMEOUT = 1.00
READ_RETRIES = 2
MODBUS_FUNCTION_READ_HOLDING = 3

PROCESS_VALUE_REGISTER = 31   # manual register 32 -> 0-based 31
DECIMAL_REGISTER = 14         # manual register 15 -> 0-based 14
UNIT_REGISTER = 24            # manual register 25 -> 0-based 24
UNIT_REGISTER_COUNT = 4
SENSOR_REMOVED_RAW_VALUES = {32765}

RS485_PORT = os.getenv("RS485_PORT", "").strip()
IST = timezone(timedelta(hours=5, minutes=30))

ANALYZER_CONFIG: dict = {
    1:  {"instrument_id": "VSP1/EM/OTM-075",  "record_id": "VSP1/INS/000935",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Crystallization room-2 ground floor/GCB4"},
    2:  {"instrument_id": "VSP1/EM/OTM-074",  "record_id": "VSP1/INS/000950",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Crystallization room-2 first floor/GCB4"},
    3:  {"instrument_id": "VSP1/EM/OTM-071",  "record_id": "VSP1/INS/000932",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Clean room/GCB4 Pharma"},
    4:  {"instrument_id": "VSP1/EM/OTM-070",  "record_id": "VSP1/INS/000931",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Blending & shifting room/GCB4 pharma"},
    5:  {"instrument_id": "VSP1/EM/OTM-069",  "record_id": "VSP1/INS/000930",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Crystallization room-1 first floor/GCB4 pharma"},
    6:  {"instrument_id": "VSP1/EM/OTM-068",  "record_id": "VSP1/INS/000929",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "VTD room & FBD/GCB4 Pharma"},
    7:  {"instrument_id": "VSP1/EM/OTM-067",  "record_id": "VSP1/INS/000928",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Crystallization room-1 ground floor/GCB4 pharma"},
    8:  {"instrument_id": "VSP1/EM/OTM-066",  "record_id": "VSP1/INS/000927",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "VTD Room/GCB4 Pharma"},
    9:  {"instrument_id": "VSP1/EM/OTM-065",  "record_id": "VSP1/INS/000926",  "instrument_name": "Oxygen Transmitter", "gas_type": "OXYGEN", "location": "Milling & seiving room/GCB4 Pharma"},
    10: {"instrument_id": "VSP1/EM/LELT-011", "record_id": "VSP1/INS/0008484", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "WASH AREA / GCB4 Pharma"},
    11: {"instrument_id": "VSP1/EM/LELT-010", "record_id": "VSP1/INS/0008483", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "VTD & FBD ROOM /GCB4 Pharma"},
    12: {"instrument_id": "VSP1/EM/LELT-009", "record_id": "VSP1/INS/0008482", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "VTD ROOM / GCB4 Pharma"},
    13: {"instrument_id": "VSP1/EM/LELT-008", "record_id": "VSP1/INS/0008481", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "Crystallization room-2(FF) / GCB4 Pharma"},
    14: {"instrument_id": "VSP1/EM/LELT-007", "record_id": "VSP1/INS/0008480", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "Crystallization room-2(GF) / GCB4 Pharma"},
    15: {"instrument_id": "VSP1/EM/LELT-006", "record_id": "VSP1/INS/0008479", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "Crystallization room-1(FF) / GCB4 Pharma"},
    16: {"instrument_id": "VSP1/EM/LELT-005", "record_id": "VSP1/INS/0008478", "instrument_name": "LEL Transmitter",    "gas_type": "LEL",    "location": "Crystallization room-1(G,F)/GCB4 Pharma"},
}


def now_ist_iso() -> str:
    return datetime.now(IST).isoformat(timespec="seconds")


def classify_lel_alarm(lel_percent: float) -> str:
    """Classify %LEL reading per Laurus Labs Hydrogen Detector specification."""
    if lel_percent >= 100.0:
        return "CRITICAL_LEL"
    if lel_percent >= 40.0:
        return "HIGH_ALARM"
    if lel_percent >= 20.0:
        return "LOW_ALARM"
    if lel_percent > 0.0:
        return "ELEVATED"
    return "NORMAL"


def modbus_crc(data: bytes) -> int:
    crc = 0xFFFF
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ 0xA001 if (crc & 0x0001) else (crc >> 1)
    return crc


def build_modbus_request(slave_id: int, register_address: int, count: int = 1) -> bytes:
    frame = bytes([
        slave_id,
        MODBUS_FUNCTION_READ_HOLDING,
        (register_address >> 8) & 0xFF,
        register_address & 0xFF,
        (count >> 8) & 0xFF,
        count & 0xFF,
    ])
    crc = modbus_crc(frame)
    return frame + bytes([crc & 0xFF, (crc >> 8) & 0xFF])


def registers_to_ascii(registers: List[int]) -> str:
    raw = bytearray()
    for value in registers:
        raw.append((value >> 8) & 0xFF)
        raw.append(value & 0xFF)
    return raw.decode("ascii", errors="ignore").replace("\x00", "").strip()


class RS485Bus:
    """Manages one shared RS-485 serial adapter with automatic reconnect."""

    def __init__(self) -> None:
        self._serial_mod = None
        self._list_ports_mod = None
        self._ser = None
        self._port: str = ""
        self._metadata_cache: dict = {}

    def _import_pyserial(self) -> None:
        if self._serial_mod is None:
            import serial  # type: ignore
            import serial.tools.list_ports  # type: ignore
            self._serial_mod = serial
            self._list_ports_mod = serial.tools.list_ports

    def _detect_port(self) -> str:
        if RS485_PORT:
            return RS485_PORT
        self._import_pyserial()
        candidates: List[str] = []
        for fixed in ("/dev/serial0", "/dev/serial1", "/dev/ttyAMA0", "/dev/ttyS0"):
            if os.path.exists(fixed):
                candidates.append(fixed)
        for info in self._list_ports_mod.comports():
            desc = f"{info.description} {info.manufacturer} {info.product}".lower()
            if info.vid == 0x2C7C or "quectel" in desc or "ec25" in desc:
                continue
            candidates.append(info.device)
        if not candidates:
            return ""
        return sorted(
            candidates,
            key=lambda p: (0 if "ttyusb" in p.lower() else 1 if "ttyacm" in p.lower() else 2, p.lower()),
        )[0]

    def _ensure_open(self):
        self._import_pyserial()
        if self._ser is not None and self._ser.is_open:
            return self._ser
        port = self._detect_port()
        if not port:
            return None
        try:
            self._ser = self._serial_mod.Serial(
                port=port,
                baudrate=BAUDRATE,
                bytesize=self._serial_mod.EIGHTBITS,
                parity=self._serial_mod.PARITY_NONE,
                stopbits=self._serial_mod.STOPBITS_ONE,
                timeout=READ_TIMEOUT,
                write_timeout=READ_TIMEOUT,
            )
            self._port = port
            time.sleep(0.05)
            logger.info("Opened RS-485 serial port %s", port)
            return self._ser
        except Exception as exc:
            logger.warning("Cannot open RS-485 port %s: %s", port, exc)
            self.close()
            return None

    def _read_registers(
        self, slave_id: int, address: int, count: int = 1, timeout: float = READ_TIMEOUT, retries: int = READ_RETRIES
    ) -> Optional[List[int]]:
        ser = self._ensure_open()
        if ser is None:
            return None
        request = build_modbus_request(slave_id, address, count)
        try:
            ser.timeout = timeout
            ser.write_timeout = timeout
            for _ in range(retries):
                ser.reset_input_buffer()
                ser.reset_output_buffer()
                ser.write(request)
                ser.flush()
                header = ser.read(3)
                if len(header) != 3 or header[0] != slave_id:
                    continue
                if header[1] & 0x80:
                    ser.read(2)
                    continue
                if header[1] != MODBUS_FUNCTION_READ_HOLDING or header[2] != count * 2:
                    continue
                remaining = ser.read(count * 2 + 2)
                if len(remaining) != count * 2 + 2:
                    continue
                frame = header + remaining
                recv_crc = frame[-2] | (frame[-1] << 8)
                if recv_crc != modbus_crc(frame[:-2]):
                    continue
                payload = frame[3:-2]
                return [(payload[i * 2] << 8) | payload[i * 2 + 1] for i in range(count)]
        except Exception as exc:
            logger.warning("RS-485 read error on %s: %s", self._port, exc)
            self.close()
        return None

    def read_transmitter(self, slave_id: int, asset: dict) -> Optional[dict]:
        regs = self._read_registers(slave_id, PROCESS_VALUE_REGISTER, 1)
        if regs is None:
            logger.debug("MB %02d (%s): no Modbus response", slave_id, asset["instrument_id"])
            return None
        raw_value = regs[0]
        if raw_value in SENSOR_REMOVED_RAW_VALUES:
            logger.warning("MB %02d (%s): SENSOR REMOVED (raw=%s)", slave_id, asset["instrument_id"], raw_value)
            return None

        if slave_id not in self._metadata_cache:
            dec_regs = self._read_registers(slave_id, DECIMAL_REGISTER, 1, timeout=DISCOVERY_TIMEOUT, retries=1)
            decimals = dec_regs[0] if (dec_regs and 0 <= dec_regs[0] <= 6) else 0
            unit_regs = self._read_registers(slave_id, UNIT_REGISTER, UNIT_REGISTER_COUNT, timeout=DISCOVERY_TIMEOUT, retries=1)
            unit = registers_to_ascii(unit_regs)[:16] if unit_regs else ""
            self._metadata_cache[slave_id] = (decimals, unit)

        decimals, unit = self._metadata_cache[slave_id]
        value = round(raw_value / (10 ** decimals), decimals)
        alarm_state = classify_lel_alarm(float(value)) if asset["gas_type"] == "LEL" else "N/A"
        return {
            "sensor_id": slave_id,
            "modbus_slave_id": slave_id,
            "instrument_id": asset["instrument_id"],
            "instrument_name": asset["instrument_name"],
            "record_id": asset["record_id"],
            "location": asset["location"],
            "gas_type": asset["gas_type"],
            "value": float(value),
            "unit": unit,
            "status": "ONLINE",
            "alarm_state": alarm_state,
            "timestamp": now_ist_iso(),
        }

    def close(self) -> None:
        if self._ser is not None:
            try:
                self._ser.close()
            except Exception:
                pass
            self._ser = None
        self._metadata_cache.clear()


def build_simulated_transmitter(slave_id: int, asset: dict) -> dict:
    """Generate one simulated GCB-4 reading for testing without RS-485 hardware."""
    is_o2 = asset["gas_type"] == "OXYGEN"
    if is_o2:
        value = round(random.uniform(20.5, 21.0), 2)
        alarm_state = "N/A"
    else:
        value = round(random.choice([0.0, 0.0, random.uniform(0.1, 15.0), random.uniform(20.0, 45.0)]), 2)
        alarm_state = classify_lel_alarm(value)

    return {
        "sensor_id": slave_id,
        "modbus_slave_id": slave_id,
        "instrument_id": asset["instrument_id"],
        "instrument_name": asset["instrument_name"],
        "record_id": asset["record_id"],
        "location": asset["location"],
        "gas_type": asset["gas_type"],
        "value": value,
        "unit": "%VOL" if is_o2 else "%LEL",
        "status": "ONLINE",
        "alarm_state": alarm_state,
        "timestamp": now_ist_iso(),
    }


# -------------------------- MQTT + SQLITE OUTBOX --------------------------

DEFAULT_BROKER = os.getenv("MQTT_BROKER", "127.0.0.1")
DEFAULT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
CLIENT_ID = os.getenv("MQTT_CLIENT_ID", "iot_gcb4_gateway_001")
ACK_TOPIC = os.getenv("MQTT_ACK_TOPIC", "iot/gcb4/ack")
STATUS_TOPIC = "iot/gcb4/gateway/status"
DB_PATH = os.getenv("GCB4_BUFFER_DB_PATH", str(Path(__file__).resolve().parent / "gcb4_buffer.db"))
QOS = 1
KEEPALIVE_SECONDS = 10
PUBACK_TIMEOUT_SECONDS = 3.0
RESEND_AFTER_SECONDS = 30
MAX_ROWS = 500000


class SQLiteOutbox:
    """Persistent queue. A row is deleted only after backend application ACK."""

    def __init__(self, path, max_rows=MAX_ROWS):
        self.path = str(path)
        self.max_rows = max_rows
        self._init_db()

    def _connect(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    def _init_db(self):
        with closing(self._connect()) as conn:
            with conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS outbox (
                        reading_id TEXT PRIMARY KEY,
                        topic TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        created_at REAL NOT NULL,
                        last_sent_at REAL NOT NULL DEFAULT 0,
                        attempts INTEGER NOT NULL DEFAULT 0
                    )
                """)
                conn.execute("CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox(last_sent_at)")

    def enqueue(self, topic, reading):
        reading_id = reading.get("reading_id")
        if not reading_id:
            reading_id = str(uuid.uuid4())
            reading["reading_id"] = reading_id
        payload = json.dumps(reading, separators=(",", ":"), ensure_ascii=False)
        with closing(self._connect()) as conn:
            with conn:
                count = conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
                if count >= self.max_rows:
                    raise RuntimeError("SQLite outbox is full; refusing to discard readings")
                conn.execute(
                    "INSERT OR IGNORE INTO outbox(reading_id, topic, payload, created_at) VALUES (?, ?, ?, ?)",
                    (reading_id, topic, payload, time.time())
                )
        return reading_id

    def due(self, limit=100):
        now = time.time()
        with closing(self._connect()) as conn:
            rows = conn.execute(
                """SELECT reading_id, topic, payload FROM outbox
                   WHERE last_sent_at = 0 OR last_sent_at <= ?
                   ORDER BY created_at LIMIT ?""",
                (now - RESEND_AFTER_SECONDS, limit)
            ).fetchall()
        return rows

    def mark_sent(self, reading_id):
        with closing(self._connect()) as conn:
            with conn:
                conn.execute(
                    "UPDATE outbox SET last_sent_at=?, attempts=attempts+1 WHERE reading_id=?",
                    (time.time(), reading_id)
                )

    def reset_pending_timers(self):
        """Make all un-ACKed rows immediately eligible for single-attempt flush."""
        with closing(self._connect()) as conn:
            with conn:
                cur = conn.execute(
                    "UPDATE outbox SET last_sent_at=0 WHERE last_sent_at != 0"
                )
                return cur.rowcount

    def acknowledge(self, reading_id):
        with closing(self._connect()) as conn:
            with conn:
                cur = conn.execute("DELETE FROM outbox WHERE reading_id=?", (reading_id,))
                return cur.rowcount > 0

    def count(self):
        with closing(self._connect()) as conn:
            return conn.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]


def _make_mqtt_client(client_id):
    if hasattr(mqtt, "CallbackAPIVersion"):
        return mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id, clean_session=True)
    return mqtt.Client(client_id=client_id, clean_session=True)


def _wait_for_puback(info, timeout_sec, is_connected_fn=None):
    """Portable PUBACK wait compatible with both paho-mqtt 1.6.1 and 2.x."""
    deadline = time.monotonic() + timeout_sec
    while not info.is_published() and time.monotonic() < deadline:
        if is_connected_fn is not None and not is_connected_fn():
            return False
        time.sleep(0.01)
    return info.is_published()


class MqttGateway:
    def __init__(self, broker, port, username, password, outbox):
        self.broker = broker
        self.port = port
        self.outbox = outbox
        self.flush_event = threading.Event()
        self._publish_lock = threading.Lock()
        self.client = _make_mqtt_client(CLIENT_ID)
        if username:
            self.client.username_pw_set(username, password or None)
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)
        self.client.will_set(STATUS_TOPIC, payload="offline", qos=1, retain=True)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        self.client.on_message = self.on_message
        self.connected = False

    def on_connect(self, client, userdata, flags, rc):
        self.connected = (rc == 0)
        if rc == 0:
            logger.info("Connected to MQTT broker %s:%s", self.broker, self.port)
            client.subscribe(ACK_TOPIC, qos=1)
            client.publish(STATUS_TOPIC, "online", qos=1, retain=True)
            reset_count = self.outbox.reset_pending_timers()
            if reset_count:
                logger.info("Reset retry timers on %d pending row(s) after reconnect", reset_count)
            self.flush_event.set()
        else:
            logger.error("MQTT connection refused, rc=%s", rc)

    def on_disconnect(self, client, userdata, rc):
        self.connected = False
        if rc != 0:
            logger.warning("MQTT disconnected (rc=%s); readings will remain in SQLite", rc)

    def on_message(self, client, userdata, msg):
        if msg.topic != ACK_TOPIC:
            return
        try:
            ack = json.loads(msg.payload.decode("utf-8"))
            status = ack.get("status", "committed")
            if status == "subscriber_ready":
                reset_count = self.outbox.reset_pending_timers()
                logger.info("Backend subscriber_ready received; triggering flush (reset=%d)", reset_count)
                self.flush_event.set()
                return

            reading_id = ack.get("reading_id")
            if reading_id and status == "committed":
                removed = self.outbox.acknowledge(reading_id)
                if removed:
                    logger.info("Backend committed reading_id=%s; removed from SQLite", reading_id)
                else:
                    logger.debug("ACK for unknown/already-acknowledged reading_id=%s", reading_id)
            else:
                logger.warning("Ignored invalid/non-committed backend ACK: %s", ack)
        except Exception:
            logger.exception("Invalid ACK message on %s", ACK_TOPIC)

    def start(self):
        logger.info("Connecting to MQTT broker %s:%s", self.broker, self.port)
        self.client.connect_async(self.broker, self.port, keepalive=KEEPALIVE_SECONDS)
        self.client.loop_start()

    def publish_pending(self):
        if not self.connected:
            return
        with self._publish_lock:
            while self.connected:
                rows = self.outbox.due(limit=100)
                if not rows:
                    break
                batch_ok = True
                for reading_id, topic, payload in rows:
                    if not self.connected:
                        batch_ok = False
                        break
                    try:
                        info = self.client.publish(topic, payload, qos=QOS, retain=False)
                        if info.rc != mqtt.MQTT_ERR_SUCCESS:
                            logger.warning("Publish failed for %s, rc=%s", reading_id, info.rc)
                            batch_ok = False
                            break
                        if not _wait_for_puback(info, PUBACK_TIMEOUT_SECONDS, lambda: self.connected):
                            logger.warning("PUBACK timeout for %s; keeping last_sent_at=0", reading_id)
                            batch_ok = False
                            break
                        self.outbox.mark_sent(reading_id)
                        logger.info("Sent reading_id=%s to %s; awaiting backend commit ACK",
                                    reading_id, topic)
                    except Exception:
                        logger.exception("MQTT publish exception for reading_id=%s", reading_id)
                        batch_ok = False
                        break
                if not batch_ok:
                    break

    def stop(self):
        try:
            if self.connected:
                self.client.publish(STATUS_TOPIC, "offline", qos=1, retain=True)
        except Exception:
            pass
        self.client.loop_stop()
        try:
            self.client.disconnect()
        except Exception:
            pass


def run_gateway(broker=None, port=None, username=None, password=None,
                interval=15, simulate=False, max_cycles=None):
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    global logger
    logger = logging.getLogger("iot.gcb4_gateway")

    broker = broker or DEFAULT_BROKER
    port = port or DEFAULT_PORT
    username = username if username is not None else MQTT_USERNAME
    password = password if password is not None else MQTT_PASSWORD

    outbox = SQLiteOutbox(DB_PATH)
    gateway = MqttGateway(broker, port, username, password, outbox)
    bus = None if simulate else RS485Bus()

    try:
        gateway.start()
        logger.info("Gateway started: mode=%s, interval=%ss, analyzers=%d, pending=%d",
                    "SIMULATED" if simulate else "RS485 MODBUS",
                    interval, len(ANALYZER_CONFIG), outbox.count())

        cycles = 0
        while max_cycles is None or cycles < max_cycles:
            gateway.publish_pending()

            for slave_id, asset in sorted(ANALYZER_CONFIG.items()):
                try:
                    reading = (build_simulated_transmitter(slave_id, asset)
                               if simulate else bus.read_transmitter(slave_id, asset))
                    if reading is None:
                        continue
                    reading["reading_id"] = str(uuid.uuid4())
                    topic = "iot/gcb4/{}/readings".format(slave_id)
                    reading_id = outbox.enqueue(topic, reading)
                    logger.info("Stored MB%02d reading_id=%s value=%s %s (pending=%d)",
                                slave_id, reading_id, reading["value"], reading["unit"],
                                outbox.count())
                except Exception:
                    logger.exception("Failed processing analyzer slave_id=%s", slave_id)

            gateway.publish_pending()
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break

            sleep_until = time.monotonic() + interval
            while time.monotonic() < sleep_until:
                remaining = max(0.0, sleep_until - time.monotonic())
                if gateway.flush_event.wait(timeout=min(1.0, remaining)):
                    gateway.flush_event.clear()
                    gateway.publish_pending()
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    finally:
        if bus is not None:
            bus.close()
        gateway.stop()
        logger.info("Stopped. Unacknowledged readings retained in SQLite: %d", outbox.count())


def gateway_main(args=None):
    parser = argparse.ArgumentParser(description="GCB-4 Modbus-to-MQTT gateway with SQLite")
    parser.add_argument("--broker", default=None, help="MQTT broker IP/hostname")
    parser.add_argument("--port", type=int, default=None, help="MQTT broker port (default 1883)")
    parser.add_argument("--username", default=None, help="MQTT username")
    parser.add_argument("--password", default=None, help="MQTT password")
    parser.add_argument("--interval", type=int, default=15, help="Polling interval in seconds")
    parser.add_argument("--simulate", action="store_true", help="Generate simulated readings; no RS485 required")
    parser.add_argument("--max-cycles", type=int, default=None, help="Stop after N cycles")
    parsed = parser.parse_args(args)
    run_gateway(parsed.broker, parsed.port, parsed.username, parsed.password,
                parsed.interval, parsed.simulate, parsed.max_cycles)


# -------------------------- BACKEND CONSUMER --------------------------
# Run this same file with --role backend on the backend machine.
BACKEND_DB_PATH = os.getenv("BACKEND_DB_PATH", "gcb4_backend.db")
READINGS_TOPIC = "iot/gcb4/+/readings"


def init_backend_db():
    with sqlite3.connect(BACKEND_DB_PATH, timeout=30) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS readings (
                reading_id TEXT PRIMARY KEY,
                topic TEXT NOT NULL,
                payload TEXT NOT NULL,
                committed_at REAL NOT NULL
            )
        """)


def run_backend():
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    backend_log = logging.getLogger("gcb4_backend")
    init_backend_db()
    broker = DEFAULT_BROKER
    port = DEFAULT_PORT
    client = _make_mqtt_client("gcb4_backend_consumer")
    if MQTT_USERNAME:
        client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD or None)

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            backend_log.info("Backend connected to MQTT broker %s:%s", broker, port)
            client.subscribe(READINGS_TOPIC, qos=1)
        else:
            backend_log.error("MQTT connection refused rc=%s", rc)

    def on_message(client, userdata, msg):
        try:
            reading = json.loads(msg.payload.decode("utf-8"))
            reading_id = reading.get("reading_id")
            if not reading_id:
                backend_log.error("Rejected reading without reading_id on %s", msg.topic)
                return
            with sqlite3.connect(BACKEND_DB_PATH, timeout=30) as conn:
                conn.execute("PRAGMA synchronous=FULL")
                conn.execute(
                    "INSERT OR IGNORE INTO readings(reading_id, topic, payload, committed_at) VALUES (?, ?, ?, ?)",
                    (reading_id, msg.topic,
                     json.dumps(reading, separators=(",", ":"), ensure_ascii=False), time.time())
                )
            ack = json.dumps({"reading_id": reading_id, "status": "committed"})
            info = client.publish(ACK_TOPIC, ack, qos=1, retain=False)
            if not _wait_for_puback(info, 10.0):
                backend_log.error("ACK publish timed out for reading_id=%s", reading_id)
                return
            backend_log.info("Committed and ACKed reading_id=%s", reading_id)
        except Exception:
            backend_log.exception("Backend failed to store reading; no ACK sent")

    client.on_connect = on_connect
    client.on_message = on_message
    backend_log.info("Starting backend subscriber; database=%s", BACKEND_DB_PATH)
    client.connect(broker, port, keepalive=60)
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        backend_log.info("Backend stopped by user")
    finally:
        client.disconnect()


def main():
    parser = argparse.ArgumentParser(description="Combined GCB-4 MQTT gateway and backend")
    parser.add_argument("--role", choices=("gateway", "backend"), default="gateway",
                        help="Run as Raspberry Pi gateway or backend subscriber")
    args, remaining = parser.parse_known_args()
    if args.role == "backend":
        run_backend()
    else:
        gateway_main(remaining)


if __name__ == "__main__":
    main()
