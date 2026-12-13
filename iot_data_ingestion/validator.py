
"""Pydantic schemas and validation helper for gas analyzer MQTT payloads."""

from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import Any, Literal
from uuid import UUID, NAMESPACE_URL, uuid5

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

logger = logging.getLogger("iot.validator")

# Laurus Labs Hydrogen Detector thresholds (% of LEL, where 100% LEL = 4.0% H2 in air)
LEL_SAFE_LIMIT_PCT = 0.0
LEL_LOW_ALARM_PCT = 20.0   # 0.8% H2 in air (1st alert - local hooter)
LEL_HIGH_ALARM_PCT = 40.0  # 1.6% H2 in air (2nd alert - local + remote hooter)
LEL_CRITICAL_PCT = 100.0   # 4.0% H2 in air (100% LEL - HIGH ALERT)


def classify_lel_alarm(lel_percent: float) -> str:
    """Classify %LEL reading using the Laurus Labs Hydrogen Detector specification."""
    if lel_percent >= LEL_CRITICAL_PCT:
        return "CRITICAL_LEL"
    if lel_percent >= LEL_HIGH_ALARM_PCT:
        return "HIGH_ALARM"
    if lel_percent >= LEL_LOW_ALARM_PCT:
        return "LOW_ALARM"
    if lel_percent > LEL_SAFE_LIMIT_PCT:
        return "ELEVATED"
    return "NORMAL"


class GasReadings(BaseModel):
    """Validates numeric, non-negative, finite gas concentrations."""

    CO: float = Field(ge=0, allow_inf_nan=False)
    H2S: float = Field(ge=0, allow_inf_nan=False)
    NO2: float = Field(ge=0, allow_inf_nan=False)
    SO2: float = Field(ge=0, allow_inf_nan=False)


class SensorData(BaseModel):
    """Validates the complete gas analyzer message envelope."""

    model_config = ConfigDict(str_strip_whitespace=True)

    device_id: str = Field(min_length=1, max_length=64)
    timestamp: datetime
    readings: GasReadings
    unit: str = Field(min_length=1, max_length=16)


class TransmitterReading(BaseModel):
    """Validates a single GCB-4 Modbus transmitter reading from raspberryfile.py."""

    model_config = ConfigDict(str_strip_whitespace=True)

    reading_id: str | None = Field(default=None, max_length=64)
    sensor_id: int = Field(ge=1)
    modbus_slave_id: int = Field(ge=1)
    instrument_id: str = Field(min_length=1, max_length=64)
    instrument_name: str = Field(min_length=1, max_length=128)
    record_id: str = Field(default="", max_length=64)
    location: str = Field(default="", max_length=128)
    gas_type: str = Field(min_length=1, max_length=32)
    value: float = Field(ge=0, allow_inf_nan=False)
    unit: str = Field(default="", max_length=16)
    status: str = Field(min_length=1, max_length=32)
    alarm_state: str = Field(default="N/A", max_length=32)
    timestamp: datetime

    @model_validator(mode="after")
    def _apply_known_alarm_thresholds(self) -> "TransmitterReading":
        if self.gas_type.upper() == "LEL":
            self.alarm_state = classify_lel_alarm(self.value)
        return self


class CanonicalReading(BaseModel):
    """Canonical gas.reading record matching the v1 team-handoff specification."""

    model_config = ConfigDict(str_strip_whitespace=True)

    event_id: UUID
    site_code: str = Field(min_length=1, max_length=64)
    plant_tag: str = Field(min_length=1, max_length=64)
    gas_code: str = Field(min_length=1, max_length=32)
    unit_code: str = Field(min_length=1, max_length=32)
    slot_at: datetime
    capture_at: datetime | None = None
    value: Decimal | None = Field(default=None, ge=0)
    quality: Literal["VALID", "FAILED", "STALE", "UNVERIFIED"]
    reason_code: str | None = Field(default=None, max_length=64)
    raw_words: list[int] | None = None

    @model_validator(mode="after")
    def _enforce_quality_rules(self) -> "CanonicalReading":
        if self.quality == "VALID":
            if self.capture_at is None or self.value is None:
                raise ValueError("VALID reading requires both capture_at and value")
        else:
            if not self.reason_code:
                raise ValueError("Non-VALID reading requires reason_code")
        return self


def deterministic_device_id(site_code: str, plant_tag: str) -> UUID:
    """Derive a stable UUID for a (site_code, plant_tag) sensor mapping."""
    return uuid5(NAMESPACE_URL, f"gas.device:{site_code}:{plant_tag}")


def _map_gas_code(gas_type: str) -> str:
    upper = gas_type.strip().upper()
    if upper in ("OXYGEN", "O2"):
        return "O2"
    # Calibration gas for LEL devices remains UNCONFIRMED until plant verification.
    return "UNCONFIRMED"


def _map_unit_code(unit: str, gas_type: str) -> str:
    upper = unit.strip().upper()
    if upper in ("%VOL", "VOL_PCT"):
        return "VOL_PCT"
    if upper in ("%LEL", "PCT_LEL"):
        return "PCT_LEL"
    return "VOL_PCT" if gas_type.strip().upper() in ("OXYGEN", "O2") else "PCT_LEL"


def transmitter_to_canonical(
    tr: TransmitterReading,
    site_code: str = "GCB4",
) -> CanonicalReading:
    """Convert an incoming Raspberry Pi GCB-4 MQTT reading into a CanonicalReading."""
    capture_utc = tr.timestamp.astimezone(timezone.utc)
    slot_utc = capture_utc.replace(second=0, microsecond=0)
    try:
        event_uuid = UUID(tr.reading_id) if tr.reading_id else uuid5(
            NAMESPACE_URL, f"gas.reading:{site_code}:{tr.instrument_id}:{capture_utc.isoformat()}"
        )
    except ValueError:
        event_uuid = uuid5(
            NAMESPACE_URL, f"gas.reading:{site_code}:{tr.instrument_id}:{capture_utc.isoformat()}"
        )

    is_online = tr.status.strip().upper() == "ONLINE"
    quality: Literal["VALID", "FAILED", "STALE", "UNVERIFIED"] = "VALID" if is_online else "FAILED"
    decimal_value = Decimal(str(tr.value)).quantize(Decimal("0.000001")) if is_online else None
    reason = None if is_online else tr.status.strip().upper().replace(" ", "_")

    return CanonicalReading(
        event_id=event_uuid,
        site_code=site_code,
        plant_tag=tr.instrument_id,
        gas_code=_map_gas_code(tr.gas_type),
        unit_code=_map_unit_code(tr.unit, tr.gas_type),
        slot_at=slot_utc,
        capture_at=capture_utc,
        value=decimal_value,
        quality=quality,
        reason_code=reason,
    )


def validate_sensor_data(data: Any) -> SensorData | None:
    """Validate an incoming dictionary against SensorData, returning None on error."""
    try:
        validated_data = SensorData.model_validate(data)
        logger.debug("Data validation successful for device %s", validated_data.device_id)
        return validated_data
    except ValidationError as error:
        logger.warning("Data validation failed: %s", error)
        return None


def validate_transmitter_reading(data: Any) -> TransmitterReading | None:
    """Validate a single GCB-4 transmitter payload, returning None on error."""
    try:
        validated = TransmitterReading.model_validate(data)
        logger.debug("Transmitter validation successful for %s", validated.instrument_id)
        return validated
    except ValidationError as error:
        logger.warning("Transmitter validation failed: %s", error)
        return None


def validate_any_reading(data: Any) -> SensorData | TransmitterReading | None:
    """Validate either a 4-gas analyzer envelope or a single GCB-4 transmitter payload."""
    if isinstance(data, dict) and "readings" in data:
        return validate_sensor_data(data)
    if isinstance(data, dict) and "instrument_id" in data:
        return validate_transmitter_reading(data)
    logger.warning("Data validation failed: unrecognized payload structure")
    return None
