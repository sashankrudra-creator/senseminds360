
"""Unit tests for gas analyzer payload validation."""

import copy
import math
import unittest

from validator import validate_sensor_data


def make_valid_payload() -> dict:
    """Return a fresh valid gas analyzer payload dictionary."""
    return {
        "device_id": "GAS_001",
        "timestamp": "2026-12-07T07:51:04+00:00",
        "readings": {
            "CO": 15.0,
            "H2S": 2.81,
            "NO2": 4.57,
            "SO2": 6.09,
        },
        "unit": "ppm",
    }


class TestSensorValidator(unittest.TestCase):
    """Covers valid and invalid sensor payload scenarios."""

    def test_valid_payload(self) -> None:
        result = validate_sensor_data(make_valid_payload())
        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result.device_id, "GAS_001")
        self.assertEqual(result.readings.CO, 15.0)
        self.assertEqual(result.unit, "ppm")

    def test_zero_readings_allowed(self) -> None:
        payload = make_valid_payload()
        payload["readings"] = {"CO": 0.0, "H2S": 0.0, "NO2": 0.0, "SO2": 0.0}
        self.assertIsNotNone(validate_sensor_data(payload))

    def test_negative_reading_rejected(self) -> None:
        payload = make_valid_payload()
        payload["readings"]["CO"] = -0.1
        self.assertIsNone(validate_sensor_data(payload))

    def test_nan_and_inf_rejected(self) -> None:
        for bad_value in (math.nan, math.inf, -math.inf):
            payload = make_valid_payload()
            payload["readings"]["H2S"] = bad_value
            self.assertIsNone(validate_sensor_data(payload))

    def test_missing_gas_field_rejected(self) -> None:
        payload = copy.deepcopy(make_valid_payload())
        del payload["readings"]["SO2"]
        self.assertIsNone(validate_sensor_data(payload))

    def test_empty_device_id_rejected(self) -> None:
        payload = make_valid_payload()
        payload["device_id"] = "   "
        self.assertIsNone(validate_sensor_data(payload))

    def test_non_numeric_reading_rejected(self) -> None:
        payload = make_valid_payload()
        payload["readings"]["NO2"] = "invalid"
        self.assertIsNone(validate_sensor_data(payload))

    def test_invalid_timestamp_rejected(self) -> None:
        payload = make_valid_payload()
        payload["timestamp"] = "not-a-timestamp"
        self.assertIsNone(validate_sensor_data(payload))


if __name__ == "__main__":
    unittest.main()
