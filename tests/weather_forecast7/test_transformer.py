"""Tests para SilverTransformer.

Fase: 2 - Transformacion Silver
"""
from datetime import datetime, timezone

import pytest

from weather_forecast7.silver.transformer import SilverTransformer

_FLAT_SCHEMA_FIELDS = {
    "forecast_dt",
    "city_name",
    "department",
    "weather_main",
    "weather_description",
    "temp",
    "feels_like",
    "temp_min",
    "temp_max",
    "humidity",
    "pressure",
    "cloud_coverage",
    "wind_speed",
    "wind_deg",
    "wind_gust",
    "pop",
    "rain_3h",
    "ingestion_timestamp",
}

_INGESTION_TS = datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


class TestSilverTransformer:
    """Tests para SilverTransformer.flatten_forecast().

    Solo prueban la logica Python pura; no requieren Spark.
    """

    def test_flatten_forecast_returns_correct_columns(
        self, sample_config, sample_openweather_response
    ) -> None:
        """Todos los campos del FLAT_SCHEMA deben estar presentes en cada registro."""
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=sample_openweather_response,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Guatemala City",
            department="Guatemala",
        )
        assert len(records) == 2
        for record in records:
            assert set(record.keys()) == _FLAT_SCHEMA_FIELDS

    def test_flatten_forecast_includes_department(
        self, sample_config, sample_openweather_response
    ) -> None:
        """El campo department debe tener el valor pasado como argumento."""
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=sample_openweather_response,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Guatemala City",
            department="Guatemala",
        )
        for record in records:
            assert record["department"] == "Guatemala"
            assert record["city_name"] == "Guatemala City"

    def test_rain_3h_defaults_to_zero_when_absent(self, sample_config) -> None:
        """Sin campo rain en el JSON, rain_3h debe ser 0.0."""
        raw = {
            "list": [
                {
                    "dt": 1700000000,
                    "main": {
                        "temp": 22.5,
                        "feels_like": 22.0,
                        "temp_min": 21.0,
                        "temp_max": 24.0,
                        "humidity": 75,
                        "pressure": 1013,
                    },
                    "weather": [{"main": "Clear", "description": "cielo claro"}],
                    "clouds": {"all": 0},
                    "wind": {"speed": 2.0, "deg": 90},
                    "pop": 0.0,
                }
            ]
        }
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=raw,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Flores",
            department="Peten",
        )
        assert len(records) == 1
        assert records[0]["rain_3h"] == 0.0

    def test_rain_3h_populated_when_present(
        self, sample_config, sample_openweather_response
    ) -> None:
        """El segundo periodo del fixture tiene rain.3h = 2.1."""
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=sample_openweather_response,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Guatemala City",
            department="Guatemala",
        )
        assert records[1]["rain_3h"] == pytest.approx(2.1)

    def test_wind_gust_none_when_absent(self, sample_config) -> None:
        """Sin campo gust en wind, wind_gust debe ser None."""
        raw = {
            "list": [
                {
                    "dt": 1700000000,
                    "main": {
                        "temp": 22.5,
                        "feels_like": 22.0,
                        "temp_min": 21.0,
                        "temp_max": 24.0,
                        "humidity": 75,
                        "pressure": 1013,
                    },
                    "weather": [{"main": "Clear", "description": "cielo claro"}],
                    "clouds": {"all": 0},
                    "wind": {"speed": 2.0, "deg": 90},
                    "pop": 0.0,
                }
            ]
        }
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=raw,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Flores",
            department="Peten",
        )
        assert records[0]["wind_gust"] is None

    def test_wind_gust_populated_when_present(
        self, sample_config, sample_openweather_response
    ) -> None:
        """El segundo periodo del fixture tiene gust = 7.5."""
        transformer = SilverTransformer(config=sample_config, spark=None)
        records = transformer.flatten_forecast(
            raw_json=sample_openweather_response,
            ingestion_timestamp=_INGESTION_TS,
            city_name="Guatemala City",
            department="Guatemala",
        )
        assert records[1]["wind_gust"] == pytest.approx(7.5)
