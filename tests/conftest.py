"""Fixtures compartidos para los tests de weather-forecast7."""
import pytest

from weather_forecast7.config import (
    ClassifierParams,
    LocationConfig,
    ProjectConfig,
    RegressorParams,
)


@pytest.fixture
def sample_config() -> ProjectConfig:
    """ProjectConfig con valores de prueba. No requiere YAML real."""
    return ProjectConfig(
        catalog_name="mlops_dev",
        bronze_schema_name="weather_forecast_bronze",
        silver_schema_name="weather_forecast_silver",
        gold_schema_name="weather_forecast_gold",
        experiment_name_classifier="/Shared/weather-forecast7-classifier",
        experiment_name_regressor="/Shared/weather-forecast7-regressor",
        locations=[
            LocationConfig(name="Guatemala City", lat=14.6349, lon=-90.5069, department="Guatemala"),
            LocationConfig(name="Flores", lat=16.9392, lon=-89.8925, department="Peten"),
        ],
        classifier_params=ClassifierParams(learning_rate=0.01, n_estimators=10, max_depth=3),
        regressor_params=RegressorParams(learning_rate=0.01, n_estimators=10, max_depth=3),
        num_features=[
            "temp", "humidity", "pressure", "cloud_coverage", "wind_speed",
            "wind_gust", "pop", "rain_3h", "temp_range", "feels_like_diff",
            "humidity_pressure_ratio", "rain_cumulative_12h", "temp_rolling_avg_12h",
            "humidity_rolling_avg_12h", "hour", "month",
        ],
        cat_features=["wind_direction_cat", "weather_main", "is_night", "is_windy", "day_of_week"],
        target_classifier="will_rain",
        target_regressor="next_temp",
    )


@pytest.fixture
def sample_openweather_response() -> dict:
    """Respuesta simulada de la API de OpenWeather con 2 periodos."""
    return {
        "cnt": 2,
        "city": {"name": "Guatemala City", "coord": {"lat": 14.6349, "lon": -90.5069}},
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
                "weather": [{"main": "Clouds", "description": "nubes dispersas"}],
                "clouds": {"all": 40},
                "wind": {"speed": 3.5, "deg": 180},
                "pop": 0.1,
                "rain": {"3h": 0.0},
            },
            {
                "dt": 1700010800,
                "main": {
                    "temp": 20.0,
                    "feels_like": 19.5,
                    "temp_min": 19.0,
                    "temp_max": 21.0,
                    "humidity": 85,
                    "pressure": 1012,
                },
                "weather": [{"main": "Rain", "description": "lluvia ligera"}],
                "clouds": {"all": 80},
                "wind": {"speed": 5.0, "deg": 200, "gust": 7.5},
                "pop": 0.8,
                "rain": {"3h": 2.1},
            },
        ],
    }
