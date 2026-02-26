"""Tests para RainClassifier.

Fase: 4 - Entrenamiento de modelos
"""
import numpy as np
import pandas as pd
import pytest

from weather_forecast7.models.rain_classifier import RainClassifier


def _make_synthetic_df(config, n: int = 100, seed: int = 42) -> pd.DataFrame:
    """Generar DataFrame sintetico con todas las features y el target del clasificador."""
    rng = np.random.default_rng(seed)
    data = {
        "temp": rng.uniform(15, 35, n).tolist(),
        "humidity": rng.integers(40, 100, n).tolist(),
        "pressure": rng.integers(1000, 1020, n).tolist(),
        "cloud_coverage": rng.integers(0, 100, n).tolist(),
        "wind_speed": rng.uniform(0, 15, n).tolist(),
        "wind_gust": rng.uniform(0, 20, n).tolist(),
        "pop": rng.uniform(0, 1, n).tolist(),
        "rain_3h": rng.uniform(0, 5, n).tolist(),
        "temp_range": rng.uniform(0, 10, n).tolist(),
        "feels_like_diff": rng.uniform(-3, 3, n).tolist(),
        "humidity_pressure_ratio": rng.uniform(0.04, 0.1, n).tolist(),
        "rain_cumulative_12h": rng.uniform(0, 20, n).tolist(),
        "temp_rolling_avg_12h": rng.uniform(15, 35, n).tolist(),
        "humidity_rolling_avg_12h": rng.uniform(40, 100, n).tolist(),
        "hour": rng.integers(0, 24, n).tolist(),
        "month": rng.integers(1, 13, n).tolist(),
        "wind_direction_cat": rng.choice(
            ["N", "NE", "E", "SE", "S", "SW", "W", "NW"], n
        ).tolist(),
        "weather_main": rng.choice(["Clear", "Clouds", "Rain"], n).tolist(),
        "is_night": rng.integers(0, 2, n).tolist(),
        "is_windy": rng.integers(0, 2, n).tolist(),
        "day_of_week": rng.choice(
            ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"], n
        ).tolist(),
        "will_rain": rng.integers(0, 2, n).tolist(),
    }
    return pd.DataFrame(data)


class TestRainClassifier:
    """Tests para RainClassifier."""

    def test_prepare_features_creates_pipeline(self, sample_config) -> None:
        """Verificar que el pipeline tiene pasos 'preprocessor' y 'classifier'."""
        classifier = RainClassifier(config=sample_config, spark=None)
        pipeline = classifier.prepare_features()

        assert "preprocessor" in pipeline.named_steps
        assert "classifier" in pipeline.named_steps

    def test_train_produces_predictions_of_0_or_1(self, sample_config) -> None:
        """Con datos sinteticos, verificar que las predicciones son subconjunto de {0, 1}."""
        df = _make_synthetic_df(sample_config)
        classifier = RainClassifier(config=sample_config, spark=None)
        classifier._train_df = df
        classifier._test_df = df.copy()

        classifier.prepare_features()
        classifier.train()

        all_features = sample_config.num_features + sample_config.cat_features
        predictions = classifier._pipeline.predict(df[all_features])

        assert set(predictions).issubset({0, 1})

    def test_train_populates_metrics(self, sample_config) -> None:
        """Despues de train(), _metrics debe tener f1, precision, recall y roc_auc."""
        df = _make_synthetic_df(sample_config)
        classifier = RainClassifier(config=sample_config, spark=None)
        classifier._train_df = df
        classifier._test_df = df.copy()

        classifier.prepare_features()
        classifier.train()

        assert "f1" in classifier._metrics
        assert "precision" in classifier._metrics
        assert "recall" in classifier._metrics
        assert "roc_auc" in classifier._metrics
        assert all(0.0 <= v <= 1.0 for v in classifier._metrics.values())
