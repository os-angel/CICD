"""Tests para FeatureEngineer.

Fase: 3 - Feature Engineering (Gold)
"""
import pytest

from weather_forecast7.gold.feature_engineer import FeatureEngineer


class TestFeatureEngineer:
    """Tests para FeatureEngineer."""

    def test_init_sets_correct_table_names(self, sample_config) -> None:
        """Verificar los nombres completos de las tablas despues de __init__."""
        engineer = FeatureEngineer(config=sample_config, spark=None)

        assert engineer._config.fact_weather_table == (
            "mlops_dev.weather_forecast_silver.fact_weather"
        )
        assert engineer._config.dim_city_table == (
            "mlops_dev.weather_forecast_silver.dim_city"
        )
        assert engineer._config.dim_weather_main_table == (
            "mlops_dev.weather_forecast_silver.dim_weather_main"
        )
        assert engineer._config.dim_weather_description_table == (
            "mlops_dev.weather_forecast_silver.dim_weather_description"
        )
        assert engineer._config.gold_table == (
            "mlops_dev.weather_forecast_gold.gold_weather"
        )
        assert engineer._config.train_classifier_table == (
            "mlops_dev.weather_forecast_gold.train_set_classifier"
        )
        assert engineer._config.test_classifier_table == (
            "mlops_dev.weather_forecast_gold.test_set_classifier"
        )
        assert engineer._config.train_regressor_table == (
            "mlops_dev.weather_forecast_gold.train_set_regressor"
        )
        assert engineer._config.test_regressor_table == (
            "mlops_dev.weather_forecast_gold.test_set_regressor"
        )

    @pytest.mark.ci_exclude
    def test_build_features_reads_star_schema_tables(self, sample_config) -> None:
        """Verificar que build_features lee las 4 tablas del star schema.

        Requiere SparkSession real con Databricks Connect.
        Ejecutar manualmente: uv run pytest -m ci_exclude -k test_build_features
        """
        from databricks.connect import DatabricksSession

        spark = DatabricksSession.builder.getOrCreate()
        engineer = FeatureEngineer(config=sample_config, spark=spark)
        engineer.build_features()

        gold_df = spark.table(sample_config.gold_table)
        expected_cols = (
            sample_config.num_features
            + sample_config.cat_features
            + [sample_config.target_classifier, sample_config.target_regressor]
        )
        for col in expected_cols:
            assert col in gold_df.columns, f"Columna '{col}' ausente en gold_weather"

        assert spark.table(sample_config.train_classifier_table).count() > 0
        assert spark.table(sample_config.test_classifier_table).count() > 0
        assert spark.table(sample_config.train_regressor_table).count() > 0
        assert spark.table(sample_config.test_regressor_table).count() > 0
