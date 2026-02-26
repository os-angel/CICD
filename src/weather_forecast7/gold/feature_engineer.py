"""Feature engineering Silver -> Gold.

Fase: 3 - Feature Engineering (Gold)
Ver: PlanClima.md, seccion 3.1

Notas criticas:
- Split cronologico (no aleatorio) para evitar data leakage.
  Percentil 80 de forecast_dt como punto de corte.
- Rolling window: 4 periodos de 3h = 12h (rowsBetween(-3, 0)).
- will_rain: lead de rain_3h del SIGUIENTE periodo (1 si > 0, 0 en caso contrario).
- next_temp: lead de temp del SIGUIENTE periodo. Filas sin siguiente se eliminan.
- Targets y features se separan en 4 tablas de splits en overwrite.
- Nunca usar .cache() ni .persist() (no soportado en Serverless v4).
"""
from __future__ import annotations

from loguru import logger
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
from pyspark.sql.window import Window

from weather_forecast7.config import ProjectConfig


class FeatureEngineer:
    """Une el star schema Silver y genera todas las features para los modelos de ML.

    Escribe gold_weather en overwrite y los 4 splits cronologicos:
    train_set_classifier, test_set_classifier, train_set_regressor, test_set_regressor.

    Fase: 3 - Feature Engineering (Gold)
    Ver: PlanClima.md, seccion 3.1
    """

    def __init__(self, config: ProjectConfig, spark) -> None:
        """Inicializar con configuracion y sesion de Spark.

        Args:
            config: Configuracion cargada desde project_config.yml.
            spark: SparkSession activa.
        """
        self._config = config
        self._spark = spark

    def _ensure_gold_schema(self) -> None:
        """Crear el schema Gold si no existe."""
        self._spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS "
            f"{self._config.catalog_name}.{self._config.gold_schema_name}"
        )
        logger.debug("Schema Gold verificado.")

    def build_features(self) -> None:
        """Ejecutar el pipeline completo de feature engineering.

        1. JOIN de fact_weather con dim_city, dim_weather_main, dim_weather_description.
        2. Features temporales (Window por city_name, ordenado por forecast_dt):
           hour, month, day_of_week (EEEE), is_night (0/1).
        3. Features meteorologicas derivadas:
           temp_range, feels_like_diff, humidity_pressure_ratio, is_windy,
           wind_direction_cat (N/NE/E/SE/S/SW/W/NW desde wind_deg).
        4. Rolling features (Window 4 periodos = 12h):
           temp_rolling_avg_12h, humidity_rolling_avg_12h, rain_cumulative_12h.
        5. Targets con lead sobre la siguiente fila por ciudad:
           will_rain = 1 si rain_3h del SIGUIENTE periodo > 0.
           next_temp = temp del SIGUIENTE periodo.
        6. Eliminar ultimas filas por ciudad (sin periodo siguiente).
        7. Escribir gold_weather en overwrite.
        8. Split cronologico 80/20: percentil 80 de forecast_dt como corte.
           Escribir 4 tablas de split en overwrite.
        """
        logger.info("Iniciando feature engineering Silver -> Gold.")
        self._ensure_gold_schema()

        # 1. Leer y unir star schema
        fact = self._spark.table(self._config.fact_weather_table)
        dim_city = self._spark.table(self._config.dim_city_table)
        dim_main = self._spark.table(self._config.dim_weather_main_table)
        dim_desc = self._spark.table(self._config.dim_weather_description_table)

        df = (
            fact
            .join(dim_city.select("city_id", "city_name"), "city_id", "inner")
            .join(dim_main.select("weather_main_id", "weather_main"), "weather_main_id", "inner")
            .join(
                dim_desc.select("weather_description_id", "weather_description"),
                "weather_description_id",
                "inner",
            )
        )

        window_city = Window.partitionBy("city_name").orderBy("forecast_dt")
        window_rolling = Window.partitionBy("city_name").orderBy("forecast_dt").rowsBetween(-3, 0)

        # 2. Features temporales
        df = (
            df
            .withColumn("hour", F.hour("forecast_dt").cast("long"))
            .withColumn("month", F.month("forecast_dt").cast("long"))
            .withColumn("day_of_week", F.date_format("forecast_dt", "EEEE"))
            .withColumn(
                "is_night",
                F.when((F.hour("forecast_dt") < 6) | (F.hour("forecast_dt") >= 20), 1).otherwise(0),
            )
        )

        # 3. Features meteorologicas derivadas
        df = (
            df
            .withColumn("temp_range", F.col("temp_max") - F.col("temp_min"))
            .withColumn("feels_like_diff", F.col("temp") - F.col("feels_like"))
            .withColumn("humidity_pressure_ratio", F.col("humidity") / F.col("pressure"))
            .withColumn("is_windy", F.when(F.col("wind_speed") > 10, 1).otherwise(0))
            .withColumn(
                "wind_direction_cat",
                F.when((F.col("wind_deg") < 22.5) | (F.col("wind_deg") >= 337.5), "N")
                .when((F.col("wind_deg") >= 22.5) & (F.col("wind_deg") < 67.5), "NE")
                .when((F.col("wind_deg") >= 67.5) & (F.col("wind_deg") < 112.5), "E")
                .when((F.col("wind_deg") >= 112.5) & (F.col("wind_deg") < 157.5), "SE")
                .when((F.col("wind_deg") >= 157.5) & (F.col("wind_deg") < 202.5), "S")
                .when((F.col("wind_deg") >= 202.5) & (F.col("wind_deg") < 247.5), "SW")
                .when((F.col("wind_deg") >= 247.5) & (F.col("wind_deg") < 292.5), "W")
                .otherwise("NW"),
            )
        )

        # 4. Rolling features (4 periodos = 12h)
        df = (
            df
            .withColumn("temp_rolling_avg_12h", F.avg("temp").over(window_rolling))
            .withColumn("humidity_rolling_avg_12h", F.avg("humidity").over(window_rolling))
            .withColumn("rain_cumulative_12h", F.sum("rain_3h").over(window_rolling))
        )

        # 5. Targets (lead al periodo siguiente)
        df = (
            df
            .withColumn(
                "will_rain",
                F.when(F.lead("rain_3h").over(window_city) > 0, 1).otherwise(0),
            )
            .withColumn("next_temp", F.lead("temp").over(window_city))
        )

        # 6. Eliminar ultimas filas sin periodo siguiente
        df = df.filter(F.col("next_temp").isNotNull())

        # 7. Escribir gold_weather en overwrite
        gold_cols = (
            ["forecast_dt", "city_name"]
            + self._config.num_features
            + self._config.cat_features
            + [self._config.target_classifier, self._config.target_regressor, "ingestion_timestamp"]
        )
        gold_df = df.select(*gold_cols)
        gold_df.write.mode("overwrite").saveAsTable(self._config.gold_table)
        logger.info(f"gold_weather escrita: {self._config.gold_table}")

        # 8. Split cronologico 80/20 por percentil de forecast_dt
        split_dt = (
            gold_df.select(
                F.from_unixtime(
                    F.percentile_approx(F.unix_timestamp("forecast_dt"), 0.8)
                )
                .cast(TimestampType())
                .alias("split_dt")
            )
            .collect()[0]["split_dt"]
        )
        logger.info(f"Punto de corte cronologico: {split_dt}")

        feature_cols = self._config.num_features + self._config.cat_features

        # Splits para clasificador
        clf_cols = feature_cols + [self._config.target_classifier]
        (
            gold_df.filter(F.col("forecast_dt") <= split_dt)
            .select(*clf_cols)
            .write.mode("overwrite")
            .saveAsTable(self._config.train_classifier_table)
        )
        (
            gold_df.filter(F.col("forecast_dt") > split_dt)
            .select(*clf_cols)
            .write.mode("overwrite")
            .saveAsTable(self._config.test_classifier_table)
        )
        logger.info("Splits del clasificador escritos.")

        # Splits para regresor
        reg_cols = feature_cols + [self._config.target_regressor]
        (
            gold_df.filter(F.col("forecast_dt") <= split_dt)
            .select(*reg_cols)
            .write.mode("overwrite")
            .saveAsTable(self._config.train_regressor_table)
        )
        (
            gold_df.filter(F.col("forecast_dt") > split_dt)
            .select(*reg_cols)
            .write.mode("overwrite")
            .saveAsTable(self._config.test_regressor_table)
        )
        logger.info("Splits del regresor escritos.")

        logger.info("Feature engineering Gold completado.")
