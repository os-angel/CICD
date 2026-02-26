"""Transformacion Bronze -> Silver con star schema.

Fase: 2 - Transformacion Silver
Ver: PlanClima.md, seccion 2.1

Notas criticas:
- Silver lee Bronze con spark.read.format("delta").table(...) SIN CDF.
  CREATE TABLE IF NOT EXISTS crea la version 0 como DDL sin datos.
  readChangeFeed=True desde version 0 falla porque no hay datos CDF en v0.
- IDs de dimensiones son secuenciales BIGINT, NO CRC32.
- Usar DOUBLE (no FLOAT) en DDL. Usar BIGINT (no INT) en DDL.
- IDs calculados con row_number() deben tener .cast("long") explicito.
- wind_gust: float(wind["gust"]) if "gust" in wind else None.
- SIEMPRE pasar schema=StructType(...) a spark.createDataFrame.
- NUNCA usar .cache() ni .persist() (no soportado en Serverless v4).
"""
from __future__ import annotations

import json

from loguru import logger
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

from weather_forecast7.config import ProjectConfig

_FLAT_SCHEMA = StructType(
    [
        StructField("forecast_dt", LongType(), nullable=False),
        StructField("city_name", StringType(), nullable=False),
        StructField("department", StringType(), nullable=False),
        StructField("weather_main", StringType(), nullable=False),
        StructField("weather_description", StringType(), nullable=False),
        StructField("temp", DoubleType(), nullable=False),
        StructField("feels_like", DoubleType(), nullable=False),
        StructField("temp_min", DoubleType(), nullable=False),
        StructField("temp_max", DoubleType(), nullable=False),
        StructField("humidity", LongType(), nullable=False),
        StructField("pressure", LongType(), nullable=False),
        StructField("cloud_coverage", LongType(), nullable=False),
        StructField("wind_speed", DoubleType(), nullable=False),
        StructField("wind_deg", LongType(), nullable=False),
        StructField("wind_gust", DoubleType(), nullable=True),
        StructField("pop", DoubleType(), nullable=False),
        StructField("rain_3h", DoubleType(), nullable=False),
        StructField("ingestion_timestamp", TimestampType(), nullable=False),
    ]
)

_DIM_CITY_SCHEMA = StructType(
    [
        StructField("city_id", LongType(), nullable=False),
        StructField("city_name", StringType(), nullable=False),
        StructField("city_lat", DoubleType(), nullable=False),
        StructField("city_lon", DoubleType(), nullable=False),
        StructField("department", StringType(), nullable=False),
    ]
)

_DIM_WEATHER_MAIN_SCHEMA = StructType(
    [
        StructField("weather_main_id", LongType(), nullable=False),
        StructField("weather_main", StringType(), nullable=False),
    ]
)

_DIM_WEATHER_DESC_SCHEMA = StructType(
    [
        StructField("weather_description_id", LongType(), nullable=False),
        StructField("weather_description", StringType(), nullable=False),
        StructField("weather_main_id", LongType(), nullable=False),
    ]
)


class SilverTransformer:
    """Transforma JSON crudos de Bronze en un star schema Silver de 4 tablas Delta.

    Tablas: dim_city, dim_weather_main, dim_weather_description, fact_weather.
    Solo fact_weather tiene CDF habilitado.

    Fase: 2 - Transformacion Silver
    Ver: PlanClima.md, seccion 2.1
    """

    def __init__(self, config: ProjectConfig, spark) -> None:
        """Inicializar con configuracion y sesion de Spark."""
        self._config = config
        self._spark = spark

    def flatten_forecast(
        self,
        raw_json: str,
        ingestion_timestamp,
        city_name: str,
        department: str,
    ) -> list[dict]:
        """Aplanar un JSON completo de OpenWeather a lista de registros por periodo de 3h.

        Cada item de raw_json["list"] produce un dict con todos los campos del FLAT_SCHEMA.
        rain_3h = rain.get("3h", 0.0).
        wind_gust: float(wind["gust"]) if "gust" in wind else None.

        Args:
            raw_json: String JSON almacenado en Bronze.
            ingestion_timestamp: Timestamp de la ingesta de Bronze.
            city_name: Nombre canonico de la ciudad.
            department: Departamento de Guatemala.

        Returns:
            Lista de dicts, uno por periodo de 3 horas.
        """
        data = json.loads(raw_json) if isinstance(raw_json, str) else raw_json
        records = []
        for item in data.get("list", []):
            main = item.get("main", {})
            weather = item.get("weather", [{}])[0]
            wind = item.get("wind", {})
            clouds = item.get("clouds", {})
            rain = item.get("rain", {})
            records.append(
                {
                    "forecast_dt": int(item["dt"]),
                    "city_name": city_name,
                    "department": department,
                    "weather_main": str(weather.get("main", "")),
                    "weather_description": str(weather.get("description", "")),
                    "temp": float(main.get("temp", 0.0)),
                    "feels_like": float(main.get("feels_like", 0.0)),
                    "temp_min": float(main.get("temp_min", 0.0)),
                    "temp_max": float(main.get("temp_max", 0.0)),
                    "humidity": int(main.get("humidity", 0)),
                    "pressure": int(main.get("pressure", 0)),
                    "cloud_coverage": int(clouds.get("all", 0)),
                    "wind_speed": float(wind.get("speed", 0.0)),
                    "wind_deg": int(wind.get("deg", 0)),
                    "wind_gust": float(wind["gust"]) if "gust" in wind else None,
                    "pop": float(item.get("pop", 0.0)),
                    "rain_3h": float(rain.get("3h", 0.0)),
                    "ingestion_timestamp": ingestion_timestamp,
                }
            )
        return records

    def _ensure_tables(self) -> None:
        """Crear el schema Silver y las 4 tablas Delta si no existen."""
        self._spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS "
            f"{self._config.catalog_name}.{self._config.silver_schema_name}"
        )

        self._spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self._config.dim_city_table} (
                city_id     BIGINT NOT NULL,
                city_name   STRING NOT NULL,
                city_lat    DOUBLE NOT NULL,
                city_lon    DOUBLE NOT NULL,
                department  STRING NOT NULL
            )
        """)

        self._spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self._config.dim_weather_main_table} (
                weather_main_id  BIGINT NOT NULL,
                weather_main     STRING NOT NULL
            )
        """)

        self._spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self._config.dim_weather_description_table} (
                weather_description_id  BIGINT NOT NULL,
                weather_description     STRING NOT NULL,
                weather_main_id         BIGINT NOT NULL
            )
        """)

        self._spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self._config.fact_weather_table} (
                forecast_dt             TIMESTAMP NOT NULL,
                city_id                 BIGINT    NOT NULL,
                weather_main_id         BIGINT    NOT NULL,
                weather_description_id  BIGINT    NOT NULL,
                temp                    DOUBLE,
                feels_like              DOUBLE,
                temp_min                DOUBLE,
                temp_max                DOUBLE,
                humidity                BIGINT,
                pressure                BIGINT,
                cloud_coverage          BIGINT,
                wind_speed              DOUBLE,
                wind_deg                BIGINT,
                wind_gust               DOUBLE,
                pop                     DOUBLE,
                rain_3h                 DOUBLE,
                ingestion_timestamp     TIMESTAMP
            )
            TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)
        logger.debug("Tablas Silver verificadas.")

    def _merge_dim_city(self, flat_df) -> None:
        """MERGE de dim_city con IDs fijos por posicion en config.locations (base 1)."""
        city_rows = [
            {
                "city_id": int(i),
                "city_name": loc.name,
                "city_lat": float(loc.lat),
                "city_lon": float(loc.lon),
                "department": loc.department,
            }
            for i, loc in enumerate(self._config.locations, start=1)
        ]
        city_df = self._spark.createDataFrame(city_rows, schema=_DIM_CITY_SCHEMA)
        city_df.createOrReplaceTempView("_tmp_dim_city")
        self._spark.sql(f"""
            MERGE INTO {self._config.dim_city_table} AS t
            USING _tmp_dim_city AS s
            ON t.city_id = s.city_id
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.debug("dim_city actualizada.")

    def _merge_dim_weather_main(self, flat_df) -> None:
        """MERGE de dim_weather_main asignando IDs secuenciales a nuevas categorias."""
        max_row = (
            self._spark.table(self._config.dim_weather_main_table)
            .agg(F.max("weather_main_id").alias("max_id"))
            .collect()[0]
        )
        max_id = max_row["max_id"] if max_row["max_id"] is not None else 0

        existing = self._spark.table(self._config.dim_weather_main_table).select("weather_main")
        new_mains = (
            flat_df.select("weather_main")
            .distinct()
            .join(existing, "weather_main", "left_anti")
        )

        window = Window.orderBy("weather_main")
        new_mains = new_mains.withColumn(
            "weather_main_id",
            (F.row_number().over(window) + max_id).cast("long"),
        ).select("weather_main_id", "weather_main")

        new_mains.createOrReplaceTempView("_tmp_dim_weather_main")
        self._spark.sql(f"""
            MERGE INTO {self._config.dim_weather_main_table} AS t
            USING _tmp_dim_weather_main AS s
            ON t.weather_main = s.weather_main
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.debug("dim_weather_main actualizada.")

    def _merge_dim_weather_description(self, flat_df) -> None:
        """MERGE de dim_weather_description asignando IDs secuenciales a nuevas descripciones."""
        max_row = (
            self._spark.table(self._config.dim_weather_description_table)
            .agg(F.max("weather_description_id").alias("max_id"))
            .collect()[0]
        )
        max_id = max_row["max_id"] if max_row["max_id"] is not None else 0

        existing = self._spark.table(self._config.dim_weather_description_table).select(
            "weather_description"
        )
        dim_main = self._spark.table(self._config.dim_weather_main_table)

        new_descs = (
            flat_df.select("weather_description", "weather_main")
            .distinct()
            .join(existing, "weather_description", "left_anti")
            .join(dim_main.select("weather_main_id", "weather_main"), "weather_main", "inner")
            .drop("weather_main")
        )

        window = Window.orderBy("weather_description")
        new_descs = new_descs.withColumn(
            "weather_description_id",
            (F.row_number().over(window) + max_id).cast("long"),
        ).select("weather_description_id", "weather_description", "weather_main_id")

        new_descs.createOrReplaceTempView("_tmp_dim_weather_desc")
        self._spark.sql(f"""
            MERGE INTO {self._config.dim_weather_description_table} AS t
            USING _tmp_dim_weather_desc AS s
            ON t.weather_description = s.weather_description
            WHEN NOT MATCHED THEN INSERT *
        """)
        logger.debug("dim_weather_description actualizada.")

    def transform(self, starting_version: int = 0) -> None:
        """Orquestar la transformacion completa Bronze -> Silver.

        1. Leer Bronze completo con spark.read.format("delta").table(...).
        2. Flatten de cada fila usando department_map de config.locations.
        3. Convertir forecast_dt de Unix epoch a TIMESTAMP.
        4. Deduplicar por (forecast_dt, city_name) manteniendo el mas reciente.
        5. _ensure_tables().
        6. Merge dims con IDs secuenciales via row_number + max_id existente.
        7. Construir fact_df con city_id/weather_main_id/weather_description_id via JOIN.
        8. MERGE fact_weather por (forecast_dt, city_id).
        """
        logger.info("Iniciando transformacion Bronze -> Silver.")

        bronze_df = self._spark.read.format("delta").table(self._config.bronze_table)
        department_map = {loc.name: loc.department for loc in self._config.locations}

        all_records = []
        for row in bronze_df.collect():
            records = self.flatten_forecast(
                raw_json=row["raw_json"],
                ingestion_timestamp=row["ingestion_timestamp"],
                city_name=row["city_name"],
                department=department_map.get(row["city_name"], ""),
            )
            all_records.extend(records)

        if not all_records:
            logger.warning("Bronze vacio, no hay registros para transformar.")
            return

        flat_df = self._spark.createDataFrame(all_records, schema=_FLAT_SCHEMA)

        flat_df = flat_df.withColumn(
            "forecast_dt",
            F.from_unixtime("forecast_dt").cast(TimestampType()),
        )

        window_dedup = Window.partitionBy("forecast_dt", "city_name").orderBy(
            F.desc("ingestion_timestamp")
        )
        flat_df = (
            flat_df.withColumn("_rn", F.row_number().over(window_dedup))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )

        self._ensure_tables()
        self._merge_dim_city(flat_df)
        self._merge_dim_weather_main(flat_df)
        self._merge_dim_weather_description(flat_df)

        dim_city = self._spark.table(self._config.dim_city_table)
        dim_main = self._spark.table(self._config.dim_weather_main_table)
        dim_desc = self._spark.table(self._config.dim_weather_description_table)

        fact_df = (
            flat_df.join(dim_city.select("city_id", "city_name"), "city_name", "inner")
            .join(dim_main.select("weather_main_id", "weather_main"), "weather_main", "inner")
            .join(
                dim_desc.select("weather_description_id", "weather_description"),
                "weather_description",
                "inner",
            )
            .select(
                "forecast_dt",
                "city_id",
                "weather_main_id",
                "weather_description_id",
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
            )
        )

        fact_df.createOrReplaceTempView("_tmp_fact_weather")
        self._spark.sql(f"""
            MERGE INTO {self._config.fact_weather_table} AS t
            USING _tmp_fact_weather AS s
            ON t.forecast_dt = s.forecast_dt AND t.city_id = s.city_id
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

        logger.info("Transformacion Silver completada.")
