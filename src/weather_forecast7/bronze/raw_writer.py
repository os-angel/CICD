"""Escritor de datos crudos en la capa Bronze.

Fase: 1 - Ingestion (Bronze)
Ver: PlanClima.md, seccion 1.2

Notas criticas de tipos:
- record_count debe ser BIGINT en DDL (pandas infiere int64 -> LongType).
- ingestion_timestamp debe ser datetime nativo, NO string con isoformat().
- SIEMPRE pasar schema=StructType(...) explicito a spark.createDataFrame.
- NUNCA usar .cache() ni .persist() (no soportado en Serverless v4).
"""
import json
from datetime import datetime, timezone

from loguru import logger
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from weather_forecast7.config import ProjectConfig

_BRONZE_SCHEMA = StructType(
    [
        StructField("ingestion_timestamp", TimestampType(), nullable=False),
        StructField("raw_json", StringType(), nullable=False),
        StructField("city_name", StringType(), nullable=False),
        StructField("record_count", LongType(), nullable=False),
    ]
)


class BronzeWriter:
    """Persiste JSON crudos de OpenWeather en la tabla Delta bronze_weather.

    Columnas: ingestion_timestamp (TIMESTAMP), raw_json (STRING),
              city_name (STRING), record_count (BIGINT).
    CDF habilitado desde la creacion de la tabla.

    Fase: 1 - Ingestion (Bronze)
    Ver: PlanClima.md, seccion 1.2
    """

    def __init__(self, config: ProjectConfig, spark) -> None:
        """Inicializar con configuracion del proyecto y sesion de Spark.

        Args:
            config: Configuracion cargada desde project_config.yml.
            spark: SparkSession activa (DatabricksSession en cluster, SparkSession local).
        """
        self._config = config
        self._spark = spark

    def _ensure_table_with_cdf(self) -> None:
        """Crear el schema y la tabla bronze_weather con CDF habilitado si no existen."""
        self._spark.sql(
            f"CREATE SCHEMA IF NOT EXISTS "
            f"{self._config.catalog_name}.{self._config.bronze_schema_name}"
        )
        self._spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {self._config.bronze_table} (
                ingestion_timestamp TIMESTAMP NOT NULL,
                raw_json            STRING    NOT NULL,
                city_name           STRING    NOT NULL,
                record_count        BIGINT    NOT NULL
            )
            TBLPROPERTIES (delta.enableChangeDataFeed = true)
        """)
        logger.debug(f"Tabla Bronze verificada: {self._config.bronze_table}")

    def write_raw(self, raw_data: dict, location_name: str) -> None:
        """Persistir el JSON crudo de una ciudad en Bronze.

        1. Llama a _ensure_table_with_cdf().
        2. Extrae city_name, record_count, ingestion_timestamp = datetime.now(timezone.utc).
        3. spark.createDataFrame([row], schema=StructType(...)).write.mode("append").saveAsTable().

        Args:
            raw_data: JSON crudo retornado por OpenWeatherClient.fetch_forecast().
            location_name: Nombre canonico de la ciudad segun config.locations.
        """
        self._ensure_table_with_cdf()

        row = {
            "ingestion_timestamp": datetime.now(timezone.utc),
            "raw_json": json.dumps(raw_data),
            "city_name": location_name,
            "record_count": int(len(raw_data.get("list", []))),
        }

        (
            self._spark.createDataFrame([row], schema=_BRONZE_SCHEMA)
            .write.mode("append")
            .saveAsTable(self._config.bronze_table)
        )
        logger.info(f"Bronze: {location_name} -> {row['record_count']} periodos escritos")
