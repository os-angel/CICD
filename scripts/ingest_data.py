"""Entry point del job ingestion_bronze.

Itera las 6 ciudades del config, llama a OpenWeather y escribe en Bronze.
Una ejecucion escribe 6 filas (una por ciudad).

Fase: 1 - Ingestion (Bronze)
"""
import argparse
import os
from pathlib import Path

from loguru import logger

from weather_forecast7.bronze.raw_writer import BronzeWriter
from weather_forecast7.config import ProjectConfig
from weather_forecast7.ingestion.openweather_client import OpenWeatherClient
from weather_forecast7.utils import is_databricks


def main() -> None:
    """Entry point del job ingestion_bronze."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
    parser.add_argument("--root_path", required=True)
    args, _ = parser.parse_known_args()

    try:
        _root = Path(__file__).resolve().parent.parent
    except NameError:
        _root = Path(args.root_path) / "files"

    config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)

    try:
        from pyspark.dbutils import DBUtils

        dbutils = DBUtils(spark)  # noqa: F821
    except Exception:
        dbutils = None

    if is_databricks() and dbutils is not None:
        api_key = dbutils.secrets.get(scope="weather", key="openweather_api_key")
    else:
        api_key = os.environ.get("OPENWEATHER_API_KEY")
        if not api_key:
            raise ValueError("OPENWEATHER_API_KEY no esta definida en el entorno local.")

    if is_databricks():
        from databricks.connect import DatabricksSession

        spark_session = DatabricksSession.builder.getOrCreate()
    else:
        from pyspark.sql import SparkSession

        spark_session = SparkSession.builder.getOrCreate()  # noqa: F841

    writer = BronzeWriter(config=config, spark=spark_session)

    logger.info(f"Iniciando ingestion para {len(config.locations)} ciudades (env={args.env})")
    for location in config.locations:
        client = OpenWeatherClient(api_key=api_key, lat=location.lat, lon=location.lon)
        raw_data = client.fetch_forecast()
        writer.write_raw(raw_data=raw_data, location_name=location.name)

    logger.info("Ingestion completada.")


if __name__ == "__main__":
    main()
