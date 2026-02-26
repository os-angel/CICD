"""Entry point del job build_gold.

Genera gold_weather con todas las features y los 4 splits de entrenamiento/test.

Fase: 3 - Feature Engineering (Gold)
"""
import argparse
from pathlib import Path

from loguru import logger

from weather_forecast7.config import ProjectConfig
from weather_forecast7.gold.feature_engineer import FeatureEngineer
from weather_forecast7.utils import is_databricks


def main() -> None:
    """Entry point del job build_gold."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
    parser.add_argument("--root_path", required=True)
    args, _ = parser.parse_known_args()

    try:
        _root = Path(__file__).resolve().parent.parent
    except NameError:
        _root = Path(args.root_path) / "files"

    config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)

    if is_databricks():
        from databricks.connect import DatabricksSession

        spark_session = DatabricksSession.builder.getOrCreate()
    else:
        from pyspark.sql import SparkSession

        spark_session = SparkSession.builder.getOrCreate()

    logger.info(f"Iniciando feature engineering Gold (env={args.env})")
    engineer = FeatureEngineer(config=config, spark=spark_session)
    engineer.build_features()
    logger.info("Feature engineering Gold completado.")


if __name__ == "__main__":
    main()
