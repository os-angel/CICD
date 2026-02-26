"""Entry point del job transform_silver.

Lee Bronze completo y actualiza el star schema Silver (4 tablas).

Fase: 2 - Transformacion Silver
"""
import argparse
from pathlib import Path

from loguru import logger

from weather_forecast7.config import ProjectConfig
from weather_forecast7.silver.transformer import SilverTransformer
from weather_forecast7.utils import is_databricks


def main() -> None:
    """Entry point del job transform_silver."""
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

    logger.info(f"Iniciando transformacion Silver (env={args.env})")
    transformer = SilverTransformer(config=config, spark=spark_session)
    transformer.transform()
    logger.info("Transformacion Silver completada.")


if __name__ == "__main__":
    main()
