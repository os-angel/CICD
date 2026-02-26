"""EDA de la capa Bronze.

Ejecutar celda por celda en VS Code con la extension de Databricks (Databricks Connect).
Usar despues de correr el job ingestion_bronze para verificar que la ingesta escribio correctamente.
"""
# %% [Setup]
from pathlib import Path

_ROOT = Path(__file__).parent.parent
# Asegurarse de que _ROOT apunta a la raiz del proyecto (donde esta project_config.yml)

from weather_forecast7.config import ProjectConfig  # noqa: E402

config = ProjectConfig.from_yaml(_ROOT / "project_config.yml", env="dev")

try:
    from databricks.connect import DatabricksSession

    spark = DatabricksSession.builder.profile("prueba").getOrCreate()
except Exception:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

try:
    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)
except Exception:
    dbutils = None

# Implementar en Fase 1
raise NotImplementedError("Pendiente - Fase 1")

# %% [Schema de bronze_weather]
# Verificar que la tabla existe y tiene el schema correcto:
# ingestion_timestamp TIMESTAMP, raw_json STRING, city_name STRING, record_count BIGINT
raise NotImplementedError("Pendiente - Fase 1")

# %% [Conteo de registros por ciudad]
# spark.table(config.bronze_table).groupBy("city_name").count().show()
raise NotImplementedError("Pendiente - Fase 1")

# %% [Rango de fechas]
# Verificar min/max de ingestion_timestamp
raise NotImplementedError("Pendiente - Fase 1")

# %% [Ejemplo de JSON crudo]
# Mostrar un raw_json de muestra para verificar estructura de OpenWeather
raise NotImplementedError("Pendiente - Fase 1")
