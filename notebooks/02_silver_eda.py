"""EDA de la capa Silver (star schema).

Ejecutar celda por celda en VS Code con Databricks Connect.
Usar despues de correr el job transform_silver.
"""
# %% [Setup]
from pathlib import Path

_ROOT = Path(__file__).parent.parent

from weather_forecast7.config import ProjectConfig  # noqa: E402

config = ProjectConfig.from_yaml(_ROOT / "project_config.yml", env="dev")

try:
    from databricks.connect import DatabricksSession

    spark = DatabricksSession.builder.profile("prueba").getOrCreate()
except Exception:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()

# Implementar en Fase 2
raise NotImplementedError("Pendiente - Fase 2")

# %% [Schema y conteos de las 4 tablas Silver]
# dim_city, dim_weather_main, dim_weather_description, fact_weather
raise NotImplementedError("Pendiente - Fase 2")

# %% [Muestras de dimensiones]
# spark.table(config.dim_city_table).show()
# spark.table(config.dim_weather_main_table).show()
raise NotImplementedError("Pendiente - Fase 2")

# %% [Integridad referencial]
# Verificar que todas las city_id en fact_weather existen en dim_city
raise NotImplementedError("Pendiente - Fase 2")

# %% [Distribucion de categorias de clima]
# Conteo por weather_main, graficas de temperatura y humedad promedio por ciudad y hora
raise NotImplementedError("Pendiente - Fase 2")
