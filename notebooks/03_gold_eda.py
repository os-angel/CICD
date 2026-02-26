"""EDA de la capa Gold y test de serving endpoints.

Ejecutar celda por celda en VS Code con Databricks Connect.
Usar despues de correr build_gold (y con endpoints en estado READY para la seccion de serving).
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

try:
    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)
except Exception:
    dbutils = None

# Implementar en Fase 3
raise NotImplementedError("Pendiente - Fase 3")

# %% [Estadisticas de gold_weather]
# Schema, conteo, estadisticas descriptivas de features numericas
raise NotImplementedError("Pendiente - Fase 3")

# %% [Distribucion de targets]
# Histograma de will_rain, distribucion de next_temp
raise NotImplementedError("Pendiente - Fase 3")

# %% [Rolling features]
# Verificar temp_rolling_avg_12h, humidity_rolling_avg_12h, rain_cumulative_12h
raise NotImplementedError("Pendiente - Fase 3")

# %% [Verificacion de splits]
# Conteo de train/test por clasificador y regresor, verificar punto de corte cronologico
raise NotImplementedError("Pendiente - Fase 3")

# %% [Test de serving endpoints]
# Enviar 20 muestras reales a cada endpoint y mostrar prediccion vs real con graficas
raise NotImplementedError("Pendiente - Fase 4")
