"""Entry point del job train_models - tarea train_regressor.

Tiene marcadores # %% para ejecucion celda por celda en VS Code con Databricks Connect.
Usa parse_known_args() para compatibilidad interactiva y como job.

Fase: 4 - Entrenamiento de modelos
"""
# %% [Setup]
import argparse
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
parser.add_argument("--root_path", required=True)
parser.add_argument("--git_sha", default="local")
parser.add_argument("--branch", default="main")
parser.add_argument("--job_run_id", default="0")
args, _ = parser.parse_known_args()

try:
    _root = Path(__file__).resolve().parent.parent
except NameError:
    _root = Path(args.root_path) / "files"

from weather_forecast7.config import ProjectConfig  # noqa: E402
from weather_forecast7.models.temp_regressor import TempRegressor  # noqa: E402
from weather_forecast7.utils import is_databricks  # noqa: E402

config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)

try:
    from pyspark.dbutils import DBUtils

    dbutils = DBUtils(spark)  # noqa: F821
except Exception:
    dbutils = None

if is_databricks():
    from databricks.connect import DatabricksSession

    spark_session = DatabricksSession.builder.getOrCreate()
else:
    from pyspark.sql import SparkSession

    spark_session = SparkSession.builder.getOrCreate()

import mlflow  # noqa: E402

mlflow.set_tracking_uri("databricks")

regressor = TempRegressor(config=config, spark=spark_session)

# %% [Cargar datos]
regressor.load_data()

# %% [EDA]
import matplotlib.pyplot as plt  # noqa: E402

fig, axes = plt.subplots(1, 1, figsize=(8, 4))
regressor._train_df["next_temp"].hist(bins=30, ax=axes)  # noqa: SLF001
axes.set_title("Distribucion next_temp (train)")
plt.tight_layout()
plt.show()

# %% [Entrenar]
regressor.prepare_features()
regressor.train()

# %% [Analisis de predicciones]
import numpy as np  # noqa: E402

all_features = config.num_features + config.cat_features
X_test = regressor._test_df[all_features]  # noqa: SLF001
y_test = regressor._test_df[config.target_regressor]  # noqa: SLF001
y_pred = regressor._pipeline.predict(X_test)  # noqa: SLF001
errors = y_test.values - y_pred

fig, axes = plt.subplots(1, 2, figsize=(12, 4))
axes[0].scatter(y_test, y_pred, alpha=0.3, s=10)
axes[0].plot([y_test.min(), y_test.max()], [y_test.min(), y_test.max()], "r--")
axes[0].set_xlabel("Real")
axes[0].set_ylabel("Predicho")
axes[0].set_title("Predicho vs Real (next_temp)")
axes[1].hist(errors, bins=30)
axes[1].set_title("Histograma de errores")
plt.tight_layout()
plt.show()

# %% [Registrar en MLflow]
tags = {"git_sha": args.git_sha, "branch": args.branch, "job_run_id": args.job_run_id}
uri = regressor.log_model(tags=tags)

# %% [Comparar y registrar en UC]
new_rmse = regressor._metrics["rmse"]  # noqa: SLF001
updated = regressor.model_improved(new_rmse)

if updated:
    regressor.register_model(uri)
    value = "1"
else:
    value = "0"

if dbutils is not None:
    dbutils.jobs.taskValues.set(key="regressor_updated", value=value)
