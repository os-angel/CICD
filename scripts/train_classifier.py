"""Entry point del job train_models - tarea train_classifier.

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
from weather_forecast7.models.rain_classifier import RainClassifier  # noqa: E402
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

classifier = RainClassifier(config=config, spark=spark_session)

# %% [Cargar datos]
classifier.load_data()

# %% [EDA]
import matplotlib.pyplot as plt  # noqa: E402

fig, axes = plt.subplots(1, 2, figsize=(12, 4))
classifier._train_df["will_rain"].value_counts().plot(  # noqa: SLF001
    kind="bar", ax=axes[0], title="Distribucion will_rain (train)"
)
classifier._train_df["rain_3h"].hist(bins=30, ax=axes[1])  # noqa: SLF001
axes[1].set_title("Distribucion rain_3h")
plt.tight_layout()
plt.show()

# %% [Entrenar]
classifier.prepare_features()
classifier.train()

# %% [Registrar en MLflow]
tags = {"git_sha": args.git_sha, "branch": args.branch, "job_run_id": args.job_run_id}
uri = classifier.log_model(tags=tags)

# %% [Comparar y registrar en UC]
new_f1 = classifier._metrics["f1"]  # noqa: SLF001
updated = classifier.model_improved(new_f1)

if updated:
    classifier.register_model(uri)
    value = "1"
else:
    value = "0"

if dbutils is not None:
    dbutils.jobs.taskValues.set(key="classifier_updated", value=value)
