"""Regresor LightGBM para prediccion de temperatura.

Fase: 4 - Entrenamiento de modelos
Ver: PlanClima.md, seccion 4.2

CRITICO: Modelos y Serving (ModelServing) deben implementarse juntos antes de
ejecutar el job train_models. El DAG ejecuta deploy_regressor inmediatamente
si el modelo mejora. Ver PlanClima.md, seccion 4.0.

Patrones criticos MLflow >= 3.1: identicos a rain_classifier.py.
Quality gate: nuevo_rmse <= rmse_anterior (menor es mejor).
"""
from __future__ import annotations

import math

import mlflow
import mlflow.models
import mlflow.sklearn
from lightgbm import LGBMRegressor
from loguru import logger
from mlflow import MlflowClient
from sklearn.compose import ColumnTransformer
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OrdinalEncoder

from weather_forecast7.config import ProjectConfig


class TempRegressor:
    """Regresor LightGBM: predice la temperatura del proximo periodo de 3h.

    Pipeline sklearn: OrdinalEncoder para categoricas + LGBMRegressor.
    Quality gate: RMSE <= modelo anterior con alias 'latest-model' (menor es mejor).
    Registra en Unity Catalog y asigna alias 'latest-model' si mejora.

    Fase: 4 - Entrenamiento de modelos
    Ver: PlanClima.md, seccion 4.2
    """

    def __init__(self, config: ProjectConfig, spark) -> None:
        """Inicializar con configuracion y sesion de Spark.

        Args:
            config: Configuracion cargada desde project_config.yml.
            spark: SparkSession activa.
        """
        self._config = config
        self._spark = spark
        self._train_df = None
        self._test_df = None
        self._pipeline: Pipeline | None = None
        self._metrics: dict = {}

    def load_data(self) -> None:
        """Leer train_set_regressor y test_set_regressor desde Gold."""
        self._train_df = self._spark.table(self._config.train_regressor_table).toPandas()
        self._test_df = self._spark.table(self._config.test_regressor_table).toPandas()
        logger.info(
            f"Datos regresor cargados: train={len(self._train_df)}, test={len(self._test_df)}"
        )

    def prepare_features(self) -> Pipeline:
        """Construir el pipeline sklearn (preprocessor + regressor).

        Returns:
            Pipeline con pasos 'preprocessor' (OrdinalEncoder) y 'regressor' (LGBMRegressor).
        """
        preprocessor = ColumnTransformer(
            transformers=[
                (
                    "cat",
                    OrdinalEncoder(
                        handle_unknown="use_encoded_value",
                        unknown_value=-1,
                    ),
                    self._config.cat_features,
                ),
            ],
            remainder="passthrough",
        )

        pipeline = Pipeline(
            [
                ("preprocessor", preprocessor),
                (
                    "regressor",
                    LGBMRegressor(
                        learning_rate=self._config.regressor_params.learning_rate,
                        n_estimators=self._config.regressor_params.n_estimators,
                        max_depth=self._config.regressor_params.max_depth,
                        random_state=42,
                        verbose=-1,
                    ),
                ),
            ]
        )

        self._pipeline = pipeline
        return pipeline

    def train(self) -> None:
        """Ajustar el pipeline sobre el train set y calcular metricas en test set.

        Metricas: RMSE, MAE, R2.
        """
        if self._pipeline is None:
            self.prepare_features()

        all_features = self._config.num_features + self._config.cat_features
        target = self._config.target_regressor

        X_train = self._train_df[all_features]
        y_train = self._train_df[target]
        X_test = self._test_df[all_features]
        y_test = self._test_df[target]

        self._pipeline.fit(X_train, y_train)

        y_pred = self._pipeline.predict(X_test)

        self._metrics = {
            "rmse": float(math.sqrt(mean_squared_error(y_test, y_pred))),
            "mae": float(mean_absolute_error(y_test, y_pred)),
            "r2": float(r2_score(y_test, y_pred)),
        }
        logger.info(f"Metricas regresor: {self._metrics}")

    def log_model(self, tags: dict | None = None) -> str:
        """Registrar el run en MLflow con firma del modelo.

        Args:
            tags: Etiquetas adicionales del run (ej. git_sha, branch, job_run_id).

        Returns:
            URI del artefacto del modelo en MLflow.
        """
        mlflow.set_experiment(self._config.experiment_name_regressor)

        all_features = self._config.num_features + self._config.cat_features
        X_sample = self._train_df[all_features].head(5)
        y_sample = self._pipeline.predict(X_sample)
        signature = mlflow.models.infer_signature(X_sample, y_sample)

        with mlflow.start_run() as run:
            if tags:
                mlflow.set_tags(tags)
            mlflow.log_metrics(self._metrics)
            mlflow.log_params(
                {
                    "learning_rate": self._config.regressor_params.learning_rate,
                    "n_estimators": self._config.regressor_params.n_estimators,
                    "max_depth": self._config.regressor_params.max_depth,
                }
            )
            model_info = mlflow.sklearn.log_model(
                sk_model=self._pipeline,
                artifact_path="temp_regressor",
                signature=signature,
            )
            run_id = run.info.run_id

        logger.info(f"Run MLflow regresor: {run_id}")
        return model_info.model_uri

    def model_improved(self, new_rmse: float) -> bool:
        """Comparar el RMSE nuevo con la version 'latest-model' anterior en Unity Catalog.

        El quality gate es: nuevo_rmse <= rmse_anterior (menor es mejor).
        Patron correcto para MLflow >= 3.1: iterar search_model_versions y
        llamar get_model_version(name, version) individualmente para obtener aliases.

        Args:
            new_rmse: RMSE del modelo recien entrenado.

        Returns:
            True si el nuevo modelo supera al anterior (o no hay modelo previo).
        """
        client = MlflowClient()
        model_name = self._config.regressor_model_name

        try:
            versions = client.search_model_versions(f"name='{model_name}'")
            for v in versions:
                full_v = client.get_model_version(name=model_name, version=v.version)
                raw = full_v.aliases
                aliases = (raw() if callable(raw) else raw) or []
                if "latest-model" in aliases:
                    prev_metrics = client.get_run(full_v.run_id).data.metrics
                    prev_rmse = prev_metrics.get("rmse", float("inf"))
                    logger.info(f"RMSE anterior: {prev_rmse:.4f} | RMSE nuevo: {new_rmse:.4f}")
                    return new_rmse <= prev_rmse
        except Exception as e:
            logger.warning(f"No se pudo comparar con modelo anterior: {e}")

        logger.info("Sin modelo previo con alias 'latest-model'. Registrando como primero.")
        return True

    def register_model(self, uri: str) -> None:
        """Registrar el modelo en Unity Catalog y asignar alias 'latest-model'.

        Args:
            uri: URI del artefacto retornado por log_model().
        """
        client = MlflowClient()
        model_name = self._config.regressor_model_name

        result = mlflow.register_model(uri, model_name)
        client.set_registered_model_alias(model_name, "latest-model", result.version)
        logger.info(f"Regresor registrado: {model_name} v{result.version} [latest-model]")
