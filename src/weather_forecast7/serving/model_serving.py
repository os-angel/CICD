"""Deploy de endpoints de Databricks Model Serving.

Fase: 4 - Modelos + Serving (implementar juntos con RainClassifier y TempRegressor)
Ver: PlanClima.md, seccion 4.0 y funcion.md

CRITICO: Este modulo debe estar implementado antes de ejecutar el job train_models.
El DAG ejecuta deploy_classifier/deploy_regressor cuando el modelo mejora.
Si este archivo es un stub, el job fallara con NotImplementedError aunque el
training haya terminado con exito.

Patrones criticos para MLflow >= 3.1 en Unity Catalog:
- get_model_version_by_alias fue removido. No usarlo.
- search_model_versions no incluye aliases en UC. Llamar get_model_version(name, version)
  individualmente para obtener aliases.
- aliases puede ser callable: raw = v.aliases; aliases = (raw() if callable(raw) else raw) or []
- El operador en condition_task es EQUAL_TO (string), no ==.
- EndpointCoreConfigInput requiere name= en SDK >= 0.50.
"""
from __future__ import annotations

import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.serving import EndpointCoreConfigInput, ServedEntityInput
from loguru import logger
from mlflow import MlflowClient

from weather_forecast7.config import ProjectConfig


class ModelServing:
    """Despliega o actualiza endpoints de Databricks Model Serving.

    El nombre del endpoint se deriva del schema:
    - Clasificador: {schema_name.replace("_", "-")}-rain-classifier
    - Regresor:     {schema_name.replace("_", "-")}-temp-regressor

    Fase: 4 - Modelos + Serving
    Ver: PlanClima.md, funcion.md
    """

    def __init__(self, config: ProjectConfig, model_type: str) -> None:
        """Inicializar para un tipo de modelo especifico.

        Args:
            config: Configuracion cargada desde project_config.yml.
            model_type: 'classifier' o 'regressor'.
        """
        if model_type not in ("classifier", "regressor"):
            raise ValueError(
                f"model_type debe ser 'classifier' o 'regressor', no '{model_type}'"
            )

        self._config = config
        self._model_type = model_type
        schema_slug = config.gold_schema_name.replace("_", "-")

        if model_type == "classifier":
            self._endpoint_name = f"{schema_slug}-rain-classifier"
            self._model_name = config.classifier_model_name
        else:
            self._endpoint_name = f"{schema_slug}-temp-regressor"
            self._model_name = config.regressor_model_name

    def _get_latest_version(self) -> str:
        """Resolver el numero de version del modelo via alias 'latest-model'.

        Patron correcto (MLflow >= 3.1):
            versions = client.search_model_versions(f"name='{model_name}'")
            for v in versions:
                full_v = client.get_model_version(name=model_name, version=v.version)
                raw = full_v.aliases
                aliases = (raw() if callable(raw) else raw) or []
                if "latest-model" in aliases:
                    return full_v.version

        Returns:
            Numero de version como string.
        """
        client = MlflowClient()
        versions = client.search_model_versions(f"name='{self._model_name}'")
        for v in versions:
            full_v = client.get_model_version(name=self._model_name, version=v.version)
            raw = full_v.aliases
            aliases = (raw() if callable(raw) else raw) or []
            if "latest-model" in aliases:
                logger.info(f"Version con alias 'latest-model': {full_v.version}")
                return full_v.version

        raise ValueError(
            f"No hay version con alias 'latest-model' en el modelo '{self._model_name}'"
        )

    def _wait_endpoint_stable(self, w: WorkspaceClient) -> None:
        """Hacer polling cada 30s hasta que el endpoint este en NOT_UPDATING + READY.

        Evita ResourceConflict al intentar actualizar un endpoint en transicion.

        Args:
            w: WorkspaceClient de databricks-sdk.
        """
        max_attempts = 20
        for attempt in range(max_attempts):
            endpoint = w.serving_endpoints.get(self._endpoint_name)
            state = endpoint.state
            config_update = str(state.config_update)
            ready = str(state.ready)
            if "NOT_UPDATING" in config_update and "READY" in ready:
                logger.info(f"Endpoint '{self._endpoint_name}' estable.")
                return
            logger.info(
                f"Intento {attempt + 1}/{max_attempts}: {config_update}/{ready}, esperando 30s..."
            )
            time.sleep(30)

        raise TimeoutError(
            f"Endpoint '{self._endpoint_name}' no estabilizo en {max_attempts * 30}s."
        )

    def deploy_or_update_serving_endpoint(self) -> None:
        """Crear el endpoint si no existe, o actualizar su configuracion si ya existe.

        Usa ServedEntityInput / served_entities (API Unity Catalog).
        Las llamadas son no bloqueantes: el endpoint inicializa en background.
        EndpointCoreConfigInput requiere name= como kwarg (SDK >= 0.50).
        """
        w = WorkspaceClient()
        version = self._get_latest_version()

        served_entity = ServedEntityInput(
            entity_name=self._model_name,
            entity_version=version,
            scale_to_zero_enabled=True,
            workload_size="Small",
        )

        try:
            w.serving_endpoints.get(self._endpoint_name)
            endpoint_exists = True
        except Exception:
            endpoint_exists = False

        if endpoint_exists:
            self._wait_endpoint_stable(w)
            w.serving_endpoints.update_config(
                name=self._endpoint_name,
                served_entities=[served_entity],
            )
            logger.info(
                f"Endpoint '{self._endpoint_name}' actualizado a version {version}."
            )
        else:
            config_input = EndpointCoreConfigInput(
                name=self._endpoint_name,
                served_entities=[served_entity],
            )
            w.serving_endpoints.create(name=self._endpoint_name, config=config_input)
            logger.info(
                f"Endpoint '{self._endpoint_name}' creado con version {version}."
            )
