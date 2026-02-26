"""Configuracion del proyecto weather-forecast7.

Unica fuente de verdad para catalogs, schemas, tablas, hiperparametros y features.
Cargar siempre con ProjectConfig.from_yaml("project_config.yml", env).
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel


class LocationConfig(BaseModel):
    """Configuracion de una ciudad monitoreada."""

    name: str
    lat: float
    lon: float
    department: str


class ClassifierParams(BaseModel):
    """Hiperparametros del clasificador LightGBM (lluvia si/no)."""

    learning_rate: float
    n_estimators: int
    max_depth: int


class RegressorParams(BaseModel):
    """Hiperparametros del regresor LightGBM (temperatura)."""

    learning_rate: float
    n_estimators: int
    max_depth: int


class ProjectConfig(BaseModel):
    """Configuracion completa del proyecto, cargada desde project_config.yml."""

    catalog_name: str
    bronze_schema_name: str
    silver_schema_name: str
    gold_schema_name: str
    experiment_name_classifier: str
    experiment_name_regressor: str
    locations: list[LocationConfig]
    classifier_params: ClassifierParams
    regressor_params: RegressorParams
    num_features: list[str]
    cat_features: list[str]
    target_classifier: str
    target_regressor: str

    # --- Bronze ---

    @property
    def bronze_table(self) -> str:
        """Nombre completo de la tabla bronze_weather en Unity Catalog."""
        return f"{self.catalog_name}.{self.bronze_schema_name}.bronze_weather"

    # --- Silver ---

    @property
    def dim_city_table(self) -> str:
        return f"{self.catalog_name}.{self.silver_schema_name}.dim_city"

    @property
    def dim_weather_main_table(self) -> str:
        return f"{self.catalog_name}.{self.silver_schema_name}.dim_weather_main"

    @property
    def dim_weather_description_table(self) -> str:
        return f"{self.catalog_name}.{self.silver_schema_name}.dim_weather_description"

    @property
    def fact_weather_table(self) -> str:
        return f"{self.catalog_name}.{self.silver_schema_name}.fact_weather"

    # --- Gold ---

    @property
    def gold_table(self) -> str:
        return f"{self.catalog_name}.{self.gold_schema_name}.gold_weather"

    @property
    def train_classifier_table(self) -> str:
        return f"{self.catalog_name}.{self.gold_schema_name}.train_set_classifier"

    @property
    def test_classifier_table(self) -> str:
        return f"{self.catalog_name}.{self.gold_schema_name}.test_set_classifier"

    @property
    def train_regressor_table(self) -> str:
        return f"{self.catalog_name}.{self.gold_schema_name}.train_set_regressor"

    @property
    def test_regressor_table(self) -> str:
        return f"{self.catalog_name}.{self.gold_schema_name}.test_set_regressor"

    # --- Modelos ---

    @property
    def classifier_model_name(self) -> str:
        """Nombre del modelo clasificador en Unity Catalog."""
        return f"{self.catalog_name}.{self.gold_schema_name}.rain_classifier"

    @property
    def regressor_model_name(self) -> str:
        """Nombre del modelo regresor en Unity Catalog."""
        return f"{self.catalog_name}.{self.gold_schema_name}.temp_regressor"

    @classmethod
    def from_yaml(cls, path: str | Path, env: str) -> "ProjectConfig":
        """Cargar configuracion desde un archivo YAML para el entorno indicado.

        Args:
            path: Ruta al archivo project_config.yml.
            env: Entorno objetivo ('dev', 'test' o 'prod').

        Returns:
            Instancia de ProjectConfig configurada para el entorno.
        """
        with open(path) as f:
            raw: dict[str, Any] = yaml.safe_load(f)

        env_config: dict[str, Any] = raw[env]

        shared_keys = [
            "experiment_name_classifier",
            "experiment_name_regressor",
            "locations",
            "classifier_params",
            "regressor_params",
            "num_features",
            "cat_features",
            "target_classifier",
            "target_regressor",
        ]

        merged = {**env_config}
        for key in shared_keys:
            if key in raw:
                merged[key] = raw[key]

        return cls(**merged)
