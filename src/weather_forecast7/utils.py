"""Helpers transversales del proyecto weather-forecast7."""
import os


def is_databricks() -> bool:
    """Retorna True si el codigo se ejecuta dentro de un cluster de Databricks.

    Detecta la variable de entorno DATABRICKS_RUNTIME_VERSION que Databricks
    inyecta automaticamente en todos los clusters y entornos serverless.
    """
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_dbr_host() -> str:
    """Retorna el host del workspace Databricks desde las variables de entorno.

    Returns:
        URL del workspace, ej. https://dbc-xxxx.cloud.databricks.com/

    Raises:
        ValueError: Si la variable DATABRICKS_HOST no esta definida.
    """
    host = os.environ.get("DATABRICKS_HOST")
    if not host:
        raise ValueError("La variable de entorno DATABRICKS_HOST no esta definida.")
    return host
