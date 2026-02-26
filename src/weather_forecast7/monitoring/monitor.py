"""Lakehouse Monitor para deteccion de drift en features meteorologicas.

Fase: 8 - Monitoreo (post-deploy)
Ver: PlanClima.md, seccion 8

Patron crear-o-refrescar:
- Primera ejecucion: quality_monitors.create() con perfil MonitorTimeSeries.
- Ejecuciones posteriores: quality_monitors.run_refresh().

Tablas de metricas generadas automaticamente en el schema gold:
- {gold_table}_monitor_profile_metrics
- {gold_table}_monitor_drift_metrics
"""
from __future__ import annotations

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorCronSchedule, MonitorTimeSeries
from loguru import logger

from weather_forecast7.config import ProjectConfig


class MonitoringManager:
    """Configura y gestiona el Lakehouse Monitor sobre gold_weather.

    Perfil: MonitorTimeSeries con forecast_dt como timestamp.
    Granularidades: diaria y semanal.
    Slice por: city_name.
    Schedule: lunes 8am America/Guatemala.

    El monitor genera tablas de metricas con sufijo:
    - _monitor_profile_metrics
    - _monitor_drift_metrics

    Fase: 8 - Monitoreo
    Ver: PlanClima.md, seccion 8
    """

    def __init__(self, config: ProjectConfig) -> None:
        """Inicializar con configuracion del proyecto.

        Args:
            config: Configuracion cargada desde project_config.yml.
        """
        self._config = config
        self._assets_dir = f"/Shared/monitoring/{config.gold_schema_name}"
        self._output_schema = f"{config.catalog_name}.{config.gold_schema_name}"

    def create_or_update_monitor(self) -> None:
        """Crear el monitor si no existe, o lanzar un refresh si ya existe.

        Patron crear-o-refrescar:
        1. Intentar w.quality_monitors.get(table_name=config.gold_table).
        2. Si falla (no existe): llamar a create() con MonitorTimeSeries.
        3. Si existe: llamar a run_refresh().
        """
        w = WorkspaceClient()
        try:
            w.quality_monitors.get(table_name=self._config.gold_table)
            logger.info(f"Monitor existente, lanzando refresh: {self._config.gold_table}")
            self._run_refresh(w)
        except Exception:
            logger.info(f"Monitor no existe, creando: {self._config.gold_table}")
            self._create_monitor(w)

    def _create_monitor(self, w: WorkspaceClient) -> None:
        """Crear el Lakehouse Monitor con perfil TimeSeries.

        Args:
            w: WorkspaceClient autenticado.
        """
        w.quality_monitors.create(
            table_name=self._config.gold_table,
            assets_dir=self._assets_dir,
            output_schema_name=self._output_schema,
            time_series=MonitorTimeSeries(
                timestamp_col="forecast_dt",
                granularities=["1 day", "1 week"],
            ),
            slicing_exprs=["city_name"],
            schedule=MonitorCronSchedule(
                quartz_cron_expression="0 0 8 ? * MON",
                timezone_id="America/Guatemala",
            ),
        )
        logger.info(f"Lakehouse Monitor creado: {self._config.gold_table}")

    def run_refresh(self) -> None:
        """Lanzar un refresh manual del monitor existente."""
        w = WorkspaceClient()
        self._run_refresh(w)

    def _run_refresh(self, w: WorkspaceClient) -> None:
        """Lanzar refresh usando un WorkspaceClient ya inicializado.

        Args:
            w: WorkspaceClient autenticado.
        """
        w.quality_monitors.run_refresh(table_name=self._config.gold_table)
        logger.info(f"Refresh lanzado para: {self._config.gold_table}")
