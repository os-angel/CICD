"""Tests para MonitoringManager.

Fase: 8 - Monitoreo
"""
from unittest.mock import MagicMock, patch

import pytest

from weather_forecast7.monitoring.monitor import MonitoringManager


class TestMonitoringManager:
    """Tests para MonitoringManager."""

    def test_init_sets_correct_table_and_paths(self, sample_config) -> None:
        """Verificar que __init__ deriva correctamente gold_table, assets_dir y output_schema."""
        manager = MonitoringManager(config=sample_config)

        assert manager._config.gold_table == "mlops_dev.weather_forecast_gold.gold_weather"
        assert manager._assets_dir == "/Shared/monitoring/weather_forecast_gold"
        assert manager._output_schema == "mlops_dev.weather_forecast_gold"

    def test_create_or_update_calls_create_when_no_monitor_exists(
        self, sample_config
    ) -> None:
        """Cuando get() lanza excepcion, debe llamar a _create_monitor."""
        mock_w = MagicMock()
        mock_w.quality_monitors.get.side_effect = Exception("Monitor no existe")

        manager = MonitoringManager(config=sample_config)

        with patch("weather_forecast7.monitoring.monitor.WorkspaceClient", return_value=mock_w):
            manager.create_or_update_monitor()

        mock_w.quality_monitors.get.assert_called_once_with(
            table_name=sample_config.gold_table
        )
        mock_w.quality_monitors.create.assert_called_once()
        create_kwargs = mock_w.quality_monitors.create.call_args.kwargs
        assert create_kwargs["table_name"] == sample_config.gold_table

    def test_create_or_update_calls_refresh_when_monitor_exists(
        self, sample_config
    ) -> None:
        """Cuando get() tiene exito, debe llamar a run_refresh."""
        mock_w = MagicMock()
        mock_w.quality_monitors.get.return_value = MagicMock()

        manager = MonitoringManager(config=sample_config)

        with patch("weather_forecast7.monitoring.monitor.WorkspaceClient", return_value=mock_w):
            manager.create_or_update_monitor()

        mock_w.quality_monitors.run_refresh.assert_called_once_with(
            table_name=sample_config.gold_table
        )
        mock_w.quality_monitors.create.assert_not_called()

    def test_create_uses_correct_timeseries_config(self, sample_config) -> None:
        """Verificar timestamp_col, granularidades y schedule del monitor."""
        mock_w = MagicMock()
        mock_w.quality_monitors.get.side_effect = Exception("no existe")

        manager = MonitoringManager(config=sample_config)

        with patch("weather_forecast7.monitoring.monitor.WorkspaceClient", return_value=mock_w):
            manager.create_or_update_monitor()

        create_kwargs = mock_w.quality_monitors.create.call_args.kwargs
        time_series = create_kwargs["time_series"]
        schedule = create_kwargs["schedule"]

        assert time_series.timestamp_col == "forecast_dt"
        assert "1 day" in time_series.granularities
        assert "1 week" in time_series.granularities
        assert "city_name" in create_kwargs["slicing_exprs"]
        assert schedule.quartz_cron_expression == "0 0 8 ? * MON"
        assert schedule.timezone_id == "America/Guatemala"
