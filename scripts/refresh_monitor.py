"""Entry point del job refresh_monitor.

Crea el Lakehouse Monitor en la primera ejecucion; en las siguientes lanza un refresh.

Fase: 8 - Monitoreo
"""
import argparse
from pathlib import Path

from weather_forecast7.config import ProjectConfig


def main() -> None:
    """Entry point del job refresh_monitor."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
    parser.add_argument("--root_path", required=True)
    args, _ = parser.parse_known_args()

    try:
        _root = Path(__file__).resolve().parent.parent
    except NameError:
        _root = Path(args.root_path) / "files"

    config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)

    from weather_forecast7.monitoring.monitor import MonitoringManager

    manager = MonitoringManager(config=config)
    manager.create_or_update_monitor()


if __name__ == "__main__":
    main()
