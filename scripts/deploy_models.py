"""Entry point del job train_models - tareas deploy_classifier / deploy_regressor.

Se ejecuta solo si el condition_task correspondiente es verdadero (modelo mejoro).

Fase: 4 - Modelos + Serving
"""
import argparse
from pathlib import Path

from weather_forecast7.config import ProjectConfig


def main() -> None:
    """Entry point de deploy para clasificador o regresor."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", required=True, choices=["dev", "test", "prod"])
    parser.add_argument("--root_path", required=True)
    parser.add_argument("--model", required=True, choices=["classifier", "regressor"])
    args, _ = parser.parse_known_args()

    try:
        _root = Path(__file__).resolve().parent.parent
    except NameError:
        _root = Path(args.root_path) / "files"

    config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)

    from weather_forecast7.serving.model_serving import ModelServing

    serving = ModelServing(config=config, model_type=args.model)
    serving.deploy_or_update_serving_endpoint()


if __name__ == "__main__":
    main()
