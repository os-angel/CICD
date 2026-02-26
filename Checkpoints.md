# Checkpoints: weather-forecast7

Este archivo es el tracker de progreso del proyecto. Indica que fases tienen codigo implementado,
cuales estan probadas por ambiente y cuales estan pendientes.

Si eres Claude Code leyendo este archivo: revisa la tabla de estado antes de implementar cualquier
cosa. Cuando termines de implementar una fase, marca su checkbox y agrega la fecha y una nota breve.
Nunca marques una fase como completa si los tests no pasan o si el job fallo en ese ambiente.

---

## Estado del proyecto

| Fase | Descripcion | Dev | Test | Prod | Notas |
|------|-------------|:---:|:----:|:----:|-------|
| Scaffold | Estructura, configs, stubs | x | - | - | Generado por /entorno 2026-02-25 |
| Fase 1: Ingestion | OpenWeatherClient + BronzeWriter + script ingest_data | x | | | Codigo implementado 2026-02-25, 3 tests pasan. Job dev exitoso 2026-02-25. |
| Fase 2: Silver | SilverTransformer (star schema 4 tablas) + script transform_silver | | | | Codigo implementado 2026-02-25, 6 tests pasan. Pendiente: deploy + job en dev. |
| Fase 3: Gold | FeatureEngineer (features + splits cronologicos) + script build_gold | | | | Codigo implementado 2026-02-25, 1 test pasa (ci_exclude pendiente). Pendiente: deploy + job en dev. |
| Fase 4: Modelos + Serving | RainClassifier + TempRegressor + ModelServing (implementar juntos) | | | | Codigo implementado 2026-02-25, 3 tests pasan. Pendiente: deploy + job train_models en dev. |
| Fase 8: Monitoreo | MonitoringManager + Lakehouse Monitor sobre gold_weather | | | | Codigo implementado 2026-02-26, 4 tests pasan. Pendiente: ejecutar job refresh_monitor en dev. |

Referencia de columnas:
- Dev: job ejecutado exitosamente en el ambiente dev
- Test/Prod: job ejecutado exitosamente despues del merge a main via CI/CD
- x = completo, en blanco = pendiente, - = no aplica para ese ambiente

---

## Como implementar cada fase con Claude

Para cada fase, abre una nueva conversacion de Claude Code en la raiz del proyecto.
Claude leera el PlanClima.md y el Checkpoints.md para entender el contexto completo.

### Fase 1: Ingestion (Bronze)

Escribe en Claude Code:

> "Lee el PlanClima.md y el Checkpoints.md. La Fase 1 (Ingestion) esta pendiente.
> Implementa OpenWeatherClient en src/weather_forecast7/ingestion/openweather_client.py,
> BronzeWriter en src/weather_forecast7/bronze/raw_writer.py,
> utils.py (is_databricks + get_dbr_host) y el script scripts/ingest_data.py.
> Implementa los tests en tests/weather_forecast7/test_openweather_client.py.
> Cuando termines, actualiza el checkbox de Fase 1 en Checkpoints.md."

Cuando Claude termine:
1. Abrir notebooks/01_bronze_eda.py en VS Code
2. Ejecutar chunk a chunk con Databricks Connect
3. Si todo esta correcto:
   ```
   databricks bundle deploy -t dev --profile prueba
   databricks bundle run ingestion_bronze -t dev --profile prueba
   ```
4. Si el job pasa: marcar x en la columna Dev

### Fase 2: Silver (star schema)

> "Lee el PlanClima.md y el Checkpoints.md. La Fase 1 esta completa. La Fase 2 (Silver) esta pendiente.
> Implementa SilverTransformer en src/weather_forecast7/silver/transformer.py
> y scripts/transform_silver.py.
> Implementa los tests en tests/weather_forecast7/test_transformer.py.
> Actualiza Checkpoints.md al terminar."

Luego: notebooks/02_silver_eda.py -> verificar -> job -> marcar Dev

### Fase 3: Gold (feature engineering)

> "Lee el PlanClima.md y el Checkpoints.md. La Fase 2 esta completa. La Fase 3 (Gold) esta pendiente.
> Implementa FeatureEngineer en src/weather_forecast7/gold/feature_engineer.py
> y scripts/build_gold.py.
> Implementa los tests en tests/weather_forecast7/test_feature_engineer.py.
> Actualiza Checkpoints.md al terminar."

Luego: notebooks/03_gold_eda.py (secciones de datos) -> verificar -> job -> marcar Dev

### Fase 4: Modelos + Serving (implementar JUNTOS)

CRITICO: RainClassifier, TempRegressor y ModelServing deben implementarse en la misma sesion
antes de ejecutar el job train_models. El DAG ejecuta deploy_classifier/regressor inmediatamente
cuando el modelo mejora. Si model_serving.py es un stub, el job fallara aunque el training termine.

> "Lee el PlanClima.md y el Checkpoints.md. Las fases 1-3 estan completas. La Fase 4 esta pendiente.
> Implementa RainClassifier en src/weather_forecast7/models/rain_classifier.py,
> TempRegressor en src/weather_forecast7/models/temp_regressor.py,
> y ModelServing en src/weather_forecast7/serving/model_serving.py.
> Implementa tambien scripts/deploy_models.py y actualiza scripts/train_classifier.py
> y scripts/train_regressor.py con la logica completa.
> Implementa los tests en tests/weather_forecast7/test_rain_classifier.py.
> Actualiza Checkpoints.md cuando las tres clases esten completas."

Flujo de aprobacion:
1. Abrir notebooks/03_gold_eda.py en VS Code (seccion de EDA completa)
2. Ejecutar chunk a chunk: revisar distribucion de targets, features
3. Si los datos son correctos:
   ```
   databricks bundle run train_models \
     --var="git_sha=$(git rev-parse HEAD)" \
     --var="branch=$(git branch --show-current)" \
     -t dev --profile prueba
   ```
4. Marcar x en columna Dev

### Promover a test y prod

1. Abrir PR hacia main en GitHub
2. CI ejecuta automaticamente:
   ```
   uv sync --extra test
   pre-commit run --all-files
   pytest -m "not ci_exclude"
   ```
3. Al hacer merge, CD despliega en paralelo a test y prod
4. Marcar x en columnas Test y Prod

### Fase 8: Monitoreo

> "Lee el PlanClima.md y el Checkpoints.md. El proyecto esta en produccion. El monitoreo esta pendiente.
> Implementa MonitoringManager en src/weather_forecast7/monitoring/monitor.py
> y scripts/refresh_monitor.py.
> Actualiza Checkpoints.md al terminar."

---

## Setup para nuevos ingenieros

```bash
# 1. Clonar el repositorio
git clone <repo-url>
cd weather-forecast7

# 2. Instalar dependencias (dev incluye databricks-connect)
uv sync --extra dev --extra test

# 3. Configurar profile personal de Databricks CLI
databricks configure --profile prueba

# 4. Agregar secrets al scope de Databricks
databricks secrets create-scope weather --profile prueba
databricks secrets put-secret weather openweather_api_key --string-value "<valor>" --profile prueba

# 5. Configurar variables de entorno locales
cp .env.example .env
# Editar .env con tus valores

# 6. Instalar hooks de pre-commit
uv run pre-commit install
```

---

## Comandos de referencia

```bash
# Validar bundle
databricks bundle validate -t dev --profile prueba

# Desplegar cambios al workspace
databricks bundle deploy -t dev --profile prueba

# Ejecutar jobs en orden
databricks bundle run ingestion_bronze -t dev --profile prueba
databricks bundle run transform_silver -t dev --profile prueba
databricks bundle run build_gold -t dev --profile prueba
databricks bundle run train_models \
  --var="git_sha=$(git rev-parse HEAD)" \
  --var="branch=$(git branch --show-current)" \
  -t dev --profile prueba

# Ejecutar una sola tarea dentro del job de training
databricks bundle run train_models --only train_classifier \
  --var="git_sha=$(git rev-parse HEAD)" \
  --var="branch=$(git branch --show-current)" \
  -t dev --profile prueba

# Linting
uv run pre-commit run --all-files

# Tests locales
uv run pytest -m "not ci_exclude"
```

---

## Estructura del proyecto

```
weather-forecast7/
  src/weather_forecast7/
    __init__.py
    config.py                          # ProjectConfig, LocationConfig, ClassifierParams, RegressorParams
    utils.py                           # is_databricks(), get_dbr_host()
    ingestion/
      __init__.py
      openweather_client.py            # OpenWeatherClient: fetch_forecast()
    bronze/
      __init__.py
      raw_writer.py                    # BronzeWriter: _ensure_table_with_cdf(), write_raw()
    silver/
      __init__.py
      transformer.py                   # SilverTransformer: star schema (4 tablas)
    gold/
      __init__.py
      feature_engineer.py              # FeatureEngineer: features + splits cronologicos
    models/
      __init__.py
      rain_classifier.py               # RainClassifier (LightGBM clasificacion)
      temp_regressor.py                # TempRegressor (LightGBM regresion)
    serving/
      __init__.py
      model_serving.py                 # ModelServing: deploy_or_update_serving_endpoint()
    monitoring/
      __init__.py
      monitor.py                       # MonitoringManager: create_or_update_monitor()
  scripts/
    ingest_data.py                     # Bronze: loop sobre config.locations
    transform_silver.py                # Silver: Bronze -> star schema
    build_gold.py                      # Gold: star schema -> features + splits
    train_classifier.py                # Classifier: EDA + train + log + register (# %%)
    train_regressor.py                 # Regressor: EDA + train + log + register (# %%)
    deploy_models.py                   # Deploy: --model classifier | regressor
    refresh_monitor.py                 # Monitor: create_or_update_monitor()
  notebooks/
    01_bronze_eda.py                   # Verificar ingesta Bronze
    02_silver_eda.py                   # Verificar star schema Silver
    03_gold_eda.py                     # EDA Gold + test de serving endpoints
  tests/
    __init__.py
    conftest.py                        # Fixtures: sample_config, sample_openweather_response
    weather_forecast7/
      __init__.py
      test_openweather_client.py
      test_transformer.py
      test_feature_engineer.py
      test_rain_classifier.py
  resources/
    01_ingestion_bronze.yml            # Job cada 6h con schedule America/Guatemala
    02_transform_silver.yml            # Job manual
    03_build_gold.yml                  # Job manual
    04_train_models.yml                # Job lunes 6am GT, DAG condicional con condition_task
    05_refresh_monitor.yml             # Job manual para Lakehouse Monitor
  .github/
    workflows/
      ci.yml                           # PR a main: lint + tests
      cd.yml                           # Push a main: deploy a test y prod en paralelo
  .vscode/
    settings.json                      # Habilitar # %% como marcador de celda
  CLAUDE.md                            # Instrucciones para Claude Code
  Checkpoints.md                       # Tracker de progreso (este archivo)
  PlanClima.md                         # Plan original del proyecto
  project_config.yml                   # Configuracion por entorno + hiperparametros
  databricks.yml                       # Bundle de Databricks
  pyproject.toml                       # Dependencias y configuracion de herramientas
  .pre-commit-config.yaml              # Ruff + checks de YAML/TOML
  .gitignore
  .env.example
  version.txt
  README.md
```
