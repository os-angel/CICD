# PlanClima: Proyecto MLOps de Prediccion Climatica

Plan de implementacion para un proyecto MLOps completo que consume la API de OpenWeather, implementa Arquitectura Medallon (Bronze / Silver star schema / Gold) y entrena modelos de clasificacion (lluvia si/no) y regresion (temperatura) con Databricks, MLflow y CI/CD para 6 departamentos de Guatemala.

---

**NOTA: puedes leer funcion.md y errores.md para entender algunas configuraciones importantes antes del esqueleto y evitar errores de conficto de librerías**

## Objetivo

Construir un pipeline de datos end-to-end que:
1. Extrae pronosticos climaticos de OpenWeather cada 6 horas para 6 ciudades de Guatemala.
2. Almacena datos crudos en Bronze (un JSON completo por ciudad por llamada).
3. Transforma en Silver usando un star schema (dim_city, dim_weather_main, dim_weather_description, fact_weather).
4. Genera features en Gold uniendo el star schema y aplicando ingenieria de features.
5. Entrena un clasificador (va a llover?) y un regresor (temperatura esperada), ambos con LightGBM.
6. Registra modelos en Unity Catalog con quality gates y aliases.
7. Despliega endpoints de serving y monitorea drift.

---

## Ciudades monitoreadas

| Ciudad | Departamento |
|--------|-------------|
| Guatemala City | Guatemala |
| Flores | Peten |
| Cuilapa | Santa Rosa |
| Escuintla | Escuintla |
| San Marcos | San Marcos |
| Coban | Alta Verapaz |

---

## Requisitos previos

- Python 3.12, `uv` como gestor de paquetes.
- Databricks workspace con Unity Catalog habilitado.
- API Key de OpenWeather (plan gratuito: 5-day/3-hour forecast, hasta 1000 llamadas/dia).
- Databricks CLI configurado con profile `prueba`.

---

## Fase 0: Scaffolding del proyecto

Ejecutar `/entorno weather-forecast` con estos parametros:
- **Nombre del proyecto**: `weather-forecast4`
- **Workspace host**: `https://dbc-7569ac42-a8ff.cloud.databricks.com/`
- **Profile**: `prueba`
- **Tipo de modelo**: LightGBM

### Estructura final

```
weather-forecast/
  src/weather_forecast/
    __init__.py
    config.py                  # ProjectConfig, LocationConfig, Tags (Pydantic)
    utils.py                   # is_databricks(), get_dbr_host()
    ingestion/
      __init__.py
      openweather_client.py    # OpenWeatherClient: fetch_forecast()
    bronze/
      __init__.py
      raw_writer.py            # BronzeWriter: _ensure_table_with_cdf(), write_raw()
    silver/
      __init__.py
      transformer.py           # SilverTransformer: star schema (4 tablas)
    gold/
      __init__.py
      feature_engineer.py      # FeatureEngineer: features + splits cronologicos
    models/
      __init__.py
      rain_classifier.py       # RainClassifier (LightGBM clasificacion)
      temp_regressor.py        # TempRegressor (LightGBM regresion)
    serving/
      __init__.py
      model_serving.py         # ModelServing: deploy_or_update_serving_endpoint()
  scripts/
    ingest_data.py             # Bronze: loop sobre config.locations
    transform_silver.py        # Silver: Bronze -> star schema
    build_gold.py              # Gold: star schema -> features + splits
    train_classifier.py        # Classifier: EDA + train + log + register
    train_regressor.py         # Regressor: EDA + train + log + register
    deploy_models.py           # Deploy: --model classifier | regressor
  tests/
    __init__.py
    conftest.py
    weather_forecast/
      __init__.py
      test_openweather_client.py
      test_transformer.py
      test_feature_engineer.py
      test_rain_classifier.py
  resources/
    01_ingestion_bronze.yml    # Job cada 6h
    02_transform_silver.yml    # Job manual / post-ingestion
    03_build_gold.yml          # Job manual / post-silver
    04_train_models.yml        # Job lunes 6am GT (DAG con condicion)
  .github/
    workflows/
      ci.yml
      cd.yml
  .vscode/
    settings.json
  CLAUDE.md                    # Guia para Claude Code en este repo
  project_config.yml
  databricks.yml
  pyproject.toml
  .pre-commit-config.yaml
  .gitignore
  .env.example
  version.txt
  README.md
```

---

## Fase 1: Ingestion (Raw -> Bronze)

### 1.1. `src/weather_forecast/ingestion/openweather_client.py`

Clase `OpenWeatherClient` que encapsula el consumo de la API:

```python
class OpenWeatherClient:
    def __init__(self, api_key: str, lat: float, lon: float) -> None: ...
    def fetch_forecast(self) -> dict: ...
    # GET https://api.openweathermap.org/data/2.5/forecast
    # params: lat, lon, appid, units=metric, lang=es
    # timeout=30, raise_for_status()
```

Decisiones:
- La API Key NO se hardcodea. En Databricks: `dbutils.secrets.get(scope="weather", key="openweather_api_key")`. En local: `os.environ.get("OPENWEATHER_API_KEY")`.
- Retorna `dict` puro (JSON sin transformar).

### 1.2. `src/weather_forecast/bronze/raw_writer.py`

Clase `BronzeWriter`:

```python
class BronzeWriter:
    def _ensure_table_with_cdf(self) -> None:
        # CREATE TABLE IF NOT EXISTS con CDF habilitado
        # Columnas: ingestion_timestamp TIMESTAMP, raw_json STRING,
        #           city_name STRING, record_count BIGINT

    def write_raw(self, raw_data: dict) -> None:
        # 1. _ensure_table_with_cdf()
        # 2. Extraer city_name, record_count, ingestion_timestamp = datetime.now(timezone.utc)
        # 3. spark.createDataFrame([row]).write.mode("append").saveAsTable(table_name)
```

Decisiones:
- `record_count` debe ser `BIGINT` (no INT) porque pandas infiere int64 (LongType).
- `ingestion_timestamp` debe ser `datetime` nativo, no string `.isoformat()`.
- `_ensure_table_with_cdf()` crea la tabla si no existe con CDF habilitado desde el inicio.

### 1.3. `scripts/ingest_data.py`

```python
# 1. Cargar config
# 2. Obtener API key (is_databricks() -> dbutils.secrets / os.environ)
# 3. Instanciar BronzeWriter una vez
# 4. Para cada location en config.locations:
#    - Instanciar OpenWeatherClient(api_key, location.lat, location.lon)
#    - raw_data = client.fetch_forecast()
#    - writer.write_raw(raw_data)
```

Nota: la ingestion escribe 6 filas por ejecucion (una por ciudad).

### 1.4. Tests

`tests/weather_forecast/test_openweather_client.py`:
- Mockear `requests.get`.
- Verificar que retorna dict con keys `list`, `city`, `cnt`.
- Verificar que lanza `HTTPError` en respuesta 401.
- Verificar que el `cnt` del response coincide con `len(result["list"])`.

---

## Fase 2: Transformacion (Bronze -> Silver star schema)

### Diseño de tablas Silver

Silver implementa un star schema con 4 tablas Delta. CDF habilitado solo en `fact_weather`.

#### dim_city
| Campo | Tipo | Descripcion |
|-------|------|-------------|
| city_id | BIGINT | ID secuencial (posicion en config.locations) |
| city_name | STRING | Nombre de la ciudad |
| city_lat | DOUBLE | Latitud |
| city_lon | DOUBLE | Longitud |
| department | STRING | Departamento de Guatemala |

#### dim_weather_main
| Campo | Tipo | Descripcion |
|-------|------|-------------|
| weather_main_id | BIGINT | ID secuencial asignado en el primer MERGE |
| weather_main | STRING | Categoria (Clear, Clouds, Rain, etc.) |

#### dim_weather_description
| Campo | Tipo | Descripcion |
|-------|------|-------------|
| weather_description_id | BIGINT | ID secuencial asignado en el primer MERGE |
| weather_description | STRING | Descripcion detallada |
| weather_main_id | BIGINT | FK dim_weather_main |

#### fact_weather
| Campo | Tipo | Descripcion |
|-------|------|-------------|
| forecast_dt | TIMESTAMP | PK junto a city_id |
| city_id | BIGINT | FK dim_city |
| weather_main_id | BIGINT | FK dim_weather_main |
| weather_description_id | BIGINT | FK dim_weather_description |
| temp | DOUBLE | Temperatura en C |
| feels_like | DOUBLE | Sensacion termica |
| temp_min / temp_max | DOUBLE | Rango del periodo |
| humidity | BIGINT | Humedad relativa (%) |
| pressure | BIGINT | Presion (hPa) |
| cloud_coverage | BIGINT | Cobertura nubosa (%) |
| wind_speed | DOUBLE | m/s |
| wind_deg | BIGINT | Grados |
| wind_gust | DOUBLE | Rafagas m/s (puede ser None; siempre castear con float() al extraer del JSON) |
| pop | DOUBLE | Probabilidad de precipitacion (0-1) |
| rain_3h | DOUBLE | Lluvia en 3h (mm, 0.0 si no hay campo rain) |
| ingestion_timestamp | TIMESTAMP | De Bronze |

Nota critica de tipos: Usar DOUBLE (no FLOAT) para decimales y BIGINT (no INT) para enteros en todos los DDL.
Python infiere float como DoubleType y int como LongType; FLOAT/INT en DDL no coinciden y generan
CANNOT_MERGE_TYPE. Los IDs calculados con row_number() deben tener .cast("long") explicito.
wind_gust es especialmente problematico: algunos periodos del JSON de OpenWeather retornan el campo
como int y otros como float. Siempre extraerlo con: float(wind["gust"]) if "gust" in wind else None

### 2.1. `src/weather_forecast/silver/transformer.py`

Clase `SilverTransformer`:

```python
class SilverTransformer:
    def read_new_from_bronze(self, starting_version: int = 0):
        # Lee Bronze completo (no CDF: ver nota abajo)
        return spark.read.format("delta").table(bronze_table)

    def flatten_forecast(self, raw_json, ingestion_timestamp, city_name, department) -> list[dict]:
        # Aplana un JSON completo a lista de registros (un dict por periodo de 3h)
        # Extrae todos los campos del FLAT_SCHEMA
        # rain_3h = rain.get("3h", 0.0)
        # wind_gust puede ser None si no viene en el JSON

    def _ensure_tables(self) -> None:
        # CREATE TABLE IF NOT EXISTS para las 4 tablas

    def _merge_dim_city(self, flat_df) -> None: ...
    def _merge_dim_weather_main(self, flat_df) -> None: ...
    def _merge_dim_weather_description(self, flat_df) -> None: ...

    def transform(self, starting_version: int = 0) -> None:
        # 1. Leer Bronze completo
        # 2. Flatten de cada fila usando department_map de config.locations
        # 3. Convertir forecast_dt de Unix epoch a datetime
        # 4. Deduplicar por (forecast_dt, city_name) manteniendo el ultimo
        # 5. _ensure_tables()
        # 6. Merge dims (asigna IDs secuenciales via row_number + max_id existente)
        # 7. Construir fact_df con city_id/weather_main_id/weather_description_id via JOIN
        # 8. MERGE fact_weather por (forecast_dt, city_id)
        # NOTA: Los IDs de las dimensiones son secuenciales (BIGINT), NO CRC32.
```

Nota sobre CDF en Bronze: `CREATE TABLE IF NOT EXISTS` crea la version 0 como DDL (sin datos). El primer INSERT genera la version 1. Leer con `readChangeFeed=True, startingVersion=0` falla porque la version 0 no tiene datos CDF. Por eso Silver lee Bronze con `spark.read.format("delta").table(...)` sin CDF.

Nota sobre Serverless y Performance: 
1. Nunca usar `.cache()` ni `.persist()` en las transformaciones (no soportado en Serverless).
2. Al usar `spark.createDataFrame(data)` a partir de una lista de diccionarios, **SIEMPRE proveer un esquema explícito (`schema=StructType(...)`)**. Omitir el esquema dispara "Schema Inference", lo que causa una caída masiva de rendimiento.

### 2.2. Tests

`tests/weather_forecast/test_transformer.py`:
- `test_flatten_forecast_returns_correct_columns`: verificar que los 21 campos del FLAT_SCHEMA esten presentes.
- `test_flatten_forecast_includes_department`: verificar campo `department`.
- `test_rain_3h_defaults_to_zero_when_absent`: sin campo `rain` -> `rain_3h == 0.0`.
- `test_rain_3h_populated_when_present`: con `rain.3h = 2.1` -> `rain_3h == 2.1`.

---

## Fase 3: Feature Engineering (Silver -> Gold)

### 3.1. `src/weather_forecast/gold/feature_engineer.py`

Clase `FeatureEngineer`:

```python
def build_features(self) -> None:
    # 1. Leer y unir star schema:
    #    fact_weather
    #    JOIN dim_city ON city_id
    #    JOIN dim_weather_main ON weather_main_id
    #    JOIN dim_weather_description ON weather_description_id

    # 2. Features temporales (Window particionado por city_name, ordenado por forecast_dt):
    #    hour, month, day_of_week (EEEE), is_night (0/1)

    # 3. Features meteorologicas derivadas:
    #    temp_range = temp_max - temp_min
    #    feels_like_diff = temp - feels_like
    #    humidity_pressure_ratio = humidity / pressure
    #    is_windy = 1 si wind_speed > 10 m/s
    #    wind_direction_cat = N/NE/E/SE/S/SW/W/NW (de wind_deg)

    # 4. Rolling features (Window 4 periodos = 12h):
    #    temp_rolling_avg_12h, humidity_rolling_avg_12h, rain_cumulative_12h

    # 5. Targets (lead sobre Window por ciudad):
    #    will_rain = 1 si rain_3h del SIGUIENTE periodo > 0
    #    next_temp = temp del SIGUIENTE periodo

    # 6. Eliminar ultimas filas por ciudad (sin periodo siguiente)

    # 7. Escribir tabla Gold completa (overwrite)

    # 8. Split cronologico 80/20:
    #    split_dt = forecast_dt del percentil 80 al ordenar por fecha
    #    train_set_classifier / test_set_classifier (features + will_rain)
    #    train_set_regressor  / test_set_regressor  (features + next_temp)
```

Nota sobre el split: es cronologico (no aleatorio) para evitar data leakage. Las 4 tablas de split se escriben en modo `overwrite` en el catalogo.

### 3.2. Tests

`tests/weather_forecast/test_feature_engineer.py`:
- `test_init`: verificar nombres de tablas (fact_weather, dim_*, gold_weather).
- `test_build_features_reads_star_schema_tables`: verificar que `spark.table` se llama con las 4 tablas del star schema antes de que falle por falta de SparkContext real.

---

## Fase 4: Entrenamiento de modelos

### 4.1. `src/weather_forecast/models/rain_classifier.py`

Clase `RainClassifier`:

```python
class RainClassifier:
    # Lee train_set_classifier / test_set_classifier (tablas Gold)
    # Pipeline: CatToIntTransformer + LGBMClassifier
    # MLflow: log_model con model_type="classifier" (F1, precision, recall, AUC-ROC)
    # Quality gate: F1 score >= modelo anterior
    # Unity Catalog: alias "latest-model"
```

Hiperparametros iniciales (en `project_config.yml`):
```yaml
classifier_params:
  learning_rate: 0.01
  n_estimators: 500
  max_depth: 6
```

### 4.2. `src/weather_forecast/models/temp_regressor.py`

Clase `TempRegressor`:

```python
class TempRegressor:
    # Lee train_set_regressor / test_set_regressor (tablas Gold)
    # Pipeline: CatToIntTransformer + LGBMRegressor
    # MLflow: log_model con model_type="regressor" (RMSE, MAE, R2)
    # Quality gate: RMSE <= modelo anterior (menor es mejor)
    # Unity Catalog: alias "latest-model"
```

Hiperparametros iniciales:
```yaml
regressor_params:
  learning_rate: 0.01
  n_estimators: 500
  max_depth: 6
```

### 4.0. Acoplamiento Modelos + Serving (CRITICO)

Modelos (Fase 4) y Serving (Fase 5) DEBEN implementarse juntos antes de ejecutar el job `train_models`.
El DAG del job ejecuta deploy_classifier y deploy_regressor inmediatamente cuando el modelo mejora.
Si `model_serving.py` o `deploy_models.py` son stubs, el job fallara con `NotImplementedError` aunque
el training haya terminado con exito.

Prompt correcto para Claude:
> "Implementa RainClassifier, TempRegressor Y ModelServing juntos. Los tres deben estar completos
> antes de que ejecute el job train_models."

### 4.3. Scripts de entrenamiento (formato interactivo)

Los scripts usan `# %%` para ejecutarse chunk a chunk en VS Code con Databricks Connect:

`scripts/train_classifier.py`:
```
# %% Setup          -> argparse + config + spark + dbutils (try/except)
# %% Cargar datos   -> classifier.load_data()
# %% EDA            -> histograma will_rain, distribucion rain_3h
# %% Entrenar       -> prepare_features() + train()
# %% Registrar      -> log_model()
# %% Comparar       -> model_improved() -> register_model() si mejora
#                   -> dbutils.jobs.taskValues.set(classifier_updated, 0 o 1)
```

`scripts/train_regressor.py`: identico pero para TempRegressor, con grafica scatter predicted vs actual y histograma de errores.

Nota: ambos scripts usan `parse_known_args()` para poder ejecutarse interactivamente sin argumentos de CLI.

### 4.4. Tests

`tests/weather_forecast/test_rain_classifier.py`:
- `test_prepare_features_creates_pipeline`: verificar que el pipeline tiene pasos `preprocessor` y `classifier`.
- `test_train_produces_predictions_of_0_or_1`: datos sinteticos, verificar que predicciones son subconjunto de `{0, 1}`.

---

## Fase 5: Configuracion multi-entorno

### 5.1. `project_config.yml`

```yaml
prod:
  catalog_name: mlops_prod
  bronze_schema_name: weather_forecast_bronze
  silver_schema_name: weather_forecast_silver
  gold_schema_name: weather_forecast_gold
test:
  catalog_name: mlops_test
  bronze_schema_name: weather_forecast_bronze
  silver_schema_name: weather_forecast_silver
  gold_schema_name: weather_forecast_gold
dev:
  catalog_name: mlops_dev
  bronze_schema_name: weather_forecast_bronze
  silver_schema_name: weather_forecast_silver
  gold_schema_name: weather_forecast_gold

experiment_name_classifier: /Shared/weather-forecast-classifier
experiment_name_regressor: /Shared/weather-forecast-regressor

locations:
  - name: Guatemala City
    lat: 14.6349
    lon: -90.5069
    department: Guatemala
  - name: Flores
    lat: 16.9392
    lon: -89.8925
    department: Peten
  - name: Cuilapa
    lat: 14.2770
    lon: -90.2997
    department: Santa Rosa
  - name: Escuintla
    lat: 14.3069
    lon: -90.7860
    department: Escuintla
  - name: San Marcos
    lat: 14.9700
    lon: -91.7960
    department: San Marcos
  - name: Coban
    lat: 15.4670
    lon: -90.3740
    department: Alta Verapaz

classifier_params:
  learning_rate: 0.01
  n_estimators: 500
  max_depth: 6

regressor_params:
  learning_rate: 0.01
  n_estimators: 500
  max_depth: 6

num_features:
  - temp
  - humidity
  - pressure
  - cloud_coverage
  - wind_speed
  - wind_gust
  - pop
  - rain_3h
  - temp_range
  - feels_like_diff
  - humidity_pressure_ratio
  - rain_cumulative_12h
  - temp_rolling_avg_12h
  - humidity_rolling_avg_12h
  - hour
  - month

cat_features:
  - wind_direction_cat
  - weather_main
  - is_night
  - is_windy
  - day_of_week

target_classifier: will_rain
target_regressor: next_temp
```

### 5.2. `databricks.yml`

Cuatro jobs en resources independientes:

```yaml
bundle:
  name: weather-forecast

include:
  - resources/01_ingestion_bronze.yml
  - resources/02_transform_silver.yml
  - resources/03_build_gold.yml
  - resources/04_train_models.yml
```

### 5.3. Secrets

```bash
databricks secrets create-scope weather --profile prueba
databricks secrets put-secret weather openweather_api_key --string-value "TU_API_KEY" --profile prueba
```

En `.env.example`:
```
DATABRICKS_HOST=https://dbc-7569ac42-a8ff.cloud.databricks.com/
DATABRICKS_PROFILE=prueba
OPENWEATHER_API_KEY=tu_api_key_aqui
```

---

## Fase 6: Workflows (4 Databricks Jobs)

### `resources/01_ingestion_bronze.yml`

Job periodico:
- Schedule: cada 6 horas (`0 0 0/6 ? * *`), timezone `America/Guatemala`.
- Task unica: `ingest_data` ejecuta `scripts/ingest_data.py`.
- Itera las 6 ciudades en un solo run.

### `resources/02_transform_silver.yml`

Job de transformacion:
- Sin schedule (manual o encadenado).
- Task unica: `transform_silver` ejecuta `scripts/transform_silver.py`.

### `resources/03_build_gold.yml`

Job de feature engineering:
- Sin schedule (manual o encadenado).
- Task unica: `build_gold` ejecuta `scripts/build_gold.py`.

### `resources/04_train_models.yml`

Job de entrenamiento con DAG condicional:

```
[train_classifier] ----+
[train_regressor]  ----+  (en paralelo, dependen de ninguna tarea anterior aqui)
        |
[classifier_updated?]  condition_task: classifier_updated == "1"
[regressor_updated?]   condition_task: regressor_updated == "1"
        |
[deploy_classifier]    outcome: "true"
[deploy_regressor]     outcome: "true"
```

- Schedule: lunes 6am Guatemala (`0 0 6 ? * MON`), pero puede lanzarse manualmente en cualquier momento.
- Variables del bundle: `git_sha` y `branch` requeridas para etiquetar runs de MLflow.

### Ejecucion del pipeline: automatica vs manual

Despues de que la Gold table esta lista, el training y el model serving tienen dos caminos equivalentes:

**Opcion A: via Databricks Bundle (recomendado en CI/CD y produccion)**

```bash
# Desplegar el bundle primero (si hay cambios de codigo)
databricks bundle deploy -t dev --profile prueba

# Ejecutar los jobs en orden
databricks bundle run 01_ingestion_bronze --profile prueba -t dev
databricks bundle run 02_transform_silver --profile prueba -t dev
databricks bundle run 03_build_gold --profile prueba -t dev
databricks bundle run 04_train_models \
  --var="git_sha=$(git rev-parse HEAD)" \
  --var="branch=$(git branch --show-current)" \
  --profile prueba -t dev

# Ejecutar una sola tarea dentro del job de training (util para re-entrenar solo uno)
databricks bundle run 04_train_models --only train_classifier \
  --var="git_sha=$(git rev-parse HEAD)" \
  --var="branch=$(git branch --show-current)" \
  --profile prueba -t dev
```

**Opcion B: interactivo desde VS Code con Databricks Connect (recomendado para desarrollo)**

Los scripts `train_classifier.py` y `train_regressor.py` tienen marcadores `# %%` que permiten ejecutarlos chunk a chunk en VS Code, igual que un notebook. Esto permite explorar los datos, ver las graficas de EDA y depurar antes de lanzar el job completo.

```bash
# Abrir el script en VS Code y ejecutar cada celda con Shift+Enter
# o ejecutar el script completo desde el terminal:
uv run python scripts/train_classifier.py \
  --root_path /Workspace/Users/<user>/.bundle/dev/weather-forecast \
  --env dev --git_sha $(git rev-parse HEAD) --branch main --job_run_id 0

uv run python scripts/train_regressor.py \
  --root_path /Workspace/Users/<user>/.bundle/dev/weather-forecast \
  --env dev --git_sha $(git rev-parse HEAD) --branch main --job_run_id 0
```

El deploy del endpoint tambien puede lanzarse manualmente sin pasar por el job:

```bash
uv run python scripts/deploy_models.py \
  --root_path /Workspace/Users/<user>/.bundle/dev/weather-forecast \
  --env dev --model classifier

uv run python scripts/deploy_models.py \
  --root_path /Workspace/Users/<user>/.bundle/dev/weather-forecast \
  --env dev --model regressor
```

---

## Fase 7: CI/CD

### CI (Pull Requests a main)

`.github/workflows/ci.yml`:
1. `uv sync --extra test`
2. `uv run pre-commit run --all-files`
3. `uv run pytest -m "not ci_exclude"`

### CD (Push a main)

`.github/workflows/cd.yml`:
- Matrix strategy: deploy a `test` y `prod` en paralelo.
- Autenticacion via `DATABRICKS_TOKEN` (secret de GitHub por entorno).
- Variables requeridas en GitHub: `DATABRICKS_HOST` (var), `DATABRICKS_TOKEN` (secret).
- En prod: crea git tag con version de `version.txt` y hace push.

```bash
databricks bundle deploy \
  --var="git_sha=${{ github.sha }}" \
  --var="branch=${{ github.ref_name }}"
```

---

## Fase 8: Monitoreo (post-deploy)

### Drift detection con Lakehouse Monitor

Configurar Lakehouse Monitor sobre `gold_weather` usando el SDK de Databricks:

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import MonitorCronSchedule, MonitorTimeSeries

w = WorkspaceClient()

# Crear monitor (primera ejecucion)
w.quality_monitors.create(
    table_name=config.gold_table,           # catalogo.schema.gold_weather
    assets_dir="/Shared/monitoring/...",
    output_schema_name="catalogo.schema",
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

# Refrescar (ejecuciones posteriores)
w.quality_monitors.run_refresh(table_name=config.gold_table)
```

El patron crear-o-refrescar en `MonitoringManager.create_or_update_monitor()`:
- Intenta `w.quality_monitors.get(table_name=...)` para ver si ya existe.
- Si falla la excepcion (no existe): llama a `create()`.
- Si existe: llama a `run_refresh()`.

Las metricas de perfil y drift se escriben en el mismo schema en tablas con sufijo
`_monitor_profile_metrics` y `_monitor_drift_metrics`.

### Metricas de serving

- Latencia del endpoint.
- Tasa de errores.
- Volumen de requests.

---

## Problemas conocidos y soluciones

| # | Problema | Solucion |
|---|----------|----------|
| 1 | `EndpointCoreConfigInput` requiere `name` (SDK >= 0.50) | Pasar `name=self.endpoint_name` al construir `EndpointCoreConfigInput` |
| 2 | `record_count` falla con tipo INT | Usar `BIGINT` en el DDL de Bronze (pandas infiere int64 -> LongType) |
| 3 | `ingestion_timestamp` falla como string | Usar `datetime.now(timezone.utc)` sin `.isoformat()` |
| 4 | CDF en Bronze no funciona desde version 0 | Silver lee Bronze con `spark.read.format("delta").table(...)` sin CDF |
| 5 | Multiples perfiles CLI para el mismo host | Siempre usar `--profile prueba` en todos los comandos CLI |
| 6 | Job de training requiere variables | Pasar `--var="git_sha=<sha>" --var="branch=<branch>"` |
| 7 | CANNOT_MERGE_TYPE: mezcla de LongType y DoubleType en una columna | Castear todos los campos numericos del JSON con `float()` o `int()` en `flatten_forecast()`. `wind_gust` es el caso mas comun: `float(wind["gust"]) if "gust" in wind else None` |
| 8 | CANNOT_MERGE_TYPE por DDL FLOAT/INT vs Python DoubleType/LongType | Usar `DOUBLE` en DDL para decimales y `BIGINT` para enteros. Aplicar `.cast("long")` a IDs calculados con `row_number()` |
| 9 | `AttributeError: 'ModelRegistryAPI' has no attribute 'get_model_version_by_alias'` | Metodo removido en MLflow >= 3.1. Iterar con `search_model_versions` y llamar `get_model_version(name, version)` por cada version para obtener aliases |
| 10 | `NotImplementedError: Pendiente - Fase 5` al ejecutar `train_models` | El DAG ejecuta `deploy_classifier/regressor` si el modelo mejora. Modelos y Serving deben implementarse juntos antes de correr el job |
| 11 | `TypeError: argument of type 'method' is not iterable` en `v.aliases` | En MLflow >= 3.1 `aliases` puede ser callable. Usar: `raw = v.aliases; aliases = (raw() if callable(raw) else raw) or []` |
| 12 | `UC Model Versions gathered through search_model_versions do not have aliases` | `search_model_versions` no incluye aliases en UC. Llamar `get_model_version(name, version)` por cada version devuelta |

---

## Orden de ejecucion recomendado

| Paso | Fase | Descripcion | Estado |
|------|------|-------------|--------|
| 1 | 0 | Ejecutar `/entorno weather-forecast` | Hecho |
| 2 | 1 | Ingestion (OpenWeatherClient + BronzeWriter + tests) | Hecho |
| 3 | 2 | Transformer Silver (star schema + tests) | Hecho |
| 4 | 3 | Feature Engineering Gold (features + splits + tests) | Hecho |
| 5 | 4 | RainClassifier (train + log + register + tests) | Hecho |
| 6 | 4 | TempRegressor (train + log + register + tests) | Hecho |
| 7 | 5 | project_config.yml y databricks.yml | Hecho |
| 8 | 6 | 4 Databricks Workflows | Hecho |
| 9 | 7 | CI/CD | Hecho |
| 10 | 8 | Monitoreo | Pendiente |

---

## Validacion final

- [ ] `uv sync --extra test` instala sin errores.
- [ ] `uv run pytest -m "not ci_exclude"` pasa todos los tests.
- [ ] `uv run pre-commit run --all-files` pasa sin errores.
- [ ] `databricks bundle validate -t dev --profile prueba` no reporta errores.
- [ ] La ingestion descarga datos para las 6 ciudades y los guarda en Bronze.
- [ ] La transformacion Silver produce las 4 tablas del star schema limpias y tipadas.
- [ ] El feature engineering Gold genera todas las features y los 4 splits de train/test.
- [ ] Ambos modelos se entrenan, evaluan y registran en Unity Catalog.
- [ ] Los quality gates funcionan (modelo malo no reemplaza al bueno).
- [ ] Los aliases `@latest-model` apuntan a las versiones correctas.
- [ ] Los serving endpoints responden correctamente a requests de prueba.

---

## Notas de estilo

- Sin emojis en codigo ni documentacion.
- `uv` como gestor de paquetes, nunca pip directamente.
- Ambientes: dev / test / prod.
- Scripts incluidos en el linting de pre-commit.
- Ruff con linea de 120 caracteres.
- Docstrings en todas las clases y metodos publicos.
- Loguru para logging, no print().
- Pydantic para configuracion.
- API Key nunca hardcodeada ni commiteada.
- Scripts con `# %%` para ejecucion interactiva chunk a chunk en VS Code (Databricks Connect).
- `parse_known_args()` en scripts de entrenamiento para compatibilidad interactiva y como job.

### Reglas: 
**Regla derivada:** Siempre que se utilice `spark.createDataFrame` a partir de tipos de datos de Python (listas, dicts), declarar y pasar explícitamente el esquema usando el parámetro `schema`. Nunca dejar que Spark infiera el esquema de colecciones grandes.

Tomar de referencia la estructura del proyecto C:\Users\angel.ajcabul\Downloads\AI_Projects\Databricks\VibeCoding\ClaudeWeather5_