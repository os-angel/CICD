# Funcion de cada directorio y archivo - weather-forecast-5

Referencia rapida de que hace cada parte del proyecto. Seguir este orden para entender
el flujo completo: datos crudos -> features -> modelos -> serving -> monitoreo.

---

## Raiz del proyecto

| Archivo | Que hace |
|---------|----------|
| `project_config.yml` | Fuente de verdad de toda la configuracion. Define catalogs por entorno (dev/test/prod), ciudades con coordenadas, hiperparametros de modelos, lista de features numericas y categoricas, nombres de targets. Todo el codigo lee de aqui via `ProjectConfig`. |
| `databricks.yml` | Punto de entrada del Databricks Asset Bundle. Define el nombre del bundle, variables globales (`git_sha`, `branch`, `schedule_pause_status`), el artifact wheel a construir, y los 5 archivos de recursos a incluir. Declara los 3 targets: dev, test, prod. |
| `pyproject.toml` | Dependencias del proyecto gestionadas con uv. Separa dependencias de produccion (lightgbm, mlflow, databricks-sdk) de las de desarrollo (databricks-connect, pre-commit) y de test (pytest). Configura Ruff para linting y formato. |
| `.pre-commit-config.yaml` | Hooks que corren antes de cada commit: Ruff (linting + formato), check-yaml, check-toml, trailing-whitespace. Garantiza calidad de codigo sin esfuerzo manual. |
| `Checkpoints.md` | Tracker de progreso del proyecto. Una tabla con el estado de cada fase (Dev/Test/Prod). Claude lo lee al inicio de cada sesion para saber donde esta el proyecto y lo actualiza al terminar cada fase. |
| `PlanClima.md` | Diseno completo del proyecto. Describe cada clase, metodo, tabla y decision de arquitectura. Es la fuente de verdad de lo que se debe construir. Claude lo consulta antes de implementar cualquier fase. |
| `errores.md` | 31 errores reales encontrados durante el desarrollo, cada uno con causa raiz, codigo del problema, solucion aplicada y regla derivada. Consultar antes de implementar serving o modelos. |
| `funcion.md` | Este archivo. Explica que hace cada directorio y script. |
| `version.txt` | Numero de version del paquete (SemVer). Lo usa el CD para crear el git tag al hacer merge a main. |
| `.env.example` | Plantilla del archivo .env local. Solo contiene `OPENWEATHER_API_KEY`. Las credenciales de Databricks van en `~/.databrickscfg`, nunca aqui. |

---

## src/weather_forecast_5/ — Codigo de produccion (empaquetado como wheel)

Todo lo que esta en `src/` se instala como paquete Python (`weather_forecast_5`) en el
entorno del job de Databricks. Es el codigo que se despliega al workspace.

### config.py

Define tres modelos Pydantic: `LocationConfig` (ciudad con lat/lon/departamento),
`ClassifierParams` y `RegressorParams` (hiperparametros LightGBM), y `ProjectConfig`
(configuracion completa del proyecto).

`ProjectConfig.from_yaml(path, env)` carga el YAML y devuelve la instancia para el
entorno indicado. Expone propiedades que calculan los nombres completos de todas las
tablas Delta (`bronze_table`, `dim_city_table`, `gold_table`, `train_classifier_table`,
etc.) y de los modelos en Unity Catalog (`classifier_model_name`, `regressor_model_name`).

Todas las clases de todas las fases reciben un `ProjectConfig` como primer argumento.

### utils.py

Dos helpers: `is_databricks()` detecta si el codigo corre dentro de Databricks
(para elegir entre DatabricksSession y SparkSession local), y `get_dbr_host()` devuelve
el host del workspace desde las variables de entorno.

### ingestion/openweather_client.py

Clase `OpenWeatherClient`. Encapsula el consumo del endpoint de pronostico de
OpenWeather (`/data/2.5/forecast`). Recibe `api_key`, `lat` y `lon` en el constructor.
`fetch_forecast()` hace el GET con timeout de 30s y devuelve el JSON crudo como dict.
No transforma nada: devuelve exactamente lo que llega de la API.

### bronze/raw_writer.py

Clase `BronzeWriter`. Recibe el JSON crudo de una ciudad y lo persiste en la tabla
Delta `bronze_weather` con 4 columnas: `raw_json` (el JSON completo como string),
`city_name` (nombre canonico del config), `record_count` (cantidad de periodos en el
JSON) e `ingestion_timestamp` (datetime UTC del momento de la ingesta).

`_ensure_table_with_cdf()` crea la tabla con Change Data Feed habilitado si no existe.
`write_raw(raw_data, location_name)` llama al ensure y escribe una fila por ciudad.

### silver/transformer.py

Clase `SilverTransformer`. Transforma los JSON crudos de Bronze en un star schema de
4 tablas Delta: `dim_city`, `dim_weather_main`, `dim_weather_description` y
`fact_weather`.

`flatten_forecast()` aplana un JSON de OpenWeather (40 periodos de 3h) a una lista
de dicts con los 21 campos del esquema plano. `transform()` orquesta todo: lee Bronze,
aplana cada fila, deduplica, crea/actualiza las dimensiones con MERGE y escribe
`fact_weather` tambien con MERGE (PK: `forecast_dt + city_id`).

Las dimensiones usan IDs secuenciales enteros. `dim_city` tiene un ID fijo por ciudad
(posicion en el config). `dim_weather_main` y `dim_weather_description` asignan IDs
nuevos solo a categorias que no existen todavia.

### gold/feature_engineer.py

Clase `FeatureEngineer`. Une el star schema Silver y genera todas las features para
los modelos de ML.

`build_features()` ejecuta el pipeline completo:
1. Join de `fact_weather` con las 3 dimensiones.
2. Features temporales: `hour`, `month`, `day_of_week`, `is_night`.
3. Features meteorologicas derivadas: `temp_range`, `feels_like_diff`,
   `humidity_pressure_ratio`, `is_windy`, `wind_direction_cat` (8 puntos cardinales).
4. Rolling features con ventana de 4 periodos (12h): `temp_rolling_avg_12h`,
   `humidity_rolling_avg_12h`, `rain_cumulative_12h`.
5. Targets con lead sobre la siguiente fila: `will_rain` (llueve en el proximo periodo),
   `next_temp` (temperatura del proximo periodo).
6. Escribe `gold_weather` en overwrite.
7. Split cronologico 80/20: percentil 80 de `forecast_dt` como punto de corte.
   Genera 4 tablas: `train_set_classifier`, `test_set_classifier`,
   `train_set_regressor`, `test_set_regressor`.

### models/rain_classifier.py

Clase `RainClassifier`. Entrena un modelo de clasificacion binaria para predecir si
lloverا en el proximo periodo de 3h (`will_rain`).

Pipeline sklearn: `OrdinalEncoder` para features categoricas + `LGBMClassifier`.
`load_data()` lee los splits del clasificador desde Gold. `prepare_features()` construye
el pipeline. `train()` ajusta el modelo y calcula metricas: F1, precision, recall, AUC-ROC.
`log_model()` registra el run en MLflow con la firma del modelo (requerida por UC).
`model_improved(new_f1)` compara el F1 con la version `latest-model` anterior.
`register_model(uri)` registra en Unity Catalog y asigna el alias `latest-model`.

### models/temp_regressor.py

Clase `TempRegressor`. Identica en estructura a `RainClassifier` pero para regresion:
predice la temperatura del siguiente periodo (`next_temp`) con `LGBMRegressor`.
Metricas: RMSE, MAE, R2. El quality gate es `nuevo_rmse <= rmse_anterior` (menor es mejor).

### serving/model_serving.py

Clase `ModelServing`. Despliega o actualiza endpoints de Databricks Model Serving para
ambos modelos.

`__init__(config, model_type)` deriva el nombre del endpoint desde el schema:
`{schema_name.replace("_","-")}-rain-classifier` o `-temp-regressor`.
`_get_latest_version()` resuelve el numero de version via el alias `latest-model`.
  IMPORTANTE: Unity Catalog no incluye aliases en los resultados de `search_model_versions`.
  El patron correcto es: iterar versiones con `search_model_versions`, luego llamar
  `get_model_version(name, version)` individualmente para obtener los aliases.
  El campo `aliases` en MLflow >= 3.1 puede ser callable; usar `(raw() if callable(raw) else raw) or []`.
  `get_model_version_by_alias` fue removido de la interfaz publica en MLflow >= 3.1, no usarlo.
`_wait_endpoint_stable(w)` hace polling cada 30s hasta que el endpoint este en
`NOT_UPDATING + READY` antes de intentar un update (evita ResourceConflict).
`deploy_or_update_serving_endpoint()` crea el endpoint si no existe o lo actualiza si
ya esta. Usa `ServedEntityInput`/`served_entities` (API Unity Catalog). Las llamadas
son no bloqueantes: el endpoint inicializa en background.

### monitoring/monitor.py

Clase `MonitoringManager`. Configura y gestiona el Lakehouse Monitor sobre la tabla
`gold_weather` para detectar drift en las features meteorologicas.

`create_or_update_monitor()` crea el monitor si no existe (perfil `MonitorTimeSeries`
con `forecast_dt` como timestamp, granularidades diaria y semanal, slice por `city_name`,
schedule los lunes a las 8am Guatemala). Si el monitor ya existe, lanza un refresh.
`run_refresh()` lanza un refresh manual.

El monitor genera automaticamente tablas de metricas en el schema gold que se pueden
consultar via SQL o visualizar en Catalog > tabla > pestaña Quality.

---

## scripts/ — Puntos de entrada de los jobs

Cada script corresponde a un job de Databricks. Todos tienen el mismo patron:
`# %%` para ejecucion celda por celda en VS Code, `parse_known_args()` para
compatibilidad interactiva, y el patron `try/except NameError` para resolver el path
de `project_config.yml` tanto en local como en serverless.

| Script | Job que ejecuta | Que hace |
|--------|----------------|----------|
| `ingest_data.py` | `ingestion_bronze` | Itera las 6 ciudades del config. Por cada una instancia `OpenWeatherClient`, llama a la API y escribe el resultado en Bronze con `BronzeWriter`. Una ejecucion escribe 6 filas. |
| `transform_silver.py` | `transform_silver` | Instancia `SilverTransformer` y llama a `transform()`. Lee toda la tabla Bronze, aplana los JSONs y actualiza el star schema Silver (4 tablas). |
| `build_gold.py` | `build_gold` | Instancia `FeatureEngineer` y llama a `build_features()`. Genera la tabla `gold_weather` con todas las features y los 4 splits de entrenamiento/test. |
| `train_classifier.py` | `train_models` (tarea `train_classifier`) | Carga datos, hace EDA con 3 graficas, entrena `RainClassifier`, loguea en MLflow, compara con el modelo anterior y registra en UC si mejora. Setea el task value `classifier_updated` (1 o 0) para el DAG condicional. |
| `train_regressor.py` | `train_models` (tarea `train_regressor`) | Identico al clasificador pero para `TempRegressor`. Setea `regressor_updated`. |
| `deploy_models.py` | `train_models` (tareas `deploy_classifier` / `deploy_regressor`) | Recibe `--model classifier` o `--model regressor`. Instancia `ModelServing` y llama a `deploy_or_update_serving_endpoint()`. Solo se ejecuta si el modelo mejoro (controlado por el condition_task del DAG). |
| `refresh_monitor.py` | `refresh_monitor` | Instancia `MonitoringManager` y llama a `create_or_update_monitor()`. Crea el monitor en la primera ejecucion; en las siguientes lanza un refresh. |

---

## notebooks/ — Exploracion interactiva (solo lectura)

Los notebooks se ejecutan celda por celda desde VS Code con Databricks Connect.
No modifican datos ni esquemas. Son herramientas de inspeccion y validacion.

| Notebook | Cuando usarlo | Que muestra |
|----------|--------------|-------------|
| `01_bronze_eda.py` | Despues de correr `ingestion_bronze` | Schema de la tabla Bronze, conteo de registros por ciudad, rango de fechas, ejemplo de JSON crudo. Verifica que la ingesta escribio datos correctamente. |
| `02_silver_eda.py` | Despues de correr `transform_silver` | Schema y conteos de las 4 tablas Silver, muestras de dimensiones, integridad referencial (fact sin city_id valido, etc.), distribucion de categorias de clima. Graficas de temperatura y humedad promedio por ciudad y hora. |
| `03_gold_eda.py` | Despues de correr `build_gold` y con endpoints en READY | EDA completo de features: estadisticas, distribucion de targets, rolling features, verificacion de splits. Cuatro graficas de distribucion. Seccion de test de serving endpoints: envia 20 muestras reales a cada endpoint y muestra prediccion vs real con graficas comparativas. |

---

## tests/ — Tests unitarios

Se corren localmente con `uv run pytest -m "not ci_exclude"`. Los tests marcados con
`@pytest.mark.ci_exclude` requieren Spark o Databricks real y se excluyen en CI local.

| Archivo | Que prueba |
|---------|-----------|
| `conftest.py` | Fixtures compartidos: `sample_config` (ProjectConfig con valores de prueba sin necesidad de YAML real) y `sample_openweather_response` (respuesta simulada de la API con 2 periodos). |
| `test_openweather_client.py` | `OpenWeatherClient`: mock de `requests.get`, verifica que retorna dict con keys correctas, que lanza `HTTPError` en 401, que `cnt` coincide con `len(result["list"])`. |
| `test_transformer.py` | `SilverTransformer.flatten_forecast()`: verifica los 21 campos del esquema plano, que incluye `department`, que `rain_3h` es 0.0 cuando no hay campo `rain`, que `rain_3h` se popula cuando si hay. |
| `test_feature_engineer.py` | `FeatureEngineer`: verifica nombres de tablas en `__init__`, verifica que `_wind_direction_cat` construye la expresion Column sin error. |
| `test_rain_classifier.py` | `RainClassifier`: verifica que el pipeline tiene pasos `preprocessor` y `classifier`, entrena con datos sinteticos de las 21 features y verifica que las predicciones son subconjunto de `{0, 1}`. |

---

## resources/ — Definicion de los jobs de Databricks

Cada archivo YAML define un job del bundle. Se incluyen en `databricks.yml`.
Todos usan serverless compute (client 3) y el wheel del proyecto como dependencia.

| Archivo | Job | Schedule | Descripcion |
|---------|-----|----------|-------------|
| `01_ingestion_bronze.yml` | `ingestion_bronze` | Cada 6h (0:00, 6:00, 12:00, 18:00 Guatemala) | Descarga pronosticos de OpenWeather para las 6 ciudades y los guarda en Bronze. Es el unico job con schedule automatico en produccion. |
| `02_transform_silver.yml` | `transform_silver` | Sin schedule (manual) | Transforma Bronze a Silver. Se corre despues de la ingestion cuando se necesita actualizar el star schema. |
| `03_build_gold.yml` | `build_gold` | Sin schedule (manual) | Genera las features Gold y los splits de entrenamiento. Se corre antes de training cuando hay datos nuevos. |
| `04_train_models.yml` | `train_models` | Lunes 6am Guatemala | DAG condicional con 6 tareas: train_classifier y train_regressor en paralelo, dos condition_tasks que evaluan si el modelo mejoro, y deploy_classifier / deploy_regressor que solo corren si el condition es verdadero. Requiere las variables `git_sha` y `branch`. |
| `05_refresh_monitor.yml` | `refresh_monitor` | Sin schedule (manual) | Crea el Lakehouse Monitor en la primera ejecucion. En ejecuciones posteriores lanza un refresh de las metricas de drift. |

---

## .github/workflows/ — CI/CD

| Archivo | Cuando corre | Que hace |
|---------|-------------|----------|
| `ci.yml` | En cada Pull Request hacia `main` | Instala dependencias con `uv sync --extra test`, corre `pre-commit run --all-files` para linting y formato, corre `pytest -m "not ci_exclude"` para tests locales. El PR no se puede mergear si falla. |
| `cd.yml` | En cada push a `main` (merge de PR) | Despliega el bundle en paralelo a los targets `test` y `prod` usando `databricks bundle deploy`. En prod crea un git tag con la version de `version.txt`. Usa `DATABRICKS_TOKEN` y `DATABRICKS_HOST` como secrets de GitHub por entorno. |
