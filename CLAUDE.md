# CLAUDE.md - weather-forecast7

Instrucciones para instancias de Claude Code que trabajen en este repositorio.

## Regla principal

Antes de cualquier tarea, lee `Checkpoints.md` para saber en que fase esta el proyecto.
Al terminar de implementar una fase, marca su checkbox en `Checkpoints.md` y agrega la fecha y una nota.
Nunca marques una fase como completa si los tests no pasan o si el job fallo en ese ambiente.

## Contexto del proyecto

Pipeline MLOps de prediccion climatica para 6 ciudades de Guatemala.
Consume la API de OpenWeather, implementa Arquitectura Medallon (Bronze / Silver star schema / Gold)
y entrena modelos de clasificacion (lluvia si/no) y regresion (temperatura) con LightGBM.

Workspace Databricks: https://dbc-7569ac42-a8ff.cloud.databricks.com/
Profile CLI: prueba

## Arquitectura de capas

| Capa | Descripcion |
|------|-------------|
| Bronze | JSON crudo de OpenWeather, tabla bronze_weather con CDF |
| Silver | Star schema: dim_city, dim_weather_main, dim_weather_description, fact_weather |
| Gold | Features + splits cronologicos: gold_weather, train/test_set_classifier/regressor |
| Modelos | RainClassifier (LightGBM), TempRegressor (LightGBM), registrados en Unity Catalog |
| Serving | Endpoints de Databricks Model Serving para clasificador y regresor |
| Monitoreo | Lakehouse Monitor sobre gold_weather, lunes 8am Guatemala |

## Comandos de desarrollo

```bash
# Instalar dependencias
uv sync --extra dev --extra test

# Linting
uv run pre-commit run --all-files

# Tests locales (excluye los que requieren Databricks)
uv run pytest -m "not ci_exclude"

# Validar bundle
databricks bundle validate -t dev --profile prueba

# Desplegar
databricks bundle deploy -t dev --profile prueba

# Ejecutar job de ingestion
databricks bundle run ingestion_bronze -t dev --profile prueba

# Ejecutar job de training (requiere variables)
databricks bundle run train_models \
  --var="git_sha=$(git rev-parse HEAD)" \
  --var="branch=$(git branch --show-current)" \
  -t dev --profile prueba
```

## Convenciones de codigo

- Ruff para linting y formato, linea maxima de 120 caracteres.
- Loguru para logging, nunca print().
- Pydantic para toda configuracion estructurada.
- Secrets y API keys nunca en codigo ni en commits.
  En Databricks: dbutils.secrets.get(scope="weather", key="openweather_api_key").
  En local: variables de entorno via python-dotenv.
- Marcadores # %% solo en notebooks/, nunca en scripts/.
- parse_known_args() en todos los scripts para compatibilidad con ejecucion interactiva.
- Sin emojis en codigo ni documentacion.
- uv como gestor de paquetes, nunca pip directamente.
- Tests en tests/ con el mismo espejo de estructura que src/.
- Tests que requieren Spark o Databricks reales: marcar con @pytest.mark.ci_exclude.

## Reglas criticas de Spark y tipos

**Tipos en DDL y Python:**
- Usar DOUBLE (no FLOAT) para decimales en DDL.
- Usar BIGINT (no INT) para enteros en DDL.
- IDs calculados con row_number() deben tener .cast("long") explicito.
- wind_gust es especialmente problematico: float(wind["gust"]) if "gust" in wind else None.
  Algunos periodos retornan int, otros float; castear siempre.

**createDataFrame:**
- SIEMPRE pasar schema=StructType(...) explicito a spark.createDataFrame.
- La inferencia de esquema causa caida masiva de rendimiento en Serverless.

**Serverless Compute:**
- NUNCA usar .cache() ni .persist(). No soportados en Serverless v4.

**condition_task en jobs:**
- El operador es EQUAL_TO (string), no ==.

**MLflow aliases en Unity Catalog (MLflow >= 3.1):**
- get_model_version_by_alias fue removido. No usarlo.
- search_model_versions no incluye aliases en UC.
- Patron correcto:
  versions = client.search_model_versions(f"name='{model_name}'")
  for v in versions:
      full_v = client.get_model_version(name=model_name, version=v.version)
      raw = full_v.aliases
      aliases = (raw() if callable(raw) else raw) or []
      if "latest-model" in aliases: ...

**Modelos + Serving - acoplamiento critico:**
RainClassifier, TempRegressor y ModelServing DEBEN implementarse juntos en la misma sesion.
El DAG de train_models ejecuta deploy_classifier/regressor inmediatamente si el modelo mejora.
Si model_serving.py es un stub, el job fallara aunque el training haya terminado.

**Notebooks - resolver path del config:**
Todos los notebooks usan:
    _ROOT = Path(__file__).parent.parent
    config = ProjectConfig.from_yaml(_ROOT / "project_config.yml", env="dev")
No usar rutas relativas directas: con Databricks Connect el working directory no es la raiz.

**Jobs YAML - campo correcto para tareas Python:**
Usar `spark_python_task` (NO `python_script_task`). El campo `python_script_task` genera
"unknown field" (warning) que deriva en "No task defined" al hacer deploy.
El wheel va en `environments[].spec.dependencies: ../dist/package-*.whl` (wildcard, relativo
al resource YAML). La seccion `environments` debe ir ANTES de `tasks`.

**Bronze -> Silver - no usar CDF:**
Silver lee Bronze con spark.read.format("delta").table(...) sin CDF.
CREATE TABLE IF NOT EXISTS crea version 0 como DDL sin datos; readChangeFeed=True desde v0 falla.

**EndpointCoreConfigInput:**
Requiere name= como kwarg en SDK >= 0.50. Siempre pasar name=self.endpoint_name.
