# Errores encontrados en ClaudeWeather5 y ClaudeWeather7

Registro de errores reales durante el desarrollo, con su causa raiz y solucion aplicada.
Al final del proyecto, revisar este archivo para mejorar el scaffold base (/entorno).

---

## Error 1: FileNotFoundError project_config.yml en notebooks

**Cuando ocurre:** Al ejecutar el primer chunk de un notebook en VS Code con Databricks Connect.

**Error:**
```
FileNotFoundError: [Errno 2] No such file or directory: 'project_config.yml'
```

**Causa raiz:** `ProjectConfig.from_yaml("project_config.yml", env="dev")` usa un path relativo.
Con Databricks Connect, el working directory del proceso Python no es la raiz del proyecto,
por lo que el archivo no se encuentra.

**Solucion aplicada:** Resolver el path relativo al archivo del notebook usando `Path(__file__)`:

```python
from pathlib import Path

_ROOT = Path(__file__).parent.parent
config = ProjectConfig.from_yaml(_ROOT / "project_config.yml", env="dev")
```

**Mejora para el scaffold:** Todos los notebooks generados por /entorno deben incluir este
patron desde el inicio, no como stub sino como codigo funcional en la celda de Setup.

---

## Error 2: ImportError _with_origin al importar pyspark

**Cuando ocurre:** Al correr el notebook o los tests despues de instalar tanto
`databricks-connect` como `pyspark` en el mismo entorno.

**Error:**
```
ImportError: cannot import name '_with_origin' from 'pyspark.errors.utils'
(c:\...\.venv\Lib\site-packages\pyspark\errors\utils.py)
```

**Causa raiz:** `databricks-connect` incluye su propia version interna de PySpark.
Tener `pyspark` instalado por separado en el mismo venv genera un conflicto de importacion
entre las dos versiones.

**Solucion aplicada:** Remover `pyspark` del grupo `test` en `pyproject.toml`.
`databricks-connect` en las dependencias base ya provee PySpark.
Los tests que requieren Spark real estan marcados con `@pytest.mark.ci_exclude`,
por lo que CI no necesita PySpark de ninguna forma.

```toml
# Antes (conflicto)
test = [
    "pytest>=8.0,<9",
    "pyspark>=3.4,<4",   # <-- conflicto con databricks-connect
    ...
]

# Despues (correcto)
test = [
    "pytest>=8.0,<9",
    # sin pyspark: databricks-connect ya lo provee
    ...
]
```

**Regla derivada:** `databricks-connect` y `pyspark` no pueden coexistir en el mismo venv.
Elegir uno u otro segun el contexto:
- Desarrollo local con cluster: `databricks-connect`
- CI sin cluster (PySpark puro): `pyspark`

**Mejora para el scaffold:** En /entorno, si `databricks-connect` va en las dependencias base
(no en el grupo dev), el grupo test NO debe incluir `pyspark`. Agregar una nota en el
`pyproject.toml` generado explicando la exclusion mutua.

---

## Error 3: ImportError getLogLevel desde pyspark.sql.connect.client

**Cuando ocurre:** Al ejecutar el primer chunk del notebook con Databricks Connect.

**Error:**
```
ImportError: cannot import name 'getLogLevel' from 'pyspark.sql.connect.client' (unknown location)
```

**Causa raiz:** La version de `databricks-connect` instalada no coincide con el Databricks
Runtime (DBR) del cluster al que se conecta. La coincidencia debe ser exacta a nivel
major.minor. Por ejemplo:
- Cluster en DBR 15.4  ->  `databricks-connect>=15.4,<16`
- Cluster en DBR 16.4  ->  `databricks-connect>=16.4,<17`

El "(unknown location)" en el traceback confirma que el error viene del PySpark empaquetado
dentro de databricks-connect (un zip interno), no de un pyspark instalado por separado.

**Solucion:** Verificar la version del cluster en:
`Databricks workspace -> Compute -> [nombre del cluster] -> Runtime version`

Luego ajustar `databricks-connect` en `pyproject.toml` para que coincida y reinstalar:

```bash
uv sync
```

**Regla derivada:** La version de `databricks-connect` debe coincidir con el DBR del cluster.
No usar rangos amplios como `>=16.0,<17` si el cluster es 15.x. Usar el numero exacto
del cluster como piso: `databricks-connect>=15.4,<16`.

**Solucion aplicada:** Pinear a la version exacta que Databricks documenta para el entorno
serverless que se va a usar. Para serverless environment version 4 (Python 3.12):

```toml
"databricks-connect==17.2.3"
```

El import `from databricks.connect import DatabricksSession` funciona correctamente.

**Tabla de referencia (serverless compute para notebooks y jobs):**

| Entorno | databricks-connect | Python | Soporte hasta |
|---------|-------------------|--------|---------------|
| v4      | 17.2.3            | 3.12   | Ago 2028      |
| v3      | 16.4.2            | 3.12   | Jun 2028      |
| v2      | 15.4.5            | 3.11   | Nov 2027      |
| v1      | 14.3.7            | 3.10   | Mar 2027      |

**Regla critica:** El pin debe ser `==X.Y.Z` con la version exacta documentada por Databricks
para ese entorno. Un patch distinto (como 16.4.13 vs 16.4.2) puede tener bugs internos.

**Nota:** El SQL Warehouse serverless es diferente al Serverless Compute para notebooks.
El SQL Warehouse solo acepta SQL, no Python + Spark via Databricks Connect.

**Mejora para el scaffold:** En /entorno, preguntar la version del entorno serverless a usar
(o detectarla via CLI) y pinear `databricks-connect==X.Y.Z` con la version exacta
documentada. Actualizar la tabla de referencia si Databricks publica nuevas versiones.

---

## Error 4: DuplicateSectionError al inicializar DatabricksSession

**Cuando ocurre:** Al ejecutar el primer chunk del notebook despues de que la extension de
VS Code escribe el `.databrickscfg` varias veces.

**Error:**
```
configparser.DuplicateSectionError: While reading from '.databrickscfg' [line 12]:
section 'prueba' already exists
```

**Causa raiz:** La extension de Databricks para VS Code autogenera entradas en
`~/.databrickscfg` cada vez que se configura. Si el profile ya existe, lo escribe de
nuevo en lugar de reemplazarlo, resultando en secciones duplicadas.

**Solucion aplicada:** Editar `~/.databrickscfg` manualmente y dejar una sola entrada
por profile, con `serverless_compute_id=auto`:

```ini
[prueba]
host=https://<workspace>.cloud.databricks.com/
token=dapi...
serverless_compute_id=auto
```

**Mejora para el scaffold:** Agregar en README y CLAUDE.md una advertencia sobre este
comportamiento y las instrucciones para limpiar el archivo si aparece el error.

---

## Error 5: Cluster id or serverless required (databricks-connect 14.x+)

**Cuando ocurre:** Al llamar `DatabricksSession.builder.profile("prueba").getOrCreate()`
sin especificar compute en workspaces sin clusters activos.

**Error:**
```
Exception: Cluster id or serverless are required but were not specified.
```

**Causa raiz:** A partir de `databricks-connect 14.x`, el SDK requiere declarar
explicitamente el compute. No infiere serverless automaticamente.

**Solucion aplicada (dos capas):**

1. `~/.databrickscfg`: agregar `serverless_compute_id=auto` al profile.
   Nota: `serverless = true` NO funciona, es la clave incorrecta.

2. Builder del notebook:
```python
spark = DatabricksSession.builder.serverless(True).profile("prueba").getOrCreate()
```

**Mejora para el scaffold:** Todos los notebooks generados por /entorno deben incluir
`.serverless(True)` en el builder. Documentar `serverless_compute_id=auto` en README
y CLAUDE.md como paso obligatorio del setup inicial.

---

## Error 6: load_dotenv() causa conflicto de auth con el SDK de Databricks

**Cuando ocurre:** Al llamar `load_dotenv()` en cualquier script antes de inicializar
`DatabricksSession`, cuando el `.env` contiene variables de Databricks.

**Error:**
```
ValueError: validate: more than one authorization method configured: oauth and pat.
Env: DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
```

**Causa raiz:** La extension de VS Code escribe credenciales OAuth en el `.env` del
proyecto (`DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`). Cuando `load_dotenv()`
carga estas variables al entorno del proceso, el SDK de Databricks las combina con el
PAT token del `~/.databrickscfg` y detecta dos metodos de autenticacion simultaneos.

Este mismo conflicto impide usar el bundle sync y el Resource Explorer de la extension
de VS Code cuando las credenciales estan en ambas fuentes.

**Solucion aplicada:** Usar `dotenv_values()` en lugar de `load_dotenv()` para leer
solo las variables especificas que el script necesita, sin contaminar el entorno del
proceso:

```python
from dotenv import dotenv_values

_env = dotenv_values(_root / ".env")
api_key = _env.get("OPENWEATHER_API_KEY") or os.environ.get("OPENWEATHER_API_KEY", "")
```

**Regla derivada:** El `.env` del proyecto SOLO debe contener secretos de negocio
(API keys de terceros). Las credenciales de Databricks van UNICAMENTE en
`~/.databrickscfg`. Nunca duplicar en ambos lugares.

**Mejora para el scaffold:**
1. El `.env.example` generado por /entorno NO debe incluir DATABRICKS_HOST, DATABRICKS_TOKEN
   ni ninguna variable DATABRICKS_*. Solo secretos de negocio del proyecto.
2. Los scripts generados deben usar `dotenv_values()` en lugar de `load_dotenv()`.
3. Agregar en README y CLAUDE.md la advertencia: las credenciales de Databricks van
   solo en `~/.databrickscfg`, nunca en `.env`.

---

## Error 7: 01_bronze_eda.py no corre desde VS Code aunque si corre desde terminal

**Cuando ocurre:** Al ejecutar celdas del notebook con # %% desde VS Code (interactivo),
despues de que el mismo script corrio correctamente con `uv run python` desde el terminal.

**Error:**
```
ValueError: validate: more than one authorization method configured: oauth and pat.
```

**Causa raiz:** VS Code carga automaticamente el archivo `.env` del workspace antes de
ejecutar cualquier script Python. Esto lo controla la configuracion `python.envFile`
que apunta por defecto a `${workspaceFolder}/.env`.

Cuando la extension de Databricks escribe credenciales OAuth en el `.env`
(`DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`), VS Code las inyecta al proceso
Python automaticamente. El SDK de Databricks las combina con el PAT del `.databrickscfg`
y detecta dos metodos de auth.

Desde el terminal esto no ocurre porque `uv run python` no carga el `.env`
automaticamente (a menos que el script llame `load_dotenv()` explicitamente).

**Solucion aplicada (Opcion A, recomendada):** Limpiar el `.env` del proyecto.
Solo debe contener secretos de negocio del proyecto, nunca credenciales de Databricks:

```bash
# .env correcto
OPENWEATHER_API_KEY=tu_api_key_aqui

# Lineas a borrar del .env (si existen):
# DATABRICKS_HOST=...
# DATABRICKS_TOKEN=...
# DATABRICKS_CLIENT_ID=...
# DATABRICKS_CLIENT_SECRET=...
```

Las credenciales de Databricks van unicamente en `~/.databrickscfg`:

```ini
[prueba]
host=https://<workspace>.cloud.databricks.com/
token=dapi...
serverless_compute_id=auto
```

**Opcion B (alternativa):** Desactivar la carga automatica del .env en VS Code
agregando `"python.envFile": ""` en `.vscode/settings.json`. No recomendada porque
rompe otros proyectos del workspace.

**Impacto:** Este mismo conflicto impide usar el bundle sync y el Resource Explorer
de la extension de VS Code cuando las credenciales estan duplicadas.

**Mejora para el scaffold:**
1. El `.env.example` solo debe tener secretos de negocio, con un comentario explicito
   advirtiendo que las variables DATABRICKS_* NO van ahi.
2. Agregar en CLAUDE.md y README: "Si el notebook falla con 'more than one authorization
   method', verificar que el .env no tiene variables DATABRICKS_*".

---

## Error 8: NameError __file__ is not defined en modo interactivo de VS Code

**Cuando ocurre:** Al ejecutar la primera celda de un notebook con # %% desde VS Code
usando ipykernel (modo interactivo). No ocurre al correr el mismo archivo con
`uv run python notebooks/01_bronze_eda.py`.

**Error:**
```
NameError: name '__file__' is not defined
```

**Causa raiz:** `__file__` es un atributo que Python define automaticamente cuando
ejecuta un archivo como script. En modo interactivo (ipykernel, Jupyter, REPL),
el codigo no tiene un archivo asociado y `__file__` no existe.

El patron `Path(__file__).parent.parent` que funciona en scripts falla en notebooks
interactivos.

**Solucion aplicada:** Detectar el modo de ejecucion con try/except y buscar la raiz
del proyecto recorriendo los directorios padre desde `Path.cwd()`:

```python
try:
    _ROOT = Path(__file__).resolve().parent.parent
except NameError:
    # Modo interactivo (VS Code # %%, Jupyter): __file__ no existe
    _current = Path.cwd()
    _ROOT = next(
        (p for p in [_current, *_current.parents] if (p / "project_config.yml").exists()),
        _current,
    )
```

Este patron funciona en ambos modos: como script y como notebook interactivo.

**Mejora para el scaffold:** Todos los notebooks generados por /entorno deben usar
este patron desde el inicio en la celda de Setup, en lugar de
`Path(__file__).parent.parent` directamente.

---

## Error 9: Bundle Resource Explorer no encuentra scripts (path relativo incorrecto)

**Cuando ocurre:** Al abrir el Bundle Resource Explorer de la extension de VS Code de Databricks,
despues de tener resource YAMLs en `resources/` con rutas de la forma:

```yaml
spark_python_task:
  python_file: scripts/ingest_data.py
```

**Error:**
```
Error: file resources/scripts/ingest_data.py not found
```

**Causa raiz:** La extension de VS Code resuelve `python_file` como una ruta relativa al archivo
YAML que contiene la tarea (en `resources/`), no relativa a la raiz del bundle (donde esta
`databricks.yml`). Entonces `scripts/ingest_data.py` se interpreta como
`resources/scripts/ingest_data.py`, que no existe.

Nota: `databricks bundle validate` acepta ambas formas porque el CLI resuelve desde la raiz del
bundle. El error es especifico del Resource Explorer de la extension.

**Solucion aplicada:** Usar `../` para subir desde `resources/` a la raiz del bundle:

```yaml
spark_python_task:
  python_file: "../scripts/ingest_data.py"
```

Confirmado en el proyecto de referencia `marvel-characters`, que usa exactamente este patron.
`databricks bundle validate` sigue pasando con `Validation OK!`.

**Mejora para el scaffold:** En /entorno, todos los resource YAMLs generados deben usar
`"../scripts/nombre_script.py"` (con `../` y comillas) en `spark_python_task.python_file`.
Lo mismo aplica para rutas de WHL: `"../dist/*.whl"` en lugar de `"./dist/*.whl"`.
Ademas, agregar en `databricks.yml` la seccion `artifacts` para que el deploy haga el build
automaticamente:

```yaml
artifacts:
  default:
    type: whl
    build: uv build
    path: .
```

---

## Error 10: Only serverless compute is supported in the workspace

**Cuando ocurre:** Al ejecutar `databricks bundle deploy` con resource YAMLs que usan
`job_clusters` + `new_cluster` (compute clasico).

**Error:**
```
Error: cannot create job: Only serverless compute is supported in the workspace.
  with databricks_job.ingestion_bronze, ...
```

**Causa raiz:** El workspace de Databricks esta configurado para usar solo serverless compute.
Los jobs que especifican `job_clusters` con `new_cluster` (clusters clasicos) son rechazados
por la API de Databricks.

**Solucion aplicada:** Reemplazar `job_clusters` + `libraries` por `environments` con `spec`:

```yaml
# Antes (cluster clasico - falla en workspaces solo-serverless)
job_clusters:
  - job_cluster_key: main_cluster
    new_cluster:
      spark_version: "15.4.x-scala2.12"
      node_type_id: "i3.xlarge"
      num_workers: 1
tasks:
  - task_key: ingest_data
    job_cluster_key: main_cluster
    libraries:
      - whl: ../dist/weather_forecast_5-*.whl
    spark_python_task:
      python_file: "../scripts/ingest_data.py"

# Despues (serverless - correcto)
environments:
  - environment_key: default
    spec:
      client: "3"
      dependencies:
        - ../dist/weather_forecast_5-*.whl
tasks:
  - task_key: ingest_data
    environment_key: default
    spark_python_task:
      python_file: "../scripts/ingest_data.py"
```

**Mejora para el scaffold:** En /entorno, los resource YAMLs deben usar `environments` con
`spec.client` y `spec.dependencies` en lugar de `job_clusters`. Es el unico formato
compatible con workspaces que tienen serverless habilitado exclusivamente.

---

## Error 11: Invalid reference 'workspace.root_path' en resource YAMLs

**Cuando ocurre:** Al ejecutar `databricks bundle deploy` con parametros de tasks que usan
la sintaxis `{{workspace.root_path}}` o `{{bundle.target}}`.

**Error:**
```
Error: cannot create job: Invalid reference: 'workspace.root_path'. 'root_path' is unknown.
```

**Causa raiz:** Hay dos sintaxis de sustitucion en los bundles de Databricks y se confunden:

- `${}` — variables del bundle resueltas en tiempo de deploy (bundle vars, workspace vars).
  Ejemplos: `${bundle.target}`, `${workspace.root_path}`, `${var.git_sha}`.
- `{{}}` — valores de runtime del job resueltos cuando el job corre en Databricks.
  Ejemplos: `{{job.id}}`, `{{job.run_id}}`, `{{tasks.xxx.values.yyy}}`.

Usar `{{workspace.root_path}}` falla porque `workspace.root_path` no es un valor de runtime
del job, sino una variable del bundle que debe resolverse en deploy.

**Solucion aplicada:** Reemplazar `{{bundle.target}}` y `{{workspace.root_path}}` por
`${bundle.target}` y `${workspace.root_path}` en todos los resource YAMLs.

**Regla derivada:**
- `${...}` para todo lo que el CLI del bundle resuelve antes de crear el job: targets, paths, variables.
- `{{...}}` solo para valores que Databricks inyecta en tiempo de ejecucion del job: job.id, job.run_id, tasks.xxx.values.yyy.

---

## Error 12: CAST_OVERFLOW al hacer cast de CRC32 a INT

**Cuando ocurre:** Al ejecutar `SilverTransformer.transform()` en Databricks, cuando cualquier
ciudad o categoria de clima produce un CRC32 mayor a 2^31-1 (2,147,483,647).

**Error:**
```
[CAST_OVERFLOW] The value 'long' of the type "LONG" cannot be cast to "INTEGER" due to an overflow.
Use `try_cast` to tolerate overflow and return NULL instead. SQLSTATE: 22003
```

**Causa raiz:** `F.crc32()` en Spark devuelve un `LONG` (int64) en el rango [0, 2^32-1].
Hacer `.cast(IntegerType())` (int32 con signo, max = 2^31-1) causa overflow para valores
superiores al maximo positivo de int32.

**Solucion aplicada:** Usar `BIGINT` en el DDL de las tablas Silver para todos los IDs
derivados de CRC32, y eliminar el `.cast(IntegerType())`:

```python
# Antes (overflow para CRC32 > 2^31-1)
.withColumn("city_id", F.crc32(F.col("city_name")).cast(IntegerType()))

# Despues (correcto: LONG nativo de crc32)
.withColumn("city_id", F.crc32(F.col("city_name")))
```

Y en el DDL:
```sql
city_id BIGINT NOT NULL   -- en lugar de INT
```

**Regla derivada:** Nunca hacer cast de CRC32 a INT. CRC32 produce valores sin signo de 32 bits
que exceden el rango de INT con signo. Usar BIGINT si se usa hash, o mejor aun IDs secuenciales.

---

## Error 13: NameError __file__ is not defined en scripts corriendo en Databricks serverless

**Cuando ocurre:** Al ejecutar un script de Databricks Jobs con serverless compute. El mismo
script corre sin error con `uv run python scripts/ingest_data.py` desde la terminal local.

**Error:**
```
NameError: name '__file__' is not defined
  File .../scripts/ingest_data.py:25, in main()
      _root = Path(__file__).parent.parent
```

**Causa raiz:** Databricks serverless ejecuta los scripts via ipykernel (mismo mecanismo que
notebooks interactivos), donde `__file__` no existe. El Error 8 ya documentaba esto para
notebooks; aplica identicamente a scripts en jobs serverless.

**Solucion aplicada:** try/except con fallback a `args.root_path`. Los scripts reciben
`--root_path ${workspace.root_path}` como parametro del bundle. El bundle despliega
los archivos en `${root_path}/files/`, por lo que `project_config.yml` esta en
`Path(args.root_path) / "files" / "project_config.yml"`:

```python
try:
    _root = Path(__file__).resolve().parent.parent
except NameError:
    # Databricks serverless ejecuta via ipykernel: __file__ no existe.
    # El bundle despliega los archivos en ${root_path}/files/
    _root = Path(args.root_path) / "files"
config = ProjectConfig.from_yaml(_root / "project_config.yml", env=args.env)
```

**Mejora para el scaffold:** Todos los scripts generados por /entorno deben incluir este
patron en lugar de `Path(__file__).parent.parent` directamente. El parametro `--root_path`
que ya se define en todos los scripts es precisamente para resolver este caso.

**Nota:** Este mismo error ocurrio en `deploy_models.py` porque el stub generado por
/entorno usaba `ProjectConfig.from_yaml("project_config.yml", ...)` con un path
relativo hardcodeado, sin el patron `try/except NameError`. Todo script que cargue
`project_config.yml` debe usar `_root / "project_config.yml"` donde `_root` se
resuelve con el patron `try/except`. Ver tambien Error 18.

---

## Error 14: NOT NULL constraint violated en city_id (nombres de API vs config)

**Cuando ocurre:** Al ejecutar `SilverTransformer.transform()` despues de que Bronze almacena
el nombre de la ciudad devuelto por la API.

**Error:**
```
[DELTA_NOT_NULL_CONSTRAINT_VIOLATED] NOT NULL constraint violated for column: city_id.
```

**Causa raiz:** `BronzeWriter.write_raw()` extraia `city_name` de `raw_data["city"]["name"]`,
que es el nombre que devuelve la API de OpenWeather. Este nombre es inconsistente:
- Config: "Flores"      → API devuelve: "Municipio de Flores"
- Config: "San Marcos"  → API devuelve: "Soche"
- Config: "Coban"       → API devuelve: "Cobán" (con tilde)

Cuando Silver hace JOIN de `flat_df` con `dim_city` (que usa nombres del config),
las filas con nombres de API distintos no encuentran match y producen `city_id = NULL`.
La restriccion NOT NULL entonces falla al escribir en `fact_weather`.

**Solucion aplicada:** Agregar parametro `location_name: str` a `BronzeWriter.write_raw()`
y usar ese valor como `city_name` en lugar de `raw_data["city"]["name"]`. En `ingest_data.py`
se pasa `location.name` (nombre canonico del config):

```python
# BronzeWriter.write_raw ahora recibe el nombre canonico
writer.write_raw(raw_data, location.name)
```

**Regla derivada:** La ciudad en Bronze debe identificarse con el nombre canonico del config,
no con el nombre devuelto por la API. El nombre de la API es un dato del JSON, no un
identificador confiable.

**Mejora para el scaffold:** En /entorno, cuando un script itera sobre `config.locations`
y escribe a Bronze, siempre pasar `location.name` como identificador de ciudad, no leer
el nombre de la respuesta de la API externa.

---

## Error 15: IDs de dimension con CRC32 generan valores grandes e inconsistentes

**Cuando ocurre:** Al disenar un star schema donde los IDs de las dimensiones se derivan
de `F.crc32()` en lugar de secuencias simples.

**Problema:** CRC32 produce valores de hasta 4,294,967,295. Para dimensiones con pocos
registros (6 ciudades, ~10 categorias de clima) estos IDs son innecesariamente grandes,
requieren BIGINT, y son dificiles de inspeccionar en tablas de EDA.

**Solucion aplicada:** IDs secuenciales enteros para todas las dimensiones:

- `dim_city`: posicion en `config.locations` + 1 → valores 1, 2, 3, 4, 5, 6
- `dim_weather_main`: `max_id_existente + row_number()` sobre nuevas categorias, ordenadas
  alfabeticamente para determinismo entre runs
- `dim_weather_description`: idem

`fact_weather` obtiene los IDs por JOIN con las dims, no por calculo de hash.

**Regla derivada:** Para dimensiones de catalogo (ciudades, categorias conocidas), usar
IDs secuenciales INT. Reservar hashes solo cuando se necesite derivar un ID sin consultar
la base de datos (caso de uso raro en star schemas).

**Mejora para el scaffold:** En /entorno, generar IDs secuenciales para todas las
dimensiones. Evitar CRC32 o MD5 como surrogate keys en tablas de dimension.

---

## Error 16: EDA notebooks generados con celdas que dropean tablas

**Cuando ocurre:** Al abrir `notebooks/02_silver_eda.py` (generado durante la implementacion
de Fase 2) y ejecutarlo para explorar los datos Silver.

**Problema:** El notebook incluia una celda de "Reset" con `DROP TABLE IF EXISTS` para
las 4 tablas Silver. Una celda de EDA no debe modificar datos ni esquemas:

```python
# Celda incorrecta en un notebook de EDA
spark.sql(f"DROP TABLE IF EXISTS {config.dim_city_table}")
spark.sql(f"DROP TABLE IF EXISTS {config.dim_weather_main_table}")
spark.sql(f"DROP TABLE IF EXISTS {config.dim_weather_description_table}")
spark.sql(f"DROP TABLE IF EXISTS {config.fact_weather_table}")
```

**Causa raiz:** La celda de Reset se creo durante el desarrollo como herramienta de
depuracion para limpiar tablas con schema incorrecto (cambios de INT a BIGINT, separacion
de schemas). Al terminar la fase de depuracion, la celda quedo en el notebook en lugar
de eliminarse o moverse a un script de mantenimiento separado.

**Solucion aplicada:** Eliminar todas las celdas que modifican datos del notebook de EDA.
El notebook ahora solo contiene operaciones de lectura: `spark.read`, `printSchema()`,
`show()`, `.count()`, `.groupBy()`, `.join()` y graficos con matplotlib.

Las operaciones de DROP TABLE, cuando sean necesarias, deben ejecutarse en una celda
temporal ad-hoc o en un script de mantenimiento dedicado, nunca como parte del flujo
normal del EDA.

**Regla derivada:** Los notebooks `*_eda.py` son de solo lectura. No deben contener
ninguna operacion de escritura: ni DROP, ni CREATE, ni INSERT, ni MERGE, ni DELETE.

**Mejora para el scaffold:** En /entorno, todos los notebooks de EDA deben generarse
exclusivamente con operaciones de lectura. Agregar un comentario al inicio de cada
notebook: "Este notebook es de solo lectura. No modifica tablas ni datos."

---

## Error 17: MlflowException al registrar en Unity Catalog sin firma del modelo

**Cuando ocurre:** Al llamar `mlflow.register_model()` para registrar un modelo en
Unity Catalog, cuando el modelo fue logueado con `mlflow.sklearn.log_model()` sin
especificar el parametro `signature`.

**Error:**
```
MlflowException: Model passed for registration did not contain any signature metadata.
All models in the Unity Catalog must be logged with a model signature containing both
input and output type specifications.
```

**Causa raiz:** Unity Catalog impone que todos los modelos registrados tengan una firma
(signature) que describa el schema de entrada y salida. El registro en el MLflow Tracking
Server clasico era opcional, pero en Unity Catalog es obligatorio. `mlflow.sklearn.log_model()`
sin `signature` genera el artefacto sin esa metadata.

**Solucion aplicada:** Inferir la firma a partir de los datos de entrenamiento y las
predicciones del pipeline, y pasarla en `log_model`:

```python
from mlflow.models import infer_signature

# Antes de mlflow.start_run:
input_sample = self._X_train.head(100)
predictions = self._pipeline.predict(input_sample)
signature = infer_signature(input_sample, predictions)

# Dentro de mlflow.start_run:
mlflow.sklearn.log_model(
    sk_model=self._pipeline,
    artifact_path="classifier",   # o "regressor"
    signature=signature,
)
```

`infer_signature` lee los tipos de las columnas de entrada (pandas DataFrame) y el tipo
de la salida (array de predicciones) y construye el schema automaticamente.

**Regla derivada:** En Unity Catalog, `mlflow.sklearn.log_model` (y cualquier otro
`mlflow.<flavor>.log_model`) siempre debe incluir el parametro `signature`. Sin el,
el modelo se loguea correctamente en el run pero falla al intentar registrarlo.

**Mejora para el scaffold:** En /entorno, todos los metodos `log_model` generados como
stubs deben incluir la firma de `infer_signature` desde el principio, con un comentario
que indique que es obligatorio para Unity Catalog.

---

## Error 18: ImportError ServedModelInputWorkloadSize no existe en databricks-sdk

**Cuando ocurre:** Al ejecutar `deploy_models.py` en Databricks serverless, cuando el
script intenta importar `ServedModelInputWorkloadSize` desde
`databricks.sdk.service.serving`.

**Error:**
```
ImportError: cannot import name 'ServedModelInputWorkloadSize' from
'databricks.sdk.service.serving'
```

**Causa raiz:** La clase `ServedModelInputWorkloadSize` no existe en la version del
SDK instalada en el entorno serverless. El campo `workload_size` de `ServedModelInput`
acepta directamente un string (`"Small"`, `"Medium"`, `"Large"`) sin necesidad de
importar un enum auxiliar.

**Solucion aplicada:** Eliminar el import de `ServedModelInputWorkloadSize` y pasar el
valor como string literal:

```python
# Antes (falla)
from databricks.sdk.service.serving import ServedModelInputWorkloadSize
served_model = ServedModelInput(
    workload_size=ServedModelInputWorkloadSize.SMALL,
)

# Despues (correcto)
served_model = ServedModelInput(
    workload_size="Small",
)
```

**Regla derivada:** En el SDK de Databricks, los campos de enum en las clases de
servicio generalmente aceptan strings directamente. Evitar importar enums auxiliares
del SDK para campos como `workload_size`, `workload_type`, etc. Usar strings literales
para mayor compatibilidad entre versiones.

**Mejora para el scaffold:** En /entorno, al generar codigo que usa el SDK de
Databricks para Model Serving, usar strings directos en lugar de enums del SDK.

---

## Error 19: TimeoutError en create_and_wait al crear endpoint de Model Serving

**Cuando ocurre:** Al ejecutar `deploy_models.py` en Databricks, cuando el endpoint
aun no existe y se llama a `w.serving_endpoints.create_and_wait()`.

**Error:**
```
TimeoutError: Timed out after 0:05:00
```

**Causa raiz:** `create_and_wait()` y `update_config_and_wait()` del SDK de Databricks
tienen un timeout por defecto de 5 minutos. Los endpoints de Model Serving tardan
tipicamente entre 5 y 15 minutos en pasar de `PENDING` a `READY`, especialmente
en la primera creacion.

**Solucion aplicada:** Pasar `timeout=datetime.timedelta(minutes=20)` en ambas
llamadas para dar margen suficiente a la inicializacion del endpoint:

```python
from datetime import timedelta

w.serving_endpoints.create_and_wait(
    name=self._endpoint_name,
    config=endpoint_config,
    timeout=timedelta(minutes=20),
)

w.serving_endpoints.update_config_and_wait(
    name=self._endpoint_name,
    served_models=[served_model],
    timeout=timedelta(minutes=20),
)
```

**Regla derivada:** Siempre especificar `timeout` explicito en `create_and_wait` y
`update_config_and_wait`. El default de 5 minutos es insuficiente para Model Serving.
20 minutos cubre la mayoria de los casos; endpoints con modelos grandes pueden
requerir mas.

---

## Error 20: ResourceConflict al actualizar endpoint que sigue en estado UPDATING

**Cuando ocurre:** Al llamar `update_config_and_wait()` en un endpoint que existe pero
aun no ha terminado de procesar una actualizacion anterior (estado `UPDATE_IN_PROGRESS`).

**Error:**
```
ResourceConflict: Endpoint served entities are currently being updated.
Please try again after the current update is no longer in progress.
```

**Causa raiz:** El run anterior termino con `TimeoutError` en el SDK (Error 19), pero
Databricks continuo procesando el endpoint en segundo plano. El nuevo run ve que el
endpoint ya existe y trata de actualizarlo inmediatamente, pero la API rechaza la
operacion porque hay una actualizacion en curso.

**Solucion aplicada:** Verificar el estado del endpoint antes de operar. Si esta en
`UPDATE_IN_PROGRESS`, hacer polling cada 30 segundos hasta que pase a `NOT_UPDATING`
y `READY`. Solo entonces hacer el update:

```python
def _wait_endpoint_stable(self, w, max_wait_minutes: int = 20) -> None:
    import time
    deadline = time.time() + max_wait_minutes * 60
    while time.time() < deadline:
        endpoint = w.serving_endpoints.get(self._endpoint_name)
        config_update = str(endpoint.state.config_update) if endpoint.state else ""
        ready = str(endpoint.state.ready) if endpoint.state else ""
        if "NOT_UPDATING" in config_update and "READY" in ready:
            return
        logger.info(f"Endpoint en estado {config_update}/{ready}. Esperando 30s...")
        time.sleep(30)
    raise TimeoutError(f"Endpoint no alcanzo estado estable en {max_wait_minutes} min.")
```

**Regla derivada:** Antes de cualquier operacion sobre un endpoint existente, verificar
que su estado sea `NOT_UPDATING` + `READY`. Los timeouts del SDK no garantizan que el
endpoint haya fallado — solo que el cliente dejo de esperar.

**Mejora para el scaffold:** En /entorno, el stub de ModelServing debe incluir este
patron de espera desde el inicio para manejar correctamente el ciclo de vida del endpoint.

---

## Error 21: FileNotFoundError project_config.yml en train scripts y deploy_models

**Cuando ocurre:** Al ejecutar el job `train_models` en Databricks serverless, en los
scripts `train_classifier.py` y `train_regressor.py`.

**Error:**
```
FileNotFoundError: [Errno 2] No such file or directory: 'project_config.yml'
```

**Causa raiz:** Los scripts de entrenamiento usaban un fallback complejo para resolver
el path de `project_config.yml` cuando `__file__` no esta definido (serverless):

```python
except NameError:
    _current = Path.cwd()
    _root = next(
        (p for p in [_current, *_current.parents] if (p / "project_config.yml").exists()),
        Path(args.root_path) / "files" if args.root_path else _current,
    )
```

El `next()` recorre el arbol de directorios desde `Path.cwd()` buscando
`project_config.yml`. En Databricks serverless, el cwd puede ser un path del
workspace donde la combinacion de `Path.exists()` y `open()` se comporta de forma
inesperada con el sistema de archivos FUSE/DBFS, produciendo un path que Python no
puede abrir con `open()`. El resultado es que `_root` termina siendo `.` o un path
invalido.

Los otros scripts (`ingest_data.py`, `transform_silver.py`, `build_gold.py`) usan el
patron simple probado:
```python
except NameError:
    _root = Path(args.root_path) / "files"
```
y funcionan correctamente porque el bundle siempre pasa `--root_path`.

**Solucion aplicada:** Reemplazar el fallback complejo por un patron explicito que
separa el caso job (root_path disponible) del caso interactivo (root_path vacio):

```python
try:
    _root = Path(__file__).resolve().parent.parent
except NameError:
    if args.root_path:
        # Databricks serverless job: usar root_path del bundle
        _root = Path(args.root_path) / "files"
    else:
        # Modo interactivo VS Code (# %%): buscar desde cwd
        _current = Path.cwd()
        _root = next(
            (p for p in [_current, *_current.parents] if (p / "project_config.yml").exists()),
            _current,
        )
```

**Regla derivada:** El fallback con `next()` buscando el config en el arbol de
directorios es seguro SOLO en modo interactivo local (VS Code + Databricks Connect),
donde el cwd es predecible. En scripts que corren como jobs serverless, siempre
usar `Path(args.root_path) / "files"` directamente.

**Mejora para el scaffold:** En /entorno, todos los scripts generados con `# %%`
(interactivos + job) deben usar el patron explicito con `if args.root_path` para
separar los dos casos, no el `next()` como unico fallback.

---

## Error 22: Endpoint de Model Serving atascado en IN_PROGRESS/NOT_READY por uso de API legacy

**Cuando ocurre:** Al crear o actualizar un endpoint de Model Serving para un modelo
registrado en Unity Catalog, cuando el codigo usa `ServedModelInput` con `served_models`
en lugar de `ServedEntityInput` con `served_entities`.

**Error observado:** El endpoint permanece indefinidamente en estado
`EndpointStateConfigUpdate.IN_PROGRESS/EndpointStateReady.NOT_READY` sin avanzar,
incluso despues de 20 minutos:

```
TimeoutError: Endpoint 'weather-forecast-rain-classifier' no alcanzo estado estable
en 20 minutos.
```

**Causa raiz:** `ServedModelInput` con `served_models` es la API **legacy** de Databricks
Model Serving, disenada para modelos en el MLflow Tracking Server clasico (no Unity Catalog).
Los modelos registrados en Unity Catalog (3 niveles: `catalog.schema.model`) deben usar
`ServedEntityInput` con `served_entities`. El backend de Databricks acepta la llamada
con la API legacy pero no puede provisionar el contenedor correctamente cuando el modelo
esta en UC, dejando el endpoint bloqueado en `IN_PROGRESS` para siempre.

**Solucion aplicada:** Reemplazar `ServedModelInput`/`served_models` por
`ServedEntityInput`/`served_entities`, y cambiar de llamadas bloqueantes a no bloqueantes:

```python
# Antes (API legacy — falla con modelos de Unity Catalog)
from databricks.sdk.service.serving import ServedModelInput

served_model = ServedModelInput(
    model_name=self._model_name,
    model_version=version,
    scale_to_zero_enabled=True,
    workload_size="Small",
    name=f"model-v{version}",
)
w.serving_endpoints.create_and_wait(
    config=EndpointCoreConfigInput(served_models=[served_model]),
    timeout=timedelta(minutes=20),
)

# Despues (API Unity Catalog — correcto)
from databricks.sdk.service.serving import ServedEntityInput

served_entity = ServedEntityInput(
    entity_name=self._model_name,
    entity_version=version,
    scale_to_zero_enabled=True,
    workload_size="Small",
)
w.serving_endpoints.create(
    name=self._endpoint_name,
    config=EndpointCoreConfigInput(
        name=self._endpoint_name,
        served_entities=[served_entity],
    ),
)
```

Las llamadas no bloqueantes (`create`, `update_config` en lugar de `create_and_wait`,
`update_config_and_wait`) evitan timeouts del SDK. El endpoint inicializa en background
y queda disponible en ~5-15 minutos.

**Accion requerida al corregir:** Los endpoints creados con la API legacy quedan en estado
roto permanente. Deben borrarse manualmente desde la UI de Databricks
(Serving > nombre del endpoint > Delete) antes de volver a ejecutar el script.

**Regla derivada:** Para modelos en Unity Catalog siempre usar:
- `ServedEntityInput` con `entity_name` y `entity_version`
- `served_entities=[...]` en `EndpointCoreConfigInput`
- Llamadas no bloqueantes (`create`, `update_config`) para evitar timeouts del SDK

**Mejora para el scaffold:** En /entorno, el stub de `ModelServing` debe usar
`ServedEntityInput`/`served_entities` desde el principio, dado que UC es el registro
estandar en todos los proyectos del equipo.

---

## Error 23: condition_task.op requiere el enum EQUAL_TO, no el operador "=="

**Cuando ocurre:** Al ejecutar `databricks bundle deploy` con un resource YAML que usa
`condition_task` con `op: "=="`.

**Error:**
```
Error: cannot create job: Missing required fields: settings.tasks.task.condition_task.op
```

**Causa raiz:** El campo `op` de `condition_task` en la API de Databricks Jobs acepta
el enum en mayusculas, no operadores de lenguaje de programacion. El valor `"=="` no es
reconocido y Terraform lo trata como si el campo estuviera ausente.

**Solucion aplicada:** Usar el valor enum correcto:

```yaml
# Incorrecto
condition_task:
  op: "=="

# Correcto
condition_task:
  op: EQUAL_TO
```

**Valores validos del enum op:**
- `EQUAL_TO`
- `NOT_EQUAL`
- `GREATER_THAN`
- `GREATER_THAN_OR_EQUAL`
- `LESS_THAN`
- `LESS_THAN_OR_EQUAL`

**Mejora para el scaffold:** En /entorno, los condition_task deben generarse con
`op: EQUAL_TO` en lugar de `op: "=="`.

---

## Error 24: SCHEMA_NOT_FOUND al usar un schema unico para todas las capas

**Cuando ocurre:** Al ejecutar cualquier job que crea o lee tablas Delta, cuando
el workspace ya tiene los schemas separados por capa y el config usa un schema unico.

**Error:**
```
[SCHEMA_NOT_FOUND] The schema `mlops_dev.weather_forecast` cannot be found.
Verify the spelling and correctness of the schema and catalog.
```

**Causa raiz:** El workspace tiene los schemas organizados por capa de la Arquitectura
Medallon, no en un schema unico:
- `mlops_dev.weather_forecast_bronze`
- `mlops_dev.weather_forecast_silver`
- `mlops_dev.weather_forecast_gold`

El `project_config.yml` y `config.py` usaban un solo campo `schema_name: weather_forecast`
que no corresponde a ningun schema existente en el workspace.

**Solucion aplicada:** Separar en tres campos en `project_config.yml`:

```yaml
dev:
  catalog_name: mlops_dev
  bronze_schema_name: weather_forecast_bronze
  silver_schema_name: weather_forecast_silver
  gold_schema_name: weather_forecast_gold
```

Y en `config.py`, tres campos en `ProjectConfig` con las propiedades de tabla
apuntando al schema correcto por capa:
- `bronze_table`: usa `bronze_schema_name`
- `dim_*_table`, `fact_weather_table`: usa `silver_schema_name`
- `gold_table`, `*_set_*_table`, `*_model_name`: usa `gold_schema_name`

**Regla derivada:** Siempre definir un schema por capa en proyectos con Arquitectura
Medallon. Un schema unico `weather_forecast` no es el patron del workspace; el patron
es `{nombre_proyecto}_{capa}`.

**Mejora para el scaffold:** En /entorno, el `project_config.yml` y `config.py`
generados deben usar tres campos de schema separados desde el inicio.

---

## Error 25: CANNOT_MERGE_TYPE DoubleType y LongType por campo sin cast explicito en flatten_forecast

**Cuando ocurre:** Al llamar `spark.createDataFrame(all_records)` en `SilverTransformer.transform()`,
antes de que las tablas Silver sean creadas.

**Error:**
```
[CANNOT_MERGE_TYPE] Can not merge type DoubleType and LongType. SQLSTATE: 42K09
```

**Causa raiz:** El campo `wind_gust` en `flatten_forecast` no tenia cast explicito:

```python
"wind_gust": wind.get("gust"),  # sin cast
```

La API de OpenWeather puede devolver `"gust"` como entero JSON (`5`) o como float JSON (`5.2`).
Python los lee como `int` y `float` respectivamente. Spark infiere `LongType` del `int` y
`DoubleType` del `float`. Cuando ambos aparecen en la misma lista `all_records` (distintos
periodos de distintas ciudades), `createDataFrame` falla al intentar unificar los tipos de
la columna `wind_gust`: `CANNOT_MERGE_TYPE DoubleType and LongType`.

El job falla en este punto, antes de llamar `_ensure_tables()`, por lo que las tablas
Silver no llegan a crearse.

**Solucion aplicada:** Cast explicito a float con fallback a None:

```python
# Antes (incorrecto)
"wind_gust": wind.get("gust"),

# Despues (correcto)
"wind_gust": float(wind["gust"]) if "gust" in wind else None,
```

**Problema secundario relacionado:** El DDL de `_ensure_tables` usaba `FLOAT` e `INT`
que mapean a `FloatType` e `IntegerType` (32 bits), mientras que Python `float` e `int`
infieren `DoubleType` y `LongType` (64 bits) en Spark. Aunque el error principal ocurre
antes del DDL, se corrigio preventivamente cambiando todos los tipos a `DOUBLE` y `BIGINT`,
y agregando `.cast("long")` a los IDs calculados con `row_number()`.

**Regla derivada:** Todo campo numerico en los dicts de `flatten_forecast` debe tener
cast explicito (`float(...)` o `int(...)`), incluyendo los campos opcionales que pueden
venir como int o float segun el periodo. Nunca usar `.get()` sin cast para valores numericos
cuando el tipo JSON puede variar entre entero y decimal.

**Mejora para el scaffold:** En /entorno, los stubs de metodos de aplanamiento deben
especialmente los opcionales. El DDL debe usar `DOUBLE` y `BIGINT` por defecto.

---

## Error 26: PERSIST TABLE is not supported on serverless compute

**Cuando ocurre:** Al intentar hacer `.cache()` o `.persist()` sobre un DataFrame en un entorno de Databricks Serverless (por ejemplo, en `SilverTransformer.transform()`).

**Error:**
```
AnalysisException: [NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE is not supported on serverless compute. SQLSTATE: 0A000
```

**Causa raiz:** La arquitectura Serverless de Databricks no soporta el almacenamiento en caché de RDDs/DataFrames en memoria o en disco de la misma manera que los clústeres clásicos. 

**Solucion aplicada:** Eliminar cualquier llamada a `.cache()`, `.persist()` o `.unpersist()` de los scripts destinados a correr en compute Serverless.

**Regla derivada:** Nunca utilizar `.cache()` en pipelines de MLOps orientados a Serverless. Optimizar las lecturas o la lógica en su lugar.

---

## Error 27: Caída severa de rendimiento al omitir schema en createDataFrame

**Cuando ocurre:** Al convertir una lista extensa de diccionarios de Python a un DataFrame de Spark (`spark.createDataFrame(all_records)`).

**Problema (No es un crash, es lentitud extrema):**
El proceso de transformación Silver pasa de tardar unos segundos a tomar mucho tiempo (lentitud extrema en ejecución local o Serverless).

**Causa raiz:** Al no proporcionar un parámetro `schema` predefinido (como un `StructType`), Spark se ve obligado a ejecutar un proceso de **Schema Inference**. Spark recorre toda la lista en Python, analiza cada elemento para adivinar el tipo de dato, y luego construye el DataFrame. Esto consume muchísimo CPU e impone una sobrecarga altísima en la serialización entre Python y la JVM.

**Solucion planificada/aplicada:** Proveer siempre un esquema explícito, ya sea mediante una cadena DDL o un `StructType`.

```python
# Malo (infiere esquema de los datos, muy lento):
flat_df = self._spark.createDataFrame(all_records)

# Bueno (usa esquema predefinido, inmediato):
flat_df = self._spark.createDataFrame(all_records, schema=_FLAT_SCHEMA)
```

**Regla derivada:** Siempre que se utilice `spark.createDataFrame` a partir de tipos de datos de Python (listas, dicts), declarar y pasar explícitamente el esquema usando el parámetro `schema`. Nunca dejar que Spark infiera el esquema de colecciones grandes.

---

## Error 28: AttributeError 'ModelRegistryAPI' no tiene get_model_version_by_alias en MLflow >= 3.1

**Cuando ocurre:** Al llamar `MlflowClient().get_model_version_by_alias(name, alias)` para
modelos en Unity Catalog desde un job en Databricks Serverless con MLflow >= 3.1.

**Error:**
```
AttributeError: 'ModelRegistryAPI' object has no attribute 'get_model_version_by_alias'
```

**Causa raiz:** En MLflow >= 3.1, la implementacion interna de `MlflowClient` delega las
operaciones del registry a un objeto `ModelRegistryAPI`. En la version del entorno Serverless,
`get_model_version_by_alias` fue removido de la interfaz publica de `ModelRegistryAPI` para
modelos de Unity Catalog.

**Solucion aplicada:** Reemplazar `get_model_version_by_alias` con `search_model_versions`
y filtrar por alias manualmente. Este metodo es estable en todas las versiones de MLflow:

```python
# Antes (falla en MLflow >= 3.1)
model_version = client.get_model_version_by_alias(name=model_name, alias="latest-model")

# Despues (funciona en todas las versiones)
versions = client.search_model_versions(f"name='{model_name}'")
prev = next(
    (v for v in versions if "latest-model" in (v.aliases or [])),
    None,
)
if prev is None:
    return True  # primer run, no hay modelo anterior
old_metric = client.get_run(prev.run_id).data.metrics.get("f1", 0.0)
```

**Regla derivada:** No usar `get_model_version_by_alias` en proyectos que usen MLflow >= 3.
Siempre usar `search_model_versions` + filtro de alias como patron estandar para el
quality gate de modelos en Unity Catalog.

---

## Error 29: NotImplementedError al ejecutar train_models porque Fase 5 (Serving) no estaba implementada

**Cuando ocurre:** Al correr el job `train_models` por primera vez cuando el modelo
mejora la metrica anterior (o cuando no hay modelo previo), lo que activa el
`condition_task` y dispara las tareas `deploy_classifier` y `deploy_regressor`.

**Error:**
```
NotImplementedError: Pendiente - Fase 5
Workload failed, see run output for details
```

**Causa raiz:** El DAG del job `train_models` incluye tareas de deploy (Fase 5) que se
ejecutan condicionalmente si el modelo mejora. En el primer run del training, no existe
modelo anterior, por lo que `model_improved()` retorna `True` y el quality gate pasa.
Las tareas `deploy_classifier` y `deploy_regressor` se activan e intentan correr
`deploy_models.py`, que aun tenia `raise NotImplementedError("Pendiente - Fase 5")`.

El training en si (Fase 4) completo exitosamente. El fallo ocurrio en la fase de deploy
del mismo job.

**Solucion aplicada:** Implementar `model_serving.py` y el stub de `deploy_models.py`
antes de ejecutar el job `train_models` en un ambiente donde el modelo puede mejorar
(es decir, siempre en el primer run).

**Regla derivada:** Fase 4 (Modelos) y Fase 5 (Serving) deben implementarse juntas antes
de ejecutar el job `train_models`. El DAG es un unico job: si el modelo mejora, el deploy
se activa en el mismo run. No es posible probar Fase 4 en aislamiento a menos que el
modelo no mejore (lo cual no ocurre en el primer run, cuando no hay modelo previo).

---

## Error 30: TypeError argument of type 'method' is not iterable al filtrar aliases de ModelVersion

**Cuando ocurre:** Al usar el operador `in` sobre `version.aliases` en un objeto
`ModelVersion` retornado por `search_model_versions`, tanto en `model_improved()`
(RainClassifier, TempRegressor) como en `_get_latest_version()` (ModelServing).

**Error:**
```
TypeError: argument of type 'method' is not iterable
```

**Causa raiz:** En MLflow >= 3.1 con Unity Catalog, `ModelVersion.aliases` es un
metodo callable, no una propiedad que retorna directamente una lista. Al escribir
`"latest-model" in v.aliases`, Python intenta iterar sobre el objeto metodo en lugar
de sobre el resultado de llamarlo, lo que produce este TypeError.

El patron `v.aliases or []` tampoco funciona porque un metodo es truthy, por lo que
`v.aliases or []` retorna el metodo mismo, y `in` falla igual.

**Solucion aplicada (intermedia):** Patron `callable()` para detectar si aliases es
metodo o propiedad. Reemplazado en Error 31 por la solucion definitiva.

**Regla derivada:** Nunca asumir que atributos de objetos del SDK de MLflow o Databricks
son propiedades puras. Cuando el tipo del atributo puede variar entre versiones
(propiedad vs metodo), usar `callable()` para detectarlo antes de iterar.

---

## Error 31: search_model_versions en UC no incluye aliases, hay que usar get_model_version

**Cuando ocurre:** Al iterar sobre los resultados de `search_model_versions` y leer
`v.aliases` para encontrar la version con alias `latest-model`.

**Error:**
```
Exception: UC Model Versions gathered through search_model_versions do not have aliases.
Please use get_model_version to obtain an individual version's aliases.
```

**Causa raiz:** En Unity Catalog, `search_model_versions` retorna objetos `ModelVersion`
con campos minimos por rendimiento. El campo `aliases` viene vacio o no se incluye en
la respuesta de busqueda. Para obtener los aliases de una version especifica, la API
de UC requiere una llamada individual a `get_model_version(name, version)`.

**Solucion aplicada:** Iterar sobre los numeros de version obtenidos con
`search_model_versions`, luego llamar `get_model_version` en cada uno y revisar el
campo aliases con el patron callable para compatibilidad:

```python
versions = client.search_model_versions(f"name='{model_name}'")
prev = None
for v in versions:
    full_v = client.get_model_version(name=model_name, version=v.version)
    raw = full_v.aliases
    aliases = (raw() if callable(raw) else raw) or []
    if "latest-model" in aliases:
        prev = full_v
        break
```

Aplicado en `rain_classifier.py`, `temp_regressor.py` y `model_serving.py`.

**Regla derivada:** Para operaciones de alias en Unity Catalog, nunca confiar en
`search_model_versions`. El flujo correcto es: `search_model_versions` para listar
versiones, `get_model_version` para obtener los aliases de cada una.

---

## Error 32: "No task defined" al usar python_script_task en DABs

**Cuando ocurre:** Al ejecutar `databricks bundle deploy` con jobs que tienen tareas Python.

**Error:**
```
Error: cannot create job: No task defined for transform_silver
  with databricks_job.transform_silver,
  on bundle.tf.json line 269, in resource.databricks_job.transform_silver
```

**Causa raiz:** El campo `python_script_task` no es reconocido por el schema del CLI de
Databricks Asset Bundles. El CLI lo reporta como "unknown field" (warning), pero al
generar el Terraform internamente la tarea queda sin configuracion valida, y Databricks
rechaza el job con "No task defined".

**Solucion aplicada:** Reemplazar `python_script_task` por `spark_python_task` en todos
los archivos de recursos YAML. Ambos ejecutan un script Python, pero `spark_python_task`
es el campo que el schema del CLI reconoce para tareas en serverless compute.

```yaml
# Incorrecto
tasks:
  - task_key: ingest_data
    python_script_task:
      python_file: "../scripts/ingest_data.py"

# Correcto
tasks:
  - task_key: ingest_data
    spark_python_task:
      python_file: "../scripts/ingest_data.py"
```

**Regla derivada:** En DABs, usar siempre `spark_python_task` para tareas que ejecutan
scripts Python, independientemente del tipo de compute. `python_script_task` no es un
campo valido en el schema del CLI aunque la API de Databricks Jobs si lo acepte.

---

## Error 33: Path del wheel en environments.spec.dependencies resuelto relativo al YAML

**Cuando ocurre:** Al ejecutar `databricks bundle deploy` con el wheel referenciado como
`./dist/weather_forecast7-*.whl` en `environments[].spec.dependencies`.

**Error:**
```
Error: file doesn't exist ./resources/dist/weather_forecast7-0.1.0-py3-none-any.whl
  at resources.jobs.ingestion_bronze.environments[0].spec.dependencies[0]
  in resources/01_ingestion_bronze.yml
```

**Causa raiz:** Los paths en `environments[].spec.dependencies` se resuelven relativos
al archivo YAML que los contiene (en `resources/`), no al bundle root. Un path `./dist/`
desde `resources/01_ingestion_bronze.yml` apunta a `resources/dist/`, que no existe.

**Solucion aplicada:** Cambiar el path a `../dist/weather_forecast7-*.whl` para subir
un nivel desde `resources/` hasta el bundle root, donde si existe `dist/` despues de
ejecutar `uv build`. Usar wildcard `*` en lugar de la version exacta para no tener que
actualizar el YAML en cada release.

```yaml
# Incorrecto (desde resources/01_ingestion_bronze.yml)
environments:
  - environment_key: default
    spec:
      client: "3"
      dependencies:
        - ./dist/weather_forecast7-0.1.0-py3-none-any.whl

# Correcto
environments:
  - environment_key: default
    spec:
      client: "3"
      dependencies:
        - ../dist/weather_forecast7-*.whl
```

**Regla derivada:** En archivos de recursos ubicados en `resources/`, todos los paths
locales (wheel, scripts) deben usar `../` para referenciar archivos en el bundle root.
El path se resuelve relativo al archivo YAML, no al directorio donde se corre el CLI.

---

## Error 34: FileNotFoundError project_config.yml en jobs serverless

**Cuando ocurre:** Al ejecutar un job de Databricks con `spark_python_task` en serverless
compute, en la primera linea que carga `ProjectConfig.from_yaml(...)`.

**Error:**
```
FileNotFoundError: [Errno 2] No such file or directory:
'/Workspace/Users/user@gmail.com/.bundle/weather-forecast7/dev/project_config.yml'
```

**Causa raiz:** En el contexto de un job serverless con `spark_python_task`, `__file__`
no esta definido (lanza `NameError`), por lo que el codigo cae al bloque `except` y usa
`args.root_path`. Pero `args.root_path` es `${workspace.root_path}` (p.ej.
`/Workspace/Users/user/.bundle/weather-forecast7/dev`), y `project_config.yml` no esta
en esa raiz sino en el subdirectorio `files/` donde el bundle sube los archivos del
proyecto.

Adicionalmente, el bloque `try` usaba `Path(__file__).parent.parent` sin `.resolve()`,
lo que en algunos contextos de Databricks Connect no resuelve symlinks correctamente.

**Solucion aplicada:** Dos cambios en todos los scripts:
1. Agregar `.resolve()` en el bloque `try` para resolver symlinks.
2. Agregar `/ "files"` en el bloque `except` porque el bundle ubica los archivos del
   proyecto en `{root_path}/files/`, no directamente en `{root_path}`.

```python
# Incorrecto
try:
    _root = Path(__file__).parent.parent
except NameError:
    _root = Path(args.root_path)

# Correcto
try:
    _root = Path(__file__).resolve().parent.parent
except NameError:
    _root = Path(args.root_path) / "files"
```

**Regla derivada:** El patron canonico para resolver la ruta de `project_config.yml`
en scripts que corren tanto como job serverless como interactivamente es:
- `try`: `Path(__file__).resolve().parent.parent` (script en `files/scripts/`, config en `files/`)
- `except NameError`: `Path(args.root_path) / "files"` (job serverless sin `__file__`)

---

## Error 35: SCHEMA_NOT_FOUND al crear tabla en Unity Catalog

**Cuando ocurre:** En la primera ejecucion del job `ingestion_bronze`, al intentar
crear la tabla `bronze_weather` en un schema que no existe.

**Error:**
```
[SCHEMA_NOT_FOUND] The schema `mlops_dev.weather_forecast7_bronze` cannot be found.
Verify the spelling and correctness of the schema and catalog.
SQLSTATE: 42704
```

**Causa raiz:** `CREATE TABLE IF NOT EXISTS catalogo.schema.tabla` falla si el schema
no existe previamente, incluso cuando se usa `IF NOT EXISTS`. Unity Catalog no crea el
schema automaticamente junto con la tabla.

**Solucion aplicada:** Agregar `CREATE SCHEMA IF NOT EXISTS` antes del `CREATE TABLE IF
NOT EXISTS` en `_ensure_table_with_cdf()`:

```python
self._spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS "
    f"{self._config.catalog_name}.{self._config.bronze_schema_name}"
)
self._spark.sql(f"CREATE TABLE IF NOT EXISTS {self._config.bronze_table} (...)")
```

**Regla derivada:** Antes de cualquier `CREATE TABLE IF NOT EXISTS` en Unity Catalog,
siempre ejecutar `CREATE SCHEMA IF NOT EXISTS catalogo.schema`. Esta regla aplica a
Bronze, Silver y Gold. El catalog (`mlops_dev`, `mlops_prod`) se asume preexistente;
los schemas los crea el codigo al primer run.

---

## Error 36: Nombres de schemas incorrectos en project_config.yml

**Cuando ocurre:** Al ejecutar el job `ingestion_bronze` por primera vez, el schema
creado no coincide con el que ya existe o se espera en el workspace.

**Error:** El codigo intenta crear y usar `mlops_dev.weather_forecast7_bronze` pero los
schemas existentes en el workspace son `weather_forecast_bronze`, `weather_forecast_silver`
y `weather_forecast_gold` (sin el sufijo `7`).

**Causa raiz:** El scaffold de `/entorno` derivo los nombres de schemas a partir del
nombre del paquete Python (`weather_forecast7`), agregando el sufijo de version `7`.
El equipo mantiene schemas sin numero de version para reutilizarlos entre iteraciones
del proyecto.

**Solucion aplicada:** Corregir `project_config.yml` en los 3 entornos:

```yaml
# Incorrecto (generado por /entorno)
bronze_schema_name: weather_forecast7_bronze
silver_schema_name: weather_forecast7_silver
gold_schema_name:   weather_forecast7_gold

# Correcto
bronze_schema_name: weather_forecast_bronze
silver_schema_name: weather_forecast_silver
gold_schema_name:   weather_forecast_gold
```

**Regla derivada:** Los nombres de schemas en `project_config.yml` deben confirmarse
con el equipo antes del primer deploy. El scaffold propone nombres derivados del paquete,
pero el equipo puede tener schemas preexistentes con convencion distinta. Verificar
siempre contra el catalogo real en Databricks antes de asumir que los nombres son correctos.
en scripts que corren tanto como job serverless como interactivamente es:
- `try`: `Path(__file__).resolve().parent.parent` (script en `files/scripts/`, config en `files/`)
- `except NameError`: `Path(args.root_path) / "files"` (job serverless sin `__file__`)
