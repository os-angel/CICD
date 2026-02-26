# weather-forecast7

Pipeline MLOps de prediccion climatica para 6 departamentos de Guatemala.
Consume la API de OpenWeather (5-day/3-hour forecast), implementa Arquitectura Medallon
(Bronze / Silver star schema / Gold) y entrena modelos de clasificacion y regresion con LightGBM.

## Prerequisitos

- Python 3.12
- uv como gestor de paquetes
- Databricks workspace con Unity Catalog habilitado
- API Key de OpenWeather (plan gratuito: hasta 1000 llamadas/dia)
- Databricks CLI configurado con profile `prueba`

## Setup rapido

```bash
# 1. Instalar dependencias
uv sync --extra dev --extra test

# 2. Configurar variables de entorno locales
cp .env.example .env
# Editar .env con tu OPENWEATHER_API_KEY

# 3. Configurar secrets en Databricks
databricks secrets create-scope weather --profile prueba
databricks secrets put-secret weather openweather_api_key --string-value "TU_API_KEY" --profile prueba

# 4. Instalar hooks de pre-commit
uv run pre-commit install

# 5. Validar el bundle
databricks bundle validate -t dev --profile prueba
```

## Flujo de trabajo

Ver `Checkpoints.md` para el estado actual del proyecto y las instrucciones de implementacion
fase por fase. Ese archivo es el punto de entrada para cualquier sesion de desarrollo.

## Estructura

```
src/weather_forecast7/     Logica de negocio (wheel instalado en Databricks)
scripts/                   Entry points de los 5 jobs de Databricks
notebooks/                 Exploracion interactiva con Databricks Connect
tests/                     Tests unitarios (pytest)
resources/                 Definicion de jobs como YAML (Databricks Asset Bundle)
.github/workflows/         CI/CD (GitHub Actions)
project_config.yml         Configuracion por entorno (dev/test/prod)
databricks.yml             Bundle de Databricks
```
