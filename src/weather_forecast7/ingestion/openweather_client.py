"""Cliente HTTP para la API de pronosticos de OpenWeather.

Fase: 1 - Ingestion (Bronze)
Ver: PlanClima.md, seccion 1.1
"""
import requests
from loguru import logger

_FORECAST_URL = "https://api.openweathermap.org/data/2.5/forecast"


class OpenWeatherClient:
    """Encapsula el consumo del endpoint /data/2.5/forecast de OpenWeather.

    La API key NO se hardcodea. En Databricks se obtiene via dbutils.secrets;
    en local via la variable de entorno OPENWEATHER_API_KEY.

    Fase: 1 - Ingestion (Bronze)
    Ver: PlanClima.md, seccion 1.1
    """

    def __init__(self, api_key: str, lat: float, lon: float) -> None:
        """Inicializar el cliente con credenciales y coordenadas.

        Args:
            api_key: API Key de OpenWeather.
            lat: Latitud de la ciudad a consultar.
            lon: Longitud de la ciudad a consultar.
        """
        self._api_key = api_key
        self._lat = lat
        self._lon = lon

    def fetch_forecast(self) -> dict:
        """Descargar el pronostico de 5 dias / 3 horas desde OpenWeather.

        GET /data/2.5/forecast con params: lat, lon, appid, units=metric, lang=es.
        timeout=30s, raise_for_status() en caso de error HTTP.

        Returns:
            JSON crudo de la API como dict (sin transformar).

        Raises:
            requests.exceptions.HTTPError: Si la API retorna un codigo de error HTTP.
        """
        params = {
            "lat": self._lat,
            "lon": self._lon,
            "appid": self._api_key,
            "units": "metric",
            "lang": "es",
        }
        logger.info(f"Descargando pronostico para lat={self._lat}, lon={self._lon}")
        response = requests.get(_FORECAST_URL, params=params, timeout=30)
        response.raise_for_status()
        return response.json()
