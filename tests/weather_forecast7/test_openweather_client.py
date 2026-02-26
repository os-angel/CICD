"""Tests para OpenWeatherClient."""
from unittest.mock import MagicMock, patch

import pytest
from requests.exceptions import HTTPError

from weather_forecast7.ingestion.openweather_client import OpenWeatherClient


class TestOpenWeatherClient:
    """Tests para OpenWeatherClient."""

    def test_fetch_forecast_returns_dict_with_expected_keys(self, sample_openweather_response) -> None:
        """Mockear requests.get y verificar que retorna dict con keys list, city, cnt."""
        mock_response = MagicMock()
        mock_response.json.return_value = sample_openweather_response
        mock_response.raise_for_status.return_value = None

        with patch("weather_forecast7.ingestion.openweather_client.requests.get", return_value=mock_response):
            client = OpenWeatherClient(api_key="test_key", lat=14.63, lon=-90.50)
            result = client.fetch_forecast()

        assert isinstance(result, dict)
        assert "list" in result
        assert "city" in result
        assert "cnt" in result

    def test_fetch_forecast_raises_http_error_on_401(self) -> None:
        """Verificar que lanza HTTPError cuando la API retorna status 401."""
        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = HTTPError("401 Unauthorized")

        with patch("weather_forecast7.ingestion.openweather_client.requests.get", return_value=mock_response):
            client = OpenWeatherClient(api_key="invalid_key", lat=14.63, lon=-90.50)
            with pytest.raises(HTTPError):
                client.fetch_forecast()

    def test_cnt_matches_list_length(self, sample_openweather_response) -> None:
        """Verificar que el cnt del response coincide con len(result['list'])."""
        mock_response = MagicMock()
        mock_response.json.return_value = sample_openweather_response
        mock_response.raise_for_status.return_value = None

        with patch("weather_forecast7.ingestion.openweather_client.requests.get", return_value=mock_response):
            client = OpenWeatherClient(api_key="test_key", lat=14.63, lon=-90.50)
            result = client.fetch_forecast()

        assert result["cnt"] == len(result["list"])
