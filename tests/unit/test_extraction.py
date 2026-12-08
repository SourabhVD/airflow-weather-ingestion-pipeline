import pytest
import requests

from unittest.mock import patch, Mock
from include.weather_utils.extraction import fetch_weather


URL = "https://api.open-meteo.com/v1/forecast"

PARAMS = {
    "latitude": 47.6062,
    "longitude": -122.3321
}


@patch("include.weather_utils.extraction.requests.get")
def test_successful_extraction(mock_get):

    mock_response = Mock()
    mock_response.json.return_value = {
        "current": {"temperature_2m": 10}
    }

    mock_get.return_value = mock_response

    result = fetch_weather(URL, PARAMS, 30)

    assert result["current"]["temperature_2m"] == 10

    mock_get.assert_called_once_with(
        URL, params=PARAMS, timeout=30
    )


@patch("include.weather_utils.extraction.requests.get")
def test_api_timeout(mock_get):

    mock_get.side_effect = requests.exceptions.Timeout()

    with pytest.raises(requests.exceptions.Timeout):
        fetch_weather(URL, PARAMS, 30)


@patch("include.weather_utils.extraction.requests.get")
def test_connection_failure(mock_get):

    mock_get.side_effect = requests.exceptions.ConnectionError()

    with pytest.raises(requests.exceptions.ConnectionError):
        fetch_weather(URL, PARAMS, 30)


@patch("include.weather_utils.extraction.requests.get")
def test_http_failure(mock_get):

    mock_response = Mock()

    mock_response.raise_for_status.side_effect = (
        requests.exceptions.HTTPError("500 Server Error")
    )

    mock_get.return_value = mock_response

    with pytest.raises(requests.exceptions.HTTPError):
        fetch_weather(URL, PARAMS, 30)


@patch("include.weather_utils.extraction.requests.get")
def test_transient_failure_recovery(mock_get):

    mock_response = Mock()

    mock_response.json.return_value = {
        "current": {"temperature_2m": 10}
    }

    mock_get.side_effect = [
        requests.exceptions.Timeout(),
        requests.exceptions.Timeout(),
        mock_response
    ]

    for _ in range(2):
        with pytest.raises(requests.exceptions.Timeout):
            fetch_weather(URL, PARAMS, 30)

    result = fetch_weather(URL, PARAMS, 30)

    assert result["current"]["temperature_2m"] == 10
    assert mock_get.call_count == 3