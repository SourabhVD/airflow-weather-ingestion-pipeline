import pytest

from include.weather_utils.validation import validate_weather_data


@pytest.fixture
def sample_weather():
    return {
        "city": "Seattle",
        "current": {
            "time": "2026-12-07T10:00",
            "temperature_2m": 10,
            "relative_humidity_2m": 80,
            "windspeed_10m": 5,
            "precipitation": 0,
            "weathercode": 3
        }
    }


def test_valid_weather(sample_weather):

    result = validate_weather_data(sample_weather)

    assert result["city"] == "Seattle"
    assert result["temperature_2m"] == 10


def test_invalid_humidity(sample_weather):

    sample_weather["current"]["relative_humidity_2m"] = 110

    with pytest.raises(ValueError, match="Invalid humidity"):
        validate_weather_data(sample_weather)


def test_negative_wind_speed(sample_weather):

    sample_weather["current"]["windspeed_10m"] = -5

    with pytest.raises(ValueError, match="Invalid wind speed"):
        validate_weather_data(sample_weather)


def test_negative_precipitation(sample_weather):

    sample_weather["current"]["precipitation"] = -1

    with pytest.raises(ValueError, match="Invalid precipitation"):
        validate_weather_data(sample_weather)


def test_missing_temperature(sample_weather):

    del sample_weather["current"]["temperature_2m"]

    with pytest.raises(ValueError, match="Missing or null field"):
        validate_weather_data(sample_weather)