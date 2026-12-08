from include.weather_utils.transformation import transform_weather_data


def test_weather_transformation():

    current = {
        "city": "Seattle",
        "time": "2026-12-07T10:00",
        "temperature_2m": 10,
        "relative_humidity_2m": 80,
        "windspeed_10m": 5,
        "precipitation": 0,
        "weathercode": 3
    }

    result = transform_weather_data(current)

    assert result["temperature_fahrenheit"] == 50
    assert result["temperature_celsius"] == 10
    assert result["city"] == "Seattle"
    assert result["humidity_pct"] == 80
    assert result["wind_speed_kmh"] == 5
    assert result["precipitation_mm"] == 0
    assert result["weather_code"] == 3
    assert "ingestion_timestamp" in result