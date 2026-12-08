from datetime import datetime, timezone


def transform_weather_data(current: dict):

    return {
        "city": current["city"],
        "observation_time": current["time"],
        "temperature_celsius": current["temperature_2m"],
        "temperature_fahrenheit": round(
            current["temperature_2m"] * 9 / 5 + 32, 2
        ),
        "humidity_pct": current["relative_humidity_2m"],
        "wind_speed_kmh": current["windspeed_10m"],
        "precipitation_mm": current["precipitation"],
        "weather_code": current["weathercode"],
        "ingestion_timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }
