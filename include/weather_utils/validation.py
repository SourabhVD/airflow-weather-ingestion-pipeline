def validate_weather_data(data: dict):

    if "current" not in data:
        raise ValueError("Missing current weather data")

    current = data["current"].copy()
    current["city"] = data["city"]

    required_fields = [
        "city",
        "time",
        "temperature_2m",
        "relative_humidity_2m",
        "windspeed_10m",
        "precipitation",
        "weathercode"
    ]

    for field in required_fields:
        if field not in current or current[field] is None:
            raise ValueError(f"Missing or null field: {field}")

    if not 0 <= current["relative_humidity_2m"] <= 100:
        raise ValueError("Invalid humidity")

    if current["windspeed_10m"] < 0:
        raise ValueError("Invalid wind speed")

    if current["precipitation"] < 0:
        raise ValueError("Invalid precipitation")

    return current
