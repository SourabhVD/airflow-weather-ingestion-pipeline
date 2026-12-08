import requests
import json

url = "https://api.open-meteo.com/v1/forecast"

params = {
    "latitude": 47.6062,
    "longitude": -122.3321,
    "current": (
        "temperature_2m,relative_humidity_2m",
        "windspeed_10m,precipitation,weathercode"
    ),
    "timezone": "America/Los_Angeles",

}

response = requests.get(url, params=params, timeout=30)

response.raise_for_status()

data = response.json()

print("Temperature:" , data["current"]["temperature_2m"])
print("Relative Humidity:" , data["current"]["relative_humidity_2m"])
print("Windspeed:" , data["current"]["windspeed_10m"])
print("Precipitation:" , data["current"]["precipitation"])
print("Weather Code:" , data["current"]["weathercode"])