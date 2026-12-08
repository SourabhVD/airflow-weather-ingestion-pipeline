import requests


def fetch_weather(url, params, timeout):

    response = requests.get(
        url,
        params=params,
        timeout=timeout
    )

    response.raise_for_status()

    return response.json()
