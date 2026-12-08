import csv
import pytest

from include.weather_utils.loading import load_weather_data


@pytest.fixture
def sample_record():

    return {
        "city": "Seattle",
        "humidity_pct": 80,
        "weather_code": 3,
        "wind_speed_kmh": 5,
        "observation_time": "2026-12-07T10:00",
        "precipitation_mm": 0,
        "ingestion_timestamp": "2026-12-07T18:01:00+00:00",
        "temperature_celsius": 10,
        "temperature_fahrenheit": 50
    }


def test_first_insert(tmp_path, sample_record):

    file_path = tmp_path / "weather.csv"

    result = load_weather_data([sample_record], file_path)

    assert result["rows_written"] == 1
    assert result["duplicates_skipped"] == 0
    assert file_path.exists()


def test_duplicate_rerun(tmp_path, sample_record):

    file_path = tmp_path / "weather.csv"

    load_weather_data([sample_record], file_path)

    result = load_weather_data([sample_record], file_path)

    assert result["rows_written"] == 0
    assert result["duplicates_skipped"] == 1

    with open(file_path, encoding="utf-8") as file:
        assert len(list(csv.DictReader(file))) == 1


def test_duplicates_within_batch(tmp_path, sample_record):

    file_path = tmp_path / "weather.csv"

    records = [sample_record, sample_record]

    result = load_weather_data(records, file_path)

    assert result["rows_written"] == 1
    assert result["duplicates_skipped"] == 1


def test_different_cities(tmp_path, sample_record):

    file_path = tmp_path / "weather.csv"

    second_record = sample_record.copy()
    second_record["city"] = "Dallas"

    result = load_weather_data(
        [sample_record, second_record],
        file_path
    )

    assert result["rows_written"] == 2
    assert result["duplicates_skipped"] == 0


def test_different_observation_times(tmp_path, sample_record):

    file_path = tmp_path / "weather.csv"

    second_record = sample_record.copy()
    second_record["observation_time"] = "2026-12-07T10:15"

    result = load_weather_data(
        [sample_record, second_record],
        file_path
    )

    assert result["rows_written"] == 2
    assert result["duplicates_skipped"] == 0


def test_empty_batch(tmp_path):

    file_path = tmp_path / "weather.csv"

    result = load_weather_data([], file_path)

    assert result["rows_written"] == 0
    assert result["duplicates_skipped"] == 0