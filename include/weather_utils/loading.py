import csv
from pathlib import Path


def load_weather_data(records, file_path):

    file_path = Path(file_path)
    file_path.parent.mkdir(parents=True, exist_ok=True)

    existing_keys = set()
    rows_written = 0
    duplicates_skipped = 0

    fields = [
        "city",
        "humidity_pct",
        "weather_code",
        "wind_speed_kmh",
        "observation_time",
        "precipitation_mm",
        "ingestion_timestamp",
        "temperature_celsius",
        "temperature_fahrenheit"
    ]

    # Read existing composite keys
    if file_path.exists():

        with open(file_path, "r", newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)

            for row in reader:
                existing_keys.add(
                    (row["city"], row["observation_time"])
                )

    # Append new records
    with open(file_path, "a", newline="", encoding="utf-8") as file:

        writer = csv.DictWriter(file, fieldnames=fields)

        if file.tell() == 0:
            writer.writeheader()

        for record in records:

            key = (record["city"], record["observation_time"])

            if key in existing_keys:
                duplicates_skipped += 1
                continue

            writer.writerow(record)
            existing_keys.add(key)
            rows_written += 1

    return {
        "rows_written": rows_written,
        "duplicates_skipped": duplicates_skipped
    }
