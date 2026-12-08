"""Orchestrate weather collection and audit each run."""
from datetime import datetime, timedelta

from airflow.sdk import dag, task, task_group

from include.weather_utils.callbacks import pipeline_failure_callback, retry_callback


@dag(
    dag_id="weather_ingestion",
    description="Multi-city weather ingestion pipeline",
    start_date=datetime(2026, 12, 1),
    schedule="0 */2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["weather", "ingestion", "learning"]
)
def weather_ingestion():

    @task
    def read_city_config():

        import json
        from pathlib import Path

        config_path = Path("/usr/local/airflow/include/config/cities.json")

        with open(config_path, "r", encoding="utf-8") as file:
            cities = json.load(file)

        return cities

    @task(
        on_retry_callback=retry_callback,
        on_failure_callback=pipeline_failure_callback,
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=5)
    )
    def extract_weather(city: dict):
        from airflow.sdk import Connection, Variable, get_current_context

        # Simulate two transient failures only for the configured city.
        context = get_current_context()

        dag_run = context["dag_run"]
        ti = context["task_instance"]

        if (
            (dag_run.conf or {}).get("fail_city") == city["city"]
            and ti.try_number <= 2
        ):
            raise ConnectionError(
                f"Simulated API failure for {city['city']}"
            )

        # Retrieve API connection
        connection = Connection.get("open_meteo_api")

        # Construct API endpoint
        url = (
            f"{connection.schema}://"
            f"{connection.host}:{connection.port}/v1/forecast"
        )

        api_timeout = int(
            Variable.get("weather_api_timeout", default="30")
        )

        print(f"API endpoint: {url}")
        print(f"Configured API timeout: {api_timeout} seconds")


        params = {
            "latitude": city["latitude"],
            "longitude": city["longitude"],
            "current": (
                "temperature_2m,relative_humidity_2m,"
                "windspeed_10m,precipitation,weathercode"
            ),
            "timezone": city["timezone"]
        }

        from include.weather_utils.extraction import fetch_weather

        data = fetch_weather(
            url=url,
            params=params,
            timeout=api_timeout
        )

        data["city"] = city["city"]

        return data


    @task
    def validate_weather(data: dict):

        from include.weather_utils.validation import (
            validate_weather_data
        )

        return validate_weather_data(data)


    @task
    def transform_weather(current: dict):

        from include.weather_utils.transformation import (
            transform_weather_data
        )

        return transform_weather_data(current)


    @task(trigger_rule="all_done_min_one_success")
    def load_weather(records):

        from airflow.sdk import Variable
        from include.weather_utils.loading import load_weather_data

        storage_config = Variable.get(
            "weather_storage_config",
            deserialize_json=True
        )

        result = load_weather_data(
            records,
            storage_config["weather_file_path"]
        )

        print(result)

        return result

    @task(trigger_rule="all_done")
    def execution_summary(cities, records, load_status):

        from include.weather_utils.reconciliation import build_summary

        summary = build_summary(cities, records, load_status)
        print(summary)
        return summary

    @task
    def write_audit_log(summary: dict):
        from airflow.sdk import Variable, get_current_context
        from include.weather_utils.audit import build_audit_record, persist_audit_record

        context = get_current_context()
        config = Variable.get("weather_storage_config", deserialize_json=True)
        record = build_audit_record(summary, context["dag_run"], context["task_instance"])
        return persist_audit_record(record, config["audit_file_path"])

    @task(on_failure_callback=pipeline_failure_callback)
    def check_pipeline_status(summary: dict):

        from airflow.sdk.exceptions import AirflowFailException

        if summary["pipeline_status"] != "SUCCESS":

            if summary["pipeline_status"] != "PARTIAL FAILURE":
                raise AirflowFailException(
                    f"{summary['pipeline_status']}. Missing cities: {summary['failed_cities']}"
                )
            count = summary["failed_city_count"]

            raise AirflowFailException(
                f"Pipeline failed for {count} "
                f"{'city' if count == 1 else 'cities'}: "
                f"{', '.join(summary['failed_cities'])}"
            )

        print("All cities processed successfully")

    @task_group
    def process_city(city):
        raw_data = extract_weather(city)
        validated_data = validate_weather(raw_data)
        transformed_data = transform_weather(validated_data)
        return transformed_data

    # Define the task dependencies
    cities = read_city_config()
    transformed_data = process_city.expand(city=cities)
    load_status = load_weather(records=transformed_data)
    summary = execution_summary(
        cities=cities,
        records=transformed_data,
        load_status=load_status
    )
    audit = write_audit_log(summary)
    status = check_pipeline_status(summary)
    audit >> status

weather_ingestion()
