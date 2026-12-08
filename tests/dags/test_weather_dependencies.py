import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def weather_dag():

    dag_bag = DagBag(include_examples=False)

    dag = dag_bag.dags.get("weather_ingestion")

    assert dag is not None, "Weather DAG not found"

    return dag


def test_extraction_dependency(weather_dag):

    task = weather_dag.get_task(
        "process_city.extract_weather"
    )

    assert "read_city_config" in task.upstream_task_ids


def test_validation_dependency(weather_dag):

    task = weather_dag.get_task(
        "process_city.validate_weather"
    )

    assert "process_city.extract_weather" in task.upstream_task_ids


def test_transformation_dependency(weather_dag):

    task = weather_dag.get_task(
        "process_city.transform_weather"
    )

    assert "process_city.validate_weather" in task.upstream_task_ids


def test_loading_dependency(weather_dag):

    task = weather_dag.get_task("load_weather")

    assert "process_city.transform_weather" in task.upstream_task_ids


def test_audit_dependency(weather_dag):

    task = weather_dag.get_task("write_audit_log")

    assert "execution_summary" in task.upstream_task_ids


def test_status_dependency(weather_dag):

    task = weather_dag.get_task("check_pipeline_status")

    assert "write_audit_log" in task.upstream_task_ids

def test_retry_configuration(weather_dag):

    task = weather_dag.get_task(
        "process_city.extract_weather"
    )

    assert task.retries == 3
    assert task.retry_exponential_backoff is True
    assert task.retry_delay.total_seconds() == 30
    assert task.max_retry_delay.total_seconds() == 300


def test_extraction_callbacks(weather_dag):

    task = weather_dag.get_task(
        "process_city.extract_weather"
    )

    assert task.on_retry_callback is not None
    assert task.on_failure_callback is not None


def test_partial_failure_trigger_rule(weather_dag):

    task = weather_dag.get_task("load_weather")

    assert task.trigger_rule == "all_done_min_one_success"


def test_summary_trigger_rule(weather_dag):

    task = weather_dag.get_task("execution_summary")

    assert task.trigger_rule == "all_done"


def test_pipeline_failure_callback(weather_dag):

    task = weather_dag.get_task("check_pipeline_status")

    assert task.on_failure_callback is not None