# Multi-city weather ingestion with Apache Airflow

Every two hours, the [weather_ingestion DAG](dags/weather_ingestion.py) collects current conditions from [Open-Meteo](https://open-meteo.com/en/docs) for Seattle, Dallas, Chicago, New York, and San Francisco. It writes observations to one CSV and records processing coverage in a separate audit CSV.

If Dallas fails and the other four cities succeed, the pipeline can save those four observations, record 80% coverage, and still fail the run so the missing city is visible. If all five observations are already on disk, a healthy rerun writes zero new weather rows and records 100% coverage.

## How the DAG works

```mermaid
flowchart TD
    A[Read city configuration] --> B
    subgraph City["process_city · one mapped group per city"]
        B[Extract] --> C[Validate] --> D[Transform]
    end
    D --> E[Load weather CSV]
    A --> F[Reconcile cities]
    D --> F
    E --> F
    F --> G[Write audit CSV]
    F --> H[Check pipeline status]
    G --> H
```

The DAG runs on `0 */2 * * *` with `catchup=False` and `max_active_runs=1`. Five cities produce 20 task instances in a normal run. The API request uses current conditions, so replaying an old run cannot reconstruct historical observations.

- **Extract.** Each mapped task requests one city's coordinates and time zone. Three retries allow four attempts, with exponential backoff starting from a 30-second base and capped at five minutes. Callbacks log retry and failure details.
- **Validate and transform.** The pipeline checks required fields, humidity from 0 to 100%, and nonnegative wind speed and precipitation. It standardizes column names, converts Celsius to Fahrenheit, and adds a UTC ingestion timestamp.
- **Load.** One writer waits for all mapped transformations to finish. With `all_done_min_one_success` it can process available outputs when at least one succeeds.
- **Reconcile and audit.** The summary compares configured city names with transformed city names. The final check waits for the audit writer and raises `AirflowFailException` for any status other than `SUCCESS`.

## Run locally

Use Docker Desktop or Docker Engine, Git, and the [Astro CLI](https://www.astronomer.io/docs/astro/cli/overview). The [Dockerfile](Dockerfile) selects Astro Runtime `3.4-1`. The [requirements file](requirements.txt) adds the HTTP provider.

```powershell
git clone https://github.com/SourabhVD/airflow-weather-ingestion-pipeline.git
cd airflow-weather-ingestion-pipeline
astro dev start
```

Open the Airflow UI at the address printed by Astro. Configure these settings before unpausing the DAG.

### 1. Create the HTTP Connection

In **Admin → Connections**, create `open_meteo_api` with type **HTTP**. Enter the hostname without a protocol because the DAG builds the URL from separate fields.

| Field | Value |
| --- | --- |
| Host | `api.open-meteo.com` |
| Schema | `https` |
| Port | `443` |
| Login, password, extra | Leave blank |

If HTTP is missing, check that `apache-airflow-providers-http` is in `requirements.txt` and run `astro dev restart`.

### 2. Configure Variables

In **Admin → Variables**, set `weather_api_timeout` to `45` for a 45-second request timeout. If omitted, the DAG uses 30 seconds.

Create the required `weather_storage_config` Variable with this JSON value. These paths are inside the Astro container.

```json
{
  "weather_file_path": "/usr/local/airflow/include/data/weather_data.csv",
  "audit_file_path": "/usr/local/airflow/include/audit/pipeline_audit.csv"
}
```

To change coverage, edit [cities.json](include/config/cities.json). Each entry needs a unique city name, latitude, longitude, and time zone.

### 3. Validate and trigger

```powershell
astro dev parse
astro dev pytest
astro dev run dags unpause weather_ingestion
astro dev run dags trigger weather_ingestion
astro dev run dags list-runs weather_ingestion
```

Unpausing enables the two-hour schedule. When finished, run `astro dev stop`. Use `astro dev logs --scheduler` to investigate scheduling problems.

## Verify the results

| Local output | Unique key | What to inspect |
| --- | --- | --- |
| `include/data/weather_data.csv` | `city + observation_time` | Temperature in °C and °F, humidity, wind, precipitation, weather code, ingestion time |
| `include/audit/pipeline_audit.csv` | `dag_id + run_id` | City coverage, missing names, writes, duplicates, elapsed seconds, pipeline status |

```powershell
Import-Csv include/data/weather_data.csv | Select-Object -Last 5
Import-Csv include/audit/pipeline_audit.csv | Select-Object -Last 1
```

The loader checks keys already on disk and keys seen earlier in the batch. An audit retry skips an existing run key. A new manual run gets a new audit row even when all observations are duplicates. Audit duration ends when the audit record is built, before the final status check.

### Try a controlled retry

Trigger a run in the UI with this configuration.

```json
{"fail_city": "Dallas"}
```

The first two Dallas extraction attempts raise a simulated connection error. Attempt three calls the live API. Inspect the Dallas map index under `process_city.extract_weather` to see the attempts. A successful recovery should produce `SUCCESS` if the remaining work succeeds.

| Scenario | Expected result |
| --- | --- |
| Five new observations | 5 writes, 0 duplicates, 100% coverage |
| Same five observation keys | 0 writes, 5 duplicates, 100% coverage |
| One city exhausts retries, four reach the loader | 4 writes plus skips combined, 80% coverage, `PARTIAL FAILURE` |
| No successful transformations | No weather load. The summary can report `NO SUCCESSFUL CITIES` when it receives empty results. |

## Code and tests

The [DAG](dags/weather_ingestion.py) defines dependencies and runtime settings. [Weather utilities](include/weather_utils/) contain extraction, validation, transformation, CSV loading, reconciliation, audit persistence, and callbacks.

The recorded local run passed **38 tests**. The integrity count depends on the DAGs discovered in the environment.

| Suite | Tests |
| --- | ---: |
| [DAG integrity](tests/dags/test_dag_example.py) | 3 |
| [Dependencies and failure policies](tests/dags/test_weather_dependencies.py) | 11 |
| [Mocked API requests and recovery](tests/unit/test_extraction.py) | 5 |
| [Validation](tests/unit/test_validation.py) | 5 |
| [Transformation](tests/unit/test_transformation.py) | 1 |
| [CSV loading and deduplication](tests/unit/test_loading.py) | 6 |
| [Audit, reconciliation, and callbacks](tests/unit/test_weather_reporting.py) | 7 |

## Scope and next steps

This project uses local CSVs and assumes a single writer. Scanning existing keys costs more as the files grow. City-local timestamps can repeat during daylight saving transitions. A future storage migration should use unambiguous UTC observation keys.

Planned work includes GitHub Actions for automated checks, followed by optional S3 storage, IAM-based access, and MWAA compatibility testing. AWS deployment is deferred.
