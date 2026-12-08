"""Persist one audit row per DAG run. Requires a single writer."""
import csv
from datetime import datetime, timezone
from pathlib import Path


def build_audit_record(summary, dag_run, ti):
    audit_timestamp = datetime.now(timezone.utc)

    duration = (
        audit_timestamp - dag_run.start_date
    ).total_seconds()

    total = summary["total_cities"]
    successful = summary["successful_cities"]

    return {
        "dag_id": ti.dag_id,
        "run_id": ti.run_id,
        "run_type": dag_run.run_type,
        "audit_timestamp": audit_timestamp.isoformat(),
        "duration_seconds": round(duration, 2),
        "total_cities": total,
        "successful_cities": successful,
        "failed_city_count": summary["failed_city_count"],
        "failed_cities": ", ".join(summary["failed_cities"]),
        "rows_written": summary["rows_written"],
        "duplicates_skipped": summary["duplicates_skipped"],
        "success_rate": round(successful / total * 100, 2)
            if total else 0,
        "pipeline_status": summary["pipeline_status"]
    }



def persist_audit_record(audit_record, file_path):
    file_path = Path(file_path)
    file_path.parent.mkdir(parents=True, exist_ok=True)

    # Unique identifier for each DAG run
    audit_key = (
        audit_record["dag_id"],
        audit_record["run_id"]
    )

    # Check for existing audit entries
    if file_path.exists():

        with open(
            file_path, "r", newline="", encoding="utf-8"
        ) as file:

            reader = csv.DictReader(file)

            for row in reader:

                existing_key = (
                    row["dag_id"],
                    row["run_id"]
                )

                if audit_key == existing_key:
                    print("Audit record already exists")
                    return audit_record

    # Append audit record
    with open(
        file_path, "a", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(audit_record.keys())
        )

        if file.tell() == 0:
            writer.writeheader()

        writer.writerow(audit_record)

    print("Audit record persisted successfully")

    return audit_record
