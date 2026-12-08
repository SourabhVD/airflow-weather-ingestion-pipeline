"""Log retry and terminal failure events without logging connection details."""
import logging


def _log_event(context, level, event):
    ti = context["task_instance"]
    logging.log(
        level,
        "%s dag=%s task=%s run=%s map_index=%s attempt=%s error=%s",
        event, ti.dag_id, ti.task_id, context["run_id"],
        getattr(ti, "map_index", -1), ti.try_number, context.get("exception"),
    )


def pipeline_failure_callback(context):
    _log_event(context, logging.ERROR, "WEATHER PIPELINE FAILURE")


def retry_callback(context):
    _log_event(context, logging.WARNING, "WEATHER EXTRACTION RETRY")
