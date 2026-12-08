"""Compare configured cities with transformed records, including duplicates."""


def build_summary(cities, records, load_status):
    configured = {item["city"] for item in cities or []}
    successful = {item["city"] for item in records or [] if item is not None}
    missing = sorted(configured - successful)
    if not configured:
        status = "CONFIG UNAVAILABLE"
    elif not successful:
        status = "NO SUCCESSFUL CITIES"
    elif load_status is None:
        status = "LOAD STATS UNAVAILABLE"
    elif missing:
        status = "PARTIAL FAILURE"
    else:
        status = "SUCCESS"

    return {
        "total_cities": len(configured),
        "successful_cities": len(successful),
        "failed_city_count": len(missing),
        "failed_cities": missing,
        "rows_written": None if load_status is None else load_status["rows_written"],
        "duplicates_skipped": None if load_status is None else load_status["duplicates_skipped"],
        "pipeline_status": status,
    }
