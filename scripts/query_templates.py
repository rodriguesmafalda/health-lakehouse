"""Run a representative analytical query against the lake.

    docker compose run --rm query q1 user=user-0001 from=2026-11-24 to=2026-11-30
    docker compose run --rm query q5 from=2026-11-24 to=2026-11-30          # all users
    docker compose run --rm query --list

Parameters are validated, then bound with spark.sql(text, args=...): never substituted into
the SQL text. Prints the result, the run time, and the Iceberg scan metrics (files and rows
selected by planning).
"""

import os
import sys
import time
from datetime import UTC, date, datetime, timedelta

SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql", "queries")
# run() uses scan_metrics from ingestion/ingest.py. The Spark image has both directories under /opt/app; the API image
# does not contain ingestion/ and never calls run(), which is why ingest is imported lazily inside run().
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ingestion"))

MAX_RANGE_DAYS = 366


def _date(value: str) -> date:
    return date.fromisoformat(value)


def _instant(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp needs an explicit zone, e.g. 2026-11-30T08:00:00Z")
    return parsed.astimezone(UTC)


def _user(value: str) -> str:
    if not value or len(value) > 64:
        raise ValueError("user must be 1-64 characters")
    return value


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise ValueError("must be >= 1")
    return number


# name -> (file, required params, optional params with defaults). Types are parsers.
QUERIES = {
    "q1": ("q1_resting_hr.sql", {"user": _user, "from": _date, "to": _date}, {}),
    "q2": ("q2_daily_steps.sql", {"user": _user, "from": _date, "to": _date}, {}),
    "q2b": ("q2b_steps_in_range.sql", {"user": _user, "start": _instant, "end": _instant}, {}),
    "q3": ("q3_sleep_night.sql", {"user": _user, "night": _date}, {}),
    "q4": ("q4_disrupted_sleep.sql", {"from": _date, "to": _date}, {"min_nights": (_positive_int, 3)}),
    "q5": ("q5_hr_by_context.sql", {"from": _date, "to": _date}, {"user": (_user, None)}),
    "q6": ("q6_coverage.sql", {"from": _date, "to": _date}, {}),
}


def parse_params(name: str, raw: dict[str, str]) -> dict:
    """Validate a query name and its key=value parameters. Raises ValueError with a clear message."""
    if name not in QUERIES:
        raise ValueError(f"unknown query {name!r}, expected one of {sorted(QUERIES)}")
    _, required, optional = QUERIES[name]
    unknown = set(raw) - set(required) - set(optional)
    if unknown:
        raise ValueError(f"unknown parameter(s) {sorted(unknown)} for {name}")
    missing = set(required) - set(raw)
    if missing:
        raise ValueError(f"missing parameter(s) {sorted(missing)} for {name}")
    params = {}
    for key, parser in required.items():
        params[key] = _parse(key, parser, raw[key])
    for key, (parser, default) in optional.items():
        params[key] = _parse(key, parser, raw[key]) if key in raw else default
    for range_start, range_end in (("from", "to"), ("start", "end")):
        if range_start in params:
            if params[range_start] > params[range_end]:
                raise ValueError(f"{range_start} must not be after {range_end}")
            if params[range_end] - params[range_start] > timedelta(days=MAX_RANGE_DAYS):
                raise ValueError(f"range longer than {MAX_RANGE_DAYS} days")
    return params


def _parse(key: str, parser, value: str):
    try:
        return parser(value)
    except ValueError as error:
        raise ValueError(f"invalid {key}={value!r}: {error}") from None


def sql_for(name: str, namespace: str = "lake.health") -> str:
    """The query's SQL text, pointed at `namespace`."""
    with open(os.path.join(SQL_DIR, QUERIES[name][0])) as sql_file:
        return sql_file.read().replace("lake.health.", f"{namespace}.")


def run(spark, name: str, params: dict, namespace: str = "lake.health"):
    """Execute a validated query. Returns (DataFrame, rows, seconds, scan metrics)."""
    from ingest import scan_metrics  # imported here, not at module level: see the path comment above

    started = time.monotonic()
    dataframe = spark.sql(sql_for(name, namespace), args=params)
    rows = dataframe.collect()
    return dataframe, rows, time.monotonic() - started, scan_metrics(dataframe)


def main(argv: list[str]) -> int:
    if not argv or argv[0] in ("-h", "--help", "--list"):
        print(__doc__)
        for name, (file, required, optional) in QUERIES.items():
            print(f"  {name:<4} {file:<26} required={list(required)} optional={list(optional)}")
        return 0
    name, raw = argv[0], {}
    for item in argv[1:]:
        if "=" not in item:
            print(f"error: expected key=value, got {item!r}", file=sys.stderr)
            return 2
        key, value = item.split("=", 1)
        raw[key] = value
    try:
        params = parse_params(name, raw)
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName(f"query-{name}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    dataframe, rows, seconds, scan = run(spark, name, params)
    printable_params = {key: str(value) for key, value in params.items()}
    print(f"\n{name}: {QUERIES[name][0]}  params={printable_params}")
    if rows:
        spark.createDataFrame(rows, dataframe.schema).show(200, truncate=False)
    else:
        print("(no rows)")
    print(f"rows={len(rows)} seconds={seconds:.2f} scanned_files={scan['files']} "
          f"selected_bytes={scan['bytes']} scan_rows={scan['rows']} skipped_manifests={scan['skipped_manifests']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
