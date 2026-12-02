"""Analytical correctness of the views and Q1-Q6 on small fixtures with hand-calculated results.

Rows are inserted directly into a sandbox namespace (no Kafka). Each scenario uses its own user.
"""

import os
import sys
import uuid
from datetime import UTC, date, datetime, timedelta

import pytest

import ingest
from conftest import drop_namespace

# query_templates lives in scripts/, which is not a package: add it to the import path to test the real query files.
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "scripts"))
import query_templates  # noqa: E402


def utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, datetime):
        return f"TIMESTAMP '{value:%Y-%m-%d %H:%M:%S}'"
    return repr(value)


def insert(spark, table, rows):
    """Spark 4 needs every column: delivery metadata (3 columns) is NULL in fixtures."""
    value_tuples = []
    for row in rows:
        values = (*row, None, None, None)
        value_tuples.append("(" + ", ".join(sql_literal(value) for value in values) + ")")
    spark.sql(f"INSERT INTO {table} {', '.join(value_tuples)}")


def heart_rate_row(user, utc_time, bpm, context="rest", offset=0):
    return ("hr-" + uuid.uuid4().hex, user, utc(utc_time), offset, bpm, context)


def steps_row(user, start, end, count, offset=0):
    return ("st-" + uuid.uuid4().hex, user, utc(start), utc(end), offset, count)


def sleep_session_rows(user, start, offset, stages):
    """Contiguous segments from (stage, minutes) pairs, starting at UTC `start`."""
    session_id = "s-" + uuid.uuid4().hex
    segment_start = utc(start)
    segments = []
    for stage, minutes in stages:
        segment_end = segment_start + timedelta(minutes=minutes)
        segments.append(("sl-" + uuid.uuid4().hex, user, session_id, segment_start, segment_end, offset, stage))
        segment_start = segment_end
    return segments


@pytest.fixture(scope="module")
def query_namespace(spark):
    namespace = f"lake.qt_{uuid.uuid4().hex[:8]}"
    ingest.ensure_tables(spark, namespace)
    heart = [
        # T1 local dates: 23:30 UTC is the next local day at +60, the same day at -300.
        heart_rate_row("u-plus", "2026-10-20 23:30:00", 60, offset=60),
        heart_rate_row("u-minus", "2026-10-20 23:30:00", 60, offset=-300),
        # T1 DST (Lisbon, 2026-10-25 01:00 UTC: +60 -> 0). All three are local 2026-10-25.
        heart_rate_row("u-dst", "2026-10-24 23:30:00", 60, offset=60),   # 00:30 local
        heart_rate_row("u-dst", "2026-10-25 00:30:00", 70, offset=60),   # 01:30 local (summer time)
        heart_rate_row("u-dst", "2026-10-25 01:30:00", 80, offset=0),    # 01:30 local again (winter time)
        # T3 resting HR: minute A = 60, 62 -> 61; minute B = 70. Bucketed 65.5, naive 64.0.
        heart_rate_row("u-rest", "2026-10-20 08:00:10", 60), heart_rate_row("u-rest", "2026-10-20 08:00:40", 62),
        heart_rate_row("u-rest", "2026-10-20 08:01:00", 70),
        heart_rate_row("u-rest", "2026-10-20 08:02:00", 140, "workout"),   # not rest: excluded
        # T2 sampling bias (week of Mon 2026-10-19): 12 workout readings at 150 in minute 10:00,
        # rest 60 in 10:01-10:03, and minute 10:04 mixing walk 90 and rest 70.
        *[heart_rate_row("u-bias", f"2026-10-20 10:00:{second:02d}", 150, "workout") for second in range(0, 60, 5)],
        heart_rate_row("u-bias", "2026-10-20 10:01:00", 60), heart_rate_row("u-bias", "2026-10-20 10:02:00", 60),
        heart_rate_row("u-bias", "2026-10-20 10:03:00", 60),
        heart_rate_row("u-bias", "2026-10-20 10:04:10", 90, "walk"), heart_rate_row("u-bias", "2026-10-20 10:04:40", 70),
        # T9 coverage: two readings in minute 08:00 count once. A reading exactly at 08:05:00.
        heart_rate_row("u-cov", "2026-10-20 08:00:10", 60), heart_rate_row("u-cov", "2026-10-20 08:00:40", 61),
        heart_rate_row("u-cov", "2026-10-20 08:05:00", 62),
    ]
    step_rows = [
        # T4 missing vs zero (offset +60). D1: 100 + 0. D2: nothing. D3: a single zero interval.
        steps_row("u-steps", "2026-10-20 08:00:00", "2026-10-20 08:05:00", 100, 60),
        steps_row("u-steps", "2026-10-20 08:05:00", "2026-10-20 08:10:00", 0, 60),
        steps_row("u-steps", "2026-10-22 09:00:00", "2026-10-22 09:05:00", 0, 60),
        # T5 local midnight at +60: 22:55-23:00 UTC is local day 10-23, 23:00-23:05 UTC is 10-24.
        steps_row("u-steps", "2026-10-23 22:55:00", "2026-10-23 23:00:00", 30, 60),
        steps_row("u-steps", "2026-10-23 23:00:00", "2026-10-23 23:05:00", 40, 60),
        # T6 prorating: 08:00-08:10 = 100 steps, 08:10-08:15 = 40 steps.
        steps_row("u-prorate", "2026-10-20 08:00:00", "2026-10-20 08:10:00", 100),
        steps_row("u-prorate", "2026-10-20 08:10:00", "2026-10-20 08:15:00", 40),
        # T9 coverage: overlapping intervals 08:00-08:05 and 08:03-08:06 -> minutes 08:00..08:05.
        steps_row("u-cov", "2026-10-20 08:00:00", "2026-10-20 08:05:00", 10),
        steps_row("u-cov", "2026-10-20 08:03:00", "2026-10-20 08:06:00", 10),
    ]
    # T1/T9 DST coverage: the local day 2026-10-25 in Lisbon lasts 25 h = 1500 observed minutes.
    interval_start = utc("2026-10-24 23:00:00")
    while interval_start < utc("2026-10-26 00:00:00"):
        offset = 60 if interval_start < utc("2026-10-25 01:00:00") else 0
        interval_end = interval_start + timedelta(minutes=10)
        step_rows.append(("st-" + uuid.uuid4().hex, "u-dst-cov", interval_start, interval_end, offset, 0))
        interval_start = interval_end
    sleep_rows = [
        # T7: starts 22:30 local (UTC+1). wake 10, n1 10, n2 60, wake 15, n3 30, rem 20, n2 40, wake 5.
        *sleep_session_rows("u-sleep", "2026-10-20 21:30:00", 60,
                 [("wake", 10), ("n1", 10), ("n2", 60), ("wake", 15), ("n3", 30), ("rem", 20), ("n2", 40), ("wake", 5)]),
        # Starts 00:45 local on Oct 21 -> still the night of Oct 20.
        *sleep_session_rows("u-late", "2026-10-20 23:45:00", 60, [("n2", 30)]),
        # A session with no sleep at all.
        *sleep_session_rows("u-awake", "2026-10-20 22:00:00", 0, [("wake", 20)]),
    ]
    # T8 disruption: A 3 nights x 2 awakenings (WASO 10), B 3 nights x 1 awakening (WASO 30), C 1 night.
    for night in range(3):
        day = f"2026-10-{10 + night:02d} 22:00:00"
        sleep_rows += sleep_session_rows("u-A", day, 0, [("wake", 5), ("n2", 30), ("wake", 5), ("n2", 30), ("wake", 5), ("n2", 30)])
        sleep_rows += sleep_session_rows("u-B", day, 0, [("wake", 5), ("n2", 30), ("wake", 30), ("n2", 30)])
    sleep_rows += sleep_session_rows("u-C", "2026-10-10 22:00:00", 0, [("wake", 5)] + [("n2", 10), ("wake", 2)] * 5 + [("n2", 10)])

    insert(spark, f"{namespace}.heart_rate VALUES", heart)
    insert(spark, f"{namespace}.steps VALUES", step_rows)
    insert(spark, f"{namespace}.sleep_stages VALUES", sleep_rows)
    yield namespace
    drop_namespace(spark, namespace)


def run_query(spark, namespace, name, **raw_params):
    """Run a named query through the same runner the API uses; rows as dicts."""
    params = query_templates.parse_params(name, {key: str(value) for key, value in raw_params.items() if value is not None})
    _, rows, _, _ = query_templates.run(spark, name, params, namespace=namespace)
    return [row.asDict() for row in rows]


# ----------------------------------------------------------------------------- tests

def test_views_exist_and_ddl_is_rerunnable(spark, query_namespace):
    ingest.ensure_tables(spark, query_namespace)
    views = {row.viewName for row in spark.sql(f"SHOW VIEWS IN {query_namespace}").collect() if not row.isTemporary}
    assert views == {"hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions"}


def test_local_date_uses_the_event_offset(spark, query_namespace):
    assert run_query(spark, query_namespace, "q1", user="u-plus", **{"from": "2026-10-20", "to": "2026-10-20"}) == []
    assert run_query(spark, query_namespace, "q1", user="u-plus", **{"from": "2026-10-21", "to": "2026-10-21"})[0]["minutes"] == 1
    assert run_query(spark, query_namespace, "q1", user="u-minus", **{"from": "2026-10-20", "to": "2026-10-20"})[0]["minutes"] == 1


def test_dst_transition_keeps_each_reading_on_its_local_date(spark, query_namespace):
    [row] = run_query(spark, query_namespace, "q1", user="u-dst", **{"from": "2026-10-25", "to": "2026-10-25"})
    assert (row["local_date"], row["minutes"], row["readings"], row["resting_hr_bpm"]) == (date(2026, 10, 25), 3, 3, 70.0)


def test_q1_resting_hr_is_minute_bucketed(spark, query_namespace):
    [row] = run_query(spark, query_namespace, "q1", user="u-rest", **{"from": "2026-10-20", "to": "2026-10-20"})
    assert (row["resting_hr_bpm"], row["minutes"], row["readings"]) == (65.5, 2, 3)  # naive would be 64.0


def test_q5_sampling_bias_and_mixed_context_minute(spark, query_namespace):
    rows = {row["context"]: row for row in run_query(spark, query_namespace, "q5", user="u-bias", **{"from": "2026-10-20", "to": "2026-10-20"})}
    assert set(rows) == {"workout", "rest", "walk", "all"}
    assert all(row["week"] == date(2026, 10, 19) for row in rows.values())
    assert (rows["workout"]["naive_mean_bpm"], rows["workout"]["minute_mean_bpm"], rows["workout"]["readings"], rows["workout"]["minutes"]) == (150.0, 150.0, 12, 1)
    assert (rows["rest"]["naive_mean_bpm"], rows["rest"]["minute_mean_bpm"], rows["rest"]["readings"], rows["rest"]["minutes"]) == (62.5, 62.5, 4, 4)
    assert (rows["walk"]["naive_mean_bpm"], rows["walk"]["minutes"]) == (90.0, 1)
    # Overall: naive 2140/17 = 125.88. Buckets 150, 60, 60, 60, avg(90, 70) = 80 -> 410/5 = 82.0.
    # The 10:04 minute counts once overall (5 minutes, not 6).
    assert (rows["all"]["naive_mean_bpm"], rows["all"]["minute_mean_bpm"], rows["all"]["readings"], rows["all"]["minutes"]) == (125.88, 82.0, 17, 5)


def test_q5_without_user_covers_all_users(spark, query_namespace):
    rows = run_query(spark, query_namespace, "q5", **{"from": "2026-10-20", "to": "2026-10-20"})
    overall = [row for row in rows if row["context"] == "all"]
    assert len(overall) == 1 and overall[0]["readings"] > 17  # u-bias plus other users that day


def test_q2_missing_vs_zero_and_local_midnight(spark, query_namespace):
    rows = run_query(spark, query_namespace, "q2", user="u-steps", **{"from": "2026-10-20", "to": "2026-10-24"})
    actual = [(row["local_date"].day, row["steps"], row["observed_minutes"], row["status"]) for row in rows]
    assert actual == [(20, 100, 10.0, "observed"), (21, None, 0.0, "no_data"), (22, 0, 5.0, "observed_zero"),
                   (23, 30, 5.0, "observed"), (24, 40, 5.0, "observed")]
    assert rows[0]["coverage_pct_of_24h"] == 0.7


def test_q2_returns_calendar_days_for_user_without_data(spark, query_namespace):
    rows = run_query(spark, query_namespace, "q2", user="nobody", **{"from": "2026-10-20", "to": "2026-10-22"})
    assert [(row["steps"], row["status"]) for row in rows] == [(None, "no_data")] * 3


def test_q2b_overlap_clipping_and_prorating(spark, query_namespace):
    def prorated(start, end):
        [row] = run_query(spark, query_namespace, "q2b", user="u-prorate", start=start, end=end)
        return row["intervals"], row["steps_prorated"], row["observed_minutes"]
    assert prorated("2026-10-20T08:05:00Z", "2026-10-20T08:20:00Z") == (2, 90.0, 10.0)   # 50 + 40, 5 + 5 min
    assert prorated("2026-10-20T07:00:00Z", "2026-10-20T08:02:00Z") == (1, 20.0, 2.0)
    assert prorated("2026-10-20T08:10:00Z", "2026-10-20T08:30:00Z") == (1, 40.0, 5.0)    # 08:00-08:10 only touches
    assert prorated("2026-10-20T09:00:00+01:00", "2026-10-20T09:05:00+01:00") == (1, 50.0, 5.0)  # zone handled
    assert prorated("2026-10-21T08:00:00Z", "2026-10-21T09:00:00Z") == (0, None, 0.0)    # no data: NULL, not 0


def test_q3_sleep_across_midnight(spark, query_namespace):
    [row] = run_query(spark, query_namespace, "q3", user="u-sleep", night="2026-10-20")
    assert row["night_date"] == date(2026, 10, 20)
    assert (row["time_in_bed_min"], row["total_sleep_min"], row["waso_min"], row["awakenings"]) == (190.0, 160.0, 15.0, 1)
    assert (row["n1_min"], row["n2_min"], row["n3_min"], row["rem_min"]) == (10.0, 100.0, 30.0, 20.0)
    assert row["sleep_efficiency"] == 0.842  # 160 / 190
    [late] = run_query(spark, query_namespace, "q3", user="u-late", night="2026-10-20")
    assert late["total_sleep_min"] == 30.0
    assert run_query(spark, query_namespace, "q3", user="u-late", night="2026-10-21") == []


def test_session_without_sleep(spark, query_namespace):
    [row] = spark.sql(f"SELECT * FROM {query_namespace}.sleep_sessions WHERE user_id = 'u-awake'").collect()
    assert row.sleep_onset is None
    assert (row.total_sleep_min, row.waso_min, row.awakenings, row.sleep_efficiency) == (0, 0, 0, 0)


def test_q4_ranking_requires_min_nights(spark, query_namespace):
    rows = run_query(spark, query_namespace, "q4", **{"from": "2026-10-10", "to": "2026-10-12"})
    assert [(row["disruption_rank"], row["user_id"], row["nights"], row["avg_awakenings"], row["avg_waso_min"]) for row in rows] == \
           [(1, "u-A", 3, 2.0, 10.0), (2, "u-B", 3, 1.0, 30.0)]
    with_c = run_query(spark, query_namespace, "q4", **{"from": "2026-10-10", "to": "2026-10-12", "min_nights": 1})
    assert with_c[0]["user_id"] == "u-C" and with_c[0]["avg_awakenings"] == 5.0


def test_q6_union_of_minutes_and_unobserved_days(spark, query_namespace):
    rows = [row for row in run_query(spark, query_namespace, "q6", **{"from": "2026-10-20", "to": "2026-10-21"}) if row["user_id"] == "u-cov"]
    actual = [(row["local_date"].day, row["hr_minutes"], row["steps_minutes"], row["observed_minutes"], row["coverage_pct_of_24h"]) for row in rows]
    # HR minutes {08:00, 08:05}. Step minutes {08:00..08:05} (overlap counted once, 08:05:00 end
    # excluded from the first interval). Union = 6 minutes.
    assert actual == [(20, 2, 6, 6, 0.4), (21, 0, 0, 0, 0.0)]


def test_q6_coverage_can_exceed_100_percent_on_a_25_hour_day(spark, query_namespace):
    [row] = [row for row in run_query(spark, query_namespace, "q6", **{"from": "2026-10-25", "to": "2026-10-25"}) if row["user_id"] == "u-dst-cov"]
    assert (row["observed_minutes"], row["coverage_pct_of_24h"]) == (1500, 104.2)


def test_empty_ranges(spark, query_namespace):
    window = {"from": "2030-01-01", "to": "2030-01-03"}
    assert run_query(spark, query_namespace, "q1", user="u-rest", **window) == []
    assert run_query(spark, query_namespace, "q4", **window) == []
    assert run_query(spark, query_namespace, "q5", **window) == []
    assert run_query(spark, query_namespace, "q6", **window) == []   # no observed users: population is empty
    assert len(run_query(spark, query_namespace, "q2", user="u-rest", **window)) == 3


@pytest.mark.parametrize("name,raw_params,message", [
    ("q9", {}, "unknown query"),
    ("q1", {"user": "u", "from": "2026-10-20"}, "missing parameter"),
    ("q1", {"user": "u", "from": "2026-10-20", "to": "2026-10-21", "x": "1"}, "unknown parameter"),
    ("q1", {"user": "u", "from": "20/10/2026", "to": "2026-10-21"}, "invalid from"),
    ("q1", {"user": "u", "from": "2026-10-22", "to": "2026-10-21"}, "must not be after"),
    ("q6", {"from": "2024-01-01", "to": "2026-01-01"}, "range longer"),
    ("q2b", {"user": "u", "start": "2026-10-20T08:00:00", "end": "2026-10-20T09:00:00Z"}, "explicit zone"),
    ("q4", {"from": "2026-10-01", "to": "2026-10-31", "min_nights": "0"}, "invalid min_nights"),
])
def test_runner_validation(name, raw_params, message):
    with pytest.raises(ValueError, match=message):
        query_templates.parse_params(name, raw_params)


def test_partition_pruning_raw_timestamp_vs_local_date(spark):
    """Measured on a 10-day table (one commit per day)."""
    namespace = f"lake.qp_{uuid.uuid4().hex[:8]}"
    ingest.ensure_tables(spark, namespace)
    try:
        for day in range(1, 11):
            insert(spark, f"{namespace}.heart_rate VALUES",
                   [heart_rate_row("u-p", f"2026-10-{day:02d} 12:00:00", 60)])
        total = spark.table(f"{namespace}.heart_rate.files").count()
        params = query_templates.parse_params("q1", {"user": "u-p", "from": "2026-10-05", "to": "2026-10-05"})
        _, rows, _, scan = query_templates.run(spark, "q1", params, namespace=namespace)
        assert len(rows) == 1
        local_only = spark.sql(f"SELECT count(*) FROM {namespace}.hr_readings WHERE local_date = DATE '2026-10-05'")
        local_only.collect()
        local_scan = ingest.scan_metrics(local_only)
        print(f"\npruning: Q1 (raw UTC filter) files={scan['files']}/{total}, local_date-only files={local_scan['files']}/{total}")
        assert scan["files"] < total and scan["files"] <= 3 * (total // 10)  # day 5 +/- widening
        assert local_scan["files"] == total
    finally:
        drop_namespace(spark, namespace)
