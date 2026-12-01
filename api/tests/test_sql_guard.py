"""SQL guard unit tests (no Spark)."""

import glob
import os
import re

import pytest

from sql_guard import MAX_SQL_CHARS, GuardError, validate

ACCEPT = [
    "SELECT user_id, avg(bpm) FROM hr_readings WHERE event_time >= TIMESTAMP '2026-11-24' GROUP BY user_id",
    "SELECT * FROM health.steps_intervals LIMIT 5",
    "SELECT * FROM lake.health.sleep_sessions",
    "SELECT * FROM LAKE.HEALTH.SLEEP_SESSIONS",
    "WITH m AS (SELECT minute_utc, avg(bpm) AS b FROM hr_readings GROUP BY minute_utc) SELECT avg(b) FROM m",
    "SELECT a.user_id FROM hr_readings a JOIN steps_intervals b ON a.user_id = b.user_id",
    "SELECT user_id FROM hr_readings UNION ALL SELECT user_id FROM steps_intervals",
    "SELECT * FROM hr_readings WHERE user_id IN (SELECT user_id FROM sleep_sessions WHERE awakenings > 2)",
    "SELECT m FROM steps_intervals LATERAL VIEW explode(sequence(date_trunc('MINUTE', interval_start), interval_end, INTERVAL 1 MINUTE)) x AS m",
    "SELECT rank() OVER (ORDER BY avg_awakenings DESC) FROM (SELECT user_id, avg(awakenings) AS avg_awakenings FROM sleep_sessions GROUP BY user_id) t",
    "SELECT 'DROP TABLE heart_rate' AS text FROM hr_readings",
    "SELECT 1 FROM hr_readings;",
    "SELECT 1 FROM hr_readings; -- DROP TABLE heart_rate",
    "SELECT current_date(), CAST(event_time AS DATE), to_date(timestampadd(MINUTE, utc_offset_minutes, event_time)) FROM hr_readings",
    # CTE shadowing an allowlisted name with an allowlisted body
    "WITH hr_readings AS (SELECT * FROM lake.health.heart_rate) SELECT count(*) FROM hr_readings",
]

REJECT = [
    ("SELEC * FROM hr_readings", "invalid_sql"),
    ("SELECT * FROM (SELECT 1", "invalid_sql"),
    ("", "invalid_sql"),
    ("SELECT 1 FROM hr_readings; SELECT 2 FROM hr_readings", "multiple_statements"),
    ("INSERT INTO heart_rate SELECT * FROM heart_rate", "forbidden_statement"),
    ("DROP TABLE heart_rate", "forbidden_statement"),
    ("CREATE TABLE x AS SELECT * FROM heart_rate", "forbidden_statement"),
    ("DELETE FROM heart_rate", "forbidden_statement"),
    ("UPDATE heart_rate SET bpm = 1", "forbidden_statement"),
    ("MERGE INTO heart_rate t USING steps s ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *", "forbidden_statement"),
    ("ALTER TABLE heart_rate ADD COLUMNS (x INT)", "forbidden_statement"),
    ("SET spark.sql.ansi.enabled=false", "forbidden_statement"),
    ("USE lake.other", "forbidden_statement"),
    ("CACHE TABLE heart_rate", "forbidden_statement"),
    ("ADD JAR /tmp/x.jar", "forbidden_statement"),
    ("CALL lake.system.rollback_to_snapshot('health.heart_rate', 1)", "forbidden_statement"),
    ("SHOW TABLES", "forbidden_statement"),
    ("SELECT * FROM lake.other.secret", "forbidden_object"),
    ("SELECT * FROM other.heart_rate", "forbidden_object"),
    ("SELECT * FROM spark_catalog.default.x", "forbidden_object"),
    ("SELECT * FROM lake.health.heart_rate.files", "forbidden_object"),
    ("SELECT * FROM heart_rate.snapshots", "forbidden_object"),
    ("SELECT * FROM parquet.`s3://warehouse/health/heart_rate/data`", "forbidden_object"),
    ("SELECT * FROM json.`/etc/passwd`", "forbidden_object"),
    ("SELECT * FROM range(10)", "forbidden_object"),
    ("SELECT * FROM read_files('s3://warehouse/')", "forbidden_object"),
    ("SELECT * FROM secret_table", "forbidden_object"),
    # nested unauthorised relations
    ("SELECT * FROM hr_readings WHERE user_id IN (SELECT user_id FROM lake.other.users)", "forbidden_object"),
    ("SELECT * FROM (SELECT * FROM (SELECT * FROM other.t) a) b", "forbidden_object"),
    ("SELECT user_id FROM hr_readings UNION SELECT name FROM secrets", "forbidden_object"),
    ("SELECT (SELECT max(x) FROM lake.audit.log) FROM hr_readings", "forbidden_object"),
    # CTE shadowing does not hide the body, and CTE names do not leak out of their scope
    ("WITH hr_readings AS (SELECT * FROM lake.other.secret) SELECT * FROM hr_readings", "forbidden_object"),
    ("WITH x AS (SELECT * FROM secrets) SELECT * FROM x", "forbidden_object"),
    ("SELECT * FROM (WITH x AS (SELECT 1 AS a FROM hr_readings) SELECT * FROM x) t JOIN x ON true", "forbidden_object"),
    # functions
    ("SELECT reflect('java.lang.Runtime', 'getRuntime') FROM hr_readings", "forbidden_function"),
    ("SELECT java_method('java.lang.System', 'exit', 0) FROM hr_readings", "forbidden_function"),
    ("SELECT input_file_name() FROM hr_readings", "forbidden_function"),
    ("SELECT uuid() FROM hr_readings", "forbidden_function"),
    ("SELECT my_udf(bpm) FROM hr_readings", "forbidden_function"),
    ("SELECT * FROM hr_readings WHERE bpm > (SELECT max(len) FROM (SELECT length(java_method('a', 'b')) AS len FROM hr_readings) t)", "forbidden_function"),
]


@pytest.mark.parametrize("sql", ACCEPT)
def test_accepts_read_only_analytics(sql):
    validate(sql)


@pytest.mark.parametrize("sql,code", REJECT)
def test_rejects(sql, code):
    with pytest.raises(GuardError) as excinfo:
        validate(sql)
    assert excinfo.value.code == code, excinfo.value.message


def test_rejects_overlong_sql():
    with pytest.raises(GuardError) as excinfo:
        validate("SELECT 1 FROM hr_readings WHERE " + " OR ".join(["bpm = 1"] * (MAX_SQL_CHARS // 8)))
    assert excinfo.value.code == "invalid_sql"


def test_namespace_is_configurable():
    validate("SELECT * FROM lake.qt_x.hr_readings", namespace="qt_x")
    with pytest.raises(GuardError):
        validate("SELECT * FROM lake.health.hr_readings", namespace="qt_x")


@pytest.mark.parametrize("path", sorted(glob.glob(os.path.join(os.path.dirname(__file__), "..", "..", "sql", "queries", "*.sql"))))
def test_guard_accepts_the_project_query_templates(path):
    """The trusted templates bypass the guard, but realistic analytics must pass it too."""
    with open(path) as sql_file:
        # sqlglot does not parse Spark's named markers when the name is a keyword (:from, :to, :end),
        # so markers are replaced with a literal for this check only.
        validate(re.sub(r":[a-z_]+\b", "NULL", sql_file.read()))
