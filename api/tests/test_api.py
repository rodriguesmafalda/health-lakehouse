"""API integration tests against the Spark Connect server (private fixture namespace).

Run: docker compose --profile test run --rm api-test
"""

import os
import threading
import time
import uuid

import pytest
from fastapi.testclient import TestClient

REMOTE = os.environ.get("SPARK_REMOTE")
pytestmark = pytest.mark.skipif(not REMOTE, reason="needs SPARK_REMOTE (run via docker compose)")

from query_engine import EngineError  # noqa: E402
from main import Settings, create_app  # noqa: E402

SQL_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "sql")
SLOW_SQL = ("SELECT count(*) AS n FROM hr_readings a CROSS JOIN hr_readings b CROSS JOIN hr_readings c "
            "WHERE a.bpm + b.bpm + c.bpm > 1")


def run_sql_file(spark, name, namespace):
    """Same splitting rule as ingest.run_sql_file (the API test image has no ingestion module)."""
    with open(os.path.join(SQL_DIR, name)) as sql_file:
        text = sql_file.read().replace("lake.health", namespace)
    for statement in text.split(";"):
        code_lines = [line for line in statement.splitlines() if not line.strip().startswith("--")]
        body = "\n".join(code_lines).strip()
        if body:
            spark.sql(body)


@pytest.fixture(scope="module")
def namespace():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.remote(REMOTE).create()
    fixture_namespace = f"lake.at_{uuid.uuid4().hex[:8]}"
    run_sql_file(spark, "schema.sql", fixture_namespace)
    run_sql_file(spark, "views.sql", fixture_namespace)
    # Resting heart-rate fixture: minute A = 60, 62 and minute B = 70 -> minute-bucketed 65.5.
    spark.sql(f"""INSERT INTO {fixture_namespace}.heart_rate VALUES
        ('r1', 'u-rest', TIMESTAMP '2026-10-20 08:00:10', 0, 60, 'rest', NULL, NULL, NULL),
        ('r2', 'u-rest', TIMESTAMP '2026-10-20 08:00:40', 0, 62, 'rest', NULL, NULL, NULL),
        ('r3', 'u-rest', TIMESTAMP '2026-10-20 08:01:00', 0, 70, 'rest', NULL, NULL, NULL)""")
    # 2,000 rows for a deliberately expensive 3-way cross join (8e9 combinations).
    spark.sql(f"""INSERT INTO {fixture_namespace}.heart_rate SELECT concat('b', id), 'u-big',
        TIMESTAMP '2026-10-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id), 0, 60 + id % 40, 'rest', NULL, NULL, NULL
        FROM range(2000)""")
    yield fixture_namespace
    for view in ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions"):
        spark.sql(f"DROP VIEW IF EXISTS {fixture_namespace}.{view}")
    for table in ("heart_rate", "steps", "sleep_stages"):
        spark.sql(f"DROP TABLE IF EXISTS {fixture_namespace}.{table} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {fixture_namespace}")
    spark.stop()


def make_client(namespace, **overrides):
    settings = Settings(**{"remote": REMOTE, "namespace": namespace, **overrides})
    return TestClient(create_app(settings, use_configured_llm=False))


@pytest.fixture(scope="module")
def client(namespace):
    with make_client(namespace) as test_client:
        yield test_client


def post(client, path, body):
    response = client.post(path, json=body)
    return response.status_code, response.json()


# ----------------------------------------------------------------------------- contract

def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200 and response.json()["spark_version"] == "4.0.5"


def test_schema_exposes_views_columns_and_definitions(client):
    body = client.get("/schema").json()
    objects = {relation["name"]: relation for relation in body["objects"]}
    assert {"hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions", "heart_rate"} <= set(objects)
    assert "Irregular" in objects["hr_readings"]["description"]
    assert "does not remove" in objects["hr_readings"]["description"], "states the minute-bucketing limit"
    night = next(column for column in objects["sleep_sessions"]["columns"] if column["name"] == "night_date")
    assert "session start - 12 hours" in night["description"]
    conventions = " ".join(body["conventions"]).lower()
    for phrase in ("do not prune", "missing is not zero", "minute-bucketed", "night_date", "nominal 24-hour"):
        assert phrase in conventions, phrase
    coverage_template = next(template for template in body["templates"] if template["name"] == "q6")
    assert any("not device state" in line for line in coverage_template["description"])


def test_valid_sql(client, namespace):
    status, body = post(client, "/query", {"sql": "SELECT user_id, count(*) AS n FROM hr_readings "
                                                  "WHERE user_id = 'u-rest' GROUP BY user_id"})
    assert status == 200
    assert body["columns"] == [{"name": "user_id", "type": "string"}, {"name": "n", "type": "bigint"}]
    assert body["rows"] == [["u-rest", 3]] and body["row_count"] == 1 and body["truncated"] is False
    assert body["duration_ms"] >= 0 and body["request_id"].startswith("api-")


def test_template_matches_hand_calculated_result(client):
    status, body = post(client, "/query/template",
                        {"name": "q1", "params": {"user": "u-rest", "from": "2026-10-20", "to": "2026-10-20"}})
    assert status == 200 and body["template"] == "q1"
    assert body["rows"] == [["2026-10-20", 65.5, 2, 3]]


def test_template_optional_user_and_validation(client):
    status, body = post(client, "/query/template", {"name": "q5", "params": {"from": "2026-10-20", "to": "2026-10-20"}})
    assert status == 200 and any(row[1] == "all" for row in body["rows"])
    assert post(client, "/query/template", {"name": "q99", "params": {}})[0] == 404
    status, body = post(client, "/query/template", {"name": "q1", "params": {"user": "u", "from": "x", "to": "2026-10-20"}})
    assert status == 400 and body["error"]["code"] == "invalid_parameters"


def test_truncation_and_empty_result(client):
    status, body = post(client, "/query", {"sql": "SELECT bpm FROM hr_readings WHERE user_id = 'u-rest' ORDER BY bpm",
                                           "max_rows": 2})
    assert status == 200 and body["rows"] == [[60], [62]] and body["truncated"] is True and body["row_count"] == 2
    status, body = post(client, "/query", {"sql": "SELECT bpm FROM hr_readings WHERE user_id = 'nobody'"})
    assert status == 200 and body["rows"] == [] and body["row_count"] == 0 and body["truncated"] is False


def test_types_are_serialized_exactly(client):
    sql = ("SELECT CAST('12345678901234567890.123456789' AS DECIMAL(38, 9)) AS d, "
           "TIMESTAMP '2026-11-24 08:00:01.25' AS t, DATE '2026-11-24' AS dt, CAST(NULL AS INT) AS n, "
           "CAST('NaN' AS DOUBLE) AS nan, event_time FROM hr_readings WHERE user_id = 'u-rest' AND bpm = 60")
    status, body = post(client, "/query", {"sql": sql})
    assert status == 200, body
    assert body["rows"] == [["12345678901234567890.123456789", "2026-11-24T08:00:01.250000Z", "2026-11-24", None, None,
                             "2026-10-20T08:00:10.000000Z"]]
    assert [column["type"] for column in body["columns"]] == ["decimal(38,9)", "timestamp", "date", "int", "double", "timestamp"]


def test_complex_result_types_are_rejected(client):
    status, body = post(client, "/query", {"sql": "SELECT collect_list(bpm) AS values FROM hr_readings"})
    assert status == 400 and body["error"]["code"] == "unsupported_result_type"


# ----------------------------------------------------------------------------- rejections

@pytest.mark.parametrize("sql,status,code", [
    ("SELEC 1", 400, "invalid_sql"),
    ("SELECT 1 FROM hr_readings; SELECT 2 FROM hr_readings", 400, "multiple_statements"),
    ("DROP TABLE heart_rate", 403, "forbidden_statement"),
    ("INSERT INTO heart_rate SELECT * FROM heart_rate", 403, "forbidden_statement"),
    ("SELECT * FROM lake.other.t", 403, "forbidden_object"),
    ("SELECT reflect('java.lang.Runtime', 'getRuntime') FROM hr_readings", 403, "forbidden_function"),
    ("SELECT no_such_column FROM hr_readings", 400, "query_error"),
])
def test_rejections(client, sql, status, code):
    got_status, body = post(client, "/query", {"sql": sql})
    assert (got_status, body["error"]["code"]) == (status, code), body
    assert "Traceback" not in str(body) and "sc://" not in str(body)


def test_rejected_write_leaves_table_unchanged(client):
    before = post(client, "/query", {"sql": "SELECT count(*) FROM heart_rate"})[1]["rows"][0][0]
    assert post(client, "/query", {"sql": "DELETE FROM heart_rate"})[0] == 403
    assert post(client, "/query", {"sql": "SELECT count(*) FROM heart_rate"})[1]["rows"][0][0] == before


def test_request_validation_errors_are_structured(client):
    response = client.post("/query", json={})
    assert response.status_code == 400 and response.json()["error"]["code"] == "invalid_request"
    response = client.post("/query", json={"sql": "SELECT 1", "max_rows": 0})
    assert response.status_code == 400 and response.json()["error"]["code"] == "invalid_request"
    assert client.get("/nope").json()["error"]["code"] == "not_found"
    assert client.get("/query").json()["error"]["code"] == "method_not_allowed"
    response = client.post("/query", json={"sql": "SELECT 1", "max_rows": 10**6})
    assert response.status_code == 400 and "max_rows" in response.json()["error"]["message"]


def test_engine_unavailable(namespace):
    with make_client(namespace, remote="sc://unreachable.invalid:15002") as test_client:
        start = time.monotonic()
        assert test_client.get("/health").json()["error"]["code"] == "engine_unavailable"
        assert test_client.post("/query", json={"sql": "SELECT 1 FROM hr_readings"}).status_code == 503
        assert test_client.post("/query/template", json={"name": "q6", "params": {"from": "2026-10-20", "to": "2026-10-20"}}).status_code == 503
        assert time.monotonic() - start < 30


# ----------------------------------------------------------------------------- timeout, cancellation, concurrency

def test_timeout_cancels_server_operation_and_releases_slot(namespace):
    with make_client(namespace, max_concurrent_queries=1) as test_client:
        engine = test_client.app.state.engine
        start = time.monotonic()
        status, body = post(test_client, "/query", {"sql": SLOW_SQL, "timeout_s": 3})
        elapsed = time.monotonic() - start
        assert status == 504 and body["error"]["code"] == "timeout", body
        details = body["error"]["details"]
        print(f"\ntimeout: {elapsed:.1f}s details={details}")
        assert details["operations_interrupted"] >= 1, "an operation with this request's tag was running"
        assert details["worker_finished"] is True, "the worker returned after the interrupt"
        assert engine.interrupt(details["request_id"]) == [], "nothing with this tag is still running"
        # The single slot is free again.
        assert post(test_client, "/query", {"sql": "SELECT count(*) FROM hr_readings WHERE user_id = 'u-rest'"})[0] == 200


def test_cancelling_one_request_does_not_affect_another(namespace):
    with make_client(namespace, max_concurrent_queries=2) as test_client:
        engine = test_client.app.state.engine
        other_tag, outcome = "other-" + uuid.uuid4().hex, {}

        def run_other():  # a concurrent long query on the same shared session, with its own tag
            try:
                engine.execute(SLOW_SQL, None, 10, other_tag)
                outcome["result"] = "finished"
            except EngineError as error:
                outcome["result"] = error.code

        thread = threading.Thread(target=run_other)
        thread.start()
        time.sleep(2)
        status, _ = post(test_client, "/query", {"sql": SLOW_SQL, "timeout_s": 3})
        assert status == 504
        time.sleep(2)
        assert thread.is_alive(), "the other request kept running after this request was cancelled"
        assert engine.interrupt(other_tag), "the other request is still a running operation"
        thread.join(timeout=30)
        assert outcome["result"] == "cancelled"


def test_concurrency_limit_returns_429(namespace):
    with make_client(namespace, max_concurrent_queries=1) as test_client:
        results = {}
        slow = threading.Thread(target=lambda: results.update(slow=post(test_client, "/query", {"sql": SLOW_SQL, "timeout_s": 4})[0]))
        slow.start()
        time.sleep(1.5)
        status, body = post(test_client, "/query", {"sql": "SELECT 1 FROM hr_readings LIMIT 1"})
        assert status == 429 and body["error"]["code"] == "too_many_concurrent_queries"
        slow.join(timeout=60)
        assert results["slow"] == 504
        # The slot is free again, but the client-side timeout does not bound server work: Spark
        # keeps running the cancelled cross join until the interrupt takes effect, which can
        # take longer than one query timeout on a small CI runner. The service must recover.
        recovered_by = time.monotonic() + 90
        while True:
            status = post(test_client, "/query", {"sql": "SELECT 1 FROM hr_readings LIMIT 1"})[0]
            if status == 200 or time.monotonic() > recovered_by:
                break
            time.sleep(2)
        assert status == 200


def test_concurrent_requests_on_shared_session_are_isolated(client):
    results = {}

    def count_rows(user):
        results[user] = post(client, "/query", {"sql": f"SELECT count(*) FROM hr_readings WHERE user_id = '{user}'"})

    threads = [threading.Thread(target=count_rows, args=(user,)) for user in ("u-rest", "u-big")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)
    assert results["u-rest"][1]["rows"] == [[3]] and results["u-big"][1]["rows"] == [[2000]]
