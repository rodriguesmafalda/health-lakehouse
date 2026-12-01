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

from engine import Engine, EngineError  # noqa: E402
from main import Settings, create_app  # noqa: E402

SQL_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "sql")
SLOW_SQL = ("SELECT count(*) AS n FROM hr_readings a CROSS JOIN hr_readings b CROSS JOIN hr_readings c "
            "WHERE a.bpm + b.bpm + c.bpm > 1")


def run_sql_file(spark, name, namespace):
    with open(os.path.join(SQL_DIR, name)) as f:
        text = f.read().replace("lake.health", namespace)
    for statement in text.split(";"):
        body = "\n".join(l for l in statement.splitlines() if not l.strip().startswith("--")).strip()
        if body:
            spark.sql(body)


@pytest.fixture(scope="module")
def namespace():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.remote(REMOTE).create()
    ns = f"lake.at_{uuid.uuid4().hex[:8]}"
    run_sql_file(spark, "schema.sql", ns)
    run_sql_file(spark, "views.sql", ns)
    # Step 5 resting-HR fixture: minute A = 60, 62 and minute B = 70 -> minute-bucketed 65.5.
    spark.sql(f"""INSERT INTO {ns}.heart_rate VALUES
        ('r1', 'u-rest', TIMESTAMP '2026-10-20 08:00:10', 0, 60, 'rest', NULL, NULL, NULL),
        ('r2', 'u-rest', TIMESTAMP '2026-10-20 08:00:40', 0, 62, 'rest', NULL, NULL, NULL),
        ('r3', 'u-rest', TIMESTAMP '2026-10-20 08:01:00', 0, 70, 'rest', NULL, NULL, NULL)""")
    # 2,000 rows for a deliberately expensive 3-way cross join (8e9 combinations).
    spark.sql(f"""INSERT INTO {ns}.heart_rate SELECT concat('b', id), 'u-big',
        TIMESTAMP '2026-10-01 00:00:00' + make_interval(0, 0, 0, 0, 0, 0, id), 0, 60 + id % 40, 'rest', NULL, NULL, NULL
        FROM range(2000)""")
    yield ns
    for view in ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions"):
        spark.sql(f"DROP VIEW IF EXISTS {ns}.{view}")
    for table in ("heart_rate", "steps", "sleep_stages"):
        spark.sql(f"DROP TABLE IF EXISTS {ns}.{table} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {ns}")
    spark.stop()


def make_client(namespace, **overrides):
    settings = Settings(**{"remote": REMOTE, "namespace": namespace, **overrides})
    return TestClient(create_app(settings))


@pytest.fixture(scope="module")
def client(namespace):
    with make_client(namespace) as c:
        yield c


def post(client, path, body):
    response = client.post(path, json=body)
    return response.status_code, response.json()


# ----------------------------------------------------------------------------- contract

def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["spark_version"] == "4.0.5"


def test_schema_exposes_views_columns_and_definitions(client):
    body = client.get("/schema").json()
    objects = {o["name"]: o for o in body["objects"]}
    assert {"hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions", "heart_rate"} <= set(objects)
    assert "Irregular sampling" in objects["hr_readings"]["description"]
    night = next(c for c in objects["sleep_sessions"]["columns"] if c["name"] == "night_date")
    assert "session start - 12 hours" in night["description"]
    conventions = " ".join(body["conventions"]).lower()
    for phrase in ("do not prune", "missing is not zero", "minute-bucketed", "night_date", "nominal 24-hour"):
        assert phrase in conventions, phrase
    q6 = next(t for t in body["templates"] if t["name"] == "q6")
    assert any("not device state" in line for line in q6["description"])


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
    assert [c["type"] for c in body["columns"]] == ["decimal(38,9)", "timestamp", "date", "int", "double", "timestamp"]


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
    r = client.post("/query", json={})
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_request"
    r = client.post("/query", json={"sql": "SELECT 1", "max_rows": 0})
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_request"
    assert client.get("/nope").json()["error"]["code"] == "not_found"
    assert client.get("/query").json()["error"]["code"] == "method_not_allowed"
    r = client.post("/query", json={"sql": "SELECT 1", "max_rows": 10**6})
    assert r.status_code == 400 and "max_rows" in r.json()["error"]["message"]


def test_engine_unavailable(namespace):
    with make_client(namespace, remote="sc://unreachable.invalid:15002") as c:
        start = time.monotonic()
        assert c.get("/health").json()["error"]["code"] == "engine_unavailable"
        assert c.post("/query", json={"sql": "SELECT 1 FROM hr_readings"}).status_code == 503
        assert c.post("/query/template", json={"name": "q6", "params": {"from": "2026-10-20", "to": "2026-10-20"}}).status_code == 503
        assert time.monotonic() - start < 30


# ----------------------------------------------------------------------------- timeout, cancellation, concurrency

def test_timeout_cancels_server_operation_and_releases_slot(namespace):
    with make_client(namespace, max_concurrent=1) as c:
        engine = c.app.state.engine
        start = time.monotonic()
        status, body = post(c, "/query", {"sql": SLOW_SQL, "timeout_s": 3})
        elapsed = time.monotonic() - start
        assert status == 504 and body["error"]["code"] == "timeout", body
        details = body["error"]["details"]
        print(f"\ntimeout: {elapsed:.1f}s details={details}")
        assert details["operations_interrupted"] >= 1, "an operation with this request's tag was running"
        assert details["worker_finished"] is True, "the worker returned after the interrupt"
        assert engine.interrupt(details["request_id"]) == [], "nothing with this tag is still running"
        # The single slot is free again.
        assert post(c, "/query", {"sql": "SELECT count(*) FROM hr_readings WHERE user_id = 'u-rest'"})[0] == 200


def test_cancelling_one_request_does_not_affect_another(namespace):
    with make_client(namespace, max_concurrent=2) as c:
        engine = c.app.state.engine
        other_tag, outcome = "other-" + uuid.uuid4().hex, {}

        def run_other():  # a concurrent long query on the same shared session, with its own tag
            try:
                engine.execute(SLOW_SQL, None, 10, other_tag)
                outcome["result"] = "finished"
            except EngineError as exc:
                outcome["result"] = exc.code

        thread = threading.Thread(target=run_other)
        thread.start()
        time.sleep(2)
        status, _ = post(c, "/query", {"sql": SLOW_SQL, "timeout_s": 3})
        assert status == 504
        time.sleep(2)
        assert thread.is_alive(), "the other request kept running after this request was cancelled"
        assert engine.interrupt(other_tag), "the other request is still a running operation"
        thread.join(timeout=30)
        assert outcome["result"] == "cancelled"


def test_concurrency_limit_returns_429(namespace):
    with make_client(namespace, max_concurrent=1) as c:
        results = {}
        slow = threading.Thread(target=lambda: results.update(slow=post(c, "/query", {"sql": SLOW_SQL, "timeout_s": 4})[0]))
        slow.start()
        time.sleep(1.5)
        status, body = post(c, "/query", {"sql": "SELECT 1 FROM hr_readings LIMIT 1"})
        assert status == 429 and body["error"]["code"] == "too_many_concurrent_queries"
        slow.join(timeout=60)
        assert results["slow"] == 504
        assert post(c, "/query", {"sql": "SELECT 1 FROM hr_readings LIMIT 1"})[0] == 200


def test_concurrent_requests_on_shared_session_are_isolated(client):
    results = {}

    def run(user):
        results[user] = post(client, "/query", {"sql": f"SELECT count(*) FROM hr_readings WHERE user_id = '{user}'"})

    threads = [threading.Thread(target=run, args=(u,)) for u in ("u-rest", "u-big")]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)
    assert results["u-rest"][1]["rows"] == [[3]] and results["u-big"][1]["rows"] == [[2000]]
