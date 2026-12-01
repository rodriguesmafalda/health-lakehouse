"""JSON serialization and error sanitization (no Spark)."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from query_engine import EngineError, sanitize, to_json_value


def test_scalars():
    assert [to_json_value(value) for value in (None, True, 3, "x", 1.5)] == [None, True, 3, "x", 1.5]


def test_non_finite_floats_become_null():
    assert [to_json_value(value) for value in (float("nan"), float("inf"), float("-inf"))] == [None, None, None]


def test_decimal_keeps_exact_precision_as_string():
    assert to_json_value(Decimal("12345678901234567890.123456789")) == "12345678901234567890.123456789"
    assert to_json_value(Decimal("NaN")) is None


def test_timestamps_are_utc_with_z():
    assert to_json_value(datetime(2026, 11, 24, 8, 0, 1, 250000)) == "2026-11-24T08:00:01.250000Z"
    aware = datetime(2026, 11, 24, 9, 0, tzinfo=timezone(timedelta(hours=1)))
    assert to_json_value(aware) == "2026-11-24T08:00:00.000000Z"


def test_dates():
    assert to_json_value(date(2026, 11, 24)) == "2026-11-24"


def test_unsupported_types_are_rejected():
    with pytest.raises(EngineError) as excinfo:
        to_json_value(b"bytes")
    assert excinfo.value.code == "unsupported_result_type"


def test_sanitize_hides_connection_details():
    text = "[X] failed talking to sc://spark-connect:15002 at 172.18.0.5:15002\nTraceback ..."
    assert sanitize(text) == "[X] failed talking to <internal> at <internal>"


def test_reconnect_retry_respects_the_request_deadline():
    import time

    from query_engine import Engine

    engine = Engine("sc://localhost:1", "lake.health")
    calls = []

    def stale(*_args):
        calls.append(time.monotonic())
        time.sleep(0.2)
        raise EngineError("engine_unavailable", "stale session", 503)

    engine._execute = stale
    engine.reachable = lambda: True
    with pytest.raises(EngineError):
        engine.execute("SELECT 1", None, 1, "t", deadline=time.monotonic() + 0.1)
    assert len(calls) == 1, "no retry once the deadline has passed"
    calls.clear()
    with pytest.raises(EngineError):
        engine.execute("SELECT 1", None, 1, "t", deadline=time.monotonic() + 10)
    assert len(calls) == 2, "one retry while time remains"
    calls.clear()
    engine.reachable = lambda: False
    with pytest.raises(EngineError):
        engine.execute("SELECT 1", None, 1, "t", deadline=time.monotonic() + 10)
    assert len(calls) == 1, "no retry while the server is unreachable"


def test_app_module_imports_without_the_test_pythonpath():
    """uvicorn imports main from api/ with no extra path: main must make scripts/ importable itself."""
    import os
    import subprocess
    import sys

    api_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    result = subprocess.run([sys.executable, "-c", "import main"], cwd=api_dir, env=env,
                            capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
