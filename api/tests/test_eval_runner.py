"""Evaluation runner: per-call rate limiting, quota handling and resume (no model, no Spark)."""

import json
import os
import sys

import pytest

# run_eval.py lives in api/eval/, which is not on pytest's pythonpath (see pytest.ini).
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "eval"))

import run_eval  # noqa: E402
from llm_client import LlmError  # noqa: E402


class FakeClock:
    """Stands in for the time module: sleeping advances the clock instantly."""

    def __init__(self):
        self.now = 1000.0
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


class FakeModel:
    provider, model, max_tokens = "openai_compatible", "fake-model", 1024

    def __init__(self, tokens_per_call: int = 100):
        self.calls = 0
        self.tokens_per_call = tokens_per_call
        self.usage_records: list[dict] = []

    def generate_json(self, system_prompt, user_message, json_schema, timeout_s):
        self.calls += 1
        self.usage_records.append({"served_by": self.model, "input_tokens": self.tokens_per_call, "output_tokens": 0,
                                   "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0})
        return "{}"


@pytest.fixture
def clock(monkeypatch):
    fake_clock = FakeClock()
    monkeypatch.setattr(run_eval, "time", fake_clock)
    return fake_clock


def call(limited_client, prompt_chars: int = 30):
    return limited_client.generate_json("s" * prompt_chars, "question", {}, timeout_s=90)


def test_requests_per_minute_limit_waits_before_each_call_including_repairs(clock):
    model = FakeModel()
    limited = run_eval.RateLimitedClient(model, requests_per_minute=2, tokens_per_minute=0, requests_per_day=0,
                                         calls_by_day={})
    call(limited)
    call(limited)   # e.g. the repair attempt of the same question
    assert clock.slept == []
    call(limited)
    assert model.calls == 3
    assert sum(clock.slept) >= 60, "third call waited for the oldest call to leave the minute window"


def test_tokens_per_minute_limit_uses_reported_usage(clock):
    model = FakeModel(tokens_per_call=995)
    limited = run_eval.RateLimitedClient(model, requests_per_minute=0, tokens_per_minute=1000, requests_per_day=0,
                                         calls_by_day={})
    call(limited)
    assert clock.slept == []
    call(limited)   # 995 reported + ~12 estimated > 1000
    assert sum(clock.slept) >= 60
    assert limited.waited_s == pytest.approx(sum(clock.slept))


def test_request_larger_than_the_token_limit_fails_without_calling_the_model(clock):
    model = FakeModel()
    limited = run_eval.RateLimitedClient(model, requests_per_minute=0, tokens_per_minute=100, requests_per_day=0,
                                         calls_by_day={})
    with pytest.raises(LlmError) as raised:
        call(limited, prompt_chars=600)   # about 200 tokens with the question and schema
    assert raised.value.code == "llm_rate_limited" and "exceeds the tokens-per-minute" in raised.value.message
    assert model.calls == 0 and clock.slept == [], "no call and no endless wait"


def test_token_estimate_includes_the_structured_output_schema():
    schema = {"type": "object", "properties": {"field_" + str(index): {"type": "string"} for index in range(50)}}
    without_schema = run_eval.estimate_input_tokens("system", "question", {})
    with_schema = run_eval.estimate_input_tokens("system", "question", schema)
    assert with_schema - without_schema >= len(json.dumps(schema)) // 3 - 1


def test_daily_limit_stops_without_calling_the_model(clock):
    model = FakeModel()
    calls_by_day = {}
    limited = run_eval.RateLimitedClient(model, requests_per_minute=0, tokens_per_minute=0, requests_per_day=2,
                                         calls_by_day=calls_by_day)
    call(limited)
    call(limited)
    with pytest.raises(LlmError) as raised:
        call(limited)
    assert raised.value.code == "llm_rate_limited"
    assert limited.daily_limit_reached and model.calls == 2
    assert sum(calls_by_day.values()) == 2, "daily counts are shared with the saved progress"


def test_only_completed_cases_are_final():
    completed = {"observed_status": "answered"}
    quota = {"observed_status": "error:llm_rate_limited", "quota_error": True}
    skipped = {"observed_status": "not_run:quota"}
    model_error = {"observed_status": "error:invalid_model_output"}
    assert run_eval.is_final(completed) and run_eval.is_final(model_error)
    assert not run_eval.is_final(quota) and not run_eval.is_final(skipped)


def test_resume_refuses_progress_from_a_different_cases_file(tmp_path):
    path = tmp_path / "progress.json"
    path.write_text(json.dumps({"cases_sha256": "aaaa", "outcomes": {}, "calls_by_day": {}, "usage_records": []}))
    assert run_eval.load_progress(str(path), "aaaa")["cases_sha256"] == "aaaa"
    with pytest.raises(SystemExit):
        run_eval.load_progress(str(path), "bbbb")
