"""Shared fixtures and the validation contract from README "Data model" (test oracle)."""

import re
from datetime import date, datetime, timedelta

import pytest

from main import date_range, generate
from profiles import make_users

SEED = 7
# 2026-10-20..26 covers the EU DST change (2026-10-25) for Lisbon/Berlin users.
DAYS = date_range(date(2026, 10, 26), 7)
UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
START_FIELD = {"heart_rate": "event_time", "steps": "interval_start", "sleep_stages": "stage_start"}
END_FIELD = {"heart_rate": "event_time", "steps": "interval_end", "sleep_stages": "stage_end"}


def ts(value: str) -> datetime:
    return datetime.fromisoformat(value)


def local(value: str, offset_minutes: int) -> datetime:
    return ts(value) + timedelta(minutes=offset_minutes)


@pytest.fixture(scope="session")
def users():
    return make_users(SEED, 12)


@pytest.fixture(scope="session")
def records(users):
    return list(generate(users, DAYS, SEED))


def validate(metric: str, e: dict) -> None:
    """Raise AssertionError if an event breaks the ingestion validation contract."""
    assert UUID_RE.match(e["event_id"]), e
    assert e["user_id"], e
    offset = e["utc_offset_minutes"]
    assert -720 <= offset <= 840 and offset % 15 == 0, e
    if metric == "heart_rate":
        assert set(e) == {"event_id", "user_id", "event_time", "utc_offset_minutes", "bpm", "activity_context"}
        ts(e["event_time"])
        assert 25 <= e["bpm"] <= 250, e
        assert e["activity_context"] in {"sleep", "rest", "walk", "workout"}, e
    elif metric == "steps":
        assert set(e) == {"event_id", "user_id", "interval_start", "interval_end", "utc_offset_minutes", "step_count"}
        length = ts(e["interval_end"]) - ts(e["interval_start"])
        assert timedelta(0) < length <= timedelta(minutes=10), e
        start_day = local(e["interval_start"], offset).date()
        last_day = (local(e["interval_end"], offset) - timedelta(microseconds=1)).date()
        assert start_day == last_day, f"crosses local midnight: {e}"
        assert e["step_count"] >= 0, e
    elif metric == "sleep_stages":
        assert set(e) == {"event_id", "user_id", "session_id", "stage_start", "stage_end", "utc_offset_minutes", "stage"}
        length = ts(e["stage_end"]) - ts(e["stage_start"])
        assert timedelta(0) < length <= timedelta(hours=4), e
        assert e["stage"] in {"wake", "n1", "n2", "n3", "rem"}, e
        assert UUID_RE.match(e["session_id"]), e
    else:
        raise AssertionError(f"unknown metric {metric}")
