"""Shared fixtures and the validation contract from docs/technical-reference.md "Data model" (test oracle)."""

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


def parse_instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def local_time(value: str, offset_minutes: int) -> datetime:
    """Local wall-clock time of a UTC instant, given the event's UTC offset."""
    return parse_instant(value) + timedelta(minutes=offset_minutes)


@pytest.fixture(scope="session")
def users():
    return make_users(SEED, 12)


@pytest.fixture(scope="session")
def records(users):
    return list(generate(users, DAYS, SEED))


def validate(metric: str, event: dict) -> None:
    """Raise AssertionError if an event breaks the ingestion validation contract."""
    assert UUID_RE.match(event["event_id"]), event
    assert event["user_id"], event
    offset = event["utc_offset_minutes"]
    assert -720 <= offset <= 840 and offset % 15 == 0, event
    if metric == "heart_rate":
        assert set(event) == {"event_id", "user_id", "event_time", "utc_offset_minutes", "bpm", "activity_context"}
        parse_instant(event["event_time"])
        assert 25 <= event["bpm"] <= 250, event
        assert event["activity_context"] in {"sleep", "rest", "walk", "workout"}, event
    elif metric == "steps":
        assert set(event) == {"event_id", "user_id", "interval_start", "interval_end", "utc_offset_minutes", "step_count"}
        length = parse_instant(event["interval_end"]) - parse_instant(event["interval_start"])
        assert timedelta(0) < length <= timedelta(minutes=10), event
        start_day = local_time(event["interval_start"], offset).date()
        last_day = (local_time(event["interval_end"], offset) - timedelta(microseconds=1)).date()
        assert start_day == last_day, f"crosses local midnight: {event}"
        assert event["step_count"] >= 0, event
    elif metric == "sleep_stages":
        assert set(event) == {"event_id", "user_id", "session_id", "stage_start", "stage_end", "utc_offset_minutes", "stage"}
        length = parse_instant(event["stage_end"]) - parse_instant(event["stage_start"])
        assert timedelta(0) < length <= timedelta(hours=4), event
        assert event["stage"] in {"wake", "n1", "n2", "n3", "rem"}, event
        assert UUID_RE.match(event["session_id"]), event
    else:
        raise AssertionError(f"unknown metric {metric}")
