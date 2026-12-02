"""Validation contract and in-batch dedupe on in-memory DataFrames (no Kafka, no Iceberg)."""

import json
import uuid
from datetime import timedelta

import pytest
from conftest import GENERATOR_NAMESPACE, T0, event, iso, kafka_frame, message

import ingest


def reasons(spark, metric, messages):
    validated = ingest.parse_and_validate(kafka_frame(spark, messages), metric)
    return [row._reason for row in validated.orderBy("offset").collect()]


@pytest.mark.parametrize("metric", ingest.METRICS)
def test_valid_events_pass(spark, metric):
    assert reasons(spark, metric, [message(event(metric))]) == [None]


def test_sql_uuid5_matches_python_and_generator(spark):
    names = ["heart_rate|user-0004|2026-10-20T14:15:22.839000Z", "steps|u|2026-01-01T00:00:00.000000Z", "x|ü|é"]
    for name in names:
        actual = spark.sql(f"SELECT {ingest.uuid5_sql(repr(name))} AS id").first().id
        assert actual == str(uuid.uuid5(GENERATOR_NAMESPACE, name))
    generator_sample = "6b509be1-758a-5872-b662-b1492e6d2045"  # an id produced by the generator
    assert str(uuid.uuid5(GENERATOR_NAMESPACE, names[0])) == generator_sample


def test_equivalent_timestamp_representations_have_one_identity(spark):
    canonical = event("heart_rate")  # event_id computed from the canonical form 2026-10-20T08:00:00.000000Z
    variants = ["2026-10-20T08:00:00Z", "2026-10-20T08:00:00.000Z", "2026-10-20T09:00:00.000000+01:00",
                "2026-10-20T03:00:00-05:00"]
    messages = [message(canonical)] + [message(dict(canonical, event_time=variant)) for variant in variants]
    assert reasons(spark, "heart_rate", messages) == [None] * 5
    valid = ingest.parse_and_validate(kafka_frame(spark, messages), "heart_rate")
    first = ingest.first_copies(valid, "heart_rate", T0).collect()
    assert len(first) == 1 and first[0].event_time.replace(tzinfo=None) == T0.replace(tzinfo=None)


@pytest.mark.parametrize("value", [
    "2026-10-20T08:00:00.000000",        # no zone: ambiguous
    "2026-10-20 08:00:00Z",              # not ISO 'T'
    "2026-13-40T08:00:00Z",              # impossible date
    "yesterday",
    "2026-10-20T08:00:00.0000001Z",      # more than microsecond precision
])
def test_invalid_timestamp_representations(spark, value):
    invalid = event("heart_rate", event_time=value)
    assert reasons(spark, "heart_rate", [message(invalid)]) == ["invalid_timestamp"]


def test_structural_and_metadata_rejections(spark):
    baseline = event("heart_rate")  # valid; every case breaks it in one way
    delivered_at = "2026-10-20T09:00:00.000000Z"
    cases = [
        (message(baseline, value="{not json"), "malformed_json"),
        (message(baseline, value=None), "malformed_json"),
        (message(baseline, key=None), "missing_key"),
        (message(baseline, key=""), "missing_key"),
        (message(baseline, headers=[("schema_version", "1"), ("schema_version", "1"), ("simulated_delivery_at", delivered_at)]), "ambiguous_header"),
        (message(baseline, headers=[("schema_version", "1"), ("simulated_delivery_at", delivered_at), ("simulated_delivery_at", delivered_at)]), "ambiguous_header"),
        (message(baseline, headers=[("schema_version", "2"), ("simulated_delivery_at", delivered_at)]), "unsupported_schema_version"),
        (message(baseline, headers=[("simulated_delivery_at", delivered_at)]), "unsupported_schema_version"),
        (message(baseline, headers=[("schema_version", None), ("simulated_delivery_at", delivered_at)]), "unsupported_schema_version"),
        (message(baseline, headers=None), "unsupported_schema_version"),
        (message(baseline, headers=[("schema_version", "1")]), "invalid_metadata"),
        (message(baseline, headers=[("schema_version", "1"), ("simulated_delivery_at", "noon")]), "invalid_metadata"),
        (message(baseline, value=json.dumps({name: value for name, value in baseline.items() if name != "bpm"})), "missing_field"),
        (message(baseline, value=json.dumps(dict(baseline, bpm="seventy"))), "missing_field"),
        (message(baseline, value="[1, 2]"), "missing_field"),
        (message(baseline, key="user-9999"), "key_mismatch"),
        (message(dict(baseline, event_id="not-a-uuid")), "invalid_event_id"),
        (message(dict(baseline, event_id=event("heart_rate", user="user-0002")["event_id"])), "identity_mismatch"),
        (message(dict(baseline, event_id=event("steps")["event_id"])), "identity_mismatch"),
        (message(dict(baseline, utc_offset_minutes=61)), "invalid_offset"),
        (message(dict(baseline, utc_offset_minutes=900)), "invalid_offset"),
    ]
    messages = [case_message for case_message, _ in cases]
    expected_reasons = [reason for _, reason in cases]
    assert reasons(spark, "heart_rate", messages) == expected_reasons


def test_value_rules(spark):
    late = T0.replace(hour=22, minute=58)  # 23:58 local (UTC+1): a 5 min interval crosses local midnight
    cases = [
        ("heart_rate", event("heart_rate", bpm=300), "invalid_value"),
        ("heart_rate", event("heart_rate", bpm=24), "invalid_value"),
        ("heart_rate", event("heart_rate", activity_context="swim"), "invalid_value"),
        ("steps", event("steps", interval_end=iso(T0)), "invalid_value"),                         # zero length
        ("steps", event("steps", interval_end=iso(T0 - timedelta(minutes=1))), "invalid_value"),  # negative
        ("steps", event("steps", interval_end=iso(T0 + timedelta(minutes=11))), "invalid_value"),
        ("steps", event("steps", step_count=-1), "invalid_value"),
        ("steps", event("steps", start=late), "invalid_value"),
        ("steps", event("steps", start=late - timedelta(minutes=3)), None),  # ends exactly at local midnight
        ("sleep_stages", event("sleep_stages", stage_end=iso(T0 + timedelta(hours=4, minutes=1))), "invalid_value"),
        ("sleep_stages", event("sleep_stages", stage_end=iso(T0)), "invalid_value"),
        ("sleep_stages", event("sleep_stages", stage="deep"), "invalid_value"),
        ("sleep_stages", event("sleep_stages", session_id="x"), "invalid_value"),
    ]
    for metric, case_event, expected in cases:
        assert reasons(spark, metric, [message(case_event)]) == [expected], (metric, case_event)


def test_first_copy_wins_by_partition_then_offset(spark):
    first = event("heart_rate", bpm=70)
    conflicting = dict(first, bpm=99)
    messages = [message(conflicting, delivered_at="2026-10-20T09:05:00.000000Z") | {"partition": 1},
                message(first, delivered_at="2026-10-20T09:01:00.000000Z") | {"partition": 0},
                message(first, delivered_at="2026-10-20T09:02:00.000000Z") | {"partition": 0}]
    valid = ingest.parse_and_validate(kafka_frame(spark, messages), "heart_rate").where("_reason IS NULL")
    rows = ingest.first_copies(valid, "heart_rate", T0).collect()
    assert len(rows) == 1
    assert rows[0].bpm == 70  # partition 0 offset 1 beats partition 1 offset 0
    assert iso(rows[0].simulated_delivery_at.replace(tzinfo=T0.tzinfo)) == "2026-10-20T09:01:00.000000Z"


def test_day_predicate_is_bounded():
    days = [T0.date() + timedelta(days=offset) for offset in range(40)]
    assert ingest.day_predicate("t.ts", days[:3]).count(" OR ") == 2
    fallback = ingest.day_predicate("t.ts", days)
    assert " OR " not in fallback and "2026-10-20" in fallback and "2026-11-29" in fallback


def test_fault_injection_fires_once_and_only_when_enabled(tmp_path, monkeypatch):
    exits = []
    monkeypatch.setattr(ingest.os, "_exit", lambda code: exits.append(code))
    monkeypatch.setattr(ingest.logging, "shutdown", lambda: None)
    disabled = ingest.Config(checkpoint_root=str(tmp_path), fault_after_commit="")
    ingest.crash_if_fault_requested("heart_rate", 1, disabled)
    other_batch = ingest.Config(checkpoint_root=str(tmp_path), fault_after_commit="heart_rate:2")
    ingest.crash_if_fault_requested("heart_rate", 1, other_batch)
    assert exits == []
    enabled = ingest.Config(checkpoint_root=str(tmp_path), fault_after_commit="heart_rate:1")
    ingest.crash_if_fault_requested("heart_rate", 1, enabled)
    ingest.crash_if_fault_requested("heart_rate", 1, enabled)  # the restarted process
    assert exits == [1], "crashes once; the marker file prevents a crash loop"
    assert (tmp_path / "fault-injected-heart_rate-1").exists()
