"""Statistical plausibility on the pooled population (fixed seed, broad bounds).

These check population-level tendencies, not rules every user or day must follow.
A failure means the model drifted, not that one random user was atypical.
"""

from collections import defaultdict
from statistics import mean, median

from conftest import END_FIELD, local_time, parse_instant


def unique_events(records, metric):
    """Events of one metric, ignoring duplicate uploads."""
    seen_ids, events = set(), []
    for _, record_metric, event in records:
        if record_metric == metric and event["event_id"] not in seen_ids:
            seen_ids.add(event["event_id"])
            events.append(event)
    return events


def duration_s(event, start_field, end_field):
    return (parse_instant(event[end_field]) - parse_instant(event[start_field])).total_seconds()


def test_heart_rate_ordered_by_activity_context(records):
    bpm_by_context = defaultdict(list)
    for event in unique_events(records, "heart_rate"):
        bpm_by_context[event["activity_context"]].append(event["bpm"])
    means = {context: mean(bpms) for context, bpms in bpm_by_context.items()}
    assert means["sleep"] < means["rest"] < means["walk"] < means["workout"], means


def test_workout_sampling_is_much_denser_than_rest(records):
    gaps_by_context = defaultdict(list)
    previous_by_user = {}
    readings = sorted(unique_events(records, "heart_rate"),
                      key=lambda event: (event["user_id"], event["event_time"]))
    for event in readings:
        previous = previous_by_user.get(event["user_id"])
        if previous and previous["activity_context"] == event["activity_context"]:
            gap = parse_instant(event["event_time"]) - parse_instant(previous["event_time"])
            gaps_by_context[event["activity_context"]].append(gap.total_seconds())
        previous_by_user[event["user_id"]] = event
    assert median(gaps_by_context["workout"]) * 5 <= median(gaps_by_context["rest"])
    assert len(set(gaps_by_context["rest"])) > 10, "sampling is irregular"


def test_sleep_stage_shares_within_broad_literature_bands(records):
    seconds_by_stage = defaultdict(float)
    for event in unique_events(records, "sleep_stages"):
        seconds_by_stage[event["stage"]] += duration_s(event, "stage_start", "stage_end")
    asleep_s = sum(seconds for stage, seconds in seconds_by_stage.items() if stage != "wake")
    share = {stage: seconds / asleep_s for stage, seconds in seconds_by_stage.items() if stage != "wake"}
    assert 0.35 <= share["n2"] <= 0.65, share
    assert 0.05 <= share["n3"] <= 0.30, share
    assert 0.10 <= share["rem"] <= 0.35, share
    assert share["n1"] <= 0.10, share


def test_deep_sleep_early_and_rem_late(records):
    segments_by_session = defaultdict(list)
    for event in unique_events(records, "sleep_stages"):
        segments_by_session[event["session_id"]].append(event)
    first_half, second_half = defaultdict(float), defaultdict(float)
    for segments in segments_by_session.values():
        session_start = min(parse_instant(segment["stage_start"]) for segment in segments)
        session_end = max(parse_instant(segment["stage_end"]) for segment in segments)
        middle = session_start + (session_end - session_start) / 2
        for segment in segments:
            half = first_half if parse_instant(segment["stage_start"]) < middle else second_half
            half[segment["stage"]] += duration_s(segment, "stage_start", "stage_end")
    assert first_half["n3"] > 2 * second_half["n3"]
    assert second_half["rem"] > first_half["rem"]


def test_daily_steps_plausible_and_follow_activity_level(records, users):
    activity_level = {user.user_id: user.activity_level for user in users}
    daily_steps = defaultdict(int)
    for event in unique_events(records, "steps"):
        local_date = local_time(event["interval_start"], event["utc_offset_minutes"]).date()
        daily_steps[(event["user_id"], local_date)] += event["step_count"]
    totals_by_level = defaultdict(list)
    for (user_id, _), total in daily_steps.items():
        totals_by_level[activity_level[user_id]].append(total)
    assert 2_000 <= median(daily_steps.values()) <= 20_000
    assert mean(totals_by_level["low"]) < mean(totals_by_level["high"])


def test_some_events_arrive_late_and_some_are_duplicated(records):
    late = sum(
        1 for delivered_us, metric, event in records
        if delivered_us / 1e6 - parse_instant(event[END_FIELD[metric]]).timestamp() > 3600
    )
    duplicates = len(records) - len({event["event_id"] for _, _, event in records})
    assert 0 < late / len(records) < 0.5
    assert 0 < duplicates / len(records) < 0.03
