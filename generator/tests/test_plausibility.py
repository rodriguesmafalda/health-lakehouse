"""Statistical plausibility on the pooled population (fixed seed, broad bounds).

These check population-level tendencies, not rules every user or day must follow.
A failure means the model drifted, not that one random user was atypical.
"""

from collections import defaultdict
from statistics import mean, median

from conftest import END_FIELD, local, ts


def by_metric(records, metric):
    seen, out = set(), []
    for _, m, e in records:
        if m == metric and e["event_id"] not in seen:  # ignore duplicate uploads
            seen.add(e["event_id"])
            out.append(e)
    return out


def test_heart_rate_ordered_by_activity_context(records):
    bpm = defaultdict(list)
    for e in by_metric(records, "heart_rate"):
        bpm[e["activity_context"]].append(e["bpm"])
    means = {c: mean(v) for c, v in bpm.items()}
    assert means["sleep"] < means["rest"] < means["walk"] < means["workout"], means


def test_workout_sampling_is_much_denser_than_rest(records):
    gaps = defaultdict(list)
    previous = {}
    for e in sorted(by_metric(records, "heart_rate"), key=lambda e: (e["user_id"], e["event_time"])):
        prev = previous.get(e["user_id"])
        if prev and prev["activity_context"] == e["activity_context"]:
            gaps[e["activity_context"]].append((ts(e["event_time"]) - ts(prev["event_time"])).total_seconds())
        previous[e["user_id"]] = e
    assert median(gaps["workout"]) * 5 <= median(gaps["rest"])
    assert len(set(gaps["rest"])) > 10, "sampling is irregular"


def test_sleep_stage_shares_within_broad_literature_bands(records):
    seconds = defaultdict(float)
    for e in by_metric(records, "sleep_stages"):
        seconds[e["stage"]] += (ts(e["stage_end"]) - ts(e["stage_start"])).total_seconds()
    asleep = sum(v for k, v in seconds.items() if k != "wake")
    share = {k: v / asleep for k, v in seconds.items() if k != "wake"}
    assert 0.35 <= share["n2"] <= 0.65, share
    assert 0.05 <= share["n3"] <= 0.30, share
    assert 0.10 <= share["rem"] <= 0.35, share
    assert share["n1"] <= 0.10, share


def test_deep_sleep_early_and_rem_late(records):
    sessions = defaultdict(list)
    for e in by_metric(records, "sleep_stages"):
        sessions[e["session_id"]].append(e)
    first_half, second_half = defaultdict(float), defaultdict(float)
    for segs in sessions.values():
        start = min(ts(s["stage_start"]) for s in segs)
        middle = start + (max(ts(s["stage_end"]) for s in segs) - start) / 2
        for s in segs:
            half = first_half if ts(s["stage_start"]) < middle else second_half
            half[s["stage"]] += (ts(s["stage_end"]) - ts(s["stage_start"])).total_seconds()
    assert first_half["n3"] > 2 * second_half["n3"]
    assert second_half["rem"] > first_half["rem"]


def test_daily_steps_plausible_and_follow_activity_level(records, users):
    level = {u.user_id: u.activity_level for u in users}
    daily = defaultdict(int)
    for e in by_metric(records, "steps"):
        daily[(e["user_id"], local(e["interval_start"], e["utc_offset_minutes"]).date())] += e["step_count"]
    by_level = defaultdict(list)
    for (user, _), total in daily.items():
        by_level[level[user]].append(total)
    assert 2_000 <= median(daily.values()) <= 20_000
    assert mean(by_level["low"]) < mean(by_level["high"])


def test_some_events_arrive_late_and_some_are_duplicated(records):
    late = sum(1 for d, m, e in records if d / 1e6 - ts(e[END_FIELD[m]]).timestamp() > 3600)
    duplicates = len(records) - len({e["event_id"] for _, _, e in records})
    assert 0 < late / len(records) < 0.5
    assert 0 < duplicates / len(records) < 0.03
