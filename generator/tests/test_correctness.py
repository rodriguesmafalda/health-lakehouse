"""Deterministic invariants: must hold for every event, user and day, whatever the random draws."""

import uuid
from collections import defaultdict
from dataclasses import replace
from datetime import date, timedelta

from conftest import DAYS, END_FIELD, SEED, START_FIELD, local, ts, validate
from device import NAMESPACE, device_schedule, generate_unit
from main import generate, to_line
from physiology import build_unit
from profiles import make_users


def test_every_event_passes_validation(records):
    for _, metric, event in records:
        validate(metric, event)


def test_event_ids_are_deterministic(records):
    for _, metric, e in records:
        expected = uuid.uuid5(NAMESPACE, f"{metric}|{e['user_id']}|{e[START_FIELD[metric]]}")
        assert e["event_id"] == str(expected)


def test_duplicates_keep_identity_and_payload(records):
    copies = defaultdict(list)
    for delivered, metric, event in records:
        copies[event["event_id"]].append((delivered, metric, event))
    duplicated = [c for c in copies.values() if len(c) > 1]
    assert duplicated, "expected some duplicate uploads"
    for group in duplicated:
        assert all(m == group[0][1] and e == group[0][2] for _, m, e in group)
        assert len({d for d, _, _ in group}) == len(group), "copies are separate uploads"


def test_delivery_is_ordered_and_after_event_completion(records):
    delivered = [d for d, _, _ in records]
    assert delivered == sorted(delivered)
    for d, metric, e in records:
        assert d >= ts(e[END_FIELD[metric]]).timestamp() * 1_000_000


def test_step_intervals_are_disjoint_per_user(records):
    by_user = defaultdict(set)
    for _, metric, e in records:
        if metric == "steps":
            by_user[e["user_id"]].add((e["interval_start"], e["interval_end"]))
    for intervals in by_user.values():
        ordered = sorted(intervals)
        for (_, prev_end), (start, _) in zip(ordered, ordered[1:]):
            assert start >= prev_end


def test_sleep_sessions_are_plausible_sequences(records):
    sessions = defaultdict(set)
    for _, metric, e in records:
        if metric == "sleep_stages":
            sessions[e["session_id"]].add((e["stage_start"], e["stage_end"], e["stage"], e["utc_offset_minutes"]))
    assert sessions
    for segments in sessions.values():
        segs = sorted(segments)
        assert segs[0][2] == "wake", "session starts awake in bed"
        for prev, cur in zip(segs, segs[1:]):
            assert cur[0] == prev[1], "segments are contiguous"
            assert cur[2] != prev[2], "adjacent segments differ"
        first_rem = next(s for s in segs if s[2] == "rem")
        assert ts(first_rem[0]) - ts(segs[0][0]) >= timedelta(minutes=45)
        bed_hour = local(segs[0][0], segs[0][3]).hour
        assert bed_hour >= 20 or bed_hour < 3, "conventional overnight sleep (night_date convention)"


def test_device_records_only_while_worn_and_steps_tile_worn_time(users):
    for p in users[:4]:
        for day in DAYS:
            unit = build_unit(p, SEED, day)
            worn, _, _ = device_schedule(p, SEED, unit)
            records, _ = generate_unit(p, SEED, day)
            step_minutes = 0
            for _, metric, e in records:
                if metric == "heart_rate":
                    assert worn[(int(ts(e["event_time"]).timestamp()) - unit.start) // 60]
                elif metric == "steps":
                    first = (int(ts(e["interval_start"]).timestamp()) - unit.start) // 60
                    last = (int(ts(e["interval_end"]).timestamp()) - unit.start) // 60
                    assert all(worn[first:last])
                    step_minutes += last - first
                else:
                    assert all(worn[(unit.bed - unit.start) // 60:]), "sleep only for fully worn nights"
            # Duplicates add minutes twice, so compare against unique intervals.
            unique = {(e["interval_start"], e["interval_end"]) for _, m, e in records if m == "steps"}
            covered = sum(
                (int(ts(b).timestamp()) - int(ts(a).timestamp())) // 60 for a, b in unique)
            assert covered == sum(worn), "zero-step intervals included: every worn minute is covered"


def test_offline_device_keeps_recording_and_delivers_after_reconnect(users):
    seen_outage_events = 0
    for p in users:
        for day in DAYS:
            unit = build_unit(p, SEED, day)
            _, outages, _ = device_schedule(p, SEED, unit)
            records, _ = generate_unit(p, SEED, day)
            for delivered, metric, e in records:
                done = ts(e[END_FIELD[metric]]).timestamp()
                for begin, end in outages:
                    if begin <= done < end:
                        seen_outage_events += 1
                        assert delivered >= end * 1_000_000
    assert seen_outage_events > 0


def test_same_config_is_byte_identical_and_seed_matters(users):
    first = [to_line(r) for r in generate(users[:3], DAYS[:2], SEED)]
    again = [to_line(r) for r in generate(make_users(SEED, 3), DAYS[:2], SEED)]
    other = [to_line(r) for r in generate(make_users(SEED + 1, 3), DAYS[:2], SEED + 1)]
    assert first == again
    assert first != other


def test_overlapping_date_ranges_produce_the_same_events(users):
    wide = {to_line(r) for r in generate(users[:3], DAYS[:5], SEED)}
    narrow = {to_line(r) for r in generate(users[:3], DAYS[1:3], SEED)}
    assert narrow <= wide


def test_adding_users_does_not_change_existing_users():
    def lines_for(n):
        return [to_line(r) for r in generate(make_users(SEED, n), DAYS[:2], SEED) if r[2]["user_id"] == "user-0001"]
    assert lines_for(2) == lines_for(3)


def test_physiology_is_independent_of_device_settings(users):
    p = users[0]
    q = replace(p, night_wear_prob=0.0, outages_per_day=3.0, charge_hour=3.0)
    for day in DAYS[:3]:
        a, b = build_unit(p, SEED, day), build_unit(q, SEED, day)
        assert (a.context, a.cadence, a.hr, a.sleep_segments) == (b.context, b.cadence, b.hr, b.sleep_segments)


def test_dst_change_is_handled_with_utc_instants(users):
    p = replace(users[0], timezone="Europe/Lisbon")
    day = date(2026, 10, 24)  # the night of Oct 24 -> 25 contains the change from UTC+1 to UTC+0
    unit = build_unit(p, SEED, day)
    records, _ = generate_unit(p, SEED, day)
    offsets = {e["utc_offset_minutes"] for _, _, e in records}
    assert offsets == {60, 0}
    for _, metric, e in records:
        validate(metric, e)
        expected = 60 if ts(e[START_FIELD[metric]]).timestamp() < 1792890000 else 0  # 2026-10-25T01:00Z
        assert e["utc_offset_minutes"] == expected
    assert len(unit.context) == (unit.end - unit.start) // 60


def test_generate_flushes_every_pending_event(users):
    expected = sum(len(generate_unit(p, SEED, d)[0]) for p in users[:3] for d in DAYS[:3])
    assert len(list(generate(users[:3], DAYS[:3], SEED))) == expected
