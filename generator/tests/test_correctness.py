"""Deterministic invariants: must hold for every event, user and day, whatever the random draws."""

import uuid
from collections import defaultdict
from dataclasses import replace
from datetime import date, timedelta

from conftest import DAYS, END_FIELD, SEED, START_FIELD, local_time, parse_instant, validate
from device import NAMESPACE, device_schedule, generate_unit
from main import generate, to_line
from physiology import build_unit
from profiles import make_users


def epoch_s(value: str) -> int:
    return int(parse_instant(value).timestamp())


def test_every_event_passes_validation(records):
    for _, metric, event in records:
        validate(metric, event)


def test_event_ids_are_deterministic(records):
    for _, metric, event in records:
        expected = uuid.uuid5(NAMESPACE, f"{metric}|{event['user_id']}|{event[START_FIELD[metric]]}")
        assert event["event_id"] == str(expected)


def test_duplicates_keep_identity_and_payload(records):
    copies_by_id = defaultdict(list)
    for delivered_us, metric, event in records:
        copies_by_id[event["event_id"]].append((delivered_us, metric, event))
    duplicated = [copies for copies in copies_by_id.values() if len(copies) > 1]
    assert duplicated, "expected some duplicate uploads"
    for copies in duplicated:
        _, first_metric, first_event = copies[0]
        assert all(metric == first_metric and event == first_event for _, metric, event in copies)
        delivery_times = {delivered_us for delivered_us, _, _ in copies}
        assert len(delivery_times) == len(copies), "copies are separate uploads"


def test_delivery_is_ordered_and_after_event_completion(records):
    delivery_times = [delivered_us for delivered_us, _, _ in records]
    assert delivery_times == sorted(delivery_times)
    for delivered_us, metric, event in records:
        assert delivered_us >= parse_instant(event[END_FIELD[metric]]).timestamp() * 1_000_000


def test_step_intervals_are_disjoint_per_user(records):
    intervals_by_user = defaultdict(set)
    for _, metric, event in records:
        if metric == "steps":
            intervals_by_user[event["user_id"]].add((event["interval_start"], event["interval_end"]))
    for intervals in intervals_by_user.values():
        ordered = sorted(intervals)
        for (_, previous_end), (start, _) in zip(ordered, ordered[1:]):
            assert start >= previous_end


def test_fixed_bin_devices_never_cross_a_local_ten_minute_boundary(records, users):
    fixed_bin_users = {user.user_id for user in users if user.step_bins == "fixed_10min"}
    variable_bin_users = {user.user_id for user in users if user.step_bins == "variable"}
    assert fixed_bin_users and variable_bin_users, "fixture covers both step-bin behaviours"
    full_bins = 0
    for _, metric, event in records:
        if metric == "steps" and event["user_id"] in fixed_bin_users:
            offset = event["utc_offset_minutes"]
            start = local_time(event["interval_start"], offset)
            last_instant = local_time(event["interval_end"], offset) - timedelta(microseconds=1)
            assert (start.replace(minute=start.minute // 10 * 10, second=0)
                    == last_instant.replace(minute=last_instant.minute // 10 * 10, second=0, microsecond=0)), event
            full_bins += start.minute % 10 == 0 and (last_instant.minute % 10 == 9)
    assert full_bins > 0


def test_sleep_sessions_are_plausible_sequences(records):
    segments_by_session = defaultdict(set)
    for _, metric, event in records:
        if metric == "sleep_stages":
            segment = (event["stage_start"], event["stage_end"], event["stage"], event["utc_offset_minutes"])
            segments_by_session[event["session_id"]].add(segment)
    assert segments_by_session
    for session_segments in segments_by_session.values():
        segments = sorted(session_segments)
        first_start, _, first_stage, first_offset = segments[0]
        assert first_stage == "wake", "session starts awake in bed"
        for previous, current in zip(segments, segments[1:]):
            assert current[0] == previous[1], "segments are contiguous"
            assert current[2] != previous[2], "adjacent segments differ"
        first_rem_start = next(start for start, _, stage, _ in segments if stage == "rem")
        assert parse_instant(first_rem_start) - parse_instant(first_start) >= timedelta(minutes=45)
        bed_hour = local_time(first_start, first_offset).hour
        assert bed_hour >= 20 or bed_hour < 3, "conventional overnight sleep (night_date convention)"


def test_device_records_only_while_worn_and_steps_tile_worn_time(users):
    for profile in users[:4]:
        for day in DAYS:
            unit = build_unit(profile, SEED, day)
            worn, _, _ = device_schedule(profile, SEED, unit)
            records, _ = generate_unit(profile, SEED, day)
            for _, metric, event in records:
                if metric == "heart_rate":
                    assert worn[(epoch_s(event["event_time"]) - unit.start) // 60]
                elif metric == "steps":
                    first_minute = (epoch_s(event["interval_start"]) - unit.start) // 60
                    end_minute = (epoch_s(event["interval_end"]) - unit.start) // 60
                    assert all(worn[first_minute:end_minute])
                else:
                    assert all(worn[(unit.bed - unit.start) // 60:]), "sleep only for fully worn nights"
            # Duplicates add minutes twice, so compare against unique intervals.
            unique_intervals = {
                (event["interval_start"], event["interval_end"])
                for _, metric, event in records if metric == "steps"
            }
            covered_minutes = sum(
                (epoch_s(interval_end) - epoch_s(interval_start)) // 60
                for interval_start, interval_end in unique_intervals
            )
            assert covered_minutes == sum(worn), "zero-step intervals included: every worn minute is covered"


def test_offline_device_keeps_recording_and_delivers_after_reconnect(users):
    seen_outage_events = 0
    for profile in users:
        for day in DAYS:
            unit = build_unit(profile, SEED, day)
            _, outages, _ = device_schedule(profile, SEED, unit)
            records, _ = generate_unit(profile, SEED, day)
            for delivered_us, metric, event in records:
                completed_at = parse_instant(event[END_FIELD[metric]]).timestamp()
                for outage_start, outage_end in outages:
                    if outage_start <= completed_at < outage_end:
                        seen_outage_events += 1
                        assert delivered_us >= outage_end * 1_000_000
    assert seen_outage_events > 0


def test_same_config_is_byte_identical_and_seed_matters(users):
    first = [to_line(record) for record in generate(users[:3], DAYS[:2], SEED)]
    again = [to_line(record) for record in generate(make_users(SEED, 3), DAYS[:2], SEED)]
    other_seed = [to_line(record) for record in generate(make_users(SEED + 1, 3), DAYS[:2], SEED + 1)]
    assert first == again
    assert first != other_seed


def test_overlapping_date_ranges_produce_the_same_events(users):
    wide = {to_line(record) for record in generate(users[:3], DAYS[:5], SEED)}
    narrow = {to_line(record) for record in generate(users[:3], DAYS[1:3], SEED)}
    assert narrow <= wide


def test_adding_users_does_not_change_existing_users():
    def first_user_lines(user_count):
        records = generate(make_users(SEED, user_count), DAYS[:2], SEED)
        return [to_line(record) for record in records if record[2]["user_id"] == "user-0001"]
    assert first_user_lines(2) == first_user_lines(3)


def test_physiology_is_independent_of_device_settings(users):
    profile = users[0]
    other_device = replace(profile, night_wear_prob=0.0, outages_per_day=3.0, charge_hour=3.0)
    for day in DAYS[:3]:
        unit = build_unit(profile, SEED, day)
        other_unit = build_unit(other_device, SEED, day)
        assert (unit.context, unit.cadence, unit.heart_rate_bpm, unit.sleep_segments) == (
            other_unit.context, other_unit.cadence, other_unit.heart_rate_bpm, other_unit.sleep_segments)


def test_dst_change_is_handled_with_utc_instants(users):
    profile = replace(users[0], timezone="Europe/Lisbon")
    day = date(2026, 10, 24)  # the night of Oct 24 -> 25 contains the change from UTC+1 to UTC+0
    unit = build_unit(profile, SEED, day)
    records, _ = generate_unit(profile, SEED, day)
    offsets = {event["utc_offset_minutes"] for _, _, event in records}
    assert offsets == {60, 0}
    for _, metric, event in records:
        validate(metric, event)
        dst_ended = parse_instant(event[START_FIELD[metric]]).timestamp() >= 1792890000  # 2026-10-25T01:00Z
        assert event["utc_offset_minutes"] == (0 if dst_ended else 60)
    assert len(unit.context) == (unit.end - unit.start) // 60


def test_generate_flushes_every_pending_event(users):
    expected = sum(len(generate_unit(profile, SEED, day)[0]) for profile in users[:3] for day in DAYS[:3])
    assert len(list(generate(users[:3], DAYS[:3], SEED))) == expected
