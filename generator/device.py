"""Device layer: what the watch records, and when it uploads.

The device never changes physiology. It samples it, records nothing while not worn, and
delays delivery during connectivity outages (it keeps recording while offline).

Every schedule here is generated per unit (user, local day) from that unit's own random
stream. Outages are clipped to the unit, so a unit's events, including their delivery times
and duplicates, depend only on (seed, user, day).
"""

import bisect
import math
import random
import uuid
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from physiology import Unit, build_unit, local_instant
from profiles import UserProfile, random_generator_for

NAMESPACE = uuid.UUID("5d1c6a8e-3f0b-4c2a-9e57-6b8f1a2d4c90")  # fixed forever: ids depend on it

# Heart-rate sampling (empirically informed engineering assumptions, see docs/technical-reference.md "Generator"):
# outside workouts each user has a sparse background interval (profile, ~3-7 min); walking is
# sampled twice as often; a workout session samples densely. Each gap is jittered.
WORKOUT_HR_INTERVAL_S = 5
HR_GAP_JITTER = (0.25, 1.75)  # multiplier on the mean gap
HR_DROP_PROB = 0.05          # reading lost (e.g. motion artefact)
STEP_INTERVAL_MAX_MIN = 10
SYNC_GAP_S = (300, 900)      # time between upload attempts while online
DUPLICATE_PROB = 0.005       # an upload batch is sent again at the next sync

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def iso(epoch_us: int) -> str:
    """ISO-8601 UTC with microseconds, from integer epoch microseconds."""
    return (_EPOCH + timedelta(microseconds=epoch_us)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def event_id(metric: str, user_id: str, start_iso: str) -> str:
    """Deterministic id, so a re-sent or regenerated event keeps the same identity."""
    return str(uuid.uuid5(NAMESPACE, f"{metric}|{user_id}|{start_iso}"))


def offset_minutes(epoch_s: int, time_zone: ZoneInfo) -> int:
    """Local UTC offset, in minutes, at the given instant."""
    return int(datetime.fromtimestamp(epoch_s, time_zone).utcoffset().total_seconds() // 60)


def device_schedule(profile: UserProfile, seed: int, unit: Unit) -> tuple[list[bool], list[tuple[int, int]], list[int]]:
    """(worn per minute, connectivity outages, upload times) for one unit."""
    random_generator = random_generator_for(seed, profile.user_id, unit.day, "device")
    time_zone = ZoneInfo(profile.timezone)
    minute_count = len(unit.context)
    worn = [True] * minute_count

    def take_off(begin: int, end: int) -> None:
        first_minute = max(0, (begin - unit.start) // 60)
        end_minute = min(minute_count, (end - unit.start) // 60)
        for minute in range(first_minute, end_minute):
            worn[minute] = False

    charge_start = local_instant(unit.day, profile.charge_hour + random_generator.gauss(0, 0.3), time_zone)
    take_off(charge_start, charge_start + 60 * random_generator.randint(30, 90))
    if random_generator.random() >= profile.night_wear_prob:
        take_off(unit.bed, unit.end)

    outages = []
    for _ in range(3):
        if random_generator.random() < profile.outages_per_day / 3:
            begin = unit.start + 60 * random_generator.randrange(minute_count)
            length_s = min(12 * 3600, max(1800, random_generator.lognormvariate(math.log(7200), 0.8)))
            outages.append((begin, min(unit.end, begin + round(length_s))))
    outages.sort()

    # Upload attempts every 5-15 min while online, and immediately on reconnecting.
    # Extends one hour past the unit so end-of-unit data (e.g. the night's sleep) gets uploaded.
    syncs = []
    sync_time = unit.start
    while sync_time < unit.end + 3600:
        sync_time += random_generator.randint(*SYNC_GAP_S)
        for outage_start, outage_end in outages:
            if outage_start <= sync_time < outage_end:
                sync_time = outage_end
        syncs.append(sync_time)
    return worn, outages, syncs


def mean_hr_interval_s(profile: UserProfile, activity: str) -> float:
    """Mean seconds between heart-rate readings for this user in this activity."""
    if activity == "workout":
        return WORKOUT_HR_INTERVAL_S
    if activity == "walk":
        return profile.background_hr_interval_s / 2
    return profile.background_hr_interval_s


def step_interval_end(profile: UserProfile, unit: Unit, worn: list[bool], first_minute: int,
                      midnight: int, random_generator: random.Random) -> int:
    """End minute (exclusive) of the step interval starting at first_minute.

    fixed_10min: ends at the next local 10-minute clock boundary.
    variable: ends after a random 1-10 minutes, or earlier when the activity changes.
    Both end early when the watch comes off, at local midnight, or at the end of the unit.
    """
    minute_count = len(unit.context)
    interval_start = unit.start + 60 * first_minute
    if profile.step_bins == "fixed_10min":
        local_minute = interval_start // 60 + offset_minutes(interval_start, ZoneInfo(profile.timezone))
        target_length = STEP_INTERVAL_MAX_MIN - local_minute % STEP_INTERVAL_MAX_MIN
        split_on_activity_change = False
    else:
        target_length = random_generator.randint(1, STEP_INTERVAL_MAX_MIN)
        split_on_activity_change = True
    end_minute = first_minute + 1
    while (end_minute < minute_count
           and end_minute - first_minute < target_length
           and worn[end_minute]
           and not (split_on_activity_change and unit.context[end_minute] != unit.context[first_minute])
           and unit.start + 60 * end_minute != midnight):
        end_minute += 1
    return end_minute


def generate_unit(profile: UserProfile, seed: int, day: date) -> tuple[list[tuple[int, str, dict]], int]:
    """All delivered records (delivered_us, metric, event) for one unit, plus the unit end."""
    unit = build_unit(profile, seed, day)
    worn, _, syncs = device_schedule(profile, seed, unit)
    random_generator = random_generator_for(seed, profile.user_id, day, "sampling")
    time_zone = ZoneInfo(profile.timezone)
    user_id = profile.user_id
    events: list[tuple[int, str, dict]] = []  # (ready_s, metric, event)

    # Heart rate: irregular readings, sparse in the background and dense during workouts.
    # Starting a workout starts dense sampling at once, so the next reading never skips past it.
    workout_starts_ms = [
        (unit.start + 60 * minute) * 1000 for minute, activity in enumerate(unit.context)
        if activity == "workout" and (minute == 0 or unit.context[minute - 1] != "workout")
    ]
    reading_ms, end_ms = unit.start * 1000, unit.end * 1000
    while reading_ms < end_ms:
        reading_s = reading_ms // 1000
        minute = (reading_s - unit.start) // 60
        dropped = random_generator.random() < HR_DROP_PROB
        if worn[minute] and not dropped:
            event_time = iso(reading_ms * 1000)
            ready_s = -(-reading_ms // 1000)  # ceiling: complete at the next whole second
            events.append((ready_s, "heart_rate", {
                "event_id": event_id("heart_rate", user_id, event_time),
                "user_id": user_id,
                "event_time": event_time,
                "utc_offset_minutes": offset_minutes(reading_s, time_zone),
                "bpm": min(220, max(35, round(unit.heart_rate_bpm[minute] + random_generator.gauss(0, 1.5)))),
                "activity_context": unit.context[minute],
            }))
        mean_gap_ms = mean_hr_interval_s(profile, unit.context[minute]) * 1000
        next_reading_ms = reading_ms + max(1000, round(mean_gap_ms * random_generator.uniform(*HR_GAP_JITTER)))
        next_workout = bisect.bisect_right(workout_starts_ms, reading_ms)
        if next_workout < len(workout_starts_ms):
            next_reading_ms = min(next_reading_ms, workout_starts_ms[next_workout])
        reading_ms = next_reading_ms

    # Steps: contiguous intervals tiling worn time, including zero counts (see step_interval_end).
    midnight = local_instant(day + timedelta(days=1), 0, time_zone)
    minute_count = len(unit.context)
    first_minute = 0
    while first_minute < minute_count:
        if not worn[first_minute]:
            first_minute += 1
            continue
        end_minute = step_interval_end(profile, unit, worn, first_minute, midnight, random_generator)
        interval_start = unit.start + 60 * first_minute
        interval_end = unit.start + 60 * end_minute
        start_iso = iso(interval_start * 1_000_000)
        events.append((interval_end, "steps", {
            "event_id": event_id("steps", user_id, start_iso),
            "user_id": user_id,
            "interval_start": start_iso,
            "interval_end": iso(interval_end * 1_000_000),
            "utc_offset_minutes": offset_minutes(interval_start, time_zone),
            "step_count": sum(unit.cadence[first_minute:end_minute]),
        }))
        first_minute = end_minute

    # Sleep stages: only for nights worn throughout, uploaded after waking.
    asleep_from = (unit.bed - unit.start) // 60
    if all(worn[asleep_from:]):
        session_id = event_id("sleep_session", user_id, iso(unit.bed * 1_000_000))
        for segment_start, segment_end, stage in unit.sleep_segments:
            start_iso = iso(segment_start * 1_000_000)
            events.append((unit.end, "sleep_stages", {
                "event_id": event_id("sleep_stages", user_id, start_iso),
                "user_id": user_id,
                "session_id": session_id,
                "stage_start": start_iso,
                "stage_end": iso(segment_end * 1_000_000),
                "utc_offset_minutes": offset_minutes(segment_start, time_zone),
                "stage": stage,
            }))

    # Delivery: each event goes up with the first upload at or after it is complete.
    # Occasionally a whole upload batch is sent again at the next upload (same events).
    batches: dict[int, list[tuple[str, dict]]] = {}
    for ready_s, metric, event in events:
        sync_index = bisect.bisect_left(syncs, ready_s)
        batches.setdefault(sync_index, []).append((metric, event))
    records = []
    for sync_index in sorted(batches):
        for metric, event in batches[sync_index]:
            records.append((syncs[sync_index] * 1_000_000, metric, event))
        has_next_sync = sync_index + 1 < len(syncs)
        if has_next_sync and random_generator.random() < DUPLICATE_PROB:
            for metric, event in batches[sync_index]:
                records.append((syncs[sync_index + 1] * 1_000_000, metric, event))
    return records, unit.end
