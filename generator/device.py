"""Layer B: what the watch records, and when it uploads.

The device never changes physiology. It samples it, records nothing while not worn, and
delays delivery during connectivity outages (it keeps recording while offline).

Every schedule here is generated per unit (user, local day) from that unit's own random
stream. Outages are clipped to the unit, so a unit's events, including their delivery times
and duplicates, depend only on (seed, user, day).
"""

import bisect
import math
import uuid
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from physiology import Unit, build_unit, local_instant
from profiles import UserProfile, rng_for

NAMESPACE = uuid.UUID("5d1c6a8e-3f0b-4c2a-9e57-6b8f1a2d4c90")  # fixed forever: ids depend on it

HR_INTERVAL_S = {"sleep": 60, "rest": 60, "walk": 30, "workout": 5}  # mean gap between readings
HR_DROP_PROB = 0.05          # reading lost (e.g. motion artefact)
STEP_INTERVAL_MAX_MIN = 10
SYNC_GAP_S = (300, 900)      # time between upload attempts while online
DUPLICATE_PROB = 0.005       # an upload batch is sent again at the next sync

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def iso(us: int) -> str:
    """ISO-8601 UTC with microseconds, from integer epoch microseconds."""
    return (_EPOCH + timedelta(microseconds=us)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def event_id(metric: str, user_id: str, start_iso: str) -> str:
    return str(uuid.uuid5(NAMESPACE, f"{metric}|{user_id}|{start_iso}"))


def offset_minutes(ts: int, tz: ZoneInfo) -> int:
    return int(datetime.fromtimestamp(ts, tz).utcoffset().total_seconds() // 60)


def device_schedule(p: UserProfile, seed: int, unit: Unit) -> tuple[list[bool], list[tuple[int, int]], list[int]]:
    """(worn per minute, connectivity outages, upload times) for one unit."""
    rng = rng_for(seed, p.user_id, unit.day, "device")
    tz = ZoneInfo(p.timezone)
    minutes = len(unit.context)
    worn = [True] * minutes

    def take_off(begin: int, end: int) -> None:
        for i in range(max(0, (begin - unit.start) // 60), min(minutes, (end - unit.start) // 60)):
            worn[i] = False

    charge = local_instant(unit.day, p.charge_hour + rng.gauss(0, 0.3), tz)
    take_off(charge, charge + 60 * rng.randint(30, 90))
    if rng.random() >= p.night_wear_prob:
        take_off(unit.bed, unit.end)

    outages = []
    for _ in range(3):
        if rng.random() < p.outages_per_day / 3:
            begin = unit.start + 60 * rng.randrange(minutes)
            length = min(12 * 3600, max(1800, rng.lognormvariate(math.log(7200), 0.8)))
            outages.append((begin, min(unit.end, begin + round(length))))
    outages.sort()

    # Upload attempts every 5-15 min while online, and immediately on reconnecting.
    # Extends one hour past the unit so end-of-unit data (e.g. the night's sleep) gets uploaded.
    syncs, t = [], unit.start
    while t < unit.end + 3600:
        t += rng.randint(*SYNC_GAP_S)
        for begin, end in outages:
            if begin <= t < end:
                t = end
        syncs.append(t)
    return worn, outages, syncs


def generate_unit(p: UserProfile, seed: int, day) -> tuple[list[tuple[int, str, dict]], int]:
    """All delivered records (delivered_us, metric, event) for one unit, plus the unit end."""
    unit = build_unit(p, seed, day)
    worn, _, syncs = device_schedule(p, seed, unit)
    rng = rng_for(seed, p.user_id, day, "sampling")
    tz = ZoneInfo(p.timezone)
    events: list[tuple[int, str, dict]] = []  # (ready_s, metric, event)

    # Heart rate: irregular readings, denser during workouts.
    t_ms, end_ms = unit.start * 1000, unit.end * 1000
    while t_ms < end_ms:
        i = (t_ms // 1000 - unit.start) // 60
        dropped = rng.random() < HR_DROP_PROB
        if worn[i] and not dropped:
            ts = iso(t_ms * 1000)
            events.append((-(-t_ms // 1000), "heart_rate", {
                "event_id": event_id("heart_rate", p.user_id, ts),
                "user_id": p.user_id,
                "event_time": ts,
                "utc_offset_minutes": offset_minutes(t_ms // 1000, tz),
                "bpm": min(220, max(35, round(unit.hr[i] + rng.gauss(0, 1.5)))),
                "activity_context": unit.context[i],
            }))
        t_ms += round(HR_INTERVAL_S[unit.context[i]] * 1000 * rng.uniform(0.5, 1.5))

    # Steps: contiguous 1-10 min intervals while worn, including zeros. An interval ends early
    # when the activity changes, the watch comes off, or at local midnight.
    midnight = local_instant(day + timedelta(days=1), 0, tz)
    i, minutes = 0, len(unit.context)
    while i < minutes:
        if not worn[i]:
            i += 1
            continue
        length, j = rng.randint(1, STEP_INTERVAL_MAX_MIN), i + 1
        while (j < minutes and j - i < length and worn[j]
               and unit.context[j] == unit.context[i] and unit.start + 60 * j != midnight):
            j += 1
        start, end = unit.start + 60 * i, unit.start + 60 * j
        start_iso = iso(start * 1_000_000)
        events.append((end, "steps", {
            "event_id": event_id("steps", p.user_id, start_iso),
            "user_id": p.user_id,
            "interval_start": start_iso,
            "interval_end": iso(end * 1_000_000),
            "utc_offset_minutes": offset_minutes(start, tz),
            "step_count": sum(unit.cadence[i:j]),
        }))
        i = j

    # Sleep stages: only for nights worn throughout, uploaded after waking.
    asleep_from = (unit.bed - unit.start) // 60
    if all(worn[asleep_from:]):
        session_id = event_id("sleep_session", p.user_id, iso(unit.bed * 1_000_000))
        for seg_start, seg_end, stage in unit.sleep_segments:
            start_iso = iso(seg_start * 1_000_000)
            events.append((unit.end, "sleep_stages", {
                "event_id": event_id("sleep_stages", p.user_id, start_iso),
                "user_id": p.user_id,
                "session_id": session_id,
                "stage_start": start_iso,
                "stage_end": iso(seg_end * 1_000_000),
                "utc_offset_minutes": offset_minutes(seg_start, tz),
                "stage": stage,
            }))

    # Delivery: each event goes up with the first upload at or after it is complete.
    # Occasionally a whole upload batch is sent again at the next upload (same events).
    batches: dict[int, list[tuple[str, dict]]] = {}
    for ready, metric, event in events:
        batches.setdefault(bisect.bisect_left(syncs, ready), []).append((metric, event))
    records = []
    for k in sorted(batches):
        for metric, event in batches[k]:
            records.append((syncs[k] * 1_000_000, metric, event))
        if k + 1 < len(syncs) and rng.random() < DUPLICATE_PROB:
            for metric, event in batches[k]:
                records.append((syncs[k + 1] * 1_000_000, metric, event))
    return records, unit.end
