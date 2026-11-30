"""Layer A: what physically happens to a user. No device behaviour here.

A generation unit is one user on one local date d: from waking on d (end of night d-1) to
waking on d+1 (end of night d). The night therefore belongs to the date the user went to bed,
matching night_date in the data model.

All instants are UTC epoch seconds on a whole-minute grid. Local wall-clock times are converted
with zoneinfo, so a DST day simply contains 23 or 25 hours of minutes.
"""

import math
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from profiles import WALK_BOUTS_PER_DAY, UserProfile, rng_for

# Heart-rate offset by sleep stage, relative to the sleeping baseline (engineering assumption).
STAGE_HR_OFFSET = {"wake": 8, "n1": 0, "n2": -1, "n3": -3, "rem": 3}


@dataclass
class Unit:
    day: date
    start: int                # wake on `day`
    bed: int                  # bedtime on `day`
    end: int                  # wake on `day + 1`
    context: list[str]        # per minute: rest | walk | workout | sleep
    cadence: list[int]        # steps per minute
    hr: list[float]           # underlying heart rate per minute
    sleep_segments: list[tuple[int, int, str]]  # (start, end, stage), 30-s resolution


def local_instant(day: date, hours: float, tz: ZoneInfo) -> int:
    """UTC epoch seconds of the local wall-clock time `hours` after midnight of `day`, on the minute grid."""
    wall = datetime.combine(day, time(), tzinfo=tz) + timedelta(hours=hours)
    return round(wall.timestamp() / 60) * 60


def sleep_window(p: UserProfile, seed: int, day: date) -> tuple[int, int]:
    """(bedtime, wake time) of the night starting on local date `day`."""
    rng = rng_for(seed, p.user_id, day, "sleep")
    weekend = 0.75 if day.weekday() in (4, 5) else 0.0  # Friday and Saturday nights run later
    bed_hour = min(26.5, max(21.0, p.bedtime_hour + weekend + rng.gauss(0, 0.5)))
    duration_h = min(10.0, max(5.0, p.sleep_need_h + rng.gauss(0, 0.6)))
    bed = local_instant(day, bed_hour, ZoneInfo(p.timezone))
    return bed, bed + round(duration_h * 60) * 60


def sleep_stages(p: UserProfile, seed: int, day: date, bed: int, wake: int) -> list[tuple[int, int, str]]:
    """Hypnogram from ~90-min cycle templates on 30-s epochs, merged into segments.

    Each cycle is N1 -> N2 -> N3 -> N2 -> REM. N3 shrinks and REM grows in later cycles.
    Awakenings between cycles become more likely and longer with sleep_disruption.
    """
    rng = rng_for(seed, p.user_id, day, "stages")
    total = (wake - bed) // 30
    epochs: list[str] = []

    def add(stage: str, minutes: float) -> None:
        epochs.extend([stage] * max(0, round(minutes * 2)))

    add("wake", rng.uniform(5, 20))  # time in bed before falling asleep
    cycle = 0
    while len(epochs) < total:
        length = min(110.0, max(70.0, rng.gauss(90, 10)))
        n1 = rng.uniform(2, 5) if cycle == 0 else rng.uniform(0.5, 2)
        n3 = max(0.0, 35 - 12 * cycle + rng.uniform(-5, 5))
        rem = min(35.0, 8 + 8 * cycle + rng.uniform(-3, 3))
        n2 = max(5.0, length - n1 - n3 - rem)
        add("n1", n1)
        add("n2", n2 * 0.6)
        add("n3", n3)
        add("n2", n2 * 0.4)
        add("rem", rem)
        if rng.random() < 0.1 + 0.5 * p.sleep_disruption:
            add("wake", rng.uniform(1, 3 + 7 * p.sleep_disruption))
        cycle += 1
    epochs = epochs[:total]

    segments, first = [], 0
    for i in range(1, total + 1):
        if i == total or epochs[i] != epochs[first]:
            segments.append((bed + first * 30, bed + i * 30, epochs[first]))
            first = i
    return segments


def build_unit(p: UserProfile, seed: int, day: date) -> Unit:
    tz = ZoneInfo(p.timezone)
    start = sleep_window(p, seed, day - timedelta(days=1))[1]
    bed, end = sleep_window(p, seed, day)
    minutes = (end - start) // 60
    asleep_from = (bed - start) // 60

    # Activity timeline: rest by default, then a workout and walking bouts, then sleep.
    rng = rng_for(seed, p.user_id, day, "activity")
    context = ["rest"] * asleep_from + ["sleep"] * (minutes - asleep_from)

    def place(label: str, begin: int, length: int) -> None:
        first = (begin - start) // 60
        for i in range(max(0, first), min(asleep_from, first + length)):
            if context[i] == "rest":
                context[i] = label

    if rng.random() < p.workout_days_per_week / 7:
        place("workout", local_instant(day, p.workout_hour + rng.gauss(0, 0.5), tz), rng.randint(30, 75))
    for _ in range(max(0, round(rng.gauss(WALK_BOUTS_PER_DAY[p.activity_level], 1.5)))):
        place("walk", start + 60 * rng.randrange(15, max(16, asleep_from - 30)), rng.randint(5, 25))

    cadence = []
    for c in context:
        if c == "walk":
            cadence.append(max(0, round(rng.gauss(100, 8))))
        elif c == "workout" and p.workout_type == "run":
            cadence.append(max(0, round(rng.gauss(160, 8))))
        elif c == "workout" and p.workout_type == "strength":
            cadence.append(rng.randint(0, 15))
        elif c == "rest" and rng.random() < 0.15:
            cadence.append(rng.randint(1, 20))  # incidental steps while mostly sedentary
        else:
            cadence.append(0)

    segments = sleep_stages(p, seed, day, bed, end)
    stage_at = ["wake"] * minutes
    for seg_start, seg_end, stage in segments:
        for i in range((seg_start - start + 59) // 60, (seg_end - start + 59) // 60):
            stage_at[i] = stage

    # Heart rate follows a per-minute target with a short lag (ramp-up and recovery).
    rng = rng_for(seed, p.user_id, day, "hr")
    max_hr = 208 - 0.7 * p.age
    workout_hr = p.resting_hr + 0.65 * (max_hr - p.resting_hr)
    hr, value = [], None
    for i, c in enumerate(context):
        local = datetime.fromtimestamp(start + 60 * i, tz)
        circadian = -3 * math.cos(2 * math.pi * (local.hour + local.minute / 60 - 4) / 24)  # lowest ~04:00
        if c == "sleep":
            target = p.resting_hr - 8 + STAGE_HR_OFFSET[stage_at[i]]
        elif c == "rest":
            target = p.resting_hr + 5
        elif c == "walk":
            target = p.resting_hr + 25
        else:
            target = workout_hr
        target += circadian
        value = target if value is None else value + 0.5 * (target - value) + rng.gauss(0, 1.0)
        hr.append(value)

    return Unit(day, start, bed, end, context, cadence, hr, segments)
