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
    wall_clock = datetime.combine(day, time(), tzinfo=tz) + timedelta(hours=hours)
    return round(wall_clock.timestamp() / 60) * 60


def sleep_window(profile: UserProfile, seed: int, day: date) -> tuple[int, int]:
    """(bedtime, wake time) of the night starting on local date `day`."""
    rng = rng_for(seed, profile.user_id, day, "sleep")
    weekend_delay_h = 0.75 if day.weekday() in (4, 5) else 0.0  # Friday and Saturday nights run later
    bed_hour = min(26.5, max(21.0, profile.bedtime_hour + weekend_delay_h + rng.gauss(0, 0.5)))
    duration_h = min(10.0, max(5.0, profile.sleep_need_h + rng.gauss(0, 0.6)))
    bedtime = local_instant(day, bed_hour, ZoneInfo(profile.timezone))
    return bedtime, bedtime + round(duration_h * 60) * 60


def sleep_stages(profile: UserProfile, seed: int, day: date, bedtime: int, wake: int) -> list[tuple[int, int, str]]:
    """Hypnogram from ~90-min cycle templates on 30-s epochs, merged into segments.

    Each cycle is N1 -> N2 -> N3 -> N2 -> REM. N3 shrinks and REM grows in later cycles.
    Awakenings between cycles become more likely and longer with sleep_disruption.
    """
    rng = rng_for(seed, profile.user_id, day, "stages")
    epoch_count = (wake - bedtime) // 30
    epochs: list[str] = []

    def add(stage: str, minutes: float) -> None:
        epochs.extend([stage] * max(0, round(minutes * 2)))

    add("wake", rng.uniform(5, 20))  # time in bed before falling asleep
    cycle = 0
    while len(epochs) < epoch_count:
        cycle_min = min(110.0, max(70.0, rng.gauss(90, 10)))
        n1_min = rng.uniform(2, 5) if cycle == 0 else rng.uniform(0.5, 2)
        n3_min = max(0.0, 35 - 12 * cycle + rng.uniform(-5, 5))
        rem_min = min(35.0, 8 + 8 * cycle + rng.uniform(-3, 3))
        n2_min = max(5.0, cycle_min - n1_min - n3_min - rem_min)
        add("n1", n1_min)
        add("n2", n2_min * 0.6)
        add("n3", n3_min)
        add("n2", n2_min * 0.4)
        add("rem", rem_min)
        if rng.random() < 0.1 + 0.5 * profile.sleep_disruption:
            add("wake", rng.uniform(1, 3 + 7 * profile.sleep_disruption))
        cycle += 1
    epochs = epochs[:epoch_count]

    # Merge runs of equal epochs into (start, end, stage) segments.
    segments = []
    run_start = 0
    for epoch_index in range(1, epoch_count + 1):
        if epoch_index == epoch_count or epochs[epoch_index] != epochs[run_start]:
            segments.append((bedtime + run_start * 30, bedtime + epoch_index * 30, epochs[run_start]))
            run_start = epoch_index
    return segments


def build_unit(profile: UserProfile, seed: int, day: date) -> Unit:
    tz = ZoneInfo(profile.timezone)
    start = sleep_window(profile, seed, day - timedelta(days=1))[1]
    bedtime, end = sleep_window(profile, seed, day)
    minute_count = (end - start) // 60
    asleep_from = (bedtime - start) // 60

    # Activity timeline: rest by default, then a workout and walking bouts, then sleep.
    rng = rng_for(seed, profile.user_id, day, "activity")
    context = ["rest"] * asleep_from + ["sleep"] * (minute_count - asleep_from)

    def place(label: str, begin: int, length_min: int) -> None:
        """Label the resting minutes of [begin, begin + length_min) before sleep."""
        first_minute = (begin - start) // 60
        for minute in range(max(0, first_minute), min(asleep_from, first_minute + length_min)):
            if context[minute] == "rest":
                context[minute] = label

    if rng.random() < profile.workout_days_per_week / 7:
        workout_start = local_instant(day, profile.workout_hour + rng.gauss(0, 0.5), tz)
        place("workout", workout_start, rng.randint(30, 75))
    walk_bouts = max(0, round(rng.gauss(WALK_BOUTS_PER_DAY[profile.activity_level], 1.5)))
    for _ in range(walk_bouts):
        walk_start = start + 60 * rng.randrange(15, max(16, asleep_from - 30))
        place("walk", walk_start, rng.randint(5, 25))

    cadence = []
    for activity in context:
        if activity == "walk":
            cadence.append(max(0, round(rng.gauss(100, 8))))
        elif activity == "workout" and profile.workout_type == "run":
            cadence.append(max(0, round(rng.gauss(160, 8))))
        elif activity == "workout" and profile.workout_type == "strength":
            cadence.append(rng.randint(0, 15))
        elif activity == "rest" and rng.random() < 0.15:
            cadence.append(rng.randint(1, 20))  # incidental steps while mostly sedentary
        else:
            cadence.append(0)

    segments = sleep_stages(profile, seed, day, bedtime, end)
    stage_by_minute = ["wake"] * minute_count
    for segment_start, segment_end, stage in segments:
        first_minute = (segment_start - start + 59) // 60
        end_minute = (segment_end - start + 59) // 60
        for minute in range(first_minute, end_minute):
            stage_by_minute[minute] = stage

    # Heart rate follows a per-minute target with a short lag (ramp-up and recovery).
    rng = rng_for(seed, profile.user_id, day, "hr")
    max_hr = 208 - 0.7 * profile.age
    workout_hr = profile.resting_hr + 0.65 * (max_hr - profile.resting_hr)
    hr: list[float] = []
    current_hr = None
    for minute, activity in enumerate(context):
        local_time = datetime.fromtimestamp(start + 60 * minute, tz)
        local_hour = local_time.hour + local_time.minute / 60
        circadian = -3 * math.cos(2 * math.pi * (local_hour - 4) / 24)  # lowest ~04:00
        if activity == "sleep":
            target = profile.resting_hr - 8 + STAGE_HR_OFFSET[stage_by_minute[minute]]
        elif activity == "rest":
            target = profile.resting_hr + 5
        elif activity == "walk":
            target = profile.resting_hr + 25
        else:
            target = workout_hr
        target += circadian
        if current_hr is None:
            current_hr = target
        else:
            current_hr = current_hr + 0.5 * (target - current_hr) + rng.gauss(0, 1.0)
        hr.append(current_hr)

    return Unit(day, start, bedtime, end, context, cadence, hr, segments)
