"""Physiology layer: what physically happens to a user. No device behaviour here.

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

from profiles import WALK_BOUTS_PER_DAY, UserProfile, random_generator_for

# Heart-rate offset by sleep stage, relative to the sleeping baseline. Small on purpose: optical
# wrist heart rate in PhysioNet sleep-accel shows stage differences of only ~0-3 bpm (analysis/).
STAGE_HR_OFFSET = {"wake": 3, "n1": 1, "n2": 0, "n3": 0, "rem": 2}

# Workout intensity as a fraction of heart-rate reserve (Karvonen). The cycling < running order
# follows PAMAP2's relative differences; strength (intermittent effort) is an engineering assumption.
WORKOUT_HRR_FRACTION = {"cycle": 0.55, "run": 0.75, "strength": 0.45}

# Sleep fragmentation (engineering assumptions informed by PhysioNet, aiming at consumer-wearable
# staging rather than polysomnography, assumed to report fewer brief arousals): each planned
# stage block is cut into bouts of roughly this mean length. Between bouts there may be a brief
# wake (usually followed by light N1 sleep) or a brief N1, otherwise the stage simply continues.
MEAN_STAGE_BOUT_MIN = {"n2": 8.0, "n3": 10.0, "rem": 10.0}
BRIEF_N1_PROB = 0.5
N1_AFTER_WAKE_PROB = 0.6
BRIEF_WAKE_MIN = (0.5, 2.0)
BRIEF_N1_MIN = (0.5, 1.0)


@dataclass
class Unit:
    day: date
    start: int                # wake on `day`
    bed: int                  # bedtime on `day`
    end: int                  # wake on `day + 1`
    context: list[str]        # per minute: rest | walk | workout | sleep
    cadence: list[int]        # steps per minute
    heart_rate_bpm: list[float]  # underlying heart rate per minute
    sleep_segments: list[tuple[int, int, str]]  # (start, end, stage), 30-s resolution


def local_instant(day: date, hours: float, time_zone: ZoneInfo) -> int:
    """UTC epoch seconds of the local wall-clock time `hours` after midnight of `day`, on the minute grid."""
    wall_clock = datetime.combine(day, time(), tzinfo=time_zone) + timedelta(hours=hours)
    return round(wall_clock.timestamp() / 60) * 60


def sleep_window(profile: UserProfile, seed: int, day: date) -> tuple[int, int]:
    """(bedtime, wake time) of the night starting on local date `day`."""
    random_generator = random_generator_for(seed, profile.user_id, day, "sleep")
    weekend_delay_h = 0.75 if day.weekday() in (4, 5) else 0.0  # Friday and Saturday nights run later
    bed_hour = min(26.5, max(21.0, profile.bedtime_hour + weekend_delay_h + random_generator.gauss(0, 0.5)))
    duration_h = min(10.0, max(5.0, profile.sleep_need_h + random_generator.gauss(0, 0.6)))
    bedtime = local_instant(day, bed_hour, ZoneInfo(profile.timezone))
    return bedtime, bedtime + round(duration_h * 60) * 60


def sleep_stages(profile: UserProfile, seed: int, day: date, bedtime: int, wake: int) -> list[tuple[int, int, str]]:
    """Hypnogram on 30-s epochs from ~90-min cycles, merged into segments.

    Each cycle plans N1 -> N2 -> N3 -> N2 -> REM, with N3 shrinking and REM growing in later
    cycles. Every planned N2/N3/REM block is cut into shorter bouts, which may be separated by a
    brief wake (more likely with sleep_disruption) or a brief N1. Longer awakenings can follow a
    cycle. This gives backward transitions and a fragmented night without a physiological model.
    """
    random_generator = random_generator_for(seed, profile.user_id, day, "stages")
    epoch_count = (wake - bedtime) // 30
    epochs: list[str] = []
    brief_wake_prob = 0.1 + 0.2 * profile.sleep_disruption

    def add(stage: str, minutes: float) -> None:
        epochs.extend([stage] * max(0, round(minutes * 2)))

    def add_fragmented(stage: str, minutes: float) -> None:
        remaining = minutes
        while remaining > 0:
            bout = min(remaining, 0.5 + random_generator.expovariate(1 / MEAN_STAGE_BOUT_MIN[stage]))
            add(stage, bout)
            remaining -= bout
            if remaining <= 0:
                break
            draw = random_generator.random()
            if draw < brief_wake_prob:
                add("wake", random_generator.uniform(*BRIEF_WAKE_MIN))
                if random_generator.random() < N1_AFTER_WAKE_PROB:
                    add("n1", random_generator.uniform(*BRIEF_N1_MIN))
            elif draw < brief_wake_prob + BRIEF_N1_PROB:
                add("n1", random_generator.uniform(*BRIEF_N1_MIN))

    add("wake", random_generator.uniform(5, 20))  # time in bed before falling asleep
    cycle = 0
    while len(epochs) < epoch_count:
        cycle_min = min(130.0, max(65.0, random_generator.gauss(90, 18)))
        n1_min = random_generator.uniform(2, 6) if cycle == 0 else random_generator.uniform(1, 3)
        n3_min = max(0.0, 35 - 12 * cycle + random_generator.uniform(-8, 8))
        rem_min = min(40.0, max(0.0, 8 + 8 * cycle + random_generator.uniform(-5, 5)))
        n2_min = max(5.0, cycle_min - n1_min - n3_min - rem_min)
        add("n1", n1_min)
        add_fragmented("n2", n2_min * 0.6)
        if n3_min > 0:
            add_fragmented("n3", n3_min)
        add_fragmented("n2", n2_min * 0.4)
        if rem_min > 0:
            add_fragmented("rem", rem_min)
        if random_generator.random() < 0.1 + 0.4 * profile.sleep_disruption:
            add("wake", random_generator.uniform(2, 4 + 8 * profile.sleep_disruption))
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
    time_zone = ZoneInfo(profile.timezone)
    start = sleep_window(profile, seed, day - timedelta(days=1))[1]
    bedtime, end = sleep_window(profile, seed, day)
    minute_count = (end - start) // 60
    asleep_from = (bedtime - start) // 60

    # Activity timeline: rest by default, then a workout and walking bouts, then sleep.
    random_generator = random_generator_for(seed, profile.user_id, day, "activity")
    context = ["rest"] * asleep_from + ["sleep"] * (minute_count - asleep_from)

    def place(label: str, begin: int, length_min: int) -> None:
        """Label the resting minutes of [begin, begin + length_min) before sleep."""
        first_minute = (begin - start) // 60
        for minute in range(max(0, first_minute), min(asleep_from, first_minute + length_min)):
            if context[minute] == "rest":
                context[minute] = label

    if random_generator.random() < profile.workout_days_per_week / 7:
        workout_start = local_instant(day, profile.workout_hour + random_generator.gauss(0, 0.5), time_zone)
        place("workout", workout_start, random_generator.randint(30, 75))
    walk_bouts = max(0, round(random_generator.gauss(WALK_BOUTS_PER_DAY[profile.activity_level], 2.5)))
    walk_cadence_by_minute = {}
    for _ in range(walk_bouts):
        walk_start = start + 60 * random_generator.randrange(15, max(16, asleep_from - 30))
        length_min = round(min(30.0, max(2.0, random_generator.lognormvariate(math.log(6), 0.6))))
        bout_cadence = min(125.0, max(70.0, random_generator.gauss(100, 12)))  # strolling to brisk, per bout
        place("walk", walk_start, length_min)
        first_minute = (walk_start - start) // 60
        for minute in range(first_minute, first_minute + length_min):
            walk_cadence_by_minute.setdefault(minute, bout_cadence)

    cadence = []
    for minute, activity in enumerate(context):
        if activity == "walk":
            cadence.append(max(0, round(random_generator.gauss(walk_cadence_by_minute.get(minute, 100), 8))))
        elif activity == "workout" and profile.workout_type == "run":
            cadence.append(max(0, round(random_generator.gauss(160, 8))))
        elif activity == "workout" and profile.workout_type == "strength":
            cadence.append(random_generator.randint(0, 15))
        elif activity == "rest" and random_generator.random() < 0.10:
            cadence.append(random_generator.randint(4, 40))  # incidental steps while mostly sedentary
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
    random_generator = random_generator_for(seed, profile.user_id, day, "hr")
    max_hr = 208 - 0.7 * profile.age
    hr_reserve = max_hr - profile.resting_hr
    workout_fraction = min(0.9, WORKOUT_HRR_FRACTION[profile.workout_type] * profile.workout_effort)
    workout_hr = profile.resting_hr + workout_fraction * hr_reserve
    day_offset = random_generator.gauss(0, 2.0)  # day-to-day variation (sleep debt, hydration, ...)
    heart_rate_bpm: list[float] = []
    current_hr = None
    for minute, activity in enumerate(context):
        local_time = datetime.fromtimestamp(start + 60 * minute, time_zone)
        local_hour = local_time.hour + local_time.minute / 60
        circadian = -3 * math.cos(2 * math.pi * (local_hour - 4) / 24)  # lowest ~04:00
        if activity == "sleep":
            target = profile.resting_hr - 8 + STAGE_HR_OFFSET[stage_by_minute[minute]]
        elif activity == "rest":
            target = profile.resting_hr + 5
        elif activity == "walk":
            target = profile.resting_hr + 32
        else:
            target = workout_hr
        target += circadian + day_offset
        if current_hr is None:
            current_hr = target
        else:
            current_hr = current_hr + 0.5 * (target - current_hr) + random_generator.gauss(0, 1.5)
        heart_rate_bpm.append(current_hr)

    return Unit(day, start, bedtime, end, context, cadence, heart_rate_bpm, segments)
