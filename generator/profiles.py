"""Run profiles, synthetic user profiles, and seeded random streams.

Parameter sources are documented in docs/technical-reference.md ("Generator").
"""

import random
from dataclasses import dataclass
from datetime import date

# name -> (users, days). The default is small enough to generate and ingest in minutes.
RUN_PROFILES = {
    "small": (10, 7),
    "medium": (50, 30),
    "large": (100, 60),
}

# Mix of hemispheres, with and without DST (Tokyo and Sao Paulo have no DST).
TIMEZONES = [
    "Europe/Lisbon", "Europe/Berlin", "America/New_York", "America/Los_Angeles",
    "America/Sao_Paulo", "Asia/Tokyo", "Australia/Sydney",
]

# Mean walking bouts per day. Bouts are short (median ~6 min), so there are many of them.
WALK_BOUTS_PER_DAY = {"low": 6, "medium": 10, "high": 14}


@dataclass(frozen=True)
class UserProfile:
    user_id: str
    timezone: str
    age: int
    # Physiology (layer A)
    resting_hr: int
    activity_level: str          # low | medium | high
    workout_days_per_week: int   # 0..5
    workout_type: str            # run | cycle | strength
    workout_effort: float        # personal multiplier on the workout type's intensity (~0.85..1.15)
    workout_hour: float          # preferred local start hour
    bedtime_hour: float          # usual local bedtime, hours after midnight of the evening's date (22.0..24.5)
    sleep_need_h: float
    sleep_disruption: float      # 0..1, drives awakenings between sleep cycles
    # Device (layer B)
    charge_hour: float           # usual local hour the watch is taken off to charge
    night_wear_prob: float
    outages_per_day: float
    background_hr_interval_s: int  # mean gap between heart-rate readings outside workouts
    step_bins: str               # fixed_10min (clock-aligned bins) | variable (1-10 min intervals)


def make_user(seed: int, index: int) -> UserProfile:
    """Draw one user's stable traits from a stream that depends only on (seed, index)."""
    random_generator = random.Random(f"{seed}|user|{index}")
    return UserProfile(
        user_id=f"user-{index:04d}",
        timezone=random_generator.choice(TIMEZONES),
        age=random_generator.randint(22, 70),
        resting_hr=round(min(95, max(45, random_generator.gauss(64, 9)))),
        activity_level=random_generator.choice(["low", "medium", "medium", "high"]),
        workout_days_per_week=random_generator.randint(0, 5),
        workout_type=random_generator.choice(["run", "cycle", "strength"]),
        workout_effort=round(min(1.15, max(0.85, random_generator.gauss(1.0, 0.07))), 2),
        workout_hour=random_generator.choice([7.0, 12.5, 18.5]),
        bedtime_hour=round(random_generator.uniform(22.0, 24.5), 2),
        sleep_need_h=round(random_generator.uniform(6.5, 8.5), 2),
        sleep_disruption=round(random_generator.random(), 2),
        charge_hour=round(random_generator.uniform(7.0, 21.0), 2),
        night_wear_prob=round(random_generator.uniform(0.7, 1.0), 2),
        outages_per_day=round(random_generator.uniform(0.0, 1.5), 2),
        background_hr_interval_s=random_generator.randint(180, 420),
        step_bins=random_generator.choice(["fixed_10min", "variable"]),
    )


def make_users(seed: int, user_count: int) -> list[UserProfile]:
    """Users numbered from 1, so adding users never changes the existing ones."""
    return [make_user(seed, index) for index in range(1, user_count + 1)]


def random_generator_for(seed: int, user_id: str, day: date, concern: str) -> random.Random:
    """One independent stream per (seed, user, local day, concern).

    String seeds are hashed deterministically (not affected by PYTHONHASHSEED), so output is
    reproducible across runs, and each day/concern can be regenerated in isolation.
    """
    return random.Random(f"{seed}|{user_id}|{day.isoformat()}|{concern}")
