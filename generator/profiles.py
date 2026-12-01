"""Run profiles, synthetic user profiles, and seeded random streams.

Parameter sources are documented in the README ("Generator").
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

WALK_BOUTS_PER_DAY = {"low": 3, "medium": 6, "high": 9}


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
    workout_hour: float          # preferred local start hour
    bedtime_hour: float          # usual local bedtime, hours after midnight of the evening's date (22.0..24.5)
    sleep_need_h: float
    sleep_disruption: float      # 0..1, drives awakenings between sleep cycles
    # Device (layer B)
    charge_hour: float           # usual local hour the watch is taken off to charge
    night_wear_prob: float
    outages_per_day: float


def make_user(seed: int, index: int) -> UserProfile:
    """Draw one user's stable traits from a stream that depends only on (seed, index)."""
    rng = random.Random(f"{seed}|user|{index}")
    return UserProfile(
        user_id=f"user-{index:04d}",
        timezone=rng.choice(TIMEZONES),
        age=rng.randint(22, 70),
        resting_hr=round(min(80, max(50, rng.gauss(64, 6)))),
        activity_level=rng.choice(["low", "medium", "medium", "high"]),
        workout_days_per_week=rng.randint(0, 5),
        workout_type=rng.choice(["run", "cycle", "strength"]),
        workout_hour=rng.choice([7.0, 12.5, 18.5]),
        bedtime_hour=round(rng.uniform(22.0, 24.5), 2),
        sleep_need_h=round(rng.uniform(6.5, 8.5), 2),
        sleep_disruption=round(rng.random(), 2),
        charge_hour=round(rng.uniform(7.0, 21.0), 2),
        night_wear_prob=round(rng.uniform(0.7, 1.0), 2),
        outages_per_day=round(rng.uniform(0.0, 1.5), 2),
    )


def make_users(seed: int, user_count: int) -> list[UserProfile]:
    """Users numbered from 1, so adding users never changes the existing ones."""
    return [make_user(seed, index) for index in range(1, user_count + 1)]


def rng_for(seed: int, user_id: str, day: date, concern: str) -> random.Random:
    """One independent stream per (seed, user, local day, concern).

    String seeds are hashed deterministically (not affected by PYTHONHASHSEED), so output is
    reproducible across runs, and each day/concern can be regenerated in isolation.
    """
    return random.Random(f"{seed}|{user_id}|{day.isoformat()}|{concern}")
