"""Exploratory comparison of real wearable data with the synthetic generator.

Standalone: not part of the runtime pipeline, standard library only (Python 3.13).

Inputs (none of them committed to the repository):
  data/physionet-sleep-accel/{heart_rate,steps,labels}/   PhysioNet sleep-accel 1.0.0 (ODC-BY 1.0)
  data/pamap2/extracted/PAMAP2_Dataset/Protocol/*.dat      PAMAP2 (CC BY 4.0)
  a synthetic JSON-lines sample written by generator/main.py

Output: aggregate statistics only (pooled or across-subject summaries), never individual records.

    python3 -I analysis/compare_datasets.py --data-dir data --synthetic synthetic.jsonl --output analysis/results.json
"""

import argparse
import bisect
import glob
import json
import math
import os
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from statistics import mean, median, pstdev

EPOCH_SECONDS = 30
# PhysioNet labels: 0 wake, 1 N1, 2 N2, 3 N3, 4 old stage S4 (merged into N3), 5 REM, -1 unscored.
PHYSIONET_STAGE_NAMES = {0: "wake", 1: "n1", 2: "n2", 3: "n3", 4: "n3", 5: "rem"}
SLEEP_STAGES = ("n1", "n2", "n3", "rem")
ALL_STAGES = ("wake",) + SLEEP_STAGES

PAMAP2_ACTIVITIES = {1: "lying", 2: "sitting", 3: "standing", 4: "walking", 5: "running", 6: "cycling",
                     7: "nordic_walking", 12: "ascending_stairs", 13: "descending_stairs",
                     16: "vacuum_cleaning", 17: "ironing", 24: "rope_jumping"}


# ----------------------------------------------------------------------------- small statistics helpers

def percentile(values: list[float], fraction: float) -> float:
    """Linear-interpolation percentile of a non-empty list (fraction in 0..1)."""
    ordered = sorted(values)
    position = fraction * (len(ordered) - 1)
    lower_index = math.floor(position)
    upper_index = math.ceil(position)
    weight = position - lower_index
    return ordered[lower_index] * (1 - weight) + ordered[upper_index] * weight


def summarize(values: list[float]) -> dict:
    """Count, mean, median and the 10th/25th/75th/90th percentiles, rounded for reporting."""
    if not values:
        return {"count": 0}
    return {
        "count": len(values),
        "mean": round(mean(values), 2),
        "p10": round(percentile(values, 0.10), 2),
        "p25": round(percentile(values, 0.25), 2),
        "median": round(median(values), 2),
        "p75": round(percentile(values, 0.75), 2),
        "p90": round(percentile(values, 0.90), 2),
    }


def share(numerator: int, denominator: int) -> float:
    return round(numerator / denominator, 4) if denominator else float("nan")


def across_subjects(per_subject_values: dict[str, list[float]]) -> dict:
    """Between-subject spread of subject medians, and the typical within-subject spread."""
    subject_medians = [median(values) for values in per_subject_values.values() if values]
    subject_sds = [pstdev(values) for values in per_subject_values.values() if len(values) > 1]
    if not subject_medians:
        return {"subjects": 0}
    return {
        "subjects": len(subject_medians),
        "median_of_subject_medians": round(median(subject_medians), 2),
        "min_subject_median": round(min(subject_medians), 2),
        "max_subject_median": round(max(subject_medians), 2),
        "between_subject_sd": round(pstdev(subject_medians), 2) if len(subject_medians) > 1 else 0.0,
        "median_within_subject_sd": round(median(subject_sds), 2) if subject_sds else None,
    }


# ----------------------------------------------------------------------------- PhysioNet sleep-accel

def read_pairs(path: str, separator: str) -> list[tuple[float, float]]:
    pairs = []
    with open(path) as data_file:
        for line in data_file:
            line = line.strip()
            if line:
                first, second = line.split(separator)[:2]
                pairs.append((float(first), float(second)))
    return pairs


def stage_bouts(stage_sequence: list[str]) -> list[tuple[str, int]]:
    """Consecutive epochs with the same stage, as (stage, epoch_count)."""
    bouts = []
    for stage in stage_sequence:
        if bouts and bouts[-1][0] == stage:
            bouts[-1] = (stage, bouts[-1][1] + 1)
        else:
            bouts.append((stage, 1))
    return bouts


def night_structure(bouts: list[tuple[str, float]]) -> dict:
    """Sleep onset latency, first-REM latency, awakenings and WASO from (stage, minutes) bouts.

    Same definitions as the sleep_sessions view: awakenings are wake bouts after sleep onset and
    before the end of the last sleep bout. REM latency is measured from sleep onset.
    """
    sleep_bout_indices = [index for index, (stage, _) in enumerate(bouts) if stage != "wake"]
    if not sleep_bout_indices:
        return {}
    onset_index, last_sleep_index = sleep_bout_indices[0], sleep_bout_indices[-1]
    minutes_before = [0.0]
    for _, minutes in bouts:
        minutes_before.append(minutes_before[-1] + minutes)
    onset_minute = minutes_before[onset_index]
    first_rem_index = next((index for index, (stage, _) in enumerate(bouts) if stage == "rem"), None)
    wake_bouts_inside = [minutes for index, (stage, minutes) in enumerate(bouts)
                         if stage == "wake" and onset_index < index < last_sleep_index]
    return {
        "sleep_onset_latency_min": onset_minute,
        "rem_latency_min": None if first_rem_index is None else minutes_before[first_rem_index] - onset_minute,
        "awakenings": len(wake_bouts_inside),
        "waso_min": sum(wake_bouts_inside),
    }


def analyse_physionet(physionet_dir: str) -> dict:
    subject_ids = sorted(os.path.basename(path).split("_")[0]
                         for path in glob.glob(os.path.join(physionet_dir, "labels", "*_labeled_sleep.txt")))

    sleep_hr_by_stage = defaultdict(list)
    sleep_hr_by_subject = defaultdict(list)
    stage_hr_medians_by_subject = defaultdict(dict)
    sleep_sampling_intervals, ambulatory_sampling_intervals = [], []
    sleep_gaps_over_5_min_per_night, sleep_gap_minutes_per_night = [], []
    ambulatory_gaps_over_1_h, ambulatory_hr_by_subject = 0, defaultdict(list)
    step_bin_lengths, step_counts, daily_step_totals = [], [], []
    stage_epoch_counts = Counter()
    bout_minutes_by_stage = defaultdict(list)
    transitions = Counter()
    nights = []
    unscored_epochs = scored_epochs = 0

    for subject_id in subject_ids:
        labels = read_pairs(os.path.join(physionet_dir, "labels", f"{subject_id}_labeled_sleep.txt"), " ")
        heart_rate = read_pairs(os.path.join(physionet_dir, "heart_rate", f"{subject_id}_heartrate.txt"), ",")
        steps = read_pairs(os.path.join(physionet_dir, "steps", f"{subject_id}_steps.txt"), ",")

        # Sleep-study window: the scored epochs [first epoch start, last epoch end).
        stage_by_epoch_start = {}
        for epoch_start, label in labels:
            if int(label) == -1:
                unscored_epochs += 1
                continue
            scored_epochs += 1
            stage_by_epoch_start[int(epoch_start)] = PHYSIONET_STAGE_NAMES[int(label)]
        window_start = min(stage_by_epoch_start)
        window_end = max(stage_by_epoch_start) + EPOCH_SECONDS

        # Stage proportions, bout durations, transitions, night structure.
        ordered_stages = [stage_by_epoch_start[start] for start in sorted(stage_by_epoch_start)]
        stage_epoch_counts.update(ordered_stages)
        bouts = stage_bouts(ordered_stages)
        for stage, epoch_count in bouts:
            bout_minutes_by_stage[stage].append(epoch_count * EPOCH_SECONDS / 60)
        for (from_stage, _), (to_stage, _) in zip(bouts, bouts[1:]):
            transitions[(from_stage, to_stage)] += 1
        nights.append(night_structure([(stage, count * EPOCH_SECONDS / 60) for stage, count in bouts]))

        # Heart rate inside the sleep-study window, by stage of the containing epoch.
        sleep_readings = [(time, bpm) for time, bpm in heart_rate if window_start <= time < window_end]
        for time, bpm in sleep_readings:
            epoch_start = int(time // EPOCH_SECONDS) * EPOCH_SECONDS
            stage = stage_by_epoch_start.get(epoch_start)
            if stage is None:
                continue  # unscored epoch
            sleep_hr_by_stage[stage].append(bpm)
            if stage != "wake":
                sleep_hr_by_subject[subject_id].append(bpm)
        for stage in ALL_STAGES:
            stage_values = [bpm for time, bpm in sleep_readings
                            if stage_by_epoch_start.get(int(time // EPOCH_SECONDS) * EPOCH_SECONDS) == stage]
            if stage_values:
                stage_hr_medians_by_subject[stage][subject_id] = median(stage_values)

        sleep_times = sorted(time for time, _ in sleep_readings)
        night_intervals = [later - earlier for earlier, later in zip(sleep_times, sleep_times[1:])]
        sleep_sampling_intervals += night_intervals
        long_night_gaps = [interval for interval in night_intervals if interval > 300]
        sleep_gaps_over_5_min_per_night.append(len(long_night_gaps))
        sleep_gap_minutes_per_night.append(sum(long_night_gaps) / 60)

        # Heart rate before the sleep study (ambulatory days, all activities mixed, no labels).
        ambulatory_times = sorted(time for time, _ in heart_rate if time < window_start)
        ambulatory_intervals = [later - earlier for earlier, later in zip(ambulatory_times, ambulatory_times[1:])]
        ambulatory_sampling_intervals += ambulatory_intervals
        ambulatory_gaps_over_1_h += sum(1 for interval in ambulatory_intervals if interval > 3600)
        ambulatory_hr_by_subject[subject_id] = [bpm for time, bpm in heart_rate if time < window_start]

        # Steps: bin lengths from consecutive timestamps, counts per bin, totals per relative day.
        step_times = [time for time, _ in steps]
        step_bin_lengths += [later - earlier for earlier, later in zip(step_times, step_times[1:])]
        step_counts += [count for _, count in steps]
        bins_by_relative_day = defaultdict(list)
        for time, count in steps:
            bins_by_relative_day[math.floor(time / 86400)].append(count)
        for day_counts in bins_by_relative_day.values():
            if len(day_counts) >= 130:  # at least ~21.7 h of 10-minute bins: a nearly complete day
                daily_step_totals.append(sum(day_counts))

    total_scored = sum(stage_epoch_counts.values())
    total_asleep = sum(stage_epoch_counts[stage] for stage in SLEEP_STAGES)
    transition_totals_by_origin = Counter()
    for (from_stage, _), count in transitions.items():
        transition_totals_by_origin[from_stage] += count

    return {
        "subjects": len(subject_ids),
        "epoch_seconds_observed": EPOCH_SECONDS,
        "unscored_epoch_share": share(unscored_epochs, unscored_epochs + scored_epochs),
        "sleep_hr_bpm_asleep": summarize([bpm for stage in SLEEP_STAGES for bpm in sleep_hr_by_stage[stage]]),
        "sleep_hr_bpm_by_stage": {stage: summarize(sleep_hr_by_stage[stage]) for stage in ALL_STAGES},
        "sleep_hr_across_subjects": across_subjects(sleep_hr_by_subject),
        "stage_hr_minus_n2_median_across_subjects": _stage_offsets(stage_hr_medians_by_subject),
        "ambulatory_hr_across_subjects": across_subjects(ambulatory_hr_by_subject),
        "sleep_sampling_interval_s": summarize(sleep_sampling_intervals),
        "sleep_sampling_interval_cv": round(pstdev(sleep_sampling_intervals) / mean(sleep_sampling_intervals), 2),
        "sleep_gaps_over_5_min_per_night": summarize(sleep_gaps_over_5_min_per_night),
        "sleep_gap_minutes_per_night": summarize(sleep_gap_minutes_per_night),
        "ambulatory_sampling_interval_s": summarize(ambulatory_sampling_intervals),
        "ambulatory_gaps_over_1_h_total": ambulatory_gaps_over_1_h,
        "step_bin_length_s": dict(Counter(round(length) for length in step_bin_lengths).most_common(5)),
        "step_bin_regular_share": share(sum(1 for length in step_bin_lengths if round(length) == 600),
                                        len(step_bin_lengths)),
        "step_count_per_bin": summarize(step_counts),
        "step_zero_bin_share": share(sum(1 for count in step_counts if count == 0), len(step_counts)),
        "step_count_per_nonzero_bin": summarize([count for count in step_counts if count > 0]),
        "daily_step_totals_near_complete_days": summarize(daily_step_totals),
        "stage_share_of_scored_time": {stage: share(stage_epoch_counts[stage], total_scored) for stage in ALL_STAGES},
        "stage_share_of_sleep_time": {stage: share(stage_epoch_counts[stage], total_asleep) for stage in SLEEP_STAGES},
        "stage_bout_minutes": {stage: summarize(bout_minutes_by_stage[stage]) for stage in ALL_STAGES},
        "transition_probabilities": {
            f"{from_stage}->{to_stage}": share(count, transition_totals_by_origin[from_stage])
            for (from_stage, to_stage), count in sorted(transitions.items())},
        "night_structure": _summarize_nights(nights),
    }


def _stage_offsets(stage_hr_medians_by_subject: dict[str, dict[str, float]]) -> dict:
    """Median across subjects of (stage median HR - N2 median HR), within each subject."""
    offsets = {}
    n2_medians = stage_hr_medians_by_subject["n2"]
    for stage in ALL_STAGES:
        differences = [stage_medians - n2_medians[subject_id]
                       for subject_id, stage_medians in stage_hr_medians_by_subject[stage].items()
                       if subject_id in n2_medians]
        if differences:
            offsets[stage] = {"median_bpm": round(median(differences), 2), "subjects": len(differences)}
    return offsets


def _summarize_nights(nights: list[dict]) -> dict:
    nights = [night for night in nights if night]
    return {
        "nights": len(nights),
        "sleep_onset_latency_min": summarize([night["sleep_onset_latency_min"] for night in nights]),
        "rem_latency_min": summarize([night["rem_latency_min"] for night in nights if night["rem_latency_min"] is not None]),
        "awakenings": summarize([night["awakenings"] for night in nights]),
        "waso_min": summarize([night["waso_min"] for night in nights]),
    }


# ----------------------------------------------------------------------------- PAMAP2

def analyse_pamap2(protocol_dir: str) -> dict:
    """Heart rate per protocol activity: pooled, between-subject and within-subject spread."""
    hr_by_activity_and_subject = defaultdict(lambda: defaultdict(list))
    for path in sorted(glob.glob(os.path.join(protocol_dir, "subject*.dat"))):
        subject_id = os.path.basename(path).removesuffix(".dat")
        with open(path) as data_file:
            for line in data_file:
                timestamp_text, activity_text, heart_rate_text = line.split(" ", 3)[:3]
                activity_id = int(float(activity_text))
                if activity_id == 0 or heart_rate_text == "NaN":  # 0 = transient, documented as "discard"
                    continue
                activity = PAMAP2_ACTIVITIES.get(activity_id)
                if activity:
                    hr_by_activity_and_subject[activity][subject_id].append(float(heart_rate_text))

    results = {}
    lying_medians = {subject_id: median(values)
                     for subject_id, values in hr_by_activity_and_subject["lying"].items()}
    for activity in PAMAP2_ACTIVITIES.values():
        per_subject = hr_by_activity_and_subject[activity]
        pooled = [bpm for values in per_subject.values() for bpm in values]
        rise_over_lying = [median(values) - lying_medians[subject_id]
                           for subject_id, values in per_subject.items() if subject_id in lying_medians]
        results[activity] = {
            "pooled_bpm": summarize(pooled),
            "across_subjects": across_subjects(per_subject),
            "median_rise_over_lying_bpm": round(median(rise_over_lying), 2) if rise_over_lying else None,
        }
    return results


# ----------------------------------------------------------------------------- synthetic sample

def parse_utc(text: str) -> datetime:
    return datetime.fromisoformat(text)


def analyse_synthetic(jsonl_path: str) -> dict:
    """The same statistics, computed on a generator sample (duplicate uploads removed)."""
    events_by_metric = defaultdict(list)
    seen_event_ids = set()
    with open(jsonl_path) as jsonl_file:
        for line in jsonl_file:
            envelope = json.loads(line)
            event = envelope["event"]
            if event["event_id"] in seen_event_ids:
                continue
            seen_event_ids.add(event["event_id"])
            events_by_metric[envelope["metric"]].append(event)

    # Sleep segments per user, sorted, to find the stage of each sleeping heart-rate reading.
    segments_by_user = defaultdict(list)
    segments_by_session = defaultdict(list)
    user_by_session = {}
    for segment in events_by_metric["sleep_stages"]:
        start, end = parse_utc(segment["stage_start"]), parse_utc(segment["stage_end"])
        segments_by_user[segment["user_id"]].append((start, end, segment["stage"]))
        segments_by_session[segment["session_id"]].append((start, end, segment["stage"]))
        user_by_session[segment["session_id"]] = segment["user_id"]
    for segments in segments_by_user.values():
        segments.sort()
    segment_starts_by_user = {user: [start for start, _, _ in segments] for user, segments in segments_by_user.items()}

    readings_by_user = defaultdict(list)
    for reading in events_by_metric["heart_rate"]:
        readings_by_user[reading["user_id"]].append(
            (parse_utc(reading["event_time"]), reading["bpm"], reading["activity_context"]))

    hr_by_context = defaultdict(list)
    hr_by_context_and_user = defaultdict(lambda: defaultdict(list))
    sleep_hr_by_stage = defaultdict(list)
    stage_hr_medians_by_user = defaultdict(dict)
    sampling_intervals_by_context = defaultdict(list)
    for user_id, readings in readings_by_user.items():
        readings.sort()
        stage_values_for_user = defaultdict(list)
        for (time, bpm, context), (next_time, _, next_context) in zip(readings, readings[1:] + [(None, None, None)]):
            hr_by_context[context].append(bpm)
            hr_by_context_and_user[context][user_id].append(bpm)
            if next_time is not None and next_context == context:
                sampling_intervals_by_context[context].append((next_time - time).total_seconds())
            if context == "sleep" and user_id in segments_by_user:
                position = bisect.bisect_right(segment_starts_by_user[user_id], time) - 1
                if position >= 0:
                    start, end, stage = segments_by_user[user_id][position]
                    if start <= time < end:
                        sleep_hr_by_stage[stage].append(bpm)
                        stage_values_for_user[stage].append(bpm)
        for stage, values in stage_values_for_user.items():
            stage_hr_medians_by_user[stage][user_id] = median(values)

    sleep_gaps_over_5_min_per_night = []
    for session_id, session_segments in segments_by_session.items():
        session_start = min(start for start, _, _ in session_segments)
        session_end = max(end for _, end, _ in session_segments)
        session_times = [time for time, _, _ in readings_by_user[user_by_session[session_id]]
                         if session_start <= time < session_end]
        session_intervals = [(later - earlier).total_seconds() for earlier, later in zip(session_times, session_times[1:])]
        sleep_gaps_over_5_min_per_night.append(sum(1 for interval in session_intervals if interval > 300))

    step_bin_lengths, step_counts = [], []
    daily_steps = defaultdict(int)
    for interval in events_by_metric["steps"]:
        start, end = parse_utc(interval["interval_start"]), parse_utc(interval["interval_end"])
        step_bin_lengths.append((end - start).total_seconds())
        step_counts.append(interval["step_count"])
        local_date = (start + timedelta(minutes=interval["utc_offset_minutes"])).date()
        daily_steps[(interval["user_id"], local_date)] += interval["step_count"]

    stage_seconds = Counter()
    bout_minutes_by_stage = defaultdict(list)
    transitions = Counter()
    nights = []
    for session_segments in segments_by_session.values():
        ordered = sorted(session_segments)
        bouts = [(stage, (end - start).total_seconds() / 60) for start, end, stage in ordered]
        for stage, minutes in bouts:
            stage_seconds[stage] += minutes * 60
            bout_minutes_by_stage[stage].append(minutes)
        for (from_stage, _), (to_stage, _) in zip(bouts, bouts[1:]):
            transitions[(from_stage, to_stage)] += 1
        nights.append(night_structure(bouts))

    total_seconds = sum(stage_seconds.values())
    asleep_seconds = sum(stage_seconds[stage] for stage in SLEEP_STAGES)
    transition_totals_by_origin = Counter()
    for (from_stage, _), count in transitions.items():
        transition_totals_by_origin[from_stage] += count

    return {
        "users": len(readings_by_user),
        "sleep_hr_bpm_asleep": summarize([bpm for stage in SLEEP_STAGES for bpm in sleep_hr_by_stage[stage]]),
        "sleep_hr_bpm_by_stage": {stage: summarize(sleep_hr_by_stage[stage]) for stage in ALL_STAGES},
        "stage_hr_minus_n2_median_across_users": _stage_offsets(stage_hr_medians_by_user),
        "hr_bpm_by_context": {context: summarize(values) for context, values in hr_by_context.items()},
        "hr_by_context_across_users": {context: across_subjects(per_user)
                                       for context, per_user in hr_by_context_and_user.items()},
        "sampling_interval_s_by_context": {context: summarize(values)
                                           for context, values in sampling_intervals_by_context.items()},
        "sleep_sampling_interval_cv": round(pstdev(sampling_intervals_by_context["sleep"])
                                            / mean(sampling_intervals_by_context["sleep"]), 2),
        "sleep_gaps_over_5_min_per_night": summarize(sleep_gaps_over_5_min_per_night),
        "step_bin_length_s": dict(Counter(round(length) for length in step_bin_lengths).most_common(10)),
        "step_count_per_bin": summarize(step_counts),
        "step_zero_bin_share": share(sum(1 for count in step_counts if count == 0), len(step_counts)),
        "step_count_per_nonzero_bin": summarize([count for count in step_counts if count > 0]),
        "step_count_per_nonzero_bin_per_10_min": summarize(
            [count * 600 / length for count, length in zip(step_counts, step_bin_lengths) if count > 0]),
        "daily_step_totals": summarize(list(daily_steps.values())),
        "stage_share_of_scored_time": {stage: share(round(stage_seconds[stage]), round(total_seconds)) for stage in ALL_STAGES},
        "stage_share_of_sleep_time": {stage: share(round(stage_seconds[stage]), round(asleep_seconds)) for stage in SLEEP_STAGES},
        "stage_bout_minutes": {stage: summarize(bout_minutes_by_stage[stage]) for stage in ALL_STAGES},
        "transition_probabilities": {
            f"{from_stage}->{to_stage}": share(count, transition_totals_by_origin[from_stage])
            for (from_stage, to_stage), count in sorted(transitions.items())},
        "night_structure": _summarize_nights(nights),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--synthetic", required=True, help="JSON-lines sample from generator/main.py")
    parser.add_argument("--output", default="analysis/results.json")
    args = parser.parse_args()

    results = {
        "physionet_sleep_accel": analyse_physionet(os.path.join(args.data_dir, "physionet-sleep-accel")),
        "pamap2_protocol": analyse_pamap2(os.path.join(args.data_dir, "pamap2", "extracted", "PAMAP2_Dataset", "Protocol")),
        "synthetic": analyse_synthetic(args.synthetic),
    }
    with open(args.output, "w") as output_file:
        json.dump(results, output_file, indent=2)
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
