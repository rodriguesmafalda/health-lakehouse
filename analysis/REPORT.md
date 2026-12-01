# Synthetic Data Evaluation

**Objective.** Assess whether the synthetic data is plausible enough to test a data platform. Selected aggregate
properties of the generator (small profile, seed 42) were compared with two public datasets, the discrepancies were
used to update the generator once, and the comparison was repeated. The comparison is exploratory. It does not
establish clinical validity, statistical equivalence or population representativeness, and agreement with these small
samples is not evidence of physiological accuracy.

Code: [compare_datasets.py](compare_datasets.py) (standard library). Complete aggregate results: [results-original-generator.json](results-original-generator.json)
and [results.json](results.json) (updated generator). Raw data stays in the gitignored `data/` directory; no individual
records appear here.

## Datasets

| Dataset | Licence | Used | Main limits |
|---|---|---|---|
| [PhysioNet sleep-accel 1.0.0](https://physionet.org/content/sleep-accel/1.0.0/) (Walch et al. 2019) | ODC-BY 1.0 | Heart rate, steps and sleep labels of 31 subjects | Apple Watch optical heart rate. One in-lab night per subject, 30-s epochs. Ambulatory days are unlabelled. Small sleep-lab sample |
| [PAMAP2 Physical Activity Monitoring](https://archive.ics.uci.edu/dataset/231/pamap2+physical+activity+monitoring) (Reiss & Stricker 2012) | CC BY 4.0 | Protocol heart rate by activity, 9 subjects | Chest-strap monitor, 8 of 9 subjects male, aged 27 ± 3. About 3 minutes per scripted activity |

Evidence labels used below: **Observed** in these datasets, **Device-specific** (a characteristic of one device or
protocol), **Literature**, and **Simulation assumption**.

## Findings for the original generator

| Consistent with observations | Identified discrepancies | Outside evaluation scope |
|---|---|---|
| Sleep heart-rate level, sleep onset latency, N3 and REM shares, zero-step bins, daily-step level, dense exercise sampling, heart rate rising with intensity | Sleep fragmentation (awakenings, WASO, bout lengths, N1 share), sleep-stage heart-rate offsets, step intervals (the original generator used variable 1-10 minute intervals; the real export uses fixed 10-minute bins), 60-s background sampling, one intensity for all workouts, between-person spread | Time zones and DST, delivery delays and duplicates, multi-night variation, free-living workouts, activity labels, older or clinical populations |

## What changed in the generator

One update, aimed at consumer-wearable data rather than at reproducing these samples. Values are rounded engineering
choices and nothing was fitted. One correction round: the first fragmentation setting gave 19 awakenings per night,
above the real 12, and was reduced.

| Change | Basis |
|---|---|
| Fragmented sleep: stage blocks cut into bouts, brief wakes and N1 between them | Observed (real nights are fragmented). Awakening count kept below polysomnography on purpose (simulation assumption: consumer staging may report fewer) |
| Sparse background heart-rate sampling (about 3-7 min per user, workouts 5 s) | Observed, device-specific (the PhysioNet ambulatory background) |
| Step intervals per simulated device: fixed 10-minute bins or variable (the original generator used only variable intervals) | Device-specific (this export is 100% 10-minute bins), simulation assumption (the mix of devices) |
| Walking bouts shorter, cadence about 100 steps/min | Observed, literature (Tudor-Locke 2018) |
| Workout intensity by type, from heart-rate reserve | Observed (PAMAP2 ordering), literature (Karvonen, Tanaka), simulation assumption |
| Higher walking heart-rate offset, wider individual variation | Observed (between-subject SD about 10 in PhysioNet), simulation assumption |
| Smaller sleep-stage heart-rate offsets | Observed, device-specific (optical wrist heart rate). Possible causes such as sensor lag are unverified |

## Before and after

![Sleep stages and awakenings, real vs synthetic](../docs/images/synthetic-vs-real.svg)

![Sleep-stage heart-rate offsets, real vs synthetic](../docs/images/stage-hr-offsets.svg)

| Metric | Real (subset) | Original | Updated |
|---|---|---|---|
| Awakenings per night, median (p10-p90) | 12 (6-27) | 1 (0-2) | 8 (4-15) |
| WASO, median minutes | 16.5 | 3.5 | 12 |
| Stage bout median N2 / N3 / REM, minutes | 3 / 6 / 6.5 | 26 / 21 / 21.5 | 6.5 / 7 / 7 |
| Between-subject SD of sleep heart rate, bpm | 9.7 | 4.3 | 5.8 |
| Heart-rate gaps, ambulatory or background | p75 221 s, p90 388 s | rest median 61 s | rest median 266 s |
| Workout heart rate by type, bpm (PAMAP2, chest strap) | cycling 125, running 166 | 141 for all | cycling 123-144, running 153 (few users) |
| Step bins of exactly 10 minutes | 100% | 9% (variable 1-10 min intervals) | 59% |
| Zero-step bins | 64.5% | 58.9% | 58.3% |
| Daily steps, median (coverage differs, see note) | 9,037 | 7,801 | 6,702 |

**Daily steps are not like-for-like.** Real values use near-complete days (at least 130 ten-minute bins) from the few ambulatory days recorded before the lab night. Synthetic values cover every local day of the 7-day window, including partial first and last days, which lowers the median. Real values come from the datasets above, not from the population. The updated generator's between-subject spread is
5.8 because 10 users are a small sample; the configured population value is wider.

## Heart-rate sampling bias

![Heart-rate mean by estimator](../docs/images/hr-sampling-bias.svg)

Workouts are sampled about every 5 s, rest every few minutes, so a naive mean over readings over-weights workouts. The
simulated true mean (the generator's heart rate over every worn minute) exists only because the data is synthetic. The
minute-bucketed mean, which the queries use, averages readings within each minute first.

| Generator (small profile, seed 42) | Naive mean | Minute-bucketed | Simulated true mean | Readings per minute, workout / rest |
|---|---|---|---|---|
| Original | 85.4 bpm | 74.8 bpm | 74.4 bpm | 11.3 / 1.1 |
| Updated | 100.2 bpm | 81.7 bpm | 77.7 bpm | 11.4 / 1.0 (only about 1 rest minute in 5 has a reading) |

With the original 60-s background almost every worn minute had a reading, so minute buckets were close to the true mean.
With sparse background sampling, minutes without a reading are skipped and workout minutes keep full weight, so the
minute-bucketed mean is still about 4 bpm high. On the live demonstration data (query `q5`, all users) the same pattern
appears in the weekly means:

| Week | Original: naive / minute-bucketed | Updated: naive / minute-bucketed |
|---|---|---|
| 2026-11-23 | 86.81 / 75.13 bpm | 103.10 / 83.00 bpm |
| 2026-11-30 (partial) | 92.28 / 75.77 bpm | 108.55 / 83.97 bpm |

The minute-bucketed mean reduces the sampling effect and is not time-weighted or clinically validated. Other contributors
to the naive difference were not isolated. Time-weighted estimation, bounded interpolation and explicit missing-data
handling are possible improvements and are not implemented.

## Limitations and remaining discrepancies

- **Not used to change the generator:** the polysomnography awakening count (the target is consumer staging), the lab
  night's continuous sampling, N3 heart rate above N2 in real data (cause unknown), and PAMAP2 absolute heart rates
  (chest strap, young sample, scripted bouts).
- **Remaining gaps:** awakenings and WASO stay below polysomnography by design; daily steps are slightly below the real
  median and inside the 5,000-10,000 literature band; real dense bursts at rest are not modelled.
- **Not evaluable:** the items in the third column above, including everything about time zones and delivery.
- **Consequence for analysis:** sparse background sampling widens the bias of minute-bucketed heart-rate averages
  (see the README).

## Reproduce

```bash
# Data (once, into the gitignored data/ directory, not committed). Expected layout:
#   data/physionet-sleep-accel/{heart_rate,steps,labels}/   files from https://physionet.org/files/sleep-accel/1.0.0/
#                                                           (verify with its SHA256SUMS.txt)
#   data/pamap2/extracted/PAMAP2_Dataset/Protocol/*.dat     unzip PAMAP2_Dataset.zip from
#                                                           https://archive.ics.uci.edu/dataset/231/pamap2+physical+activity+monitoring
# The generator sample is 15 MB and the pre-update sample 35 MB; both stay uncommitted (*.jsonl is gitignored).
# Updated generator (the original is the Step 2-6 commits' generator/ directory)
docker run --rm -v "$PWD/generator":/app:ro -w /app python:3.13.18-slim \
  python main.py --profile small --seed 42 --end-date 2026-10-26 > analysis/synthetic-sample.jsonl
docker run --rm -v "$PWD/data":/data:ro -v "$PWD/analysis":/analysis python:3.13.18-slim \
  python -I /analysis/compare_datasets.py --data-dir /data --synthetic /analysis/synthetic-sample.jsonl --output /analysis/results.json
```

Charts: `python3 scripts/make_charts.py` (reads the JSON files above).

## References

Checked against PubMed on 2026-12-01 unless stated.

| Used for | Reference | Consultation |
|---|---|---|
| Maximum heart rate, 208 − 0.7 × age | Tanaka H, Monahan KD, Seals DR. *J Am Coll Cardiol* 2001;37(1):153-6. PMID 11153730 | Abstract checked; contains the formula |
| Heart-rate reserve | Karvonen MJ, Kentala E, Mustala O. *Ann Med Exp Biol Fenn* 1957;35(3):307-15. PMID 13470504 | Citation checked, no abstract. The 65% intensity is a simulation assumption |
| Sleep duration 7-9 h for adults | Hirshkowitz M et al. *Sleep Health* 2015;1(1):40-43. PMID 29073412 | Abstract checked. The generator's 6.5-8.5 h is slightly lower |
| Daily step bands | Tudor-Locke C, Bassett DR Jr. *Sports Med* 2004;34(1):1-8. PMID 14715035 | Abstract checked (5,000 sedentary index, 10,000 steps/day) |
| Walking cadence, about 100 steps/min | Tudor-Locke C et al. *Br J Sports Med* 2018;52(12):776-788. PMID 29858465 | Abstract checked ("heuristic" threshold) |
| Dataset: PhysioNet sleep-accel | Walch O, Huang Y, Forger D, Goldstein C. *Sleep* 2019;42(12). PMID 31579900 | Dataset paper, cited as given on the dataset page; not re-checked |
| Dataset: PAMAP2 | Reiss A, Stricker D. "Introducing a new benchmarked dataset for activity monitoring", ISWC 2012 | Dataset paper, not re-checked |
| Sleep scoring, 30-s epochs | Berry RB et al. *AASM Manual for the Scoring of Sleep and Associated Events* | Book, not directly consulted. The 30-s epochs were observed in the PhysioNet files |
| Sleep cycle structure and stage shares | Carskadon MA, Dement WC. "Normal Human Sleep: An Overview", *Principles and Practice of Sleep Medicine* | Book chapter, not directly consulted. Stage shares were compared empirically above |
