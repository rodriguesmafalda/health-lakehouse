# Real-data check of the synthetic generator

Exploratory comparison of the generator (small profile, seed 42, local dates 2026-10-20..26)
against two public datasets, done twice: first on the original generator, then again after a
targeted update informed by the first comparison. Analysis: [eda.py](eda.py) (standard library,
Python 3.13). Aggregate output: [results-original-generator.json](results-original-generator.json)
and [results.json](results.json) (updated generator). Raw data is downloaded to the gitignored
`data/` directory and never committed. No individual records appear here.

**What this is not.** It is not a calibration, a validation of clinical accuracy, or evidence of
population representativeness. Both datasets are small convenience samples recorded with
specific devices and protocols.

## Datasets

| Dataset | Licence | What was used | Limits relevant here |
|---|---|---|---|
| PhysioNet sleep-accel 1.0.0 (Walch et al., *Sleep* 2019;42(12), PMID 31579900) | ODC-BY 1.0 | `heart_rate/`, `steps/`, `labels/` for all 31 subjects (93 files, SHA-256 verified). Motion files not used. | Apple Watch optical heart rate. One in-lab polysomnography night per subject (8 h opportunity), scored in 30-s epochs (verified in the files; labels include the old stage 4, merged into N3). A few days of ambulatory heart rate and steps before the night, **without activity labels or clock time**. Small sample, sleep-lab population. |
| PAMAP2 Physical Activity Monitoring (Reiss & Stricker 2012) | CC BY 4.0 (UCI). The readme also says "freely available for academic research". | `Protocol/subject101..109.dat`: heart rate (column 3) per activity ID, with transient activity 0 discarded as documented | **Chest-strap** heart-rate monitor at about 9 Hz, not a wrist device. 9 subjects (8 male, aged 27 ± 3). About 3 minutes per scripted activity, so values mix the ramp-up with the steady state. Some activities are missing for some subjects. |

## Comparison with the original generator

"Synthetic" is the original generator's output with duplicate uploads removed. Heart-rate
statistics are per reading unless stated.

| Metric | Real dataset / subset | Real | Synthetic | Difference | Interpretation | Recommendation |
|---|---|---|---|---|---|---|
| Heart rate asleep | PhysioNet, scored sleep epochs | median 62 bpm (p10 50, p90 76) | 60 (54, 67) | Centre similar, synthetic range about half as wide | Level **supported**, spread too narrow | Widen between-user variation (next row) |
| Between-subject SD of sleep HR | PhysioNet, per-subject medians | 9.7 bpm (range 48-90) | 4.3 bpm | Synthetic population too homogeneous | `resting_hr ~ N(64, 6)` clamped to 50-80 is too narrow | Resting HR SD ~9, clamp ~45-95 |
| Within-subject SD of sleep HR | PhysioNet | 4.9 bpm | 3.2 bpm | Slightly low | Noise or drift too small | Small increase in per-minute noise |
| Stage HR minus N2 (within subject) | PhysioNet, per-subject stage medians | wake +2, N1 0, N3 +1.5, REM +2 | wake +10, N1 +3, N3 −2, REM +3 | Synthetic exaggerates stage effects. "N3 lowest" is **not observed**. | Stage offsets are **contradicted** for this device and setting (optical HR, 30-s epochs; sensor lag is one possible, unverified explanation) | Wake about +3, other stages 0 to +2 |
| HR sampling interval during the night | PhysioNet, in-lab night | median 5 s, CV 1.66 | 61 s, CV 0.36 | About 12× denser in the real data | The lab night appears to use continuous measurement. **Not comparable** with free-living background sampling. | No change. Document. |
| HR sampling interval, ambulatory | PhysioNet, days before the night (unlabelled) | median 6 s, but p75 221 s and p90 388 s (bimodal: dense bursts plus background readings every ~4-7 min) | rest 61 s, walk 31 s, workout 5 s | Real background is sparser. Dense bursts match the workout interval. | Workout density **supported**. A 60-s background is **contradicted** for this device. | Rest and sleep background ~300 s (wide jitter). Keep workout ~5 s. This reduces volume and widens the naive-vs-minute-bucketed gap. |
| Gaps over 1 h, ambulatory | PhysioNet | 221 across 31 subjects (a few days each) | Charging 30-90 min/day plus some unworn nights | Similar order of magnitude | Causes are **unknown** (off-wrist, charging, sampling schedule, end of recording). Not all are non-wear. | No change. Keep coverage wording as "unobserved". |
| Gaps over 5 min during the night | PhysioNet | 0 per night (median and p90) | 0 | Consistent | Lab setting with a worn device | None |
| Step bin length | PhysioNet steps | **100% exactly 600 s** | Uniform 60-600 s | **Contradicted** | This export uses fixed 10-minute bins | Fixed 10-minute bins aligned to the local clock (still within one local day) |
| Zero-step bins | PhysioNet | 64.5% | 58.9% | Similar | Explicit zeros are **supported** by this export | None |
| Steps per non-zero 10-minute bin | PhysioNet | median 82, p90 505 | median 28, p90 989 (normalised to 10 min) | Synthetic has many tiny "fidget" bins and saturated walking bins. The real data is more mid-range. | Walking bouts too long and steady, incidental steps too small | Fewer, larger incidental counts. Shorter or partial walking bouts. |
| Daily steps | PhysioNet, near-complete relative days (≥ 130 bins) | median 9,037 (p10 2,834, p90 21,797) | median 7,801 (all local days, partial days included) | Centre comparable, real spread wider | Broadly **supported** | Optional: wider activity-level spread |
| Stage shares of sleep time | PhysioNet | N1 7.5%, N2 53%, N3 15%, REM 24% | N1 2%, N2 59%, N3 16%, REM 22% | N1 too low, N2 slightly high | N3 and REM **supported**, N1 **contradicted** | N1 ~5-8% |
| Wake share of time in bed | PhysioNet | 9.1% | 4.0% | Too little wake | Linked to the next row | See awakenings |
| Awakenings per night (wake bouts after onset) | PhysioNet, 30-s scoring | median 12 (p10 6, p90 27) | 1 (p90 2) | **Strongly contradicted** | 30-s scoring counts brief wakes; consumer wearables may report fewer (possible explanation, not verified here). The synthetic night is far too consolidated for polysomnography-like data. | Add frequent brief wake bouts (0.5-2 min). First decide whether the target is polysomnography-like or consumer-wearable-like staging. |
| WASO | PhysioNet | median 16.5 min (p90 41.5) | 3.5 (12.5) | Low | Same cause | Same |
| Stage bout duration | PhysioNet | median N2 3 min (p90 18), N3 6 (28), REM 6.5 (30), wake 0.5 | N2 26, N3 21, REM 21.5, wake 6.5 | Synthetic bouts are 4-7× longer | The cycle template writes one block per stage | Fragment stages within cycles (e.g. a small Markov step per epoch) |
| Stage transitions | PhysioNet | N2→N1 43%, N2→wake 23%, N2→N3 18%, N2→REM 16%; REM→N1 44%, →wake 31%, →N2 25%; wake→N1 79% | N2→N3 42%, N2→REM 58% (never back to N1 or wake); REM→N1 69%, →wake 31%; wake→N1 100% | Deterministic cycle, no backward transitions | **Contradicted** | Same as above |
| Sleep onset latency | PhysioNet | median 10.5 min (5-25) | 13 (7.5-18.5) | Close | **Supported** | None |
| REM latency (from onset) | PhysioNet | median 88.5 min (p10 54, p90 199) | 84.5 (71-96) | Centre close, real much wider | Centre **supported**, variability too low | Wider cycle-length variation |
| HR rise over lying | PAMAP2, per-subject medians | sitting +5.5, standing +14.5, walking +39, cycling +55, running +87, rope jumping +91 | rest = resting +5, walk = resting +25 (observed +20 over rest) | Synthetic walking HR is low relative to this protocol | Protocol walking is brisk, the sample young, the monitor a chest strap. Direction **supported**, walking magnitude low. | Walk offset ~+30 over resting |
| Workout HR by type | PAMAP2 | median cycling 125, running 166, rope jumping 166 bpm | 141 for every workout type (cycling, running, strength) | No differentiation by type | One intensity for all types is **contradicted** | Type-specific intensity (e.g. cycling ~50-55% of HR reserve, running ~75-80%). Strength cannot be evaluated. |
| Between-subject SD by activity | PAMAP2 | walking 9, cycling 5, running 21 bpm | walk 4.4, workout 7.0 | Synthetic too homogeneous | Same as resting HR | Wider individual baselines and intensities |
| Within-subject SD by activity | PAMAP2 (3-min bouts) | walking 3.1, cycling 6.4, running 19 bpm | walk 3.5, workout 4.4 | Running ramp much larger in the real data | The synthetic heart rate reaches its target in 2-3 minutes | Slower ramp for intense workouts (optional) |

## Summary (original generator)

**Supported** by these datasets:

- heart rate during sleep (central level)
- sleep onset latency
- N3 and REM shares
- REM latency (central value)
- explicit zero-step bins
- daily-step central level
- dense sampling during exercise
- heart rate rising with activity intensity

**Contradicted:**

- sleep-stage heart-rate offsets
- sleep fragmentation: awakenings, WASO, bout lengths, transitions, N1 share
- step-bin length (fixed 10 minutes in the real data)
- background heart-rate sampling (~4-7 min in the real data, not 60 s)
- one workout intensity for all workout types
- between-person variability (too low throughout)

**Cannot be evaluated** with these datasets:

- time zones, daylight saving and local midnight (PhysioNet has no clock time)
- delivery delays, outages and duplicate uploads
- multi-night variation (one night per subject)
- workout frequency and timing in free living, and strength workouts
- correctness of `activity_context` labels (the ambulatory data is unlabelled)
- free-living resting heart rate
- older or clinical populations

## Literature references (verified 2026-12-01 against PubMed)

| Used for | Reference | Status |
|---|---|---|
| Max HR = 208 − 0.7 × age | Tanaka H, Monahan KD, Seals DR. *J Am Coll Cardiol* 2001;37(1):153-6. PMID 11153730 | Verified, formula in the abstract |
| Heart-rate reserve | Karvonen MJ, Kentala E, Mustala O. *Ann Med Exp Biol Fenn* 1957;35(3):307-15. PMID 13470504 | Citation verified (no abstract). The 65% intensity is an engineering assumption. |
| Sleep need 7-9 h (adults) | Hirshkowitz M et al. *Sleep Health* 2015;1(1):40-43. PMID 29073412 | Verified ("7 to 9 hours for young adults and adults"). The generator's 6.5-8.5 h is slightly lower. |
| Step bands | Tudor-Locke C, Bassett DR Jr. *Sports Med* 2004;34(1):1-8. PMID 14715035 | Verified (5,000 sedentary index, 10,000 steps/day) |
| Walking cadence ~100 steps/min | Tudor-Locke C et al. *Br J Sports Med* 2018;52(12):776-788. PMID 29858465 | Verified ("100 steps/min ... heuristic") |
| 30-s epochs, stage labels | Berry RB et al. *AASM Manual for the Scoring of Sleep and Associated Events* | Book, not verified here. The 30-s epochs are **observed** in the PhysioNet files. |
| Cycle structure, stage shares | Carskadon MA, Dement WC, "Normal Human Sleep: An Overview", *Principles and Practice of Sleep Medicine* | Book chapter, not verified here. Stage shares now **checked empirically** (table above). |

## Generator update and second comparison

**Objective of the update:** synthetic *consumer-wearable* data, informed by these observations,
not a reproduction of a polysomnography study or of these small samples. Values were set once
from the observations and rounded to defensible engineering choices; there was one correction
round (the first fragmentation setting gave 19 awakenings per night, more than polysomnography,
and was reduced). Nothing was fitted.

Kinds of evidence used below: **E** = empirical observation in these datasets,
**D** = device- or protocol-specific characteristic of a dataset, **L** = verified literature,
**S** = simulation assumption.

| Change | Implementation | Basis |
|---|---|---|
| Sleep fragmentation | Each planned N2/N3/REM block is cut into bouts (mean 8-10 min, exponential). Between bouts: brief wake 0.5-2 min (probability 0.1 + 0.2 × sleep_disruption, then N1 with p 0.6), or brief N1 0.5-1 min (p 0.5), otherwise the stage continues. Cycle length 90 ± 18 min (65-130). N3 early, REM late kept. | E (direction), S (values, and the assumption that consumer staging reports fewer arousals than 30-s PSG scoring) |
| Background heart-rate sampling | Per-user mean interval 180-420 s outside workouts, walking at half that, workouts 5 s. Each gap × 0.25-1.75. Starting a workout starts dense sampling immediately. 5% dropped readings and non-wear unchanged. | E (PhysioNet ambulatory background ~4-7 min), S (per-user spread, walking, jitter). The dense unlabelled bursts are **not** assumed to be exercise. |
| Step intervals | Per-user device behaviour: `fixed_10min` (local-clock 10-min bins) or `variable` (1-10 min, split on activity change). Both still split at non-wear, local midnight and the generation-unit boundary, and keep explicit zeros. | D (PhysioNet export is 100% 10-min bins; not assumed for all devices), S (the mix) |
| Walking and incidental steps | Walking bouts shorter and more numerous (lognormal, median 6 min, 2-30), cadence per bout 70-125 steps/min. Incidental steps 4-40 per minute in 10% of rest minutes. | E (fewer tiny and saturated 10-min bins), L (~100 steps/min), S |
| Workout intensity | Fraction of heart-rate reserve by type: cycling 0.55, running 0.75, strength 0.45, times a personal effort factor N(1, 0.07) clamped 0.85-1.15. | E (PAMAP2 relative order cycling < running, not its absolute values), L (Karvonen, Tanaka), S (strength) |
| Walking heart rate | resting + 32 (was + 25) | E (PAMAP2 walking well above sitting; its brisk protocol and young sample suggest a smaller free-living offset), S |
| Individual variability | Resting HR N(64, 9) clamped 45-95 (was N(64, 6), 50-80). Daily offset N(0, 2) bpm. Per-minute noise SD 1.5 (was 1.0). | E (between-subject SD ~10 in PhysioNet), S |
| Sleep-stage HR offsets | wake +3, N1 +1, N2 0, N3 0, REM +2 over the sleeping baseline (was wake +8 ... N3 −3) | E (optical wrist HR in PhysioNet). Possible explanations for the small offsets (sensor lag, 30-s epochs) are not verified. |

### Before and after

| Metric | Real (subset) | Original synthetic | Updated synthetic | Interpretation | Remaining discrepancy and why it stays |
|---|---|---|---|---|---|
| Awakenings per night | PhysioNet PSG: median 12 (6-27) | 1 (p90 2) | 8 (4-15) | Fragmented nights | Kept below PSG on purpose: the target is consumer-wearable staging, which may report fewer brief arousals than 30-s PSG scoring (assumption, S; not verified with these datasets) |
| WASO | 16.5 min (p90 41.5) | 3.5 (12.5) | 12 (30) | Close | Same reason |
| N1 share of sleep | 7.5% | 2% | 7.2% | Matches | |
| N2 share | 53% | 59% | 56% | Closer | |
| N3 / REM share | 15% / 24% | 16% / 22% | 17% / 20% | Still in range | REM slightly lower: later cycles are often cut short by waking (S) |
| Stage bout median (N2 / N3 / REM) | 3 / 6 / 6.5 min | 26 / 21 / 21.5 | 6.5 / 7 / 7 | 3-4× shorter than before | Longer than PSG N2 bouts on purpose (same assumption, S) |
| N2 → N1 or wake | 43% / 23% | 0% / 0% | 51% / 20% | Backward transitions now present | |
| Wake → N1 | 79% | 100% | 67% | Close | Some brief wakes return straight to the interrupted stage (S) |
| REM latency | 88.5 min (54-199) | 84.5 (71-96) | 92 (66-116) | Wider | The long real tail (skipped first REM) is not modelled |
| Sleep onset latency | 10.5 min | 13 | 13 | Unchanged | |
| Stage HR minus N2 | wake +2, N1 0, N3 +1.5, REM +2 | +10, +3, −2, +3 | +3.5, +1, 0, +1.5 | Small offsets, N3 no longer lowest | Real N3 is slightly *above* N2. Not copied: cause unknown (sensor lag is one possible explanation) |
| Sleep HR level | median 62 (50-76) | 60 (54-67) | 65 (57-74) | Wider | Higher centre comes from this 10-user sample (resting HR 66-84, see below), not the parameters |
| Between-subject SD of sleep HR | 9.7 bpm | 4.3 | 5.8 | Wider | Population resting-HR SD is 9.4 (50 users) and 8.8 (100 users). The 10-user demo sample draws a narrow 6.1 by chance. |
| Within-subject SD of sleep HR | 4.9 | 3.2 | 3.0 | Unchanged | Within-night sampling now sparse, so fewer, more independent readings; acceptable |
| HR sampling interval, rest | ambulatory p75 221 s, p90 388 s | median 61 s | median 266 s (p10 104, p90 503) | Matches the background regime | Real dense bursts at rest are not modelled (cause unknown) |
| HR sampling interval, workout | dense bursts ~5-6 s | 5 s | 5 s | Unchanged | |
| HR sampling interval, sleep | PSG night: median 5 s | 61 s | 267 s | Now sparser than the lab night | Lab-night sampling is protocol-specific (D), not free-living |
| Gaps over 5 min during the night | 0 (lab) | 0 | median 40 per night | Consequence of sparse sampling | Expected for free-living background sampling (D) |
| Workout HR by type | PAMAP2 cycling 125, running 166 bpm | 141 for all | cycling 123-144 (4 users), running 153 (1 user), strength 114-117 (3 users) | Differentiated by type | Absolute values not copied (chest strap, young sample). One runner in this sample. |
| Walking HR over resting | PAMAP2 +39 over lying | +20 over rest | +26 over rest | Moderate increase | Free-living walking is slower than the protocol (S) |
| Step bin length | 100% 600 s | uniform 60-600 s | 59% of bins 600 s, rest 60-540 s | Mixed devices | Fixed bins are one device's export format (D) |
| Zero-step bins | 64.5% | 58.9% | 58.3% | Unchanged | |
| Steps per non-zero 10-min bin | median 82, p90 505 | 28, 989 | 40, 530 | Fewer tiny and saturated bins | Real median higher: free-living walking in short bursts (E); not tuned further |
| Daily steps | median 9,037 | 7,801 | 6,702 | Slightly lower | Inside the literature band (5k-10k, L). Partial first/last days lower the median. |

### Not used to change the generator

- Polysomnography awakening count (target is consumer staging), the lab night's continuous
  sampling, and N3 heart rate being above N2 (cause unknown; a sensor or protocol effect is
  one possible explanation).
- PAMAP2 absolute heart rates (chest strap, young male sample, 3-minute scripted bouts).
- Anything not evaluable (time zones, delivery, multi-night variation, free-living workouts,
  activity labels, populations).

## Reproduce

```bash
# Data (once, into the gitignored data/ directory): PhysioNet heart_rate/steps/labels files
# from https://physionet.org/files/sleep-accel/1.0.0/ (check SHA256SUMS.txt) and the UCI PAMAP2 zip.
# Updated generator (the original is the Step 2-6 commits' generator/ directory)
docker run --rm -v "$PWD/generator":/app:ro -w /app python:3.13.18-slim \
  python main.py --profile small --seed 42 --end-date 2026-10-26 > analysis/synthetic-sample.jsonl
docker run --rm -v "$PWD/data":/data:ro -v "$PWD/analysis":/analysis python:3.13.18-slim \
  python -I /analysis/eda.py --data-dir /data --synthetic /analysis/synthetic-sample.jsonl --output /analysis/results.json
```
