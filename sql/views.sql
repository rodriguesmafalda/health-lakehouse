-- Analytical views: row-level semantics on top of the stored tables. No data is duplicated.
-- Applied by ingestion after schema.sql (CREATE OR REPLACE, idempotent). The column comments
-- are the semantic reference for queries, the HTTP API and the natural-language layer.
--
-- Conventions:
--   * Stored timestamps are UTC. local_* columns = UTC + utc_offset_minutes recorded on the event.
--   * Filters on derived columns (local_date, night_date) do not prune Iceberg partitions.
--     Filter on the raw UTC timestamp as well: for local dates [from, to], use
--     ts >= from - 14 hours AND ts < to + 36 hours (offset limits), then local_date BETWEEN from AND to.
--   * Heart rate is sampled irregularly: every few seconds during workouts, every few minutes
--     otherwise. Average per minute first (minute_utc), then across minutes, so dense workout
--     sampling does not dominate. This minute-bucketed mean reduces the sampling bias but does
--     not remove it: minutes without a reading are skipped, and most rest and sleep minutes have
--     none, so workouts are still over-represented. It is not a time-weighted mean and not
--     clinical ground truth.
--   * Missing is not zero. step_count = 0 is an observed zero. Time with no step interval or
--     heart-rate reading is unobserved (device off, not worn or not synced cannot be told apart).
--   * A sleep night (night_date) is the local date of session start - 12 hours, assuming
--     conventional overnight sleep. Sessions reflect segments observed so far.
--   * Observed coverage counts minutes with any observation. Percentages are relative to a
--     nominal 24-hour day and can exceed 100 on a 25-hour DST day.
--   * No semicolons inside comments or strings: statements are split on them.

CREATE OR REPLACE VIEW lake.health.hr_readings (
  user_id             COMMENT 'synthetic user id, e.g. user-0001',
  event_time          COMMENT 'UTC instant of the reading (partition column, filter on it for pruning)',
  utc_offset_minutes  COMMENT 'local UTC offset when recorded',
  local_time          COMMENT 'local wall-clock time of the reading',
  local_date          COMMENT 'local calendar date of the reading',
  minute_utc          COMMENT 'UTC minute bucket (aligned with local minutes), used for minute-bucketed averages',
  bpm                 COMMENT 'heart rate in beats per minute',
  activity_context    COMMENT 'device label: sleep | rest | walk | workout. Workouts are sampled every few seconds, other contexts every few minutes'
) COMMENT 'One heart-rate reading per row. Irregular, sparse outside workouts: average per minute first, then across minutes. This reduces but does not remove the over-weighting of workouts (minutes without readings are skipped).'
AS SELECT
  user_id,
  event_time,
  utc_offset_minutes,
  timestampadd(MINUTE, utc_offset_minutes, event_time),
  to_date(timestampadd(MINUTE, utc_offset_minutes, event_time)),
  date_trunc('MINUTE', event_time),
  bpm,
  activity_context
FROM lake.health.heart_rate;

CREATE OR REPLACE VIEW lake.health.steps_intervals (
  user_id             COMMENT 'synthetic user id',
  interval_start      COMMENT 'UTC start, inclusive (partition column, filter on it for pruning)',
  interval_end        COMMENT 'UTC end, exclusive. Intervals last at most 10 minutes',
  utc_offset_minutes  COMMENT 'local UTC offset at interval_start',
  local_date          COMMENT 'local calendar date. Exact: intervals never cross local midnight',
  duration_s          COMMENT 'interval length in seconds',
  step_count          COMMENT 'steps in the interval. 0 is an observed zero. Time without any interval is unobserved'
) COMMENT 'One step-count interval per row. Contiguous while the device is worn, including zero-step intervals.'
AS SELECT
  user_id,
  interval_start,
  interval_end,
  utc_offset_minutes,
  to_date(timestampadd(MINUTE, utc_offset_minutes, interval_start)),
  (unix_micros(interval_end) - unix_micros(interval_start)) / 1e6,
  step_count
FROM lake.health.steps;

CREATE OR REPLACE VIEW lake.health.sleep_segments (
  user_id             COMMENT 'synthetic user id',
  session_id          COMMENT 'sleep session (one night) this segment belongs to',
  stage_start         COMMENT 'UTC start, inclusive',
  stage_end           COMMENT 'UTC end, exclusive',
  utc_offset_minutes  COMMENT 'local UTC offset at stage_start',
  local_start         COMMENT 'local wall-clock start',
  stage               COMMENT 'wake | n1 | n2 | n3 | rem (n3 = deep sleep)',
  duration_s          COMMENT 'segment length in seconds'
) COMMENT 'One contiguous sleep-stage segment per row.'
AS SELECT
  user_id,
  session_id,
  stage_start,
  stage_end,
  utc_offset_minutes,
  timestampadd(MINUTE, utc_offset_minutes, stage_start),
  stage,
  (unix_micros(stage_end) - unix_micros(stage_start)) / 1e6
FROM lake.health.sleep_stages;

CREATE OR REPLACE VIEW lake.health.sleep_sessions (
  user_id             COMMENT 'synthetic user id',
  session_id          COMMENT 'sleep session id',
  night_date          COMMENT 'local date of (session start - 12 hours): sleep starting 23:30 Oct 3 or 01:30 Oct 4 is the night of Oct 3. Assumes conventional overnight sleep',
  session_start       COMMENT 'UTC start of the first segment (time in bed)',
  session_end         COMMENT 'UTC end of the last observed segment',
  time_in_bed_min     COMMENT 'minutes of all observed segments',
  sleep_onset         COMMENT 'UTC start of the first non-wake segment. NULL if the session has no sleep',
  total_sleep_min     COMMENT 'minutes in n1, n2, n3 or rem',
  n1_min              COMMENT 'minutes in n1',
  n2_min              COMMENT 'minutes in n2',
  n3_min              COMMENT 'minutes in n3 (deep sleep)',
  rem_min             COMMENT 'minutes in rem',
  waso_min            COMMENT 'wake after sleep onset: wake minutes after onset and before the last sleep segment ends',
  awakenings          COMMENT 'number of wake segments after onset and before the last sleep segment ends',
  segments            COMMENT 'number of observed segments',
  sleep_efficiency    COMMENT 'total_sleep_min / time_in_bed_min, between 0 and 1'
) COMMENT 'One row per sleep session, from the segments observed so far. May be incomplete while ingestion catches up.'
AS WITH timed_segments AS (
  SELECT *, (unix_micros(stage_end) - unix_micros(stage_start)) / 6e7 AS minutes
  FROM lake.health.sleep_stages
), session_bounds AS (
  SELECT session_id,
         min(CASE WHEN stage <> 'wake' THEN stage_start END) AS onset,
         max(CASE WHEN stage <> 'wake' THEN stage_end END) AS last_sleep_end
  FROM timed_segments GROUP BY session_id
)
SELECT
  segment.user_id,
  segment.session_id,
  to_date(timestampadd(MINUTE, min_by(segment.utc_offset_minutes, segment.stage_start), min(segment.stage_start))
          - INTERVAL 12 HOURS),
  min(segment.stage_start),
  max(segment.stage_end),
  sum(segment.minutes),
  bounds.onset,
  sum(CASE WHEN segment.stage <> 'wake' THEN segment.minutes ELSE 0 END),
  sum(CASE WHEN segment.stage = 'n1' THEN segment.minutes ELSE 0 END),
  sum(CASE WHEN segment.stage = 'n2' THEN segment.minutes ELSE 0 END),
  sum(CASE WHEN segment.stage = 'n3' THEN segment.minutes ELSE 0 END),
  sum(CASE WHEN segment.stage = 'rem' THEN segment.minutes ELSE 0 END),
  sum(CASE WHEN segment.stage = 'wake' AND segment.stage_start >= bounds.onset
            AND segment.stage_end <= bounds.last_sleep_end THEN segment.minutes ELSE 0 END),
  count(CASE WHEN segment.stage = 'wake' AND segment.stage_start >= bounds.onset
              AND segment.stage_end <= bounds.last_sleep_end THEN 1 END),
  count(*),
  sum(CASE WHEN segment.stage <> 'wake' THEN segment.minutes ELSE 0 END) / sum(segment.minutes)
FROM timed_segments segment JOIN session_bounds bounds ON segment.session_id = bounds.session_id
GROUP BY segment.user_id, segment.session_id, bounds.onset, bounds.last_sleep_end;
