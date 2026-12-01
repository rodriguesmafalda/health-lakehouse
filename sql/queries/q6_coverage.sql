-- Q6: observed data coverage per user and local day.
-- Params: :from, :to (local dates, inclusive).
-- Population: users with at least one heart-rate or step observation in the range. Without a
-- users table, users with no observations at all in the range cannot be listed.
-- A minute counts as observed if it has a heart-rate reading or is covered by a step interval.
-- Union of minute buckets: no double counting across metrics or overlapping intervals.
-- Coverage is observation, not device state: gaps may be device off, not worn, or not synced.
-- coverage_pct_of_24h is relative to a nominal 24-hour day (can exceed 100 on a 25-hour DST day).
WITH requested_days AS (
  SELECT explode(sequence(CAST(:from AS DATE), CAST(:to AS DATE))) AS local_date
), hr_minute_buckets AS (
  SELECT DISTINCT user_id, local_date, minute_utc
  FROM lake.health.hr_readings
  WHERE event_time >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND event_time <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
), step_minute_buckets AS (
  SELECT DISTINCT user_id, local_date, minute_utc
  FROM lake.health.steps_intervals
  LATERAL VIEW explode(sequence(date_trunc('MINUTE', interval_start),
                                date_trunc('MINUTE', interval_end - INTERVAL 1 MICROSECOND),
                                INTERVAL 1 MINUTE)) covered AS minute_utc
  WHERE interval_start >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND interval_start <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
), daily_counts AS (
  SELECT user_id, local_date,
         count(DISTINCT CASE WHEN source = 'hr' THEN minute_utc END) AS hr_minutes,
         count(DISTINCT CASE WHEN source = 'steps' THEN minute_utc END) AS steps_minutes,
         count(DISTINCT minute_utc) AS observed_minutes
  FROM (SELECT *, 'hr' AS source FROM hr_minute_buckets
        UNION ALL
        SELECT *, 'steps' AS source FROM step_minute_buckets) observations
  GROUP BY user_id, local_date
), observed_users AS (
  SELECT DISTINCT user_id FROM daily_counts
)
SELECT observed_users.user_id, requested_days.local_date,
       coalesce(daily_counts.hr_minutes, 0)       AS hr_minutes,
       coalesce(daily_counts.steps_minutes, 0)    AS steps_minutes,
       coalesce(daily_counts.observed_minutes, 0) AS observed_minutes,
       round(100 * coalesce(daily_counts.observed_minutes, 0) / 1440, 1) AS coverage_pct_of_24h
FROM observed_users CROSS JOIN requested_days
LEFT JOIN daily_counts
  ON daily_counts.user_id = observed_users.user_id AND daily_counts.local_date = requested_days.local_date
ORDER BY observed_users.user_id, requested_days.local_date
