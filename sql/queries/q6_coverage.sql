-- Q6: observed data coverage per user and local day.
-- Params: :from, :to (local dates, inclusive).
-- Population: users with at least one heart-rate or step observation in the range. Without a
-- users table, users with no observations at all in the range cannot be listed.
-- A minute counts as observed if it has a heart-rate reading or is covered by a step interval.
-- Union of minute buckets: no double counting across metrics or overlapping intervals.
-- Coverage is observation, not device state: gaps may be device off, not worn, or not synced.
-- coverage_pct_of_24h is relative to a nominal 24-hour day (can exceed 100 on a 25-hour DST day).
WITH days AS (
  SELECT explode(sequence(CAST(:from AS DATE), CAST(:to AS DATE))) AS local_date
), hr AS (
  SELECT DISTINCT user_id, local_date, minute_utc
  FROM lake.health.hr_readings
  WHERE event_time >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND event_time <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
), st AS (
  SELECT DISTINCT user_id, local_date, minute_utc
  FROM lake.health.steps_intervals
  LATERAL VIEW explode(sequence(date_trunc('MINUTE', interval_start),
                                date_trunc('MINUTE', interval_end - INTERVAL 1 MICROSECOND),
                                INTERVAL 1 MINUTE)) m AS minute_utc
  WHERE interval_start >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND interval_start <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
), counts AS (
  SELECT user_id, local_date,
         count(DISTINCT CASE WHEN source = 'hr' THEN minute_utc END) AS hr_minutes,
         count(DISTINCT CASE WHEN source = 'steps' THEN minute_utc END) AS steps_minutes,
         count(DISTINCT minute_utc) AS observed_minutes
  FROM (SELECT *, 'hr' AS source FROM hr UNION ALL SELECT *, 'steps' AS source FROM st) observations
  GROUP BY user_id, local_date
), users AS (
  SELECT DISTINCT user_id FROM counts
)
SELECT u.user_id, d.local_date,
       coalesce(c.hr_minutes, 0)       AS hr_minutes,
       coalesce(c.steps_minutes, 0)    AS steps_minutes,
       coalesce(c.observed_minutes, 0) AS observed_minutes,
       round(100 * coalesce(c.observed_minutes, 0) / 1440, 1) AS coverage_pct_of_24h
FROM users u CROSS JOIN days d
LEFT JOIN counts c ON c.user_id = u.user_id AND c.local_date = d.local_date
ORDER BY u.user_id, d.local_date
