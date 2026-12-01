-- Q5: heart rate per local week and activity context, naive vs minute-bucketed mean.
-- Params: :from, :to (local dates, inclusive), :user (optional, NULL = all users).
-- The 'all' row is computed from its own minute buckets: a minute with readings in two
-- contexts counts once overall (and once in each context row).
WITH readings_in_range AS (
  SELECT user_id, CAST(date_trunc('WEEK', local_date) AS DATE) AS week, minute_utc, activity_context, bpm
  FROM lake.health.hr_readings
  WHERE (:user IS NULL OR user_id = :user)
    AND event_time >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND event_time <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
), by_context AS (
  SELECT week, activity_context AS context, user_id, minute_utc,
         avg(bpm) AS bpm, sum(bpm) AS bpm_sum, count(*) AS reading_count
  FROM readings_in_range GROUP BY week, activity_context, user_id, minute_utc
), overall AS (
  SELECT week, 'all' AS context, user_id, minute_utc,
         avg(bpm) AS bpm, sum(bpm) AS bpm_sum, count(*) AS reading_count
  FROM readings_in_range GROUP BY week, user_id, minute_utc
)
SELECT week, context,
       round(sum(bpm_sum) / sum(reading_count), 2) AS naive_mean_bpm,
       round(avg(bpm), 2)                          AS minute_mean_bpm,
       sum(reading_count)                          AS readings,
       count(*)                                    AS minutes,
       round(sum(reading_count) / count(*), 2)     AS readings_per_minute
FROM (SELECT * FROM by_context UNION ALL SELECT * FROM overall) buckets
GROUP BY week, context
ORDER BY week, CASE context WHEN 'all' THEN 1 ELSE 0 END, context
