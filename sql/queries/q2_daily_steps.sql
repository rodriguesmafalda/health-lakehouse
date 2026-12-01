-- Q2: daily steps for one user, one row per requested local day.
-- Params: :user, :from, :to (local dates, inclusive).
-- status: observed | observed_zero (device recorded, no steps) | no_data (no intervals: steps is NULL, not 0).
-- coverage_pct_of_24h is relative to a nominal 24-hour day (can exceed 100 on a 25-hour DST day).
WITH requested_days AS (
  SELECT explode(sequence(CAST(:from AS DATE), CAST(:to AS DATE))) AS local_date
), observed AS (
  SELECT local_date,
         sum(step_count)       AS steps,
         sum(duration_s) / 60  AS observed_minutes,
         count(*)              AS intervals
  FROM lake.health.steps_intervals
  WHERE user_id = :user
    AND interval_start >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS
    AND interval_start <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
  GROUP BY local_date
)
SELECT requested_days.local_date,
       observed.steps,
       round(coalesce(observed.observed_minutes, 0), 1)               AS observed_minutes,
       round(100 * coalesce(observed.observed_minutes, 0) / 1440, 1)  AS coverage_pct_of_24h,
       coalesce(observed.intervals, 0)                                AS intervals,
       CASE WHEN observed.local_date IS NULL THEN 'no_data'
            WHEN observed.steps = 0 THEN 'observed_zero'
            ELSE 'observed' END                                       AS status
FROM requested_days LEFT JOIN observed ON requested_days.local_date = observed.local_date
ORDER BY requested_days.local_date
