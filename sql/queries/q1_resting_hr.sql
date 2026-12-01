-- Q1: average resting heart rate per local day for one user.
-- Params: :user, :from, :to (local dates, inclusive).
-- Resting HR here = minute-bucketed mean of readings the device labelled 'rest'
-- (average within each minute, then across minutes).
WITH rest_minutes AS (
  SELECT local_date, minute_utc, avg(bpm) AS bpm, count(*) AS readings
  FROM lake.health.hr_readings
  WHERE user_id = :user
    AND activity_context = 'rest'
    AND event_time >= CAST(:from AS TIMESTAMP) - INTERVAL 14 HOURS   -- pruning (offset limits)
    AND event_time <  CAST(:to AS TIMESTAMP) + INTERVAL 36 HOURS
    AND local_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)  -- exact
  GROUP BY local_date, minute_utc
)
SELECT local_date,
       round(avg(bpm), 2) AS resting_hr_bpm,
       count(*)           AS minutes,
       sum(readings)      AS readings
FROM rest_minutes
GROUP BY local_date
ORDER BY local_date
