-- Q4: users with the most disrupted sleep between two nights.
-- Params: :from, :to (night dates, inclusive), :min_nights (users with fewer recorded nights are not ranked).
-- Disruption = average awakenings per night, then average wake after sleep onset (WASO).
WITH user_nights AS (
  SELECT user_id,
         count(*)              AS nights,
         avg(awakenings)       AS avg_awakenings,
         avg(waso_min)         AS avg_waso_min,
         avg(total_sleep_min)  AS avg_total_sleep_min,
         avg(sleep_efficiency) AS avg_efficiency
  FROM lake.health.sleep_sessions
  WHERE night_date BETWEEN CAST(:from AS DATE) AND CAST(:to AS DATE)
  GROUP BY user_id
)
SELECT rank() OVER (ORDER BY avg_awakenings DESC, avg_waso_min DESC) AS disruption_rank,
       user_id, nights,
       round(avg_awakenings, 2)      AS avg_awakenings,
       round(avg_waso_min, 1)        AS avg_waso_min,
       round(avg_total_sleep_min, 1) AS avg_total_sleep_min,
       round(avg_efficiency, 3)      AS avg_efficiency
FROM user_nights
WHERE nights >= :min_nights
ORDER BY disruption_rank, user_id
