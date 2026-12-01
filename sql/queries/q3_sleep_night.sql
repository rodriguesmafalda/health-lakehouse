-- Q3: sleep summary for one user and night.
-- Params: :user, :night (night_date = local date of session start - 12 h).
-- No row = no sleep recorded that night (not zero sleep). Values reflect the segments observed so far.
SELECT user_id, night_date, session_start, session_end,
       round(time_in_bed_min, 1)  AS time_in_bed_min,
       round(total_sleep_min, 1)  AS total_sleep_min,
       round(n1_min, 1) AS n1_min, round(n2_min, 1) AS n2_min,
       round(n3_min, 1) AS n3_min, round(rem_min, 1) AS rem_min,
       round(waso_min, 1)         AS waso_min,
       awakenings,
       round(sleep_efficiency, 3) AS sleep_efficiency
FROM lake.health.sleep_sessions
WHERE user_id = :user AND night_date = CAST(:night AS DATE)
ORDER BY session_start
