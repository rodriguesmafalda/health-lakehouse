-- Q2b: steps for one user between two instants, with interval overlap and prorating.
-- Params: :user, :start, :end (timestamps, end exclusive).
-- An interval overlaps when interval_start < end AND interval_end > start (touching is not overlap).
-- Steps are prorated by the overlapping fraction, assuming steps are spread uniformly within
-- an interval (at most 10 minutes). steps_prorated is NULL when no interval overlaps (no data).
SELECT count(*)                                      AS intervals,
       round(sum(step_count * overlap_s / duration_s), 1) AS steps_prorated,
       round(coalesce(sum(overlap_s), 0) / 60, 2)    AS observed_minutes
FROM (
  SELECT step_count, duration_s,
         (unix_micros(least(interval_end, CAST(:end AS TIMESTAMP)))
          - unix_micros(greatest(interval_start, CAST(:start AS TIMESTAMP)))) / 1e6 AS overlap_s
  FROM lake.health.steps_intervals
  WHERE user_id = :user
    AND interval_start < CAST(:end AS TIMESTAMP)
    AND interval_end   > CAST(:start AS TIMESTAMP)
    AND interval_start >= CAST(:start AS TIMESTAMP) - INTERVAL 10 MINUTES  -- pruning (max interval length)
) overlapping
