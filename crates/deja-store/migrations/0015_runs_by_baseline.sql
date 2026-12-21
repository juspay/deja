-- Runs by the baseline they are measured against (params.delta_against).
--
-- The run list decides whether a baseline belongs to the merge queue by
-- looking up the runs that name it. Without this index that lookup was an
-- aggregate over every run, joined to the page before it could be filtered,
-- so a system-filtered page read the whole table and every matching row's
-- scorecard before the LIMIT. With it, each row's lookup is one index probe
-- and the page stops once it has its rows. `runs_measured_against` reads the
-- same expression.
CREATE INDEX replay_runs_delta_against ON replay_runs ((params ->> 'delta_against'));
