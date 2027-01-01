-- metric_mosaic_evidence_v1: graded report grain (draft).
-- Resolve only the three approved environment-bound identifiers in the service.
-- Scope values are typed STRING query parameters; never interpolate user inputs.
WITH mosaic_evidence AS (
  SELECT
    r.season, r.game_id, CAST(s.gameDate AS DATE) AS game_date,
    TRIM(s.gameWeek) AS week_label,
    SAFE_CAST(REGEXP_EXTRACT(s.gameWeek, r'[0-9]+') AS INT64) AS week_number,
    IF(LOWER(TRIM(s.seasonType)) = 'postseason', 'postseason', 'regular') AS season_phase,
    LOWER(TRIM(s.gameStatus)) AS game_status,
    r.evidence, r.status AS stored_status,
    LOWER(TRIM(r.model_result)) AS model_result,
    r.predicted_team, r.actual_winner, r.final_away_total, r.final_home_total,
    r.profile_type, r.profile_strength, r.outcome_confidence,
    JSON_VALUE(r.payload_json, '$.matchup_lean.matchup_label') AS matchup_label,
    r.grading_version, r.payload_sha256,
    JSON_VALUE(r.lineage_json, '$.capture_id') AS capture_id,
    JSON_VALUE(r.lineage_json, '$.model_version') AS model_version,
    JSON_VALUE(r.lineage_json, '$.ruleset_version') AS ruleset_version,
    JSON_VALUE(r.lineage_json, '$.learning_run_id') AS learning_run_id,
    JSON_VALUE(r.lineage_json, '$.builder_source_sha256') AS builder_source_sha256,
    c.captured_at, c.scheduled_kickoff,
    IF(r.evidence = 'observed', COALESCE(
      c.capture_id IS NOT NULL
      AND c.model_version = JSON_VALUE(r.lineage_json, '$.model_version')
      AND c.ruleset_version = JSON_VALUE(r.lineage_json, '$.ruleset_version')
      AND c.learning_run_id = JSON_VALUE(r.lineage_json, '$.learning_run_id'), FALSE),
      TRUE) AS lineage_ok,
    COUNT(*) OVER (PARTITION BY r.season, r.game_id) AS identity_count,
    ARRAY(
      SELECT AS STRUCT core_area,
        IF(NULLIF(TRIM(category), '') IS NULL, NULL, category) AS category_key,
        IF(NULLIF(TRIM(metric), '') IS NULL, NULL, metric) AS metric_key,
        CASE
          WHEN NULLIF(TRIM(metric), '') IS NULL THEN 'no_metric'
          WHEN claim_type IN ('metric_highlight', 'team_comparison_metric') THEN 'direct_metric'
          WHEN claim_type IN ('category_summary', 'core_area_summary') THEN 'summary_proxy'
          ELSE 'other_metric_association'
        END AS association,
        validation_result, COUNT(*) AS claim_count
      FROM UNNEST(r.claims)
      GROUP BY core_area, category_key, metric_key, association, validation_result
    ) AS grade_groups,
    ARRAY(
      SELECT AS STRUCT claim_key, claim_text, claim_type, core_area,
        category, metric, source_field_path, area_source, source_core_area,
        validation_result, actual_gap
      FROM UNNEST(r.claims)
      WHERE CAST(NULL AS STRING) IS NOT NULL
      ORDER BY core_area, claim_key
    ) AS claim_details
  FROM `nfl-stream-406420.GameLens_dev.claim_health_games` r
  JOIN `nfl-stream-406420.League_dev.schedule` s
    ON r.game_id = s.gameID AND r.season = CAST(s.season AS STRING)
  LEFT JOIN `nfl-stream-406420.GameLens_dev.pregame_snapshots` c
    ON r.evidence = 'observed'
    AND r.game_id = c.game_id
    AND JSON_VALUE(r.lineage_json, '$.capture_id') = c.capture_id
    AND r.payload_sha256 = c.payload_sha256
    AND c.capture_status = 'captured'
    AND c.captured_at < c.scheduled_kickoff
  WHERE r.season = '2026' AND r.status = 'graded'
    AND LOWER(TRIM(s.seasonType)) IN ('regular season', 'postseason')
    AND ('regular' IS NULL OR 'regular' = IF(LOWER(TRIM(s.seasonType)) = 'postseason', 'postseason', 'regular'))
    AND (CAST(NULL AS STRING) IS NULL OR LOWER(TRIM(s.gameWeek)) = LOWER(CAST(NULL AS STRING)))
    AND (CAST(NULL AS STRING) IS NULL OR r.game_id = CAST(NULL AS STRING))
)
, scoped AS (
  SELECT *,
    IF(week_number BETWEEN 8 AND 11, 'W8-11', 'W12-15') AS period
  FROM mosaic_evidence WHERE week_number BETWEEN 8 AND 15
), rollups AS (
  SELECT period, g.core_area, k.level, k.category, k.metric,
    COUNT(DISTINCT game_id) AS games,
    SUM(g.claim_count) AS total,
    SUM(IF(g.validation_result = 'validated', g.claim_count, 0)) AS held,
    SUM(IF(g.validation_result = 'not_validated', g.claim_count, 0)) AS missed,
    SUM(IF(g.validation_result = 'actual_neutral_or_mixed', g.claim_count, 0)) AS mixed,
    SUM(IF(g.validation_result = 'unavailable', g.claim_count, 0)) AS unavailable,
    SUM(IF(g.association = 'direct_metric', g.claim_count, 0)) AS direct,
    SUM(IF(g.association = 'summary_proxy', g.claim_count, 0)) AS proxy
  FROM scoped
  CROSS JOIN UNNEST(grade_groups) g
  CROSS JOIN UNNEST([
    STRUCT('area' AS level, CAST(NULL AS STRING) AS category, CAST(NULL AS STRING) AS metric),
    STRUCT('category', g.category_key, CAST(NULL AS STRING)),
    STRUCT('leaf', g.category_key, g.metric_key),
    STRUCT('metric_map', CAST(NULL AS STRING), g.metric_key)
  ]) k
  GROUP BY period, g.core_area, k.level, k.category, k.metric
), level_totals AS (
  SELECT period, core_area, level,
    SUM(total) AS total, SUM(held) AS held, SUM(missed) AS missed,
    SUM(mixed) AS mixed, SUM(unavailable) AS unavailable,
    SUM(direct) AS direct, SUM(proxy) AS proxy
  FROM rollups GROUP BY period, core_area, level
), bad_areas AS (
  SELECT t.period, COUNTIF(
    t.total != a.total OR t.held != a.held OR t.missed != a.missed
    OR t.mixed != a.mixed OR t.unavailable != a.unavailable
    OR t.direct != a.direct OR t.proxy != a.proxy
  ) AS rollup_errors
  FROM level_totals t JOIN level_totals a
    ON t.period = a.period AND t.core_area = a.core_area AND a.level = 'area'
  GROUP BY t.period
), health AS (
  SELECT period, COUNT(*) AS report_rows, COUNT(DISTINCT game_id) AS games,
    COUNTIF(NOT lineage_ok OR identity_count != 1
      OR game_status IS NULL OR game_status NOT IN ('final', 'final/ot')) AS evidence_errors
  FROM scoped GROUP BY period
), compact AS (
  SELECT period,
    ARRAY_AGG(IF(level = 'area',
      FORMAT('%s: %d/%d; games=%d', core_area, held, held + missed + mixed, games), NULL)
      IGNORE NULLS ORDER BY core_area) AS area_counts,
    ARRAY_AGG(IF(core_area = 'Offensive Output' AND level != 'area',
      FORMAT('%s | %s | %s: %d/%d; games=%d; direct=%d; proxy=%d',
        level, COALESCE(category, '[unassigned]'), COALESCE(metric, '[unassigned]'),
        held, held + missed + mixed, games, direct, proxy), NULL)
      IGNORE NULLS ORDER BY level, category, metric) AS offensive_breakdown,
    SUM(IF(level='area',total,0)) AS total_claims,
    SUM(IF(level='area',total-held-missed-mixed-unavailable,0)) AS invalid_grades
  FROM rollups GROUP BY period
)
SELECT h.*, b.rollup_errors, c.total_claims, c.invalid_grades,
  c.area_counts, c.offensive_breakdown
FROM health h JOIN bad_areas b USING(period) JOIN compact c USING(period)
ORDER BY period;
