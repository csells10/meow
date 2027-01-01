-- MM-3.3: owner-approved development-only view creation, January 1, 2027 ET.
-- Run once in BigQuery US. Plain CREATE fails if the name already exists.
-- No replacement, deletion, physical table, data mutation, production object, or IAM change.
-- The SELECT body is identical to the tested inline candidate.
CREATE VIEW `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1`
OPTIONS(description = 'Metric Mosaic v1 graded game/report evidence for independent development research. One report game with nested claim groups and details; check identity_count and lineage_ok before analysis. Observed and reconstructed evidence remain distinct.')
AS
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
    JSON_VALUE(r.payload_json, '$.matchup_lean.confidence') AS raw_confidence,
    r.lineage_json AS detail_lineage_json,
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
        claimed_team, claimed_side, actual_team, actual_side, actual_gap_bucket,
        CASE
          WHEN NULLIF(TRIM(metric), '') IS NULL THEN 'no_metric'
          WHEN claim_type IN ('metric_highlight', 'team_comparison_metric') THEN 'direct_metric'
          WHEN claim_type IN ('category_summary', 'core_area_summary') THEN 'summary_proxy'
          ELSE 'other_metric_association'
        END AS association,
        validation_result, actual_gap
      FROM UNNEST(r.claims)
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
  WHERE r.status = 'graded'
    AND LOWER(TRIM(s.seasonType)) IN ('regular season', 'postseason')
)
SELECT * FROM mosaic_evidence;
