-- E5 direct CHI@MIA game detail, SELECT only.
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
    JSON_VALUE(r.payload_json, '$.matchup_lean.confidence') AS raw_confidence,
    IF('20261213_CHI@MIA' IS NOT NULL, r.lineage_json, NULL) AS detail_lineage_json,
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
      WHERE '20261213_CHI@MIA' IS NOT NULL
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
    AND ('20261213_CHI@MIA' IS NULL OR r.game_id = '20261213_CHI@MIA')
)
, selected AS (
  SELECT * FROM mosaic_evidence
), canonical AS (
  SELECT * REPLACE(ARRAY(
    SELECT AS STRUCT g.*
    FROM UNNEST(grade_groups) g
    ORDER BY g.core_area,g.category_key,g.metric_key,g.association,g.validation_result
  ) AS grade_groups)
  FROM selected
), serialized AS (
  SELECT c.*,
    TO_JSON_STRING(c) AS canonical_json,
    (SELECT COALESCE(SUM(g.claim_count),0) FROM UNNEST(grade_groups) g) AS claims
  FROM canonical c
)
SELECT
  COUNT(*) AS report_rows, COUNT(DISTINCT game_id) AS games,
  SUM(claims) AS total_claims,
  SUM(ARRAY_LENGTH(claim_details)) AS detail_rows,
  COUNTIF(detail_lineage_json IS NULL) AS missing_detail_lineage,
  COUNTIF(NOT lineage_ok OR identity_count != 1
    OR game_status IS NULL OR game_status NOT IN ('final','final/ot')) AS evidence_errors,
  COUNTIF(model_result='correct') AS correct,
  COUNTIF(model_result='incorrect') AS incorrect,
  COUNTIF(model_result='no pick') AS no_pick,
  COUNTIF(model_result='no decision') AS no_decision,
  COUNTIF(model_result IS NULL OR model_result NOT IN
    ('correct','incorrect','no pick','no decision')) AS unknown_results,
  SUM(BYTE_LENGTH(canonical_json)) AS canonical_evidence_json_bytes,
  TO_HEX(SHA256(STRING_AGG(TO_HEX(SHA256(canonical_json)),'' ORDER BY season,game_id))) AS evidence_digest
FROM serialized;
