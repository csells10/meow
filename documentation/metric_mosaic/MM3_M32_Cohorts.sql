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
  SELECT e.*, scope,
    (SELECT AS STRUCT
      COALESCE(SUM(g.claim_count),0) AS total,
      COALESCE(SUM(IF(g.core_area='Offensive Output'
        AND g.validation_result='validated',g.claim_count,0)),0) AS held,
      COALESCE(SUM(IF(g.core_area='Offensive Output'
        AND g.validation_result IN ('validated','not_validated','actual_neutral_or_mixed'),
        g.claim_count,0)),0) AS eligible,
      COALESCE(SUM(IF(g.validation_result IS NULL OR g.validation_result NOT IN
        ('validated','not_validated','actual_neutral_or_mixed','unavailable'),
        g.claim_count,0)),0) AS invalid
     FROM UNNEST(e.grade_groups) g) AS claims
  FROM mosaic_evidence e
  CROSS JOIN UNNEST(['Season', IF(week_number=15,'Week 15',NULL)]) AS scope
  WHERE scope IS NOT NULL
), health AS (
  SELECT scope, COUNT(*) AS reports, COUNT(DISTINCT game_id) AS games,
    COUNTIF(identity_count!=1 OR NOT lineage_ok OR game_status IS NULL
      OR game_status NOT IN ('final','final/ot')) AS evidence_errors,
    COUNTIF(NULLIF(TRIM(profile_type),'') IS NULL
      OR NULLIF(TRIM(profile_strength),'') IS NULL
      OR NULLIF(TRIM(outcome_confidence),'') IS NULL
      OR matchup_label IS DISTINCT FROM CONCAT(profile_strength,' / ',outcome_confidence,
        ' Outcome Confidence')) AS profile_errors,
    COUNTIF(model_result IS NULL OR model_result NOT IN
      ('correct','incorrect','no pick','no decision')) AS unknown_results,
    SUM(claims.invalid) AS invalid_grades,
    SUM(claims.total) AS total_claims
  FROM scoped GROUP BY scope
), cohort AS (
  SELECT scope,evidence,profile_strength,outcome_confidence,matchup_label,
    COUNT(*) AS games,
    COUNTIF(model_result='correct') AS correct,
    COUNTIF(model_result='incorrect') AS incorrect,
    COUNTIF(model_result='no pick') AS no_pick,
    COUNTIF(model_result='no decision') AS no_decision
  FROM scoped
  GROUP BY scope,evidence,profile_strength,outcome_confidence,matchup_label
), cohort_output AS (
  SELECT scope, ARRAY_AGG(FORMAT(
    '%s | %s: games=%d; correct=%d; incorrect=%d; no_pick=%d; no_decision=%d; accuracy_pct=%s',
    evidence,COALESCE(matchup_label,'[missing]'),games,correct,incorrect,no_pick,no_decision,
    IF(correct+incorrect=0,'null',FORMAT('%.2f',100*SAFE_DIVIDE(correct,correct+incorrect))))
    ORDER BY evidence, profile_strength, outcome_confidence) AS matchup_reads
  FROM cohort GROUP BY scope
), test_filters AS (
  SELECT scope, evidence, f.*
  FROM UNNEST(['Season','Week 15']) AS scope
  CROSS JOIN UNNEST(['observed','reconstructed']) AS evidence
  CROSS JOIN UNNEST([
    STRUCT('profile_only' AS filter_name, 'Strong Profile' AS strength, CAST(NULL AS STRING) AS confidence),
    STRUCT('confidence_only', CAST(NULL AS STRING), 'Medium'),
    STRUCT('paired', 'Clear Lean', 'Medium'),
    STRUCT('zero_decided', 'No Clear Edge', 'Low'),
    STRUCT('empty_pair', 'No Clear Edge', 'High')
  ]) f
), filter_counts AS (
  SELECT f.scope,f.evidence,f.filter_name,f.strength,f.confidence,
    COUNT(DISTINCT s.game_id) AS games,
    COUNTIF(s.model_result='correct') AS correct,
    COUNTIF(s.model_result='incorrect') AS incorrect,
    COUNTIF(s.model_result='no pick') AS no_pick,
    COUNTIF(s.model_result='no decision') AS no_decision,
    COALESCE(SUM(s.claims.held),0) AS offensive_held,
    COALESCE(SUM(s.claims.eligible),0) AS offensive_eligible
  FROM test_filters f LEFT JOIN scoped s
    ON f.scope=s.scope AND f.evidence=s.evidence
    AND (f.strength IS NULL OR f.strength=s.profile_strength)
    AND (f.confidence IS NULL OR f.confidence=s.outcome_confidence)
  GROUP BY f.scope,f.evidence,f.filter_name,f.strength,f.confidence
), filter_output AS (
  SELECT scope, ARRAY_AGG(FORMAT(
    '%s | %s: games=%d; correct=%d; incorrect=%d; no_pick=%d; no_decision=%d; accuracy_pct=%s; offensive=%d/%d',
    evidence,filter_name,games,correct,incorrect,no_pick,no_decision,
    IF(correct+incorrect=0,'null',FORMAT('%.2f',100*SAFE_DIVIDE(correct,correct+incorrect))),
    offensive_held,offensive_eligible)
    ORDER BY evidence,filter_name) AS filter_tests
  FROM filter_counts GROUP BY scope
)
SELECT h.*, c.matchup_reads, f.filter_tests
FROM health h JOIN cohort_output c USING(scope) JOIN filter_output f USING(scope)
ORDER BY scope;
