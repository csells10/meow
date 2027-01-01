-- MM-3.2 D: exact game detail and contributing-game scope; three read-only projections.
-- metric_mosaic_evidence_v1: graded report grain (draft).
-- Resolve only the three approved environment-bound identifiers in the service.
-- Scope values are typed STRING query parameters; never interpolate user inputs.
WITH observed_trace AS (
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
-- metric_mosaic_evidence_v1: graded report grain (draft).
-- Resolve only the three approved environment-bound identifiers in the service.
-- Scope values are typed STRING query parameters; never interpolate user inputs.
, reconstructed_trace AS (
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
    IF('20230924_IND@BAL' IS NOT NULL, r.lineage_json, NULL) AS detail_lineage_json,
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
      WHERE '20230924_IND@BAL' IS NOT NULL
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
  WHERE r.season = '2023' AND r.status = 'graded'
    AND LOWER(TRIM(s.seasonType)) IN ('regular season', 'postseason')
    AND ('regular' IS NULL OR 'regular' = IF(LOWER(TRIM(s.seasonType)) = 'postseason', 'postseason', 'regular'))
    AND (CAST(NULL AS STRING) IS NULL OR LOWER(TRIM(s.gameWeek)) = LOWER(CAST(NULL AS STRING)))
    AND ('20230924_IND@BAL' IS NULL OR r.game_id = '20230924_IND@BAL')
)
-- metric_mosaic_evidence_v1: graded report grain (draft).
-- Resolve only the three approved environment-bound identifiers in the service.
-- Scope values are typed STRING query parameters; never interpolate user inputs.
, week_evidence AS (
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
    IF(CAST(NULL AS STRING) IS NOT NULL, r.lineage_json, NULL) AS detail_lineage_json,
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
    AND ('Week 14' IS NULL OR LOWER(TRIM(s.gameWeek)) = LOWER('Week 14'))
    AND (CAST(NULL AS STRING) IS NULL OR r.game_id = CAST(NULL AS STRING))
)
, traces AS (
  SELECT * FROM observed_trace
  UNION ALL
  SELECT * FROM reconstructed_trace
), trace_receipts AS (
  SELECT season, game_id, season_phase, week_label, game_status,
    evidence, stored_status, model_result, profile_strength, outcome_confidence, matchup_label,
    raw_confidence, grading_version, capture_id, payload_sha256, model_version,
    ruleset_version, learning_run_id, builder_source_sha256, captured_at, scheduled_kickoff,
    identity_count, lineage_ok, detail_lineage_json IS NOT NULL AS detail_lineage_present,
    ARRAY_LENGTH(claim_details) AS detail_count,
    (SELECT COUNT(DISTINCT d.claim_key) FROM UNNEST(claim_details) d) AS unique_claim_keys,
    (SELECT COALESCE(SUM(g.claim_count),0) FROM UNNEST(grade_groups) g) AS grouped_count,
    (SELECT COUNTIF(NULLIF(TRIM(d.claim_key),'') IS NULL
      OR NULLIF(TRIM(d.source_field_path),'') IS NULL) FROM UNNEST(claim_details) d) AS missing_identity_fields,
    (SELECT AS STRUCT
      COUNT(*) AS total,
      COUNTIF(d.validation_result='validated') AS held,
      COUNTIF(d.validation_result IN ('validated','not_validated','actual_neutral_or_mixed')) AS eligible
     FROM UNNEST(claim_details) d
     WHERE d.core_area='Scoring Efficiency' AND d.category='Drive Conversion'
       AND d.metric='third_down_pct') AS selected_detail_counts,
    (SELECT AS STRUCT
      COALESCE(SUM(g.claim_count),0) AS total,
      COALESCE(SUM(IF(g.validation_result='validated',g.claim_count,0)),0) AS held,
      COALESCE(SUM(IF(g.validation_result IN ('validated','not_validated','actual_neutral_or_mixed'),
        g.claim_count,0)),0) AS eligible
     FROM UNNEST(grade_groups) g
     WHERE g.core_area='Scoring Efficiency' AND g.category_key='Drive Conversion'
       AND g.metric_key='third_down_pct') AS selected_group_counts,
    ARRAY(
      SELECT AS STRUCT d.*
      FROM UNNEST(claim_details) d
      WHERE d.category='Drive Conversion' AND d.metric='third_down_pct'
        AND d.claim_type='category_summary'
      ORDER BY d.claim_key
    ) AS traced_claims
  FROM traces
), contributing AS (
  SELECT w.game_id,w.evidence,
    SUM(g.claim_count) AS total,
    SUM(IF(g.validation_result='validated',g.claim_count,0)) AS held,
    SUM(IF(g.validation_result='not_validated',g.claim_count,0)) AS missed,
    SUM(IF(g.validation_result='actual_neutral_or_mixed',g.claim_count,0)) AS mixed,
    SUM(IF(g.validation_result='unavailable',g.claim_count,0)) AS unavailable
  FROM week_evidence w CROSS JOIN UNNEST(w.grade_groups) g
  WHERE g.core_area='Scoring Efficiency' AND g.category_key='Drive Conversion'
    AND g.metric_key='third_down_pct'
  GROUP BY w.game_id,w.evidence
), week_receipt AS (
  SELECT
    (SELECT COUNT(*) FROM week_evidence) AS report_rows,
    (SELECT COUNT(DISTINCT game_id) FROM week_evidence) AS distinct_week_games,
    (SELECT COUNTIF(identity_count!=1 OR NOT lineage_ok
      OR game_status IS NULL OR game_status NOT IN ('final','final/ot'))
      FROM week_evidence) AS evidence_errors,
    (SELECT COUNTIF(ARRAY_LENGTH(claim_details)!=0 OR detail_lineage_json IS NOT NULL)
      FROM week_evidence) AS detail_leaks,
    COUNT(*) AS contributing_games, SUM(total) AS total_claims, SUM(held) AS held,
    SUM(missed) AS missed, SUM(mixed) AS mixed, SUM(unavailable) AS unavailable,
    ARRAY_AGG(FORMAT('%s | %s: held=%d; missed=%d; mixed=%d; unavailable=%d',
      game_id,evidence,held,missed,mixed,unavailable) ORDER BY missed DESC,game_id) AS contributing_game_counts
  FROM contributing
)
SELECT ARRAY(SELECT AS STRUCT * FROM trace_receipts ORDER BY season,game_id) AS evidence_traces,
  (SELECT AS STRUCT * FROM week_receipt) AS week14_contributing_games;
