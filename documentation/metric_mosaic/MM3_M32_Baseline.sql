-- MM-3.2 A: read-only development evidence baseline.
-- Draft until reconciled against live results. No DDL or DML.
WITH evidence AS (
  SELECT
    r.game_id, r.evidence, r.profile_strength, r.outcome_confidence,
    LOWER(TRIM(r.model_result)) AS result,
    SAFE_CAST(REGEXP_EXTRACT(s.gameWeek, r'[0-9]+') AS INT64) AS week,
    LOWER(TRIM(s.gameStatus)) AS game_status,
    IF(r.evidence = 'observed',
      COALESCE(c.capture_id IS NOT NULL
        AND c.model_version = JSON_VALUE(r.lineage_json, '$.model_version')
        AND c.ruleset_version = JSON_VALUE(r.lineage_json, '$.ruleset_version')
        AND c.learning_run_id = JSON_VALUE(r.lineage_json, '$.learning_run_id'), FALSE),
      TRUE) AS lineage_ok,
    (SELECT AS STRUCT
      COUNT(*) AS total,
      COUNTIF(core_area = 'Offensive Output'
        AND validation_result = 'validated') AS held,
      COUNTIF(core_area = 'Offensive Output'
        AND validation_result IN ('validated', 'not_validated',
          'actual_neutral_or_mixed')) AS eligible,
      COUNTIF(validation_result IS NULL OR validation_result NOT IN
        ('validated', 'not_validated', 'actual_neutral_or_mixed', 'unavailable')) AS invalid
     FROM UNNEST(r.claims)) AS claims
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
    AND LOWER(TRIM(s.seasonType)) = 'regular season'
), scoped AS (
  SELECT e.*, scope,
    IF(scope IN ('W8-11', 'W12-15'), 'all', evidence) AS evidence_group
  FROM evidence e
  CROSS JOIN UNNEST([
    'Season',
    IF(week = 15, 'Week 15', NULL),
    IF(week BETWEEN 8 AND 11, 'W8-11', NULL),
    IF(week BETWEEN 12 AND 15, 'W12-15', NULL)
  ]) AS scope
  WHERE scope IS NOT NULL
)
SELECT scope, evidence_group,
  COUNT(*) AS report_rows,
  COUNT(DISTINCT game_id) AS games,
  COUNTIF(result = 'correct') AS correct,
  COUNTIF(result = 'incorrect') AS incorrect,
  COUNTIF(result = 'no pick') AS no_pick,
  COUNTIF(result = 'no decision') AS no_decision,
  COUNTIF(result IS NULL OR result NOT IN
    ('correct', 'incorrect', 'no pick', 'no decision')) AS unknown_result,
  COUNTIF(result IN ('correct', 'incorrect')) AS decided,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(result = 'correct'),
    COUNTIF(result IN ('correct', 'incorrect'))), 2) AS accuracy_pct,
  SUM(claims.total) AS total_claims,
  SUM(claims.held) AS offensive_held,
  SUM(claims.eligible) AS offensive_eligible,
  SUM(claims.invalid) AS invalid_grades,
  COUNTIF(NOT lineage_ok) AS lineage_errors,
  COUNTIF(game_status IS NULL OR game_status NOT IN ('final', 'final/ot')) AS nonfinal_graded
FROM scoped
GROUP BY scope, evidence_group
ORDER BY scope, evidence_group;
