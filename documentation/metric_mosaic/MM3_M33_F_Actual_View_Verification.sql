-- MM-3.3 F: verify owner-created development view (one read-only diagnostic).
-- No source table writes, new objects, or production references.
WITH view_meta AS (
  SELECT t.table_catalog, t.table_schema, t.table_name, t.table_type,
    ARRAY(SELECT DISTINCT ref FROM UNNEST(REGEXP_EXTRACT_ALL(v.view_definition,
      r'`([^`]+)`')) ref ORDER BY ref) AS referenced_objects,
    TO_HEX(SHA256(v.view_definition)) AS stored_definition_sha256
  FROM `nfl-stream-406420.GameLens_dev.INFORMATION_SCHEMA.TABLES` t
  JOIN `nfl-stream-406420.GameLens_dev.INFORMATION_SCHEMA.VIEWS` v
    USING (table_catalog, table_schema, table_name)
  WHERE t.table_name='v_metric_mosaic_evidence_v1'
), summary_canonical AS (
  SELECT * EXCEPT(detail_lineage_json,claim_details)
    REPLACE(ARRAY(SELECT AS STRUCT g.* FROM UNNEST(grade_groups) g
      ORDER BY g.core_area,g.category_key,g.metric_key,g.association,g.validation_result)
      AS grade_groups)
  FROM `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1`
  WHERE season IN ('2023','2024','2025','2026')
), summary_rows AS (
  SELECT c.*, TO_JSON_STRING(c) AS canonical_json,
    (SELECT COALESCE(SUM(g.claim_count),0) FROM UNNEST(grade_groups) g) AS claims,
    (SELECT COALESCE(SUM(IF(g.validation_result IS NULL OR g.validation_result NOT IN
      ('validated','not_validated','actual_neutral_or_mixed','unavailable'),g.claim_count,0)),0)
     FROM UNNEST(grade_groups) g) AS invalid_grades
  FROM summary_canonical c
), summary_checks AS (
  SELECT k.kind,k.scope,k.evidence_group,
    COUNT(*) AS report_rows, COUNT(DISTINCT game_id) AS games,
    SUM(claims) AS total_claims, SUM(invalid_grades) AS invalid_grades,
    COUNTIF(NOT lineage_ok OR identity_count!=1
      OR game_status IS NULL OR game_status NOT IN ('final','final/ot')) AS evidence_errors,
    COUNTIF(model_result='correct') AS correct,
    COUNTIF(model_result='incorrect') AS incorrect,
    COUNTIF(model_result='no pick') AS no_pick,
    COUNTIF(model_result='no decision') AS no_decision,
    COUNTIF(model_result IS NULL OR model_result NOT IN
      ('correct','incorrect','no pick','no decision')) AS unknown_results,
    IF(k.kind='digest',SUM(BYTE_LENGTH(canonical_json)),NULL) AS canonical_evidence_json_bytes,
    IF(k.kind='digest',
      TO_HEX(SHA256(STRING_AGG(TO_HEX(SHA256(canonical_json)),'' ORDER BY season,game_id))),NULL)
      AS evidence_digest
  FROM summary_rows
  CROSS JOIN UNNEST([
    STRUCT('inventory' AS kind, season AS scope, evidence AS evidence_group),
    STRUCT(IF(season='2026' AND season_phase='regular','digest',NULL),'Season 2026','all'),
    STRUCT(IF(season='2026' AND season_phase='regular' AND week_label='Week 14','digest',NULL),'Week 14','all')
  ]) k
  WHERE k.kind IS NOT NULL
  GROUP BY k.kind,k.scope,k.evidence_group
), game_canonical AS (
  SELECT * REPLACE(ARRAY(SELECT AS STRUCT g.* FROM UNNEST(grade_groups) g
    ORDER BY g.core_area,g.category_key,g.metric_key,g.association,g.validation_result)
      AS grade_groups)
  FROM `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1`
  WHERE season='2026' AND season_phase='regular' AND game_id='20261213_CHI@MIA'
), game_serialized AS (
  SELECT c.*,TO_JSON_STRING(c) AS canonical_json,
    (SELECT COALESCE(SUM(g.claim_count),0) FROM UNNEST(grade_groups) g) AS claims
  FROM game_canonical c
), game_check AS (
  SELECT COUNT(*) AS report_rows,COUNT(DISTINCT game_id) AS games,
    SUM(claims) AS total_claims,SUM(ARRAY_LENGTH(claim_details)) AS detail_rows,
    COUNTIF(detail_lineage_json IS NULL) AS missing_detail_lineage,
    COUNTIF(NOT lineage_ok OR identity_count!=1
      OR game_status IS NULL OR game_status NOT IN ('final','final/ot')) AS evidence_errors,
    COUNTIF(model_result='correct') AS correct,
    COUNTIF(model_result='incorrect') AS incorrect,
    COUNTIF(model_result='no pick') AS no_pick,
    COUNTIF(model_result='no decision') AS no_decision,
    COUNTIF(model_result IS NULL OR model_result NOT IN
      ('correct','incorrect','no pick','no decision')) AS unknown_results,
    SUM(BYTE_LENGTH(canonical_json)) AS canonical_evidence_json_bytes,
    TO_HEX(SHA256(STRING_AGG(TO_HEX(SHA256(canonical_json)),'' ORDER BY season,game_id))) AS evidence_digest
  FROM game_serialized
)
SELECT (SELECT AS STRUCT * FROM view_meta) AS view_metadata,
  ARRAY(SELECT AS STRUCT * FROM summary_checks ORDER BY kind,scope,evidence_group) AS summary_checks,
  (SELECT AS STRUCT * FROM game_check) AS game_check;
