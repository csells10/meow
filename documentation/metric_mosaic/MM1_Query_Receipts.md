# MM-1 — Query receipts and reproducible SELECTs

Live BigQuery Studio, project nfl-stream-406420, US, 2026-12-31 ET. Each successful query used a temporary result destination only. Job links contain exact submitted SQL, execution metadata and results while retained. Displayed processed/billed sizes are console values, not invoice. CLI metadata command failed with Windows access denied to credentials.db (no job). Q2 first attempt failed because correlated subquery could not be decorrelated; corrected with an aggregated JOIN, no writes. Q3 clipboard extraction failed; results were read directly in Studio JSON.

| ID | Time ET | Job ID (link to exact query/receipt) | Processed | Billed | Duration |
| --- | --- | --- | ---: | ---: | ---: |
| Q1 | 18:25:17 | [job_LrY67MOjBYL8-HCIObalUP8UYxar](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_LrY67MOjBYL8-HCIObalUP8UYxar?project=nfl-stream-406420) | 439.76 KB | 10 MB | 197 ms |
| Q2 | 18:26:09 | [job_aWTR--Lwh6CCe-1Nl6Xmn53yu8QF](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_aWTR--Lwh6CCe-1Nl6Xmn53yu8QF?project=nfl-stream-406420) | 1.43 MB | 20 MB | 1.764 s |
| Q3 | 18:26:44 | [job_VXektwEMBEzjb_h5QMN1qmvqJnIi](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_VXektwEMBEzjb_h5QMN1qmvqJnIi?project=nfl-stream-406420) | 5.1 MB | 10 MB | 570 ms |
| Q4 | 18:27:12 | [job_B9dSAvQ_xnsEhtXfeFEjKijOSGnt](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_B9dSAvQ_xnsEhtXfeFEjKijOSGnt?project=nfl-stream-406420) | 443.58 KB | 20 MB | 204 ms |
| Q5 | 18:27:34 | [job_rytNQOTtuuUxjQr5lDQvmicVYmJ6](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_rytNQOTtuuUxjQr5lDQvmicVYmJ6?project=nfl-stream-406420) | 119.44 KB | 30 MB | 890 ms |
| Q6 | 18:27:52 | [job_oy_UlIvvdnh9r-Ojt0dwpNCqyZol](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_oy_UlIvvdnh9r-Ojt0dwpNCqyZol?project=nfl-stream-406420) | 1.86 MB | 20 MB | 1 s |
| Q7 | 18:28:18 | [job_aKcpKyGsrM2akCVHDodjcDwRvh77](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_aKcpKyGsrM2akCVHDodjcDwRvh77?project=nfl-stream-406420) | 6.26 MB | 10 MB | 318 ms |
| Q8 | 18:28:44 | [job_in49BQTGZHTOA-VEwnmyGBuat3N7](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_in49BQTGZHTOA-VEwnmyGBuat3N7?project=nfl-stream-406420) | 59.08 MB | 60 MB | 259 ms |
| Q9 | 18:29:01 | [job_LX6At_cgwP61aBubSvCKACi0G8t2](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_LX6At_cgwP61aBubSvCKACi0G8t2?project=nfl-stream-406420) | 6.99 MB | 20 MB | 153 ms |

Successful jobs total 200 MB displayed billed. Data is mutable over time; pin cohort, output and version explicitly when using for research. SQL below reproduces the submitted checks (formatted; Q2/Q6 share CTE prefix). Exact original text at each link. Output summaries and interpretation in [MM1_Discovery.md](MM1_Discovery.md).

## Q1 — Report and lineage completeness inventory
```sql
SELECT season,evidence,status,grading_version,COUNT(*) reports,
 COUNT(DISTINCT game_id) games,SUM(ARRAY_LENGTH(claims)) claims,
 COUNTIF(payload_sha256 IS NULL) missing_hash,
 COUNTIF(JSON_VALUE(lineage_json,'$.model_version') IS NULL) missing_model,
 COUNTIF(JSON_VALUE(lineage_json,'$.ruleset_version') IS NULL) missing_ruleset,
 COUNTIF(JSON_VALUE(lineage_json,'$.capture_id') IS NULL) missing_capture,
 COUNTIF(JSON_VALUE(lineage_json,'$.learning_run_id') IS NULL) missing_learning_run
FROM `nfl-stream-406420.GameLens.claim_health_games`
WHERE season IN ('2023','2024','2025','2026')
GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
```

## Q2 and Q6 — Shared CTE for period reconciliation

Run the prefix with one suffix below; periods overlap between comparisons intentionally, never sum the four cohorts. Regular-season phase/week from schedule, graded reports only. Q5/Q8 verify no duplicate or orphan report groups. Each period rolls up integer counts before rate.

```sql
WITH s AS (
 SELECT DISTINCT gameID,season,LOWER(TRIM(seasonType)) phase,
 SAFE_CAST(REGEXP_EXTRACT(gameWeek,r'[0-9]+') AS INT64) wk
 FROM `nfl-stream-406420.League.schedule`
 WHERE season IN ('2023','2024','2025','2026')
 AND LOWER(TRIM(seasonType)) IN ('regular season','postseason')
), x AS (
 SELECT r.season,s.phase,s.wk,r.evidence,r.game_id,c.*
 FROM `nfl-stream-406420.GameLens.claim_health_games` r
 JOIN s ON r.game_id=s.gameID AND r.season=s.season
 CROSS JOIN UNNEST(r.claims) c WHERE r.status='graded'
), scoped AS (
 SELECT 'W7-10' cohort,* FROM x WHERE season='2026' AND phase='regular season' AND wk BETWEEN 7 AND 10
 UNION ALL SELECT 'W11-14',* FROM x WHERE season='2026' AND phase='regular season' AND wk BETWEEN 11 AND 14
 UNION ALL SELECT 'W8-11',* FROM x WHERE season='2026' AND phase='regular season' AND wk BETWEEN 8 AND 11
 UNION ALL SELECT 'W12-15',* FROM x WHERE season='2026' AND phase='regular season' AND wk BETWEEN 12 AND 15
)
```
Q2 suffix:
```sql
, a AS (
 SELECT cohort,core_area,COUNT(*) total,COUNTIF(validation_result='validated') held,
 COUNTIF(validation_result='not_validated') missed,
 COUNTIF(validation_result='actual_neutral_or_mixed') mixed,
 COUNTIF(validation_result='unavailable') unavailable,
 COUNT(DISTINCT game_id) games,COUNTIF(evidence='observed') observed,
 COUNTIF(evidence='reconstructed') reconstructed FROM scoped GROUP BY 1,2
), b AS (
 SELECT cohort,core_area,COALESCE(NULLIF(TRIM(category),''),'[unassigned]') category,
 COUNT(*) total,COUNTIF(validation_result='validated') held,
 COUNTIF(validation_result='unavailable') unavailable,COUNT(DISTINCT game_id) games
 FROM scoped GROUP BY 1,2,3
)
SELECT a.*,b.categories FROM a JOIN (
 SELECT cohort,core_area,STRING_AGG(FORMAT('%s: %d/%d (%d games; %d unavailable)',category,held,total-unavailable,games,unavailable),' | ' ORDER BY category) categories
 FROM b GROUP BY 1,2
) b USING(cohort,core_area) ORDER BY core_area,cohort
```
Q6 suffix:
```sql
, g AS (
 SELECT cohort,core_area,COALESCE(NULLIF(TRIM(category),''),'[unassigned]') category,
 COALESCE(NULLIF(TRIM(metric),''),'[unassigned]') metric,COUNT(*) n,
 COUNTIF(validation_result='validated') held,COUNTIF(validation_result='not_validated') missed,
 COUNTIF(validation_result='actual_neutral_or_mixed') mixed,
 COUNTIF(validation_result='unavailable') unavailable,COUNT(DISTINCT game_id) games
 FROM scoped GROUP BY 1,2,3,4
)
SELECT cohort,core_area,
 STRING_AGG(FORMAT('%s/%s:%d,%d,%d,%d;%d games',category,metric,held,missed,mixed,unavailable,games),' | ' ORDER BY category,metric) metrics
FROM g GROUP BY 1,2 ORDER BY core_area,cohort
```

## Q3 — Full season/evidence taxonomy inventory
```sql
WITH x AS (
 SELECT r.season,r.evidence,r.game_id,c.*
 FROM `nfl-stream-406420.GameLens.claim_health_games` r
 CROSS JOIN UNNEST(r.claims) c WHERE r.status='graded' AND r.season IN ('2023','2024','2025','2026')
), g AS (
 SELECT season,evidence,core_area,COALESCE(NULLIF(TRIM(category),''),'[unassigned]') category,
 COALESCE(NULLIF(TRIM(metric),''),'[unassigned]') metric,COUNT(*) n,COUNT(DISTINCT game_id) games,
 COUNTIF(validation_result='validated') held,COUNTIF(validation_result='not_validated') missed,
 COUNTIF(validation_result='actual_neutral_or_mixed') mixed,COUNTIF(validation_result='unavailable') unavailable
 FROM x GROUP BY 1,2,3,4,5
), a AS (
 SELECT season,evidence,core_area,COUNT(*) total,COUNT(DISTINCT game_id) games,
 COUNT(DISTINCT NULLIF(TRIM(category),'')) categories,COUNT(DISTINCT NULLIF(TRIM(metric),'')) metrics,
 COUNTIF(NULLIF(TRIM(category),'') IS NULL) no_category,COUNTIF(NULLIF(TRIM(metric),'') IS NULL) no_metric,
 COUNTIF(claim_type IN ('core_area_summary','category_summary') AND NULLIF(TRIM(metric),'') IS NOT NULL) proxy,
 COUNTIF(validation_result IS NULL OR validation_result NOT IN ('validated','not_validated','actual_neutral_or_mixed','unavailable')) invalid_grade,
 COUNT(*)-COUNT(DISTINCT TO_JSON_STRING(STRUCT(game_id,claim_key))) duplicate_claim_keys,
 STRING_AGG(DISTINCT claim_type,',' ORDER BY claim_type) claim_types
 FROM x GROUP BY 1,2,3
)
SELECT a.*,g.inventory FROM a JOIN (
 SELECT season,evidence,core_area,STRING_AGG(FORMAT('%s/%s:%d,%d,%d,%d;%d games',category,metric,held,missed,mixed,unavailable,games),' | ' ORDER BY category,metric) inventory
 FROM g GROUP BY 1,2,3
) g USING(season,evidence,core_area) ORDER BY season,evidence,core_area
```

## Q4 — Strict observed join and recorded version grouping
```sql
WITH r AS (
 SELECT season,game_id,evidence,grading_version,payload_sha256,
 JSON_VALUE(lineage_json,'$.model_version') model,JSON_VALUE(lineage_json,'$.ruleset_version') ruleset,
 JSON_VALUE(lineage_json,'$.capture_id') capture_id,JSON_VALUE(lineage_json,'$.learning_run_id') learning_run,
 JSON_VALUE(lineage_json,'$.builder_source_sha256') builder,ARRAY_LENGTH(claims) claims
 FROM `nfl-stream-406420.GameLens.claim_health_games` WHERE season IN ('2023','2024','2025','2026')
), j AS (
 SELECT r.*,COUNT(s.capture_id) matches,
 COUNTIF(s.model_version=r.model AND s.ruleset_version=r.ruleset AND s.learning_run_id=r.learning_run) consistent
 FROM r LEFT JOIN `nfl-stream-406420.GameLens.pregame_snapshots` s
 ON r.evidence='observed' AND s.game_id=r.game_id AND s.capture_id=r.capture_id
 AND s.payload_sha256=r.payload_sha256 AND s.capture_status='captured' AND s.captured_at<s.scheduled_kickoff
 GROUP BY ALL
)
SELECT season,evidence,grading_version,model,ruleset,learning_run,builder,COUNT(*) reports,SUM(claims) claims,
 COUNTIF(evidence='observed' AND matches!=1) bad_capture_matches,
 COUNTIF(evidence='observed' AND consistent!=1) bad_version_matches
FROM j GROUP BY 1,2,3,4,5,6,7 ORDER BY 1,2,3,4
```

## Q5 — Schedule coverage, phase and pending
```sql
WITH s AS (
 SELECT DISTINCT season,gameID,LOWER(TRIM(seasonType)) phase,TRIM(gameWeek) week,LOWER(TRIM(gameStatus)) game_status
 FROM `nfl-stream-406420.League.schedule` WHERE season IN ('2023','2024','2025','2026')
 AND LOWER(TRIM(seasonType)) IN ('regular season','postseason')
), r AS (
 SELECT season,game_id,evidence,status,ARRAY_LENGTH(claims) claims
 FROM `nfl-stream-406420.GameLens.claim_health_games` WHERE season IN ('2023','2024','2025','2026')
), sc AS (
 SELECT game_id,COUNTIF(capture_status='captured' AND captured_at<scheduled_kickoff) valid_captures
 FROM `nfl-stream-406420.GameLens.pregame_snapshots` GROUP BY 1
)
SELECT COALESCE(s.season,r.season) season,COALESCE(s.phase,'[no schedule]') phase,
 COUNT(*) joined_rows,COUNT(DISTINCT COALESCE(s.gameID,r.game_id)) games,
 COUNTIF(s.game_status IN ('final','final/ot')) finals,
 COUNTIF(r.status='graded' AND r.evidence='observed') observed,
 COUNTIF(r.status='graded' AND r.evidence='reconstructed') reconstructed,
 COUNTIF(r.evidence='unavailable') unavailable,
 COUNTIF(r.game_id IS NULL AND s.game_status IN ('final','final/ot')) final_without_report,
 COUNTIF(r.game_id IS NULL AND s.game_status NOT IN ('final','final/ot') AND sc.valid_captures>0) pending_final_with_capture,
 COUNTIF(s.gameID IS NULL) orphan_reports,SUM(COALESCE(r.claims,0)) claims
FROM s FULL JOIN r ON s.season=r.season AND s.gameID=r.game_id
LEFT JOIN sc ON sc.game_id=COALESCE(s.gameID,r.game_id)
GROUP BY 1,2 ORDER BY 1,2
```

## Q7 — Claim surfaces and metadata (2026)
```sql
SELECT season,evidence,claim_type,area_source,COUNT(*) claims,COUNT(DISTINCT game_id) games,
 COUNTIF(category IS NULL) null_category,COUNTIF(category IS NOT NULL AND TRIM(category)='') blank_category,
 COUNTIF(metric IS NULL) null_metric,COUNTIF(metric IS NOT NULL AND TRIM(metric)='') blank_metric,
 COUNTIF(claim_key IS NULL OR TRIM(claim_key)='') missing_claim_key,
 COUNTIF(source_field_path IS NULL OR TRIM(source_field_path)='') missing_path,
 COUNTIF(source_core_area IS NOT NULL AND source_core_area!=core_area) different_source_area,
 STRING_AGG(DISTINCT REGEXP_REPLACE(source_field_path,r'[0-9]+','#'),', ' ORDER BY REGEXP_REPLACE(source_field_path,r'[0-9]+','#') LIMIT 8) paths
FROM `nfl-stream-406420.GameLens.claim_health_games` CROSS JOIN UNNEST(claims)
WHERE status='graded' AND season='2026' GROUP BY 1,2,3,4 ORDER BY 2,3,4
```

## Q8 — Duplicate and global integrity checks
```sql
WITH r AS (
 SELECT * FROM `nfl-stream-406420.GameLens.claim_health_games` WHERE season IN ('2023','2024','2025','2026')
), x AS (
 SELECT season,game_id,evidence,c.* FROM r CROSS JOIN UNNEST(claims) c
), s AS (
 SELECT game_id,capture_id,learning_run_id,payload_sha256,model_version,ruleset_version,capture_status,captured_at,scheduled_kickoff
 FROM `nfl-stream-406420.GameLens.pregame_snapshots`
), checks AS (
 SELECT 'report_duplicate_groups' check_name,COUNT(*) value FROM (SELECT season,game_id FROM r GROUP BY 1,2 HAVING COUNT(*)>1)
 UNION ALL SELECT 'claim_duplicate_groups',COUNT(*) FROM (SELECT season,game_id,claim_key FROM x GROUP BY 1,2,3 HAVING COUNT(*)>1)
 UNION ALL SELECT 'missing_claim_key',COUNTIF(NULLIF(TRIM(claim_key),'') IS NULL) FROM x
 UNION ALL SELECT 'source_path_missing',COUNTIF(NULLIF(TRIM(source_field_path),'') IS NULL) FROM x
 UNION ALL SELECT 'blank_category',COUNTIF(category IS NOT NULL AND TRIM(category)='') FROM x
 UNION ALL SELECT 'blank_metric',COUNTIF(metric IS NOT NULL AND TRIM(metric)='') FROM x
 UNION ALL SELECT 'different_source_core_area',COUNTIF(source_core_area IS NOT NULL AND source_core_area!=core_area) FROM x
 UNION ALL SELECT 'duplicate_capture_id_groups',COUNT(*) FROM (SELECT capture_id FROM s GROUP BY 1 HAVING COUNT(*)>1)
 UNION ALL SELECT 'multiple_eligible_captures_game_groups',COUNT(*) FROM (SELECT game_id FROM s WHERE capture_status='captured' AND captured_at<scheduled_kickoff GROUP BY 1 HAVING COUNT(*)>1)
 UNION ALL SELECT 'payload_hash_mismatch',COUNTIF(payload_json IS NOT NULL AND LOWER(TO_HEX(SHA256(payload_json)))!=LOWER(payload_sha256)) FROM r
)
SELECT * FROM checks ORDER BY check_name
```

## Q9 — Exact lineage trace
```sql
SELECT r.season,r.game_id,r.evidence,r.grading_version,r.payload_sha256,r.lineage_json,
 c.claim_key,c.claim_type,c.category,c.metric,c.source_field_path,c.core_area,c.area_source,c.validation_result,c.actual_gap,
 s.capture_id,s.captured_at,s.scheduled_kickoff,s.model_version,s.ruleset_version,s.learning_run_id
FROM `nfl-stream-406420.GameLens.claim_health_games` r CROSS JOIN UNNEST(r.claims) c
LEFT JOIN `nfl-stream-406420.GameLens.pregame_snapshots` s
ON r.game_id=s.game_id AND JSON_VALUE(r.lineage_json,'$.capture_id')=s.capture_id AND r.payload_sha256=s.payload_sha256
WHERE r.game_id IN ('20230924_IND@BAL','20261213_CHI@MIA')
AND c.claim_type='category_summary' AND c.category='Drive Conversion' ORDER BY r.season
```

