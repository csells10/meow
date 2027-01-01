# MM-3 — Read-only preflight (January 1, 2027 ET)

**Status: BLOCKED at development coverage gate; MM-3 open, no backend implementation begun.** Starting branch `metric-mosaic`, verified head `d463ddad715b062353795775c1b9c4b762ef936e`. MM-0/1/2 remain closed. Project `nfl-stream-406420`, US. The local CLI could not open the existing credentials DB (Windows access denied); authenticated BigQuery Studio was available. Both successful jobs were SELECT-only with temporary result destinations; no persistent warehouse writes or new objects.

## Receipts

| Check | Time ET | Job | Processed | Billed | Duration |
| --- | --- | --- | ---: | ---: | ---: |
| P1 field-path/type parity | 11:18:48 | [job_EWqj9aFN6htVUhmJhNLIt4ukUZtV](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_EWqj9aFN6htVUhmJhNLIt4ukUZtV) | 40 MB | 40 MB | 286 ms |
| P2 dev coverage | 11:19:49 | [job_MDG9tyrGMA7bbwffiuP8MX-scTpc](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_MDG9tyrGMA7bbwffiuP8MX-scTpc) | 38.18 KB | 30 MB | 855 ms |

70 MB displayed billed across two successful jobs; not invoice cost. P2 initially had a reserved alias (`rows`) flagged during Studio validation; corrected to `n_rows` before execution. No API response-size, latency/p95 or direct-vs-view performance measurement yet.

### P1 — metadata results

| Table | Dev field paths | Production field paths | Missing/type differences |
| --- | ---: | ---: | ---: |
| claim_health_games | 46 | 46 | 0 |
| pregame_snapshots | 22 | 22 | 0 |
| schedule | 19 | 19 | 0 |

All three existing dev tables are accessible; fields and types match by INFORMATION_SCHEMA.COLUMN_FIELD_PATHS, including exposed nested paths. This is not a complete check of top-level nullability, policies, partitioning, runtime service identity or permissions. Production metadata only; no production rows read by this preflight.

### P2 — development data inventory

| Season/evidence/status | Rows | Distinct games |
| --- | ---: | ---: |
| 2026 observed / graded | 2 | 2 |
| 2026 reconstructed / graded | 176 | 176 |
| 2026 unavailable / missing_pregame_inputs | 16 | 16 |
| **All reports** | **194** | Not checked across groups |
| **Graded reports** | **178** | Not checked across groups |

No reports for 2023–25 returned. Dev snapshots: 23 rows, 23 distinct capture IDs, 23 captured; this does not establish exact report-to-capture lineage or pre-kickoff status. Dev schedule inventory (all phases, not equivalent to MM-1 phase scope): 2023 285/285, 2024 285/285, 2025 332/332, 2026 322/322 rows/distinct game IDs.

Comparison to the dated MM-2 verified receipts (not a new production data count):

| Cohort | MM-2 graded | Dev graded | Count gap |
| --- | ---: | ---: | ---: |
| 2023–25 reconstructed | 807 | 0 | 807 |
| 2026 reconstructed | 177 | 176 | 1 |
| 2026 observed | 48 | 2 | 46 |
| All graded | 1,032 | 178 | 854 |

These are count gaps, not exact missing-ID inventories. Existing three-table design remains viable: the blocker is coverage in dev, not schema or need for new tables. Current evidence cannot reproduce MM-1 comparison windows or MM-2 full Week 15/season outcomes and observed lineage by assumption. No claim-level, label, schedule-phase, exact ID or lineage parity pass is asserted.

## Gate and next decision

Per Architecture/Data_Governance, stop before implementation or tests against incomplete dev evidence. No silent production fallback. Obtain owner approval for a narrowly scoped read-only difference/fixture plan using existing sources (then separately authorize any changes to existing dev tables, if needed), or an explicitly approved **offline** production SELECT-only reconciliation plus isolated dev smoke tests with a revised acceptance gate. Never make dev API read production. No new physical tables, views, scheduler, regrading, or deployments. The candidate logical view has not been evaluated yet; inline direct-vs-projection equivalence and cost/timing still precede any dev view DDL request.

Backend review identified the existing `services/admin_claim_health_season.py`, `routes/admin_claim_health_routes.py`, and runtime config as the integration seam. Existing legacy query hardcodes production and has a permissive capture match; do not use it in an isolated dev Mosaic opt-in path. Reuse legacy behavior for no-opt-in, use explicit environment-bound read-only projections for the new path, retain strict observed capture/hash/model/ruleset/run checks and exact stored `model_result` (No Pick and No Decision are not misses). No code changes made.

## Reproducible SQL

### P1
```sql
WITH fields AS (
 SELECT 'dev' AS env, table_name, field_path, data_type FROM `nfl-stream-406420.GameLens_dev.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` WHERE table_name IN ('claim_health_games','pregame_snapshots')
 UNION ALL SELECT 'prod',table_name,field_path,data_type FROM `nfl-stream-406420.GameLens.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` WHERE table_name IN ('claim_health_games','pregame_snapshots')
 UNION ALL SELECT 'dev',table_name,field_path,data_type FROM `nfl-stream-406420.League_dev.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` WHERE table_name='schedule'
 UNION ALL SELECT 'prod',table_name,field_path,data_type FROM `nfl-stream-406420.League.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS` WHERE table_name='schedule'
), compared AS (
 SELECT table_name, field_path, MAX(IF(env='dev',data_type,NULL)) dev_type,
 MAX(IF(env='prod',data_type,NULL)) prod_type FROM fields GROUP BY 1,2
)
SELECT table_name, COUNTIF(dev_type IS NOT NULL) dev_fields, COUNTIF(prod_type IS NOT NULL) prod_fields,
 COUNTIF(dev_type IS DISTINCT FROM prod_type) mismatches,
 STRING_AGG(IF(dev_type IS DISTINCT FROM prod_type,CONCAT(field_path,': ',COALESCE(dev_type,'MISSING'),' vs ',COALESCE(prod_type,'MISSING')),NULL),'; ') differences
FROM compared GROUP BY table_name ORDER BY table_name;
```

### P2
```sql
WITH reports AS (
 SELECT season,evidence,status,COUNT(*) AS n_rows,COUNT(DISTINCT game_id) AS games
 FROM `nfl-stream-406420.GameLens_dev.claim_health_games` GROUP BY 1,2,3
), schedules AS (
 SELECT CAST(season AS STRING) season,COUNT(*) AS n_rows,COUNT(DISTINCT gameID) AS games
 FROM `nfl-stream-406420.League_dev.schedule`
 WHERE CAST(season AS STRING) IN ('2023','2024','2025','2026') GROUP BY 1
), snapshots AS (
 SELECT COUNT(*) AS n_rows,COUNT(DISTINCT capture_id) AS captures,COUNTIF(capture_status='captured') AS captured
 FROM `nfl-stream-406420.GameLens_dev.pregame_snapshots`
)
SELECT (SELECT ARRAY_AGG(STRUCT(season,evidence,status,n_rows,games) ORDER BY season,evidence,status) FROM reports) AS reports,
 (SELECT ARRAY_AGG(STRUCT(season,n_rows,games) ORDER BY season) FROM schedules) AS schedules,
 (SELECT AS STRUCT * FROM snapshots) AS snapshots;
```
