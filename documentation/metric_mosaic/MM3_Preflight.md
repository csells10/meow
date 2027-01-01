# MM-3 — Read-only preflight (January 1, 2027 ET)

**Status: graded evidence coverage aligned and verified after owner-approved dev refresh; MM-3 open, no backend implementation begun; residual schedule differences documented below.** Starting branch `metric-mosaic`, verified head `d463ddad715b062353795775c1b9c4b762ef936e`. MM-0/1/2 remain closed. Project `nfl-stream-406420`, US. The local CLI could not open the existing credentials DB (Windows access denied); authenticated BigQuery Studio was available. Both successful jobs were SELECT-only with temporary result destinations; no persistent warehouse writes or new objects.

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

## Follow-up gap analysis — January 1, 2027 ET

Christian agreed to pursue full testing coverage using already persisted evidence, not API reloads, reconstruction or regrading. Read-only gap checks completed; **no refresh executed or authorized yet**.

| Check | Time ET | BigQuery job (exact SQL/receipt) | Processed | Billed | Duration |
| --- | --- | --- | ---: | ---: | ---: |
| P3 production/dev keyed full-row comparison | 11:33:20 | [job_1UvwiLCnvJzeCwtRDsP0_LLewY7L](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_1UvwiLCnvJzeCwtRDsP0_LLewY7L) | 85.57 MB | 86 MB | 1.299 s |
| P4 schedule scope-field comparison | 11:34:17 | [job_np_l40acQ-HjaCPdgNjuj9Tk7NJ6](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_np_l40acQ-HjaCPdgNjuj9Tk7NJ6) | 178.78 KB | 30 MB | 728 ms |

P3 grouped 2023–26 reports by season/game ID, required snapshots by capture ID referenced from graded observed production reports, and schedule by season/gameID. SHA256 over TO_JSON_STRING of the whole row was compared on overlapping keys. No duplicate or null identity groups in these scoped comparisons. This is representation equality, not independent verification of the truth of the stored evidence; capture audit still required.

| Object/scope | Missing in dev | Dev-only | Identical | Differing |
| --- | ---: | ---: | ---: | ---: |
| Reports 2023 | 285 | 0 | 0 | 0 |
| Reports 2024 | 285 | 0 | 0 | 0 |
| Reports 2025 | 285 | 0 | 0 | 0 |
| Reports 2026 | 47 | 0 | 194 | 0 |
| Required observed captures | 46 | 0 | 2 | 0 |
| Schedule 2023 | 0 | 0 | 285 | 0 |
| Schedule 2024 | 0 | 0 | 285 | 0 |
| Schedule 2025 | 0 | 0 | 331 | 1 |
| Schedule 2026 | 4 | 3 | 28 | 291 |

**Proposed insert-only refresh:** 902 missing report rows (including unavailable coverage rows; 855 in 2023–25 + 47 in 2026) and 46 missing referenced captures; existing 194 reports, two matching referenced captures, and other dev captures must remain intact. Expected report inventory after copy is 1,096, subject to rerun at execution. No reconstruction or changes to fact/score/box-score APIs, raw tables or production. No copying unrelated snapshots. Validate IDs, explicit column compatibility and strict observed lineage before DML; recheck expected insert counts atomically and verify exact parity afterward.

P4 compared normalized phase/status and stored week/date on shared schedule keys; 2023–25 scope fields match exactly, including the one 2025 full-row difference. For 2026: 0 differences in phase/week/date, **284 status differences**, and **237 production report games affected by missing schedule or mismatched scope fields**, predominantly status. Missing IDs: 20261226_WSH@MIN, 20270102_WSH@JAX, 20270102_KC@LAC, 20261226_CIN@IND. Dev-only IDs: 20261227_WSH@MIN, 20261227_CIN@IND, 20261020_DAL@PHI. These may be stale/test rows; do not delete or overwrite indiscriminately. A report-only refresh is insufficient because the backend relies on final/nonfinal schedule status. Propose a bounded 2026 schedule reconciliation of the four missing keys and 284 differing statuses, preserving unrelated dev fields/rows. Review the three dev-only keys separately (no deletion without explicit approval), verify exact canonical regular/postseason scope and report linkage, and only then resume MM-3. No broad copy or destructive replacement. Exact job SQL and results available in the linked receipts while retained.

**STOP:** Await owner approval of concrete dev-only DML scope or alternative; no table/view creation, source/API assignment, application code, deployment or production change.


## Owner-approved targeted development refresh — January 1, 2027 ET

Christian approved alignment of the three existing dev tables; no replacement, deletion, schema change, new object, regrading, external API call, production write or deployment. Studio executed one guarded multi-statement transaction at 2:26–2:27 PM ET.

| Receipt | Job link | Processed / billed | Duration |
| --- | --- | ---: | ---: |
| P5 top-level column parity | [job_lJPS81zrOD_ieuagmnRltv2z8xi8](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_lJPS81zrOD_ieuagmnRltv2z8xi8) | 40 MB / 40 MB | 412 ms |
| D1 guarded dev-only transaction | [job_Bkw8KmrYtTwcljBgNOu4l3v-Wjef](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_Bkw8KmrYtTwcljBgNOu4l3v-Wjef) | Parent script aggregate not captured; individual child statements available in receipt | 25 s (25 statements, SUCCESS) |
| P6 independent post-commit verification | [job_JcYxk0D4Zya1_2GK0G4jIxcUTnPJ](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_JcYxk0D4Zya1_2GK0G4jIxcUTnPJ) | 126.78 MB / 127 MB | 1.957 s |

P5 verified top-level column count, order, data type and nullability (28/28 report, 22/22 snapshot, 19/19 schedule), with explicit column lists. D1 asserted the source/dev report counts and unique keys, all 194 overlapping rows identical, required 48 observed captures with exact game ID/capture ID/payload hash/status/pre-kickoff/model/ruleset/learning-run lineage, matching two existing required captures, unique dev captures, 2026 unique schedule keys, exactly four approved missing schedule IDs and 284 status differences. All assertions passed; INSERT-only for missing reports/captures/schedule and UPDATE only gameStatus for overlapping 2026 games with normalized status discrepancies. Asserted affected counts: 902 report inserts, 46 capture inserts, 4 schedule inserts, 284 status updates. Before COMMIT, verified 1,096 exact full-row report matches, 48 exact dev observed lineages and no missing/mismatched gameStatus on canonical 2026 schedule. COMMIT and final status SELECT both succeeded. Original capture environment marker, versions, timestamps, hashes, grade and all nested claim values retained; no relabeling.

P6 verified independently after commit:

| Season | Observed graded | Reconstructed graded | Unavailable | Claim count |
| --- | ---: | ---: | ---: | ---: |
| 2023 | 0 | 269 | 16 | 8,078 |
| 2024 | 0 | 269 | 16 | 8,129 |
| 2025 | 0 | 269 | 16 | 8,067 |
| 2026 | 48 | 177 | 16 | 6,797 |
| Total | 48 | 984 | 64 | 31,071 |

1,096 matched report rows with zero full-row differences; 1,032 graded, zero missing profile/read components and zero label mismatches. 69 dev captures total, 69 unique, 48 required; all 48 observed reports match exactly with full lineage as above. No missing schedule for a report; no graded report has a nonfinal schedule. 2023–26 production schedule keys all present and zero normalized gameStatus mismatches.

**Residual scope / limitations:** P6 also found 286 shared-key gameStatusCode discrepancies across 2023–26. Only gameStatus was authorized/changed on overlapping schedule rows, not status-code or unrelated fields. The three approved-preserved dev-only schedule rows (20261020_DAL@PHI, 20261227_CIN@IND, 20261227_WSH@MIN) are Regular Season / Scheduled, not canonical production IDs; these can affect pending/full schedule totals, not the matched graded report counts. Do not claim complete schedule row parity. Investigate separately and seek explicit approval for any further DML or removal; do not delete automatically. MM-3 dataset coverage blocker resolved for graded evidence; exact full schedule reconciliation, API contract and view evaluation remain outstanding. No backend source changes or view creation. Transaction SQL and child job receipts linked above.
