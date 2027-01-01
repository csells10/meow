# MM-3.2 — Reusable evidence query and reconciliation

**Date:** January 1, 2027 ET. **Status:** in progress. Owner runs read-only SQL in BigQuery and returns results; no direct BigQuery execution by the assistant in these tests. All queries are restricted to the three approved development tables, project `nfl-stream-406420`, US. No production write, logical view, physical table, job schedule, API integration or deployment.

## A — Development evidence baseline (passed)

[Exact versioned SQL](MM3_M32_Baseline.sql), committed at `da9145564c82ed8302ec9f1ed9b07ac91dbba29a`. Christian returned six JSON rows; job ID, duration and processed/billed bytes were not provided and remain unmeasured. Expected counts from MM-1 and MM-2 reconcile exactly.

| Scope | Evidence | Rows / games | Correct | Incorrect | No Pick | No Decision | Decided accuracy | Claims | Offensive held / eligible |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Season | Observed | 48 / 48 | 22 | 7 | 18 | 1 | 22/29 (75.86%) | 1,451 | 191/375 |
| Season | Reconstructed | 177 / 177 | 77 | 47 | 52 | 1 | 77/124 (62.10%) | 5,346 | 815/1,401 |
| W8–11 | All | 56 / 56 | 24 | 8 | 24 | 0 | 24/32 (75.00%) | 1,719 | 304/457 |
| W12–15 | All | 61 / 61 | 29 | 15 | 16 | 1 | 29/44 (65.91%) | 1,853 | 233/475 |
| Week 15 | Observed | 15 / 15 | 4 | 4 | 6 | 1 | 4/8 (50.00%) | 454 | 56/118 |
| Week 15 | Reconstructed | 1 / 1 | 1 | 0 | 0 | 0 | 1/1 (100%) | 30 | 5/9 |

Across all six rows: zero unknown result, invalid grade, observed lineage error, or nonfinal graded report; report rows equal distinct games. 225 unique graded 2026 regular-season games and 6,797 claims. Overlapping windows must not be summed. Claim-validation and decided-game accuracy are distinct outcomes. The 75.86% observed season figure excludes 18 No Pick and one No Decision. Mixed evidence window comparisons are descriptive, not estimates of an original live model's performance.

The existing season service reads normalized `gameStatus`, not `gameStatusCode`. Remaining 286 status-code discrepancies do not affect this graded baseline; three dev-only scheduled keys remain preserved and outside the graded report projection. Full pending/schedule scope still needs explicit regression; no further DML.

## B — Hierarchy and Metric Map candidate (passed)

Version-controlled graded evidence CTE: [queries/metric_mosaic_evidence_v1.sql](../../queries/metric_mosaic_evidence_v1.sql). The three identifier placeholders are intended to be bound by the runtime environment only; values remain typed query parameters. This is a draft source fragment, not a deployed view or complete API. It selects one graded report/game with nested grouped claim counts (not one game per claim), stored metadata/lineage, strict capture candidate matching and explicit multiplicity flag. Future consumer must reject identity/lineage/invalid-grade errors before returning accepted totals. No scope widening, pending handling, cohort filters, API or actual runtime wiring yet. Game-only detail conditional on game_id; no raw season text.

[Executable dev receipt](MM3_M32_Hierarchy.sql) renders that same fragment with literal scope values for Studio and aggregates the four grouping levels. All four areas must reproduce MM-1 W8–11 and W12–15; exact Offensive Output category/metric leaf and alternative-map counts, unknown buckets, direct/proxy attribution, and distinct games are visible. Each level's total and grade/attribution sums reconcile to its area. Distinct games deduplicate independently rather than sum siblings. Expected map example: First Down Rate 70/101 then 38/100, from categorized 57/79 + 31/83 respectively and unassigned-category 13/22 + 7/17 respectively. The two period rows must report zero evidence, grade and rollup errors. No claim of warehouse syntax, latency or cost verification until owner-run receipt.

### Owner-run B receipt — January 1, 2027

Christian returned both expected rows plus a BigQuery job-information screenshot. End time **2:39:48 PM EST**, duration **1.784 s**, **2.83 MB processed / 30 MB billed**, 25,310 slot-ms, INTERACTIVE, GoogleSQL. Job ID not provided. Tested SQL committed at `6b2b1d65d7874311fd12ceb3e48e89b77f286410`. This is a two-window grouped diagnostic measurement, not yet the API incremental cost or warm p95.

| Scope | Games / report rows | Claims | Defensive Control | Disruption and Turnovers | Offensive Output | Scoring Efficiency |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| W8–11 | 56 / 56 | 1,719 | 161/251 | 131/342 | 304/457 | 416/669 |
| W12–15 | 61 / 61 | 1,853 | 151/272 | 176/376 | 233/475 | 368/730 |

All four area counts reproduce MM-1 exactly. Both rows show zero evidence errors, invalid grades and rollup errors, including total, held, missed, mixed, unavailable, direct and proxy counts.

| Offensive Output hierarchy | W8–11 held/eligible (games) | W12–15 held/eligible (games) |
| --- | ---: | ---: |
| Offensive Rhythm | 112/151 (56) | 68/154 (61) |
| ↳ 1st_down_rate | 57/79 (52) | 31/83 (55) |
| ↳ yards_per_play | 55/72 (50) | 37/71 (49) |
| Passing Game / yards_per_pass | 70/103 (55) | 57/103 (56) |
| Rushing Game / yards_per_rush | 58/91 (53) | 45/100 (55) |
| Unassigned category | 64/112 (56) | 63/118 (59) |
| ↳ 1st_down_rate | 13/22 (22) | 7/17 (17) |
| ↳ yards_per_pass | 9/13 (13) | 8/14 (14) |
| ↳ yards_per_play | 5/8 (8) | 4/7 (7) |
| ↳ yards_per_rush | 4/13 (13) | 10/21 (21) |
| ↳ No metric | 33/56 (56) | 34/59 (59) |

| Alternative Metric Map | W8–11 held/eligible (games) | W12–15 held/eligible (games) | W8–11 direct/proxy | W12–15 direct/proxy |
| --- | ---: | ---: | ---: | ---: |
| 1st_down_rate | 70/101 (52) | 38/100 (55) | 52/49 | 55/45 |
| yards_per_pass | 79/116 (55) | 65/117 (56) | 48/68 | 47/70 |
| yards_per_play | 60/80 (50) | 41/78 (49) | 49/31 | 49/29 |
| yards_per_rush | 62/104 (53) | 55/121 (55) | 38/66 | 45/76 |
| No metric | 33/56 (56) | 34/59 (59) | 0/0 | 0/0 |

Four category rows sum to the Offensive Output area, and five map rows independently sum to that same area. The first-down rate cross-category sum reproduces the predicted 70/101 and 38/100; distinct games remain 52 and 55 rather than 74 and 72 (overlapping game membership). Named-metric direct and proxy counts partition those associations in these periods. Unassigned category includes named summary proxies, not necessarily missing metrics. Within category, First Down Rate fell 72.15% to 37.35% (-34.80 pp); across categories it fell 69.31% to 38.00% (-31.31 pp). Neither figure establishes a cause, and the earlier/later observed/reconstructed evidence mix is different. B proves the warehouse projection and grouped graded evidence for these windows, not yet runtime API correctness.

## C — Profile/confidence filters and Matchup Read (passed)

[Executable SELECT](MM3_M32_Cohorts.sql) renders the same B evidence fragment for 2026 regular-season scope, with season-to-date and Week 15 summaries. Owner should return two rows, including exact persisted read labels and outcome counts by evidence kind/profile/confidence, plus five test filter cases (profile only, confidence only, both paired, no decided outcomes, empty pair). Counts are derived once per game; selected claim-validation counts reuse the same filtered game membership. Zero-decision and empty selections must return null accuracy. All read/lineage/grade/result error counters should be zero. Expected complete cohort results match MM-2 Q1/Q4, including observed No Clear Edge / Low of 19 games (18 No Pick, one No Decision) and Week 15 subset of seven games (six No Pick, one No Decision). Observed Clear Lean / Medium is 10/12 season and 1/3 Week 15, not 10/12 or 1/3 claim validation. Strong Profile alone should include all represented confidence buckets, Medium alone all represented strengths; No Clear Edge / High has no matching graded games in verified cohorts. Output includes Offensive Output held/eligible for each exact selection independently of pick accuracy. No writes, view or full API integration.

### Owner-run C receipt — January 1, 2027

Christian returned both expected JSON rows from [Test C](MM3_M32_Cohorts.sql), pinned at `a106161358fba3c3583a1025c71444338b01bc0e`. Job ID, processed/billed bytes and execution time not supplied. All 14 season-to-date and six Week 15 read/evidence groups exactly reproduce MM-2 Q4/Q1 respectively, including exact combined labels, games, correct, incorrect, No Pick, No Decision and decided-only accuracy. 225 distinct season games/6,797 claims and 16 distinct Week 15 games/484 claims. Both scopes have zero evidence errors, profile errors, unknown outcomes or invalid grades.

Exact independent/intersection filter results (winner accuracy shown as correct/decided, separate from Offensive Output validated/eligible). Format: games; correct/decided; Offensive Output held/eligible.

| Filter | Season observed | Season reconstructed | Week 15 observed | Week 15 reconstructed |
| --- | --- | --- | --- | --- |
| Strong Profile only | 10; 8/10; 49/84 | 35; 28/35; 179/278 | 3; 3/3; 17/26 | 0; 0/0; 0/0 |
| Medium confidence only | 20; 16/20; 90/162 | 73; 46/73; 356/565 | 5; 3/5; 17/39 | 0; 0/0; 0/0 |
| Clear Lean + Medium | 12; 10/12; 55/96 | 52; 28/52; 230/398 | 3; 1/3; 7/22 | 0; 0/0; 0/0 |
| No Clear Edge + Low | 19; 0/0; 71/146 | 52; 0/0; 246/419 | 7; 0/0; 26/57 | 0; 0/0; 0/0 |
| No Clear Edge + High | 0; 0/0; 0/0 | 0; 0/0; 0/0 | 0; 0/0; 0/0 | 0; 0/0; 0/0 |

Every zero-decided or zero-game selection returned null accuracy. No Clear Edge + Low, season observed: 18 No Pick and one No Decision, not 19 incorrect. The 71/146 validated claims in that cohort remain available even though no winner outcome was decided. No Clear Edge + Low Week 15 observed: six No Pick and one No Decision. All five tested reconstructed Week 15 selections are empty because its one reconstructed report is Mixed Profile / Low; that report remains represented in the unfiltered cohort. The filter tests demonstrate exact selection and aggregation in SQL, not yet request validation or unchanged legacy API behavior.

## D — Individual claims, contributing games and provenance (passed)

[Executable SELECT](MM3_M32_GameTrace.sql) uses three bounded renderings of the same source projection in a single diagnostic query, because the two known claims span different seasons and the week scope is distinct. This is **not** a proposed three-query API request. The versioned projection extends game-only detail with stored claimed/actual team and side, actual gap bucket, explicit association and conditional raw lineage; also retains the raw confidence field separately from the stored calibrated label. Fields verified against `ops/claim_health/report.py` schema; exact live availability pending. B/C grouped logic unchanged, but all details and complete API still need regression.

Expected one result row:
- `evidence_traces` contains `20261213_CHI@MIA` (observed, original capture ID `capture_ee4063f6f15a142c81f6dbc0`, captured_v1, validated category summary, gap 0.106) and historical control `20230924_IND@BAL` (reconstructed, no original capture/model, historical_v1, neutral/mixed category summary, gap 0.011). Compare exact claim keys, paths, SHA256, original model/ruleset/run, builder hash and capture times to MM-1 Q9. Both are named `third_down_pct` summary proxies despite their claim key metric token being "missing"; use stored fields, not key parsing. Distinct detail keys must equal full detail/grouped counts, no identity fields missing, and selected detail and grouped counts identical. Historical control is warehouse-only, not a change to Admin 2026+ scope.
- `week14_contributing_games` shows the 2026 regular Week 14 Scoring Efficiency / Drive Conversion / Third Down % game counts, zero evidence errors and zero claim-detail/raw-lineage leaks at week scope. The known observed game should appear with selected-group counts equal to its detail. Other games sorted by missed count then ID. No new data source, mutation, view, or deployment.

### Owner-run D receipt — January 1, 2027

Christian returned the expected single JSON result and BigQuery screenshot. Duration **2.788 s**, **63.24 MB processed / 64 MB billed**, 29,571 slot-ms, INTERACTIVE, GoogleSQL. Job ID and precise execution timestamp not supplied. Tested SQL pinned at `8e6677dad1e23129f3d3357c3dd7be1451d6380a`. This diagnostic runs three scoped renderings with detailed claims and exceeds the provisional incremental per-request cost target (50 MB processed / 60 MB billed); it is not the serving query. Measure individual season/week/game scopes independently before acceptance. No new infrastructure justified by this diagnostic alone.

| Game | Evidence/grade | Full details / unique keys / grouped | Selected Third Down % held/eligible | Result |
| --- | --- | ---: | ---: | --- |
| 20230924_IND@BAL | Reconstructed / historical_v1 | 26 / 26 / 26 | 0/2 | No Pick |
| 20261213_CHI@MIA | Observed / captured_v1 | 32 / 32 / 32 | 2/2 | Correct |

Both rows: identity_count=1, lineage_ok=true (reconstructed not an original capture), detail lineage present, zero missing claim identity/source-path values; selected detail counts exactly equal selected grouped counts. Exact MM-1 Q9 traces reproduced:
- IND@BAL claim `20230924_ind@bal|category_summary|supporting|drive_conversion|missing|bal|1|f3d2ce920d`, Drive Conversion leans toward BAL, stored metric third_down_pct, summary_proxy, registry source `matchup_breakdown.category_summaries[0]`, actual neutral/mixed, gap 0.01100000000000001, near_even. Payload SHA256 `fa8d1a99b6e1cf68c30b7b149efb42beee3082c6b69219f18f8d0d1034ef3fd8`, builder hash `95464f59d6321ba7f0f6b39bca72dd075daed19acca511843764ba58ffcd28bf`, no original capture/model/ruleset/run.
- CHI@MIA claim `20261213_chi@mia|category_summary|supporting|drive_conversion|missing|chi|1|e5882d29ff`, Drive Conversion leans toward CHI, stored metric third_down_pct, summary_proxy, same registry path, actual CHI away, validated, gap 0.10600000000000004, clear_edge. Report payload SHA256 `54f1f6c6a1e47b53f897b975fd9e94f29e8ccd74a91e602709e050159dff72b0`, original capture `capture_ee4063f6f15a142c81f6dbc0` 17:02:01.412986 UTC vs 18:00 UTC kickoff, model `sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467`, ruleset `learning_lite_ll3_v1`, learning run `gamelens_2026_observed` all matched. Raw confidence High vs calibrated Medium, significant evidence that separate fields are necessary; use stored calibrated label for cohort filters.

Week 14 Third Down % within Scoring Efficiency / Drive Conversion: **15 distinct games / 15 report rows**, all observed, **14 validated, 9 missed, 3 neutral/mixed, 0 unavailable = 26 eligible** (53.85% validation). Zero evidence errors and zero detail leaks. CHI@MIA contributing counts 2/2 match detail; four games IND@PHI, KC@CIN, LAC@LV, NO@CAR each 0/2 (two missed), TEN@DET 0/1 (one missed). Game detail and week contributor counts verified as separate levels; not a game-level winner-performance calculation.

A–D graded evidence reconciliation is complete for tested scopes. Pending/unavailable coverage, runtime/environment binding, additive response fixtures, auth and no-opt-in regression, individual query costs/latency and API payload sizes remain untested. Do not mark MM-3 complete.
