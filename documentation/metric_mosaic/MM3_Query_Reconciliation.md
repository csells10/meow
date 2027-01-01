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

## B — Hierarchy and Metric Map candidate (pending)

Version-controlled graded evidence CTE: [queries/metric_mosaic_evidence_v1.sql](../../queries/metric_mosaic_evidence_v1.sql). The three identifier placeholders are intended to be bound by the runtime environment only; values remain typed query parameters. This is a draft source fragment, not a deployed view or complete API. It selects one graded report/game with nested grouped claim counts (not one game per claim), stored metadata/lineage, strict capture candidate matching and explicit multiplicity flag. Future consumer must reject identity/lineage/invalid-grade errors before returning accepted totals. No scope widening, pending handling, cohort filters, API or actual runtime wiring yet. Game-only detail conditional on game_id; no raw season text.

[Executable dev receipt](MM3_M32_Hierarchy.sql) renders that same fragment with literal scope values for Studio and aggregates the four grouping levels. All four areas must reproduce MM-1 W8–11 and W12–15; exact Offensive Output category/metric leaf and alternative-map counts, unknown buckets, direct/proxy attribution, and distinct games are visible. Each level's total and grade/attribution sums reconcile to its area. Distinct games deduplicate independently rather than sum siblings. Expected map example: First Down Rate 70/101 then 38/100, from categorized 57/79 + 31/83 respectively and unassigned-category 13/22 + 7/17 respectively. The two period rows must report zero evidence, grade and rollup errors. No claim of warehouse syntax, latency or cost verification until owner-run receipt.
