# GameLens Admin Claim Health — Metric Matrix Enhancement

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. This document preserves its original checkpoint.

**Date:** 2026-12-20  
**Status:** Data discovery completed; draft product/API specification for review. Not implemented.  
**Scope:** 2026 season report, Claim Trends; regular season and postseason, same existing season/phase/week semantics.  
**Source branch:** `learning-lite`; independent of the current calendar-capture and daily-grader rollout tests.  
**Owner:** GameLens Admin / Learning Lite. Christian will participate in the Lovable review and approve the intended frontend behavior before communication or implementation there.

## 1. Why this enhancement exists

During QA of Claim Trends, Christian selected Defensive Control. The existing Grade Breakdown showed how many claims held up, missed or were neutral/mixed, but largely repeated information already visible in the area comparison and weekly timeline. The page identified a decline without identifying its metric-level composition.

**Product goal:** turn the existing area diagnostic from a grade-distribution report into an investigation tool: which stored claims and metric associations changed, how much evidence supports that conclusion, and which claims should be reviewed next?

The [original Admin API MVP notes](../GameLens_Admin_API.md), dated May 24, specify `metric_matrix` (§9.1), feature/surface and feature/metric matrices, week trends, confidence trends and game drilldown as future enhancements. They describe the older 2025 run-based pilot. That pilot is historical evidence, not the implementation contract for today's 2026 report. The live Learning Lite season report already reads saved game-level grades and supports week/game drilldown. Build on that contract, not the older training-run pipeline.

### Non-goals

- Do not adjust claim selection, weight metrics, relabel existing grades, recalibrate confidence or change Matchup Lean/winner selection.
- Do not imply that an individual metric's claim-validation rate is a measure of winner prediction.
- No new BigQuery destination table, historical regrade, recurring aggregate refresh, Cloud Run job, scheduler, API credentials, or ingestion/capture changes are anticipated for v1.
- Do not revive the 2025 pilot's training-table pipeline, change its endpoint, or combine its results with the 2026 season report.
- No Lovable changes or communications in the discovery/documentation checkpoint. No production deployment, release merge, or change to the active learning-lite testing plan.

## 2. Read-only discovery: actual evidence

Two interactive BigQuery SELECT queries ran in the signed-in console on 2026-12-20 at approximately 10:20–10:21 a.m. ET, against `nfl-stream-406420.GameLens.claim_health_games` (production evidence, read only). The local CLI was blocked by credential-store filesystem permissions; the existing signed-in console was used instead. No application changes or dataset writes.

Cohort: stored `status='graded'`, season 2026, regular season, Weeks 7–10 and 11–14, using the exact stored `core_area` and `metric` fields. The latter compares the same date ranges as Christian's screenshot. Rates are held up / (held up + missed + neutral/mixed). No unavailable claims occur in this cohort. Query estimates were 299.78 KB and 406.52 KB processed respectively; these are console scan estimates, not invoiced costs.

- [Metric and area reconciliation BigQuery job](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_qVJaGsXRSMdz7M36PRVjjj6qz4rZ?project=nfl-stream-406420)
- [Metric inventory and Defensive Control claim-types BigQuery job](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_eTiAqDmOzpki51F-y1UhbF6V4k84?project=nfl-stream-406420)
- Reproducible SELECT SQL: appendix A and B below.

### 2.1 Defensive Control reconciles to the existing screen

| Stored metric association | Earlier held up / eligible | Earlier missed / mixed | Later held up / eligible | Later missed / mixed | Change (pp) | Earlier/later distinct games |
|---|---:|---:|---:|---:|---:|---:|
| Points Allowed Per Play | 130/192 (67.71%) | 51 / 11 | 122/201 (60.70%) | 60 / 19 | -7.01 | 51 / 55 |
| No assigned metric (broader claims) | 37/54 (68.52%) | 15 / 2 | 29/53 (54.72%) | 19 / 5 | -13.80 | 51 / 51 |
| **Area total** | **167/246 (67.89%)** | **66 / 13** | **151/254 (59.45%)** | **79 / 24** | **-8.44** | **54 / 57** |

The two row groups sum exactly to the existing area grade counts for both periods. Distinct-game counts must not be added across metrics because games can contribute to multiple rows.

Evidence provenance: Weeks 7–10 had 246 reconstructed and zero saved-pregame claims; Weeks 11–14 had 193 reconstructed and 61 saved-pregame claims. Of the latter, the named metric group had 156 reconstructed and 45 saved; broader claims had 37 reconstructed and 16 saved. Do not label this comparison a strictly observed live-model trend; the evidence mix changes.

**Finding:** 393 of 500 Defensive Control claims (78.6%) were associated with one named metric, `points_allowed_per_play`. The other 107 had no named metric. This is not evidence that every defensive metric in the registry performed poorly. It is evidence about which named metric the current claim surfaces actually use and their stored grades.

An optional descriptive decomposition illustrates the total area decline: named metric held-up contribution to the area rate fell from 130/246 to 122/254 (-4.81 pp); broader-claim contribution fell from 37/246 to 29/254 (-3.62 pp). Their sum is the -8.44 pp change, subject to rounding. This combines each group's rate and relative volume; it is not a causal determination or a statistical significance claim. Do not present it as the metric's own validation-rate delta (-7.01 pp).

### 2.2 Named metric coverage in the same eight-week cohort

| Core area | Stored claims | No assigned metric | Distinct named metrics | Named metric keys |
|---|---:|---:|---:|---|
| Defensive Control | 500 | 107 | 1 | points_allowed_per_play |
| Disruption and Turnovers | 714 | 314 | 1 | turnover_margin_per_game |
| Offensive Output | 916 | 114 | 4 | 1st_down_rate, yards_per_pass, yards_per_play, yards_per_rush |
| Scoring Efficiency | 1,371 | 220 | 4 | points_per_play, red_zone_efficiency, td_rate, third_down_pct |
| Total | 3,501 | 755 | 10 | Unique across these four areas in this cohort |

A matrix should only show metric keys actually represented in the selected graded evidence. Do not fabricate rows/scores for all registered metrics: absence means no assigned claim in this cohort, not zero accuracy or metric failure. Offer a compact coverage count, not an exhaustive ungraded registry table. The ten-key inventory is specific to Weeks 7–14; it is not a season-wide guarantee.

### 2.3 Claim attribution is not the same as independent metric predictions

The named Defensive Control metric appeared across four claim surfaces:

| Claim type | Earlier claims (held up / missed / mixed) | Later claims (held up / missed / mixed) | Interpretation |
|---|---:|---:|---|
| category_summary | 51 (33 / 15 / 3) | 55 (32 / 18 / 5) | Summary may be assigned a primary-driver metric proxy |
| core_area_comparison | 51 (35 / 14 / 2) | 51 (28 / 18 / 5) | No assigned metric; group comparison |
| core_area_summary | 51 (35 / 13 / 3) | 51 (31 / 15 / 5) | 3 earlier and 2 later had no assigned metric |
| metric_highlight | 42 (31 / 9 / 2) | 42 (28 / 10 / 4) | Direct metric claim |
| team_comparison_metric | 51 (33 / 15 / 3) | 55 (32 / 18 / 5) | Direct metric claim |

The `core_area_summary` and `category_summary` extractor can assign the first driver metric as a proxy via `apply_primary_driver_proxy`. Validation checks a metric first when present, otherwise the configured group/profile comparator. The claim report persists the resulting metric, type and grade. Therefore the matrix describes **claim validation by stored metric association**; a summary proxy and a direct metric claim are different surfaces, and several correlated claims can reuse the same metric in one game. Counting every preserved claim reproduces today's area validation denominator. Show eligible claim counts and distinct games; do not claim these are independent observations or silently deduplicate them. A distinct-game/metric analysis is a future research view with its own denominator, not a change to production grading.

## 3. Data and contract ownership

| Component | Existing role | V1 proposal |
|---|---|---|
| `GameLens.claim_health_games` | One game report including repeated `claims` | Reuse persisted claims, no writes/schema migration anticipated |
| [report.py](../../ops/claim_health/report.py) | Stores claim_key, claim_type, claim_text, metric, category, claimed_team/side, source_field_path, core_area/area_source, validation_result, actual_team/side/gap/gap_bucket | Unchanged |
| [season-report service](../../services/admin_claim_health_season.py) | Reads production evidence; groups claims by core_area and validation_result; builds season, phase/week, game summaries | Extend read-only aggregate key to include stored metric (and claim type for optional detail); preserve existing totals |
| [Admin routes](../../routes/admin_claim_health_routes.py) | Admin-only GET `/admin/gamelens/claim-health/season`; legacy 2025 endpoint separate | Reuse route and auth, no public endpoint change |
| [metric registry](../../analytics/metric_registry.py) | Canonical metric labels and metadata | Resolve display labels; fallback to stored key if unknown. Do not infer/reassign historic metric or area from today's registry |
| [claim extraction](../../agg/gamelens_training/build_claim_training_examples.py) / [validation](../../agg/gamelens_training/update_claim_training_validation.py) | Extracts direct claims and proxy assignments and computes stored outcomes | Unchanged |
| Lovable Admin | Current area table, comparison, timeline, week drilldown | Replace redundant grade breakdown in selected area with metric diagnostics, after API verification and Christian's review |

The existing endpoint returns `summary.areas`, `weeks[].summary.areas`, `by_evidence`, and specific game claims only when a game is requested. It does not expose metric aggregations or the stored metric metadata in individual game claims today. This is primarily a small additive backend API change followed by frontend work. It is not purely a frontend transformation: the current API does not send the necessary fields.

The stored report does not persist the two opposing postgame metric values within each claim record. It does preserve actual side/team, gap and gap bucket. Do not mislabel a gap as an absolute measurement or invent individual values. A separately verified join to the accepted Facts by game, metric and team could provide both absolute values later; not needed for the v1 matrix.

## 4. Proposed product experience

Keep the existing area comparison, current selected week ranges, and weekly area timeline. In the selected-area detail, **replace**, rather than supplement, the existing Grade Breakdown with Metric Validation.

Default table:
- Metric label (or clear **No assigned metric** row for group/profile claims). Keep the existing four-area table as the selector; no separate tab.
- Earlier held-up % + numerator/eligible count, later held-up % + numerator/eligible count.
- Signed change in percentage points; color is secondary to explicit +/- and labels.
- Distinct games available in expanded details or tooltip; count of held-up, missed, neutral/mixed and unavailable for each comparison range. Preserve existing grade names.
- Seasonal rate or evidence split in details if useful; do not duplicate the existing top-level report with additional cards.
- Default order most negative change first for named metrics, with broader claims clearly labeled, separated/last. Allow reordering by recent sample or recent validation later if useful.
- Show number of named metrics in the selected comparison where it clarifies limited coverage; don't imply metric diversity that the grades do not support.

Example using the actual data above:

| Metric | Weeks 7–10 | Weeks 11–14 | Change |
|---|---:|---:|---:|
| Points Allowed Per Play | 67.7% (130/192) | 60.7% (122/201) | -7.0 pp |
| No assigned metric | 68.5% (37/54) | 54.7% (29/53) | -13.8 pp |

Expanding a named metric reveals grade counts, distinct graded games, evidence source and claim-type composition (direct metric claims vs summary/proxy associations where known). Reuse the existing weekly timeline: when a metric is selected, show that metric's weekly rate and denominator, with a clear return to the area trend. No new permanent chart or duplicate summary section.

**Drilldown:** Reuse the existing week/game navigation. On a metric selection, use the chosen week to surface matching games by metric and grade counts; then open existing game detail filtered to exact stored metric (or no assigned metric) and the selected area. Show claim text if available, claim type/source path when text is absent, named team, actual leading team/side, stored grade, evidence provenance and capture lineage already present. Never silently attribute a no-metric claim to a named metric. Full-range raw claim exports, paged diagnostic endpoints and joins to postgame facts are optional later work, not prerequisites. Avoid loading all season claim texts or issuing one request per game during the season render.

### Interpretation and quality guardrails

- Graded games only, same season/regular-postseason/week filters and completed-window policy as existing Claim Trends. Pending finals/pending grades cannot distort rates.
- Held-up rate = validated / eligible; eligible = validated + not_validated + neutral_mixed. Keep unavailable separate and included in total, not eligible. Unknown/invalid grade must be surfaced as a contract/data-quality error, never silently coerce to neutral.
- Sum counts over selected weeks and then divide; never average weekly percentages or percentages across metrics. Match current area rates and denominators. Show delta in pp only if both periods have eligible evidence.
- No evidence = no rate (null, display dash/No graded claims); 0% is reserved for an eligible cohort with zero validations. Do not manufacture a zero row for an absent metric. A metric appearing in only one range remains visible; the unrepresented range shows no evidence.
- Do not rank small samples as strong or weak without labeling their counts. No statistical significance threshold is approved; display count and distinct-game context, and review threshold/caution policy only if a real use case emerges.
- Preserve observed (UI: Saved pregame) vs reconstructed provenance and comparison-level mix; avoid treating reconstructed as contemporaneous live-model evidence. An observed-only view is a later optional filter, not silently substituted for the existing all-evidence default.
- Graded claim identity is game_id + claim_key; the existing grade contract, claim deduplication and duplicate-report-row guard must be preserved. Correlated summary claims are still counted individually because the area denominator is claim-based.
- Keep known metric quality warnings such as snap data issues separate from the matrix; no new waiver or correction. Claim health can flag a research candidate but cannot diagnose source-data defects or justify automatic algorithm changes by itself.

## 5. Proposed additive API contract (review before coding)

Keep the existing GET routes and backwards compatibility. Extend the season-report aggregate query to group per game by `core_area, metric, claim_type, validation_result` or a similarly bounded result. Every aggregate old area/grade count must still be derived from those same stored rows; do not query a second training table or duplicate counts. For empty/NULL metric use a dedicated null/unassigned key; no text sentinel that can collide with a real stored key.

Add metric rows to the relevant existing scope summaries, e.g. `summary.metric_matrix` and `weeks[].summary.metric_matrix` (the exact final field placement requires API review):
 
```json
{
  "metric_matrix": [
    {
      "core_area": "Defensive Control",
      "metric": "points_allowed_per_play",
      "label": "Points Allowed Per Play",
      "association": "named_metric",
      "validated": 122,
      "not_validated": 60,
      "neutral_mixed": 19,
      "unavailable": 0,
      "total": 201,
      "eligible": 201,
      "validation_rate": 0.6069651741,
      "distinct_games": 55,
      "evidence_counts": {
        "saved_pregame": 45,
        "reconstructed": 156,
        "unavailable": 0
      }
    }
  ]
}
```

This example uses the actual Weeks 11–14 aggregate, rounded only for display/document purposes. Existing season/week API does not return custom-range aggregates; Lovable can sum weekly metric counts for its existing comparison range. Because weeks are disjoint for a scheduled season/phase, distinct games per same metric/area row can be summed across those weeks after duplicate safeguards. Do not add game counts across metric rows, claim types, or evidence overlaps. Return all base integer counts (not formatted strings), rate as 0–1 or null, stable metric key and label, and clear provenance breakdown. If a richer evidence/surface split is included, use the same grade count structure so validation can be recomputed for those cohorts; above fields are the minimum proposed display counts. For null metric, association is `no_assigned_metric`, label is `No assigned metric`, and metric is null. Unknown metric keys retain the stored value and are not dropped.

For week view, add compact per-game metric counts where necessary for the existing game navigation (no raw claim text in bulk). For game view only, extend existing `game.claims[]` additively with nullable stored `metric`, `claim_type`, `category`, `claimed_team`, `claimed_side`, `actual_team`, `actual_side`, `actual_gap`, `actual_gap_bucket`, and `source_field_path` where present. Keep original claim_id, core_area, claim_text and grade unchanged. No grade reprocessing. A summary with a metric association should be distinguishable from a direct claim by its stored type; a null metric remains unassigned.

**Performance boundary:** season and week summaries return aggregates, not all claim text. Use existing report query and avoid additional BigQuery calls on normal season render. Check payload size and query scan estimate before/after; additive output must remain reasonable. No new schedule or image deployment needed for discovery. Only after tests, separately approve any dev API deployment. Do not introduce cache/snapshot tables before measuring a need.

## 6. Implementation checkpoints and acceptance criteria

### A — Discovery and specification (this document)
- [x] Read actual metric and grade counts for the same defensive comparison.
- [x] Reconcile exact grade totals to Admin screenshot.
- [x] Inventory all four areas in the same cohort and classify defensive claim surfaces.
- [x] Record SQL receipts, limits and product recommendation.
- [ ] Christian reviews/accepts product scope, particularly narrow metric coverage, unassigned-metric row and existing-week/game drilldown.

### B — Backend only; separately approved implementation
- [ ] Implement smallest additive read-only change in `services/admin_claim_health_season.py` and `tests/test_admin_claim_health_season.py`; inspect current code and exact branch before editing. Route/auth normally unchanged.
- [ ] Unit fixtures: multiple metrics and claim types with matching area counts; unassigned/blank/unknown metric keys; unavailable-only and zero eligible groups; metric present only in one window; same game contributes to multiple metric/surface rows; distinct game deduplication; observed/reconstructed split; phase isolation; pending game exclusions; existing game details preserved.
- [ ] Existing Admin test checks still pass (auth must reject before read; legacy pilot requires run_id; invalid scopes; no-pick/capture lineage; pending finals; game versus week scope; duplicate report safeguards). Add missing edge-case tests if not already covered.
- [ ] Reconcile actual API against appendix A: 246 and 254 claims; 167 and 151 held up; 192/201 named metric claims; 54/53 unassigned; all 4 grade counts; exactly 54/57 distinct area games. Validate separately against the full season and one saved-pregame and one reconstructed game.
- [ ] Verify no writes/regrading/ingestion/Cloud Scheduler changes, and compare query bytes, response size and latency before/after. Confirm old API clients remain compatible.
- [ ] Dev-only API exposure and test after separate approval, no production deploy or merge assumed.

### C — Lovable collaboration; Christian involved
- [ ] Review API samples and confirmed results together; agree on the exact replacement layout and drilldown interaction.
- [ ] Draft a concise Lovable handoff using the verified response, not invented percentages/schema. Christian reviews it before any message is sent or implementation request is made.
- [ ] Lovable implements only the agreed replacement; retain area table, week selectors, provenance and existing game navigation. Verify on desktop/mobile.
- [ ] QA real Defensive Control and Scoring Efficiency/Offensive Output with multiple metrics; no named-metric rows when evidence is absent; compare counts, deltas and expandable claims to BigQuery. Preserve 2025 pilot behavior. Check selected-window semantics and missing-data/loading/error states.
- [ ] Document exact UI and API contract, code/test changes, validation receipts and scope before considering release. Coordinate deployment with the active Learning Lite release plan; do not rush the running calendar tests.

### D — Future questions, not v1 blockers
1. Does a single named Defensive Control or Disruption metric represent overly narrow claim-selection coverage, or is that intentionally the only eligible metric for these surfaces? Audit selection/gating against the registry and actual pregame payloads, not just the grade report.
2. Which metrics deteriorate/worsen? Is it within-rate change, different claim mix, or a change in evidence provenance? If justified, display contribution-to-area-rate changes as an explicitly descriptive decomposition.
3. Should surface and metric matrices be linked for investigating duplicate/correlated metric claims? Start with direct-vs-proxy breakdown, add independently defined game-metric cohort only if useful.
4. Feature-metric validation (the original pilot roadmap idea): measure feature-context buckets within a metric, with chronological pregame-only feature availability and held-out future results. This requires additional feature-enrichment evidence; it is not a frontend-only extension of stored grades.
5. Confidence drift, metric quality and algorithm changes are separate follow-ups. A low metric validation rate alone does not establish causality or justify automatic removal, weighting or retraining.

## Appendix A — exact defensive comparison query (read only)

```sql
WITH cohort AS (
  SELECT r.game_id, r.evidence, c.metric, c.validation_result,
    SAFE_CAST(REGEXP_EXTRACT(TRIM(r.game_week), r'([0-9]+)$') AS INT64) AS wk
  FROM `nfl-stream-406420.GameLens.claim_health_games` r
  CROSS JOIN UNNEST(r.claims) c
  WHERE r.season = '2026' AND r.status = 'graded'
    AND LOWER(TRIM(r.season_type)) = 'regular season'
    AND c.core_area = 'Defensive Control'
), scoped AS (
  SELECT IF(wk BETWEEN 7 AND 10, 'Weeks 7-10', 'Weeks 11-14') AS period,
    COALESCE(NULLIF(TRIM(metric), ''), '(no assigned metric)') AS metric,
    game_id, evidence, validation_result
  FROM cohort WHERE wk BETWEEN 7 AND 14
)
SELECT period, IF(GROUPING(scoped.metric)=1, 'AREA TOTAL', scoped.metric) AS metric,
  COUNT(*) AS claims, COUNT(DISTINCT game_id) AS games,
  COUNTIF(validation_result='validated') AS held_up,
  COUNTIF(validation_result='not_validated') AS missed,
  COUNTIF(validation_result='actual_neutral_or_mixed') AS neutral_mixed,
  COUNTIF(validation_result='unavailable') AS unavailable,
  COUNTIF(evidence='observed') AS saved_claims,
  COUNTIF(evidence='reconstructed') AS reconstructed_claims,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(validation_result='validated'),COUNTIF(validation_result IN ('validated','not_validated','actual_neutral_or_mixed'))),2) AS held_up_pct
FROM scoped
GROUP BY GROUPING SETS ((period, scoped.metric), (period))
ORDER BY metric, period DESC
```

## Appendix B — exact metric inventory and defensive claim-type query (read only)

```sql
WITH claims AS (
  SELECT r.game_id, r.evidence, SAFE_CAST(REGEXP_EXTRACT(TRIM(r.game_week), r'([0-9]+)$') AS INT64) AS wk,
    c.core_area, NULLIF(TRIM(c.metric),'') AS metric, c.claim_type, c.validation_result
  FROM `nfl-stream-406420.GameLens.claim_health_games` r CROSS JOIN UNNEST(r.claims) c
  WHERE r.season='2026' AND r.status='graded' AND LOWER(TRIM(r.season_type))='regular season'
), scoped AS (
  SELECT *, IF(wk BETWEEN 7 AND 10,'Weeks 7-10','Weeks 11-14') AS period
  FROM claims WHERE wk BETWEEN 7 AND 14
)
SELECT 'Area metric inventory' AS view, core_area AS cohort, '' AS detail,
  COUNT(DISTINCT metric) AS named_metrics, STRING_AGG(DISTINCT metric, ', ' ORDER BY metric) AS metric_keys,
  COUNT(*) AS claims, COUNTIF(metric IS NULL) AS no_metric, COUNTIF(validation_result='validated') AS held_up,
  COUNTIF(validation_result='not_validated') AS missed, COUNTIF(validation_result='actual_neutral_or_mixed') AS mixed,
  COUNTIF(validation_result='unavailable') AS unavailable
FROM scoped GROUP BY core_area
UNION ALL
SELECT 'Defense claim types', period, CONCAT(claim_type,' / ',evidence),
  COUNT(DISTINCT metric), STRING_AGG(DISTINCT metric, ', ' ORDER BY metric),
  COUNT(*), COUNTIF(metric IS NULL), COUNTIF(validation_result='validated'), COUNTIF(validation_result='not_validated'),
  COUNTIF(validation_result='actual_neutral_or_mixed'), COUNTIF(validation_result='unavailable')
FROM scoped WHERE core_area='Defensive Control' GROUP BY period, claim_type, evidence
ORDER BY view, cohort, detail
```

## Decision checkpoint

The matrix is feasible from current stored evidence. A quick implementation is plausible, but the finding of concentrated named-metric attribution means the user-facing matrix should be compact, emphasize coverage and count context, and distinguish broader and proxy claims rather than fabricate a full registry scorecard. Seek Christian's review before backend implementation; communication with Lovable remains a later collaborative checkpoint. This document neither approves runtime edits nor changes the current Learning Lite rollout gates.
