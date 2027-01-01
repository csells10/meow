# MM-2 — Matchup Read verification (January 1, 2027 ET)

**Status:** Focused read-only evidence returned by Christian from BigQuery; ready for product review. No implementation or MM-3 approval. Project `nfl-stream-406420`, canonical `GameLens.claim_health_games`, `GameLens.pregame_snapshots`, `League.schedule`. Christian ran the four supplied SELECTs and pasted their JSON results in chat. Job IDs, elapsed times, bytes and exact timestamps were not supplied and are not invented. No new persistent objects or writes requested. This adds focused evidence for owner-prioritized profile/Matchup Read, not a rerun of MM-1.

## Q1 — Week 15, 2026 regular season

| Evidence | Profile strength / outcome confidence | Games | Correct | Incorrect | No Pick | No Decision | Accuracy (decided) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Observed | No Clear Edge / Low | 7 | 0 | 0 | 6 | 1 | null |
| Observed | Clear Lean / Medium | 3 | 1 | 2 | 0 | 0 | 33.33% |
| Observed | Mixed Profile / Low | 2 | 0 | 2 | 0 | 0 | 0% |
| Observed | Strong Profile / Medium | 2 | 2 | 0 | 0 | 0 | 100% |
| Observed | Strong Profile / High | 1 | 1 | 0 | 0 | 0 | 100% |
| Reconstructed | Mixed Profile / Low | 1 | 1 | 0 | 0 | 0 | 100% |

All rows report zero pending/unavailable; exact combined labels returned (e.g. Clear Lean / Medium Outcome Confidence). Observed 15 games, 8 decided, 4 correct, 4 incorrect, six No Pick, one No Decision = 50% decided accuracy. Reconstructed one game, 1/1 correct. Total 16 games, 5/9 decided if deliberately pooled descriptively (not a live-model performance estimate).

## Q2–Q3 — Profile metadata coverage and exact label consistency

| Season | Evidence | Graded games | Missing profile type / strength / confidence / combined label | Distinct read combinations | Mismatch counts (type / strength / confidence / combined) |
| --- | --- | ---: | --- | ---: | --- |
| 2023 | Reconstructed | 269 | 0 / 0 / 0 / 0 | 8 | 0 / 0 / 0 / 0 |
| 2024 | Reconstructed | 269 | 0 / 0 / 0 / 0 | 8 | 0 / 0 / 0 / 0 |
| 2025 | Reconstructed | 269 | 0 / 0 / 0 / 0 | 8 | 0 / 0 / 0 / 0 |
| 2026 | Observed | 48 | 0 / 0 / 0 / 0 | 6 | 0 / 0 / 0 / 0 |
| 2026 | Reconstructed | 177 | 0 / 0 / 0 / 0 | 8 | 0 / 0 / 0 / 0 |

All 1,032 graded reports have non-null queried profile/read metadata; no mismatch between persisted components and payload fields or the exact combined label format. All five cohorts return the same five represented strength labels: Clear Lean, Mixed Profile, No Clear Edge, Strong Profile, Thin Edge. Current builder also supports Lean With Context but it was not represented in these queried graded rows; do not invent a performance row. One additional 2026 observed graded report vs. MM-1 (48 vs 47). Coverage is for graded reports, not unavailable/pending games. Null completeness and exact payload-consistency tests were performed; no separate whitespace/blank, per-version taxonomy or full per-week calibration regression in this focused check.

## Q4 — Season-to-date, 2026 regular season

| Evidence | Profile strength / outcome confidence | Games | Correct | Incorrect | No Pick | No Decision | Accuracy |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Observed | No Clear Edge / Low | 19 | 0 | 0 | 18 | 1 | null |
| Observed | Clear Lean / Medium | 12 | 10 | 2 | 0 | 0 | 83.33% |
| Observed | Strong Profile / Medium | 8 | 6 | 2 | 0 | 0 | 75% |
| Observed | Mixed Profile / Low | 4 | 2 | 2 | 0 | 0 | 50% |
| Observed | Thin Edge / Low | 3 | 2 | 1 | 0 | 0 | 66.67% |
| Observed | Strong Profile / High | 2 | 2 | 0 | 0 | 0 | 100% |
| Reconstructed | No Clear Edge / Low | 52 | 0 | 0 | 52 | 0 | null |
| Reconstructed | Clear Lean / Medium | 52 | 28 | 24 | 0 | 0 | 53.85% |
| Reconstructed | Strong Profile / Medium | 21 | 18 | 3 | 0 | 0 | 85.71% |
| Reconstructed | Thin Edge / Low | 20 | 10 | 9 | 0 | 1 | 52.63% |
| Reconstructed | Mixed Profile / Low | 17 | 11 | 6 | 0 | 0 | 64.71% |
| Reconstructed | Strong Profile / High | 8 | 6 | 2 | 0 | 0 | 75% |
| Reconstructed | Strong Profile / Low | 6 | 4 | 2 | 0 | 0 | 66.67% |
| Reconstructed | Clear Lean / Low | 1 | 0 | 1 | 0 | 0 | 0% |

All group lineage_errors = 0. In this query every observed row matched a single captured pre-kickoff snapshot on game/capture ID/payload hash with matching model_version. No claim that this reverified ruleset/learning_run, canonical hash recomputation, or immutable algorithm identity; MM-1 verified full lineage for its then-47 observed reports. Reconstructed groups' zero lineage_errors is by design (check applies to observed only). Observed totals 48 games, 29 decided, 22 correct / 7 incorrect, 18 No Pick, 1 No Decision (75.86%); reconstructed totals 177 games, 124 decided, 77 correct / 47 incorrect, 52 No Pick, 1 No Decision (62.10%). Both reconcile to Q2 graded 2026 inventory. Never add observed/reconstructed together as contemporaneous model accuracy. Small samples (especially 2/2) not a prediction guarantee. Week 15 is a subset of season totals, not a disjoint comparison. Clear Lean / Medium has 1/3 observed in Week 15 vs 10/12 observed season-to-date; different scope and denominators. No claim of causal improvement or wagering performance. Accuracy = correct/(correct + incorrect); zero decided displays no rate, not 0%.

## Product recommendation for owner review

Make profile and outcome-confidence cohorts and **weekly Matchup Read outcome performance** priority initial-release capabilities alongside the category hierarchy and metric map. Use existing calibration/week/phase navigation, not a duplicate dashboard; design a compact Matchup Read table with observed and reconstructed evidence explicitly distinguishable, actual counts and null rate, selecting exact cohort for contributing games and claim-validation breakdown. Keep existing calibration reports intact. Reuse existing stored report fields/payload label and canonical read-only projection; no new database column, view, physical object, scheduler or service. All-profile/all-confidence default for claim diagnostic; use verified observed-only cohort for contemporaneous model outcome analysis, reconstructed selectable/labeled separately. Keep distinct source and model/ruleset/grade lineage; compare version cohorts explicitly when needed. The four SELECTs establish viability, not full UI/API regression, per-week/per-version fidelity or model tuning efficacy. MM-3 test exact outputs, remaining lineage rules and source/environment/compatibility/performance safeguards with approval. Earlier seasons are warehouse evidence; existing Admin route 2026+ scope remains unchanged unless separately approved. No automatic adjustment or wager-related functionality.

## Supplied queries (reformatted only)

### Q1
```sql
WITH games AS (
 SELECT DISTINCT gameID, LOWER(TRIM(gameStatus)) AS game_status
 FROM `nfl-stream-406420.League.schedule`
 WHERE CAST(season AS STRING) = '2026'
 AND LOWER(TRIM(seasonType)) = 'regular season'
 AND SAFE_CAST(REGEXP_EXTRACT(gameWeek, r'\d+') AS INT64) = 15
), cohort AS (
 SELECT g.gameID, COALESCE(r.profile_strength,'Unknown') AS profile,
 COALESCE(r.outcome_confidence,'Unknown') AS confidence,
 JSON_VALUE(r.payload_json,'$.matchup_lean.matchup_label') AS matchup_read,
 COALESCE(r.evidence,'unavailable') AS evidence,
 CASE WHEN g.game_status NOT IN ('final','final/ot') THEN 'pending'
 WHEN r.evidence='unavailable' THEN 'unavailable'
 WHEN r.status IS NULL OR r.status!='graded' THEN 'pending'
 ELSE COALESCE(LOWER(TRIM(r.model_result)),'unknown') END AS result
 FROM games g LEFT JOIN `nfl-stream-406420.GameLens.claim_health_games` r
 ON g.gameID=r.game_id AND r.season='2026'
)
SELECT profile, confidence, matchup_read, evidence, COUNT(*) AS games,
 COUNTIF(result='correct') AS correct, COUNTIF(result='incorrect') AS incorrect,
 COUNTIF(result='no pick') AS no_pick, COUNTIF(result='no decision') AS no_decision,
 COUNTIF(result='pending') AS pending, COUNTIF(result='unavailable') AS unavailable,
 ROUND(100*SAFE_DIVIDE(COUNTIF(result='correct'),COUNTIF(result IN ('correct','incorrect'))),2) AS accuracy_pct
FROM cohort GROUP BY ALL ORDER BY games DESC;
```

### Q2
```sql
SELECT season,evidence,COUNT(*) AS games,
 COUNTIF(profile_type IS NULL) AS missing_profile_type,
 COUNTIF(profile_strength IS NULL) AS missing_strength,
 COUNTIF(outcome_confidence IS NULL) AS missing_confidence,
 COUNTIF(JSON_VALUE(payload_json,'$.matchup_lean.matchup_label') IS NULL) AS missing_matchup_read,
 COUNT(DISTINCT CONCAT(profile_strength,' / ',outcome_confidence)) AS distinct_read_combinations,
 STRING_AGG(DISTINCT profile_strength,', ' ORDER BY profile_strength) AS available_profiles
FROM `nfl-stream-406420.GameLens.claim_health_games`
WHERE status='graded' GROUP BY season,evidence ORDER BY season,evidence;
```

### Q3
```sql
SELECT season,evidence,COUNT(*) AS games,
 COUNTIF(profile_type IS DISTINCT FROM JSON_VALUE(payload_json,'$.matchup_lean.profile_type')) AS profile_type_mismatch,
 COUNTIF(profile_strength IS DISTINCT FROM JSON_VALUE(payload_json,'$.matchup_lean.profile_strength.label')) AS strength_mismatch,
 COUNTIF(outcome_confidence IS DISTINCT FROM JSON_VALUE(payload_json,'$.matchup_lean.outcome_confidence.label')) AS confidence_mismatch,
 COUNTIF(JSON_VALUE(payload_json,'$.matchup_lean.matchup_label') IS DISTINCT FROM CONCAT(profile_strength,' / ',outcome_confidence,' Outcome Confidence')) AS combined_read_mismatch
FROM `nfl-stream-406420.GameLens.claim_health_games`
WHERE status='graded' GROUP BY season,evidence ORDER BY season,evidence;
```

### Q4
```sql
WITH reports AS (
 SELECT game_id,evidence,profile_strength,outcome_confidence,LOWER(model_result) AS result,
 payload_sha256,JSON_VALUE(lineage_json,'$.capture_id') AS capture_id,
 JSON_VALUE(lineage_json,'$.model_version') AS model_version
 FROM `nfl-stream-406420.GameLens.claim_health_games`
 WHERE season='2026' AND status='graded' AND LOWER(TRIM(season_type))='regular season'
), verified AS (
 SELECT r.*,COUNT(s.capture_id) AS capture_matches,
 COUNTIF(s.model_version=r.model_version) AS version_matches
 FROM reports r LEFT JOIN `nfl-stream-406420.GameLens.pregame_snapshots` s
 ON r.evidence='observed' AND r.game_id=s.game_id AND r.capture_id=s.capture_id
 AND r.payload_sha256=s.payload_sha256 AND s.capture_status='captured'
 AND s.captured_at<s.scheduled_kickoff GROUP BY ALL
)
SELECT evidence,profile_strength,outcome_confidence,COUNT(*) AS games,
 COUNTIF(result='correct') AS correct,COUNTIF(result='incorrect') AS incorrect,
 COUNTIF(result='no pick') AS no_pick,COUNTIF(result='no decision') AS no_decision,
 ROUND(100*SAFE_DIVIDE(COUNTIF(result='correct'),COUNTIF(result IN ('correct','incorrect'))),2) AS accuracy_pct,
 COUNTIF(evidence='observed' AND (capture_matches!=1 OR version_matches!=1)) AS lineage_errors
FROM verified GROUP BY ALL ORDER BY evidence,games DESC;
```

**STOP:** MM-2 focused evidence sufficient to request owner approval of refined responsive design, metric map, profile/Matchup Read scope, and query-only contract. No code, data objects, deployment, Lovable or MM-3 authorization.
