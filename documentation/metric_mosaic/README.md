# GameLens Metric Mosaic

**Started:** December 31, 2026 ET  
**Working title:** Metric Mosaic (formerly Metric Matrix; Claim Compass was another suggested name).  
**Status:** MM-0 complete; MM-1 live read-only discovery completed December 31, 2026 ET; awaiting Christian’s review. MM-2 not authorized.  
**Branch:** `metric-mosaic` from `main@5f02b1fec64dbf9d189e04d9a68a7b6cca715408`.  
**Owner:** Christian / GameLens.

## Product purpose

Learning Lite gave GameLens an enduring record of what its football claims were and how they held up. Last Meeting made historical games accessible. Metric Mosaic unlocks the analytical value of that existing evidence, starting with the current Admin Claim Trends experience. It should answer: if a Core Area's claim validation changes, which categories and metrics account for the change, which games and claim surfaces should be inspected, and what hypothesis is worth testing?

The first release is an incremental improvement to the existing Admin screen, not a new dashboard or prediction model. Preserve current Core Area comparisons, week/phase selectors, weekly timeline, season totals, game navigation, and both game-level calibration matrices. Replace or reorganize the redundant Grade Breakdown within the selected area to support **Core Area → Category → Metric**; preserve grade details in the drilldown. Let the discovered evidence determine whether a category is actually meaningful.

Example user workflow: select Offensive Output where the existing screenshot showed 304/457 (66.5%) versus 233/475 (49.1%) in Weeks 8–11 and 12–15; inspect Passing Game, Rushing Game, Offensive Rhythm and Team Discipline as available; select an attributed metric; review grades, evidence basis, and contributing games. MM-1 independently reproduced the screenshot counts in BigQuery. No Team Discipline category was represented in the inspected evidence. Its decline is a finding to investigate, not an algorithm diagnosis.

## Start here

| Document | Purpose |
| --- | --- |
| [MM-1 discovery results](MM1_Discovery.md) | Live evidence, reconciliation, lineage, roadmap recommendation and open questions |
| [MM-1 query receipts](MM1_Query_Receipts.md) | Nine SELECT jobs, timings, bytes and reproducible SQL |
| [Sprint](Sprint.md) | Checkpoints, approvals, test and release gates |
| [Architecture](Architecture.md) | Existing sources, proposed data/API seams, persistence decision |
| [Data governance](Data_Governance.md) | Grain, denominators, provenance, environment isolation and research rules |
| [Original Metric Matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md) | December 20 discovery and original proposal; retain as historical evidence |
| [Learning Lite ideas](../learning_lite/closeout/Ideas.md) | Research and calibration runway |

## What the baseline provides

- `GameLens.claim_health_games` stores game-level report context and nested claim associations including area, category, metric key, claim type, source path and grade. `GameLens.pregame_snapshots` preserves frozen observed evidence.
- The claim extractor emits `metric_label` but the report does not persist it as a dedicated field; metric registry labels can be resolved for display with honest fallbacks.
- The December 20 study found 3,501 claims across four areas for Weeks 7–14; 10 unique named metric keys, 755 claims without named metrics; Scoring Efficiency and Offensive Output each had four named metrics. MM-1 now confirms category coverage: 11 named categories and 10 named metrics across the stored cohorts, with substantial unassigned category coverage.
- Existing Admin Claim Health API serves period, week and game summaries; metric/category aggregation is not currently returned by the season service.
- Historical enrichment closed with 855 reports, 807 reconstructed graded games, 48 unavailable and 24,274 graded claims. Reconstruction is not an original capture.

See [Learning Lite closeout](../learning_lite/README.md), [Historical enrichment](../historical_enrichment/README.md), and [Last Meeting closeout](../last_meeting/README.md).

## Scope and long-term direction

V1: a verified category/metric breakdown, meaningful denominators and provenance, existing navigation with a bounded drilldown, and a reproducible database research interface. Decide explicitly whether a saved versioned view is sufficient or whether immutable derived results need one or more physical tables. Christian wants research outputs usable by algorithms; no requirement to duplicate canonical grade facts. **Required:** any future physical research objects use stable join keys and explicit model/ruleset/grading/feature version identity; a model change must never silently pool results with an older model. Unknown versions remain unknown, not today's model.

Later: one additional cohort filter (e.g., Strong Profile within confidence), claim-surface comparisons, winner-pick calibration and uncertainty, documented pregame-only research signals, and eventually triggered experiments with human approval before any algorithm change. These are not acceptance requirements for V1. Weekly Movement is a separate user-facing opportunity. Do not reopen Learning Lite or Last Meeting.

## Work authorization

This branch contains planning documentation only. Christian authorized the MM-1 SELECT-only discovery scope; no code, schema, table/view, IAM, job, schedule, build, deployment or Lovable changes are authorized. MM-2 and later checkpoints require Christian's explicit approval. Reassess current main and production state before implementation. Christian owns Lovable communications/publication.
