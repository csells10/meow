# GameLens Metric Mosaic

**Started:** December 31, 2026 ET  
**Working title:** Metric Mosaic (formerly Metric Matrix; Claim Compass was another suggested name).  
**Status:** MM-0 and MM-1 approved/closed December 31, 2026 ET. Revised scope: Group → Identify → Investigate. MM-2 approved/closed January 1, 2027 ET after documentation completion; refined responsive hybrid, category/metric map, profile/confidence and Matchup Read performance. MM-3 preflight and approved dev evidence refresh completed January 1, 2027 ET; graded report coverage aligned, residual schedule-only differences under review. MM-3.2 graded projection A–D verified; MM-3.3 approved dev-only research view created and actual-view checks (E1–E6/F) passed. MM-3.4 additive direct-query integration implemented; 14 fixtures and all three live dev scope correctness/payload gates passed; 35 additional protected regressions passed (49 total selected offline tests); MM-3 review checkpoint awaits explicit owner decision on processed-byte target and deployed latency deferral. No deployment or production view.  
**Branch:** `metric-mosaic` from `main@5f02b1fec64dbf9d189e04d9a68a7b6cca715408`.  
**Owner:** Christian / GameLens.

## Product purpose

Learning Lite gave GameLens an enduring record of what its football claims were and how they held up. Last Meeting made historical games accessible. Metric Mosaic unlocks the analytical value of that existing evidence, starting with the current Admin Claim Trends experience. It should answer: if a Core Area's claim validation changes, which categories and metrics account for the change, which games and claim surfaces should be inspected?

The first release is an incremental improvement to the existing Admin screen, not a new dashboard or prediction model. Preserve current Core Area comparisons, week/phase selectors, weekly timeline, season totals, game navigation, and both game-level calibration matrices. Replace or reorganize the redundant Grade Breakdown within the selected area to support **Core Area → Category → Metric**; preserve grade details in the drilldown. Let the discovered evidence determine whether a category is actually meaningful.

Example user workflow: select Offensive Output where the existing screenshot showed 304/457 (66.5%) versus 233/475 (49.1%) in Weeks 8–11 and 12–15; inspect Passing Game, Rushing Game, Offensive Rhythm and Team Discipline as available; select an attributed metric; review grades, evidence basis, and contributing games. MM-1 independently reproduced the screenshot counts in BigQuery. No Team Discipline category was represented in the inspected evidence. Its decline is a finding to investigate, not an algorithm diagnosis.

## Start here

| Document | Purpose |
| --- | --- |
| [MM-4 handoff](MM4_Handoff.md) | Next-chat prompt, performance decision explanation, pending approval boundary |
| [MM-3 API integration](MM3_API_Integration.md) | Existing endpoint opt-in contract, fixture and actual local dev API receipts, performance budgets |
| [MM-3 Preflight](MM3_Preflight.md) | Schema/coverage receipts, approved dev-only refresh and remaining schedule review |
| [MM-3 query reconciliation](MM3_Query_Reconciliation.md) | A–D graded evidence projection, hierarchy, cohorts, detail/provenance and receipts |
| [MM-3 view evaluation](MM3_View_Evaluation.md) | E1–E6 exact scope comparison, approved dev view creation, F actual-view verification and decision |
| [Future Uses & Research Wishlist](Future_Uses.md) | Potential diagnostic research, automation, model/calibration studies and optional future persistence; not V1 gates |
| [MM-2 Matchup Read verification](MM2_Matchup_Read_Verification.md) | Owner-run focused SELECTs; 1,032 complete graded rows, exact label reconciliation and weekly/season outcomes |
| [MM-2 product & contract review](MM2_Product_Design.md) | Three grounded design concepts, recommended grouped table, opt-in read-only contract, approval questions |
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

V1: a verified category/metric breakdown (including the proposed metric map), meaningful denominators and provenance, existing navigation with a bounded drilldown, and reusable read-only SQL over existing canonical reports. Owner explicitly prioritizes matchup profile and Matchup Read (profile strength × outcome confidence) as analytical dimensions; preserve exact source fields and verify cohort coverage, semantics and UI/filter breadth before MM-3 approval. Weekly Matchup Read winner-outcome performance (correct / decided, exact paired labels, evidence and sample counts) is an owner-prioritized initial-product requirement for review, separate from claim validation. See [MM-2 profile/read refinement](MM2_Product_Design.md#10-profile-and-matchup-read-as-explicit-analytical-dimensions--january-1-2027-et-owner-requested-refinement). MM-2 approved query-only architecture over three existing tables (see Architecture); no new physical tables required. Owner subsequently approved evaluating one versioned logical view in MM-3 as an optional reusable interface, with direct queries as baseline; that dev-only research view has now been created and verified; no production view. Defer physical research tables and experiments until a demonstrated need; no separate research platform. No requirement to duplicate canonical grade facts. **Required:** any future physical research objects use stable join keys and explicit model/ruleset/grading/feature version identity; a model change must never silently pool results with an older model. Unknown versions remain unknown, not today's model.

Later: one additional cohort filter (e.g., Strong Profile within confidence), claim-surface comparisons, winner-pick calibration and uncertainty, documented pregame-only research signals, and eventually triggered experiments with human approval before any algorithm change. These are not acceptance requirements for V1. Weekly Movement is a separate user-facing opportunity. Do not reopen Learning Lite or Last Meeting.

## Owner decision — MM-1 approved (December 31, 2026 ET)

Christian approved MM-1 and the revised, deliberately smaller product direction: **Group → Identify → Investigate.** The purpose is a personal football-claim diagnostic inside existing Admin Claim Health, not a research platform, issue/service board or another application to maintain.

- Group existing claims by Core Area, stored Category and stored Metric, including honest unassigned buckets.
- Identify changes using comparison counts/rates and signed percentage-point deltas; preserve distinct games and evidence composition.
- Investigate concrete contributing/missed claims and game links; distinguish direct metric claims, summary proxies and broader claims when meaningful. A decline is a descriptive signal, not proof of a model defect.
- Reuse the current Claim Trends experience, existing navigation and canonical data. Start with reusable read-only SQL; no physical research tables, run/result infrastructure, new service, scheduled anomaly detection, tracker, automatic algorithm adjustment or separate dashboard in the initial scope. Retain provenance and version identity, including the distinction between technical build identifier and meaningful algorithm revision; equivalence of recorded identifiers remains unverified.
- Christian explicitly does **not** want to manually maintain a findings file or journal. If an investigation yields a useful conclusion during collaborative work, the assistant can capture it in the existing documentation as part of that work. Lightweight automatic evidence/finding capture may be considered later if real use demonstrates value, but no manual owner-maintained Findings.md, service board, new persistence or automation is an acceptance requirement or authorized now.
- The illustrative interface shown during review was not selected/approved. MM-2 must explore the compact grouped diagnostic within the existing page and obtain owner's approval before implementation. No MM-2 design work or implementation initiated by this approval record.

This decision supersedes the earlier broad research-platform proposal for initial scope; historical query receipts and versioned research possibilities remain documented for later reference. Preserve Learning Lite, Last Meeting and existing calibration views. No cloud/database, code, Lovable or deployment changes authorized.

## Work authorization

This feature branch contains planning documentation, the approved MM-3 direct-query backend implementation, reusable query logic and tests. MM-1 SELECT-only discovery is closed. Christian authorized MM-2 product, design and contract planning on December 31, 2026; the [review](MM2_Product_Design.md) and verified scope are approved January 1, 2027 ET, contingent on documentation completion now satisfied. MM-3 authorized the additive backend implementation, targeted dev parity refresh and one dev-only logical view; those bounded actions are recorded in the MM-3 receipts. No further data writes, production view, IAM, job, schedule, build, deployment or Lovable changes are authorized. MM-3 review remains open. Dev deployment, frontend, production and future research require their own approval. Reassess current main and production state before implementation. Christian owns Lovable communications/publication.
