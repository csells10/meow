# Metric Mosaic — Sprint

**Date:** January 1, 2027 ET. **Status:** MM-0 and MM-1 approved/closed December 31, 2026 ET; revised scope Group → Identify → Investigate. MM-2 refined design and query-only architecture approved/closed January 1, 2027 ET after documentation completion. MM-3 preflight and targeted development refresh completed January 1, 2027 ET; graded evidence coverage aligned, residual schedule-only differences under review.

## MM-0 — Scope and roadmap (closed)

- [x] Product goal, working name, branch baseline, roadmap and governance documented.
- [x] Christian approves MM-1 read-only discovery scope (December 31, 2026 ET); no data writes or implementation.

No source/data/build/frontend changes. Record approvals and receipts at each checkpoint; stop at the next decision rather than treating this document as blanket authorization.

## MM-1 — Evidence and hierarchy discovery (closed; read-only)

Reproduce the documented December 20 study (2026 regular season Weeks 7–10 vs 11–14) and separately reconcile the current screenshot cohort (Weeks 8–11 vs 12–15) against existing Admin counts. Inventory full 2026 season and phase coverage, plus 2023–2025 reconstruction availability without pooling cohorts. Inspect exact stored `core_area`, `category`, `metric`, `claim_type`, `source_field_path`, `area_source`, grade and evidence fields; category blanks/unknowns, nested association conflicts, proxy/direct, multiple claims per game, unmapped registry keys. Compare Offensive Output and Scoring Efficiency (multi-metric) plus Defensive Control (narrow metric coverage). Check source access, duplicate identities, pending/unavailable, counts/rates, distinct games, capture provenance and label resolution. Inventory how stored model_version, ruleset_version, grading_version, capture_id, learning_run_id, payload_sha256 and lineage are populated and resolved across observed/reconstructed cohorts, seasons and model changes. Distinguish original predictor from reconstruction/evaluator version and current deployment; report missing/ambiguous version coverage, duplicates and key collisions. Review registry/feature and query versions as potential research identifiers. Trace at least one observed and one reconstructed game/claim to its source and propose linked run/result keys with explicit version separation. Use SELECT only; record query text, bytes, project/dataset, dates, scope and receipts; do not call historical /game routes casually because of legacy persistence behavior.

**Exit:** exact area reconciliation including unavailable; meaningful category→metric examples or documented insufficiency; taxonomy/coverage and version/lineage matrix, sample counts and evidence basis, proposed key relationships with verified source-key availability and open gaps. Do not invent hierarchy or assign categories from current registry. If blocked, report blocked rather than pass. Christian reviews.

### MM-1 review gate (December 31, 2026)

- [x] Read-only source inspection and nine successful production SELECT queries; [findings](MM1_Discovery.md) and [receipts](MM1_Query_Receipts.md).
- [x] Reconcile December 20 and screenshot cohorts; full season/phase evidence coverage; taxonomy, direct/proxy, missing metadata and identity checks; two live lineage traces.
- [x] Product and governance review; recommended versioned query/view plus immutable research runs/results only when justified.
- [x] Christian reviews MM-1 results and approves the revised simpler direction (Group → Identify → Investigate). No new tables/views, code, Lovable or deployment.
- [x] Christian separately authorized MM-2 planning December 31, 2026; illustrative design was not approved.

## Owner decision — MM-1 approved (December 31, 2026 ET)

Christian approved MM-1 and the revised, deliberately smaller product direction: **Group → Identify → Investigate.** The purpose is a personal football-claim diagnostic inside existing Admin Claim Health, not a research platform, issue/service board or another application to maintain.

- Group existing claims by Core Area, stored Category and stored Metric, including honest unassigned buckets.
- Identify changes using comparison counts/rates and signed percentage-point deltas; preserve distinct games and evidence composition.
- Investigate concrete contributing/missed claims and game links; distinguish direct metric claims, summary proxies and broader claims when meaningful. A decline is a descriptive signal, not proof of a model defect.
- Reuse the current Claim Trends experience, existing navigation and canonical data. Start with reusable read-only SQL; no physical research tables, run/result infrastructure, new service, scheduled anomaly detection, tracker, automatic algorithm adjustment or separate dashboard in the initial scope. Retain provenance and version identity, including the distinction between technical build identifier and meaningful algorithm revision; equivalence of recorded identifiers remains unverified.
- Christian explicitly does **not** want to manually maintain a findings file or journal. If an investigation yields a useful conclusion during collaborative work, the assistant can capture it in the existing documentation as part of that work. Lightweight automatic evidence/finding capture may be considered later if real use demonstrates value, but no manual owner-maintained Findings.md, service board, new persistence or automation is an acceptance requirement or authorized now.
- The illustrative interface shown during review was not selected/approved. MM-2 must explore the compact grouped diagnostic within the existing page and obtain owner's approval before implementation. No MM-2 design work or implementation initiated by this approval record.

This decision supersedes the earlier broad research-platform proposal for initial scope; historical query receipts and versioned research possibilities remain documented for later reference. Preserve Learning Lite, Last Meeting and existing calibration views. No cloud/database, code, Lovable or deployment changes authorized.


## MM-2 — Product, storage and API contract (closed)

With actual discovery results, present two compact designs within the selected area: expandable category rows vs breadcrumb drilldown. Show validated/eligible, held/missed/mixed/unavailable, signed percentage-point changes, distinct games, provenance and direct vs proxy. Reuse weekly chart when exact subgroup counts exist; preserve a return to area and current game navigation. Agree on which interactions and detail fit V1; defer advanced filters. Keep current Calibration views.

Plan reusable SELECT over canonical evidence, with a logical view only if justified by the small diagnostic. Preserve version identity and uniqueness/referential checks; unknowns never substitute for current model. Defer physical research tables, experiments, automated findings capture and scheduled builders until a demonstrated need and separate approval. Do not require Christian to manually maintain a findings log. Set exact API fields, unknowns, grain, scope, evidence rules, compatibility and measured performance budget. No code or Lovable contact. 

**Historical review checkpoint (December 31, 2026):** [MM-2 design and contract review](MM2_Product_Design.md). Product and governance agents recommend grouped expandable table and existing week/game drilldown with opt-in query-only contract. B breadcrumb and C split focus remain alternatives; no owner selection yet.

- [x] Review pinned six documents, existing documented UX and API/source constraints; no repeated live discovery.
- [x] Present three grounded visual directions; preserve existing core comparisons, timeline, navigation and calibration.
- [x] Draft minimal query-only additive contract, provenance and identity rules, acceptance tests and provisional budgets.
- [x] Christian selects responsive A+B hybrid (desktop adjacent pane/mobile inline), category/metric map, hierarchical signed colors, exact comparable-denominator counts, existing navigation, provenance on demand; confirms refined product direction with documentation complete January 1, 2027.
- [x] Focused Matchup Read evidence: owner-run four SELECTs verified 1,032 graded reports, non-null queried metadata, exact label consistency, Week 15 and 2026 season outcomes, 48 observed capture/model matches. [Verification receipts](MM2_Matchup_Read_Verification.md). Full current API/calibration regression and historical per-week/version fidelity remain later acceptance tests.
- [x] Owner confirms initial-release profile strength/confidence and weekly/season Matchup Read outcome performance with query-only contract, existing calibration preserved. Detailed final backend shape in [Architecture](Architecture.md); exact placement to verify in later frontend checkpoint.
- [x] Owner approved moving forward conditional on documentation (January 1, 2027); required existing table inventory, architecture, governance and [future wishlist](Future_Uses.md) documented. MM-2 closed; MM-3 is next bounded checkpoint, not started in this turn.

**Exit achieved:** owner-approved direction, query-only architecture and explicit table/key/lineage boundaries; later limited logical-view evaluation refinement documented (MM-2 remains closed). No research-run schema required. Stop before MM-3 execution until next checkpoint; no deployment authorization.

## MM-3 — Backend/data implementation and isolated dev verification (separate approval)

**January 1, 2027 ET preflight (historical initial blocker):** [receipts and blocker](MM3_Preflight.md). All three dev tables accessible and field-path/type parity passed, but only 178 graded dev reports vs 1,032 in MM-2 (including 2 vs 48 observed). Stop for owner decision on tightly scoped parity remediation or approved alternate offline validation. No backend code, view, deployment or production change.

**Owner-approved dev refresh (2:27 PM ET):** 902 missing reports, 46 required captures, four schedule rows inserted and 284 gameStatus updates; exact 1,096 report matches/1,032 graded, all 48 observed lineages and zero missing canonical schedule/status discrepancies verified. No new objects or production writes. Residual 286 gameStatusCode discrepancies and three dev-only Scheduled rows remain outside approved DML; review impact before claiming full schedule parity. See [receipts](MM3_Preflight.md#owner-approved-targeted-development-refresh--january-1-2027-et).

**MM-3.2 in progress:** [query and reconciliation receipts](MM3_Query_Reconciliation.md). A passed exact MM-1/MM-2 development baseline reconciliation; B passed graded hierarchy and Metric Map validation (2.83 MB processed, 30 MB billed, 1.784 s); C passed exact MM-2 profile/confidence and Matchup Read results, including empty and zero-decided selections; D passed exact game-level investigation/provenance and week contributor reconciliation (three-scope diagnostic 63.24 MB processed / 64 MB billed, 2.788 s; not API acceptance). A–D graded projection tests complete; MM-3.3 E1–E6 sequential direct/inline digests exactly matched for season/week/game. Game pair scan/billing identical (52.37 MB/53 MB; 0.841 s vs 0.931 s); E4 56.61 MB/57 MB/1.047 s, E1–E3 timing/bytes missing. Owner approved creating one dev-only view as a named independent research interface, while the API remains direct-query V1. Owner-run CREATE VIEW succeeded (126 ms, 0 bytes processed/billed); F passed actual-view metadata (VIEW, three dev sources only), 1,032 games/31,071 claims, exact season/week/game digests, zero errors. MM-3.3 view creation/correctness complete; retain dev-only view for research. MM-3.4 additive direct-query backend source implemented; owner-run 7 new + 6 existing fixture tests passed in 0.282 s at 6224347 (correct dotted-module invocation). Actual local Week 14 API HTTP 200, seven data/compatibility checks passed, two dev reads. Incremental 59,365,013 B processed (over target), 59,768,832 B billed (within), 249,418 B JSON (over 131,072 B). Compact contributor-leaf refinement verified at 180b6f9: 14 fixture tests OK in 0.129 s; Week 14 live HTTP 200, eight correctness checks including contributor reconciliation; 73,835 B incremental JSON (70.4% smaller, within 131,072 B). Incremental 59,365,013 B processed (over provisional target), 59,768,832 B billed (within); 1,086 ms Mosaic BigQuery job, 10,050.19 ms local request (not deployed p95). Season live HTTP 200, seven correctness checks passed, 225 graded games/6,797 claims, 48 observed outcomes and both Offensive Output periods exact. Incremental JSON 396,096 B within 524,288 B; processed/billed unchanged from week, Mosaic job 1,233 ms; 12,790.79 ms local request (not deployed p95). Game live HTTP 200, eight correctness checks passed, all 32 claims and exact observed capture/model/ruleset/grading and trace identity preserved; 15,210 B incremental JSON within 32,768 B. Mosaic 54,912,107 B processed (over), 55,574,528 B billed (within), 993 ms job, 9,633.22 ms local request. All three payload/correctness and two-read/billed-byte gates passed. Protected offline regressions and explicit processed-byte/latency review remain pending. See [API integration](MM3_API_Integration.md). F timing/bytes not supplied. No deployment or production view.

Add only the approved read-only serving/query layer, additive Admin contract and tests: category hierarchy, metric map, profile strength / outcome confidence cohort filters and Matchup Read weekly/season outcomes. **No new physical data objects approved.** Owner approved evaluating one optional logical view; test inline direct-query equivalence first, then seek narrow approval for dev view creation/testing only if justified (see Architecture). Bind existing GameLens_dev claim_health_games/pregame_snapshots and League_dev.schedule explicitly, verify parity, identity and read isolation before tests. Keep existing season/week/game fields, existing auth, legacy pilot and current production route unchanged outside approved additive scope. No change to capture, grading, predictions, confidence, schedules, tables holding canonical evidence, or normal workflows. Derive existing totals and breakdowns consistently from same rows. No bulk season text or per-game N+1 requests.

Test weighted rollups, category/metric null/unknown, metric map across category buckets, proxy/direct association, duplicate protection, missing/invalid grades, ungraded games, sparse/zero eligible, phase/week/game identity, observed/reconstructed, distinct-game counting, exact paired profile/read labels/filters and game-level outcome denominators separately from claims, old client compatibility. Check actual MM-1 counts and provenance, inspect response bytes, query bytes, latency vs baseline. Only if separately approved, deploy isolated dev endpoint and validate authenticated request; do not redirect default dev or production traffic.

**Exit:** fixtures and real dev reconciliation pass, versioned data interface reproducible, cost within reviewed budget, no protected changes; owner assesses optional logical-view evaluation/retention (direct SELECT fallback) before frontend.

## MM-4 — Frontend via Christian (separate approval)

Prepare bounded Lovable prompt from verified API. Christian submits it, reviews design and controls publication. Change selected-area diagnostic only. Preserve existing date/phase selection, timeline, existing area comparison, navigation and calibration. Provide category/metric selection, signed deltas, loading/empty/error/fallback, provenance, sample sizes and accessible controls. Verify desktop, light/dark, mobile and keyboard, exact labels, unknown rows, selection reset, accurate drilldown, legacy API fallback, and two real cohorts including a multi-category case. Do not route through production writes for historical checks.

**Exit:** owner-approved frontend draft with screenshots, verified payload/counts and regression evidence; no publication yet.

## MM-5 — Controlled release and close (separate approval)

Recheck main ancestry, deployment/traffic and protected jobs. Record tested revision, authorized rollback, cost/latency baselines, dependency and IAM review. If a production database artifact is approved, migrate only that artifact after reviewing dev evidence; no overwrite of canonical evidence. Stage backend, authenticate and verify existing and new API, then Christian publishes frontend. Verify Claim Trends, calibration views, Last Meeting, normal schedule/capture/grader health. Observe relevant operational window before closure; document failures/limitations and remaining follow-ups; do not claim pending evidence passed. Merge after explicit approval.

**Exit:** product works at approved scope, reconciliation passes, research interface exists, production safeguards intact, receipts recorded, Christian closes project.

## Later research (not sprint gates)

See [Future Uses & Research Wishlist](Future_Uses.md) for owner-requested model tuning, automated analysis, evidence and future persistence opportunities. No new infrastructure required now.

Optional single cohort filter by stored game-level profile/confidence/Matchup Read (verify actual taxonomy); game-level correct/incorrect, No Pick/tie, counts and interval separate from claim validation; legacy reconstructed and observed strata separate. Study chronological later observed games with baseline and fixed comparable coverage; no automatic tuning, test hypotheses before recommending changes. Weekly Movement and Last Meeting CP4 remain separate.

References: [README](README.md), [Architecture](Architecture.md), [Governance](Data_Governance.md), [original matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md), [Learning Lite architecture](../learning_lite/GameLens_Learning_Lite_Architecture.md).
