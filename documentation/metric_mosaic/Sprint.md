# Metric Mosaic — Sprint

**Date:** December 31, 2026 ET. **Status:** MM-0 closed; MM-1 discovery completed December 31, 2026 ET, awaiting owner review; no MM-2 or implementation authorized.

## MM-0 — Scope and roadmap (closed)

- [x] Product goal, working name, branch baseline, roadmap and governance documented.
- [x] Christian approves MM-1 read-only discovery scope (December 31, 2026 ET); no data writes or implementation.

No source/data/build/frontend changes. Record approvals and receipts at each checkpoint; stop at the next decision rather than treating this document as blanket authorization.

## MM-1 — Evidence and hierarchy discovery (read-only)

Reproduce the documented December 20 study (2026 regular season Weeks 7–10 vs 11–14) and separately reconcile the current screenshot cohort (Weeks 8–11 vs 12–15) against existing Admin counts. Inventory full 2026 season and phase coverage, plus 2023–2025 reconstruction availability without pooling cohorts. Inspect exact stored `core_area`, `category`, `metric`, `claim_type`, `source_field_path`, `area_source`, grade and evidence fields; category blanks/unknowns, nested association conflicts, proxy/direct, multiple claims per game, unmapped registry keys. Compare Offensive Output and Scoring Efficiency (multi-metric) plus Defensive Control (narrow metric coverage). Check source access, duplicate identities, pending/unavailable, counts/rates, distinct games, capture provenance and label resolution. Inventory how stored model_version, ruleset_version, grading_version, capture_id, learning_run_id, payload_sha256 and lineage are populated and resolved across observed/reconstructed cohorts, seasons and model changes. Distinguish original predictor from reconstruction/evaluator version and current deployment; report missing/ambiguous version coverage, duplicates and key collisions. Review registry/feature and query versions as potential research identifiers. Trace at least one observed and one reconstructed game/claim to its source and propose linked run/result keys with explicit version separation. Use SELECT only; record query text, bytes, project/dataset, dates, scope and receipts; do not call historical /game routes casually because of legacy persistence behavior.

**Exit:** exact area reconciliation including unavailable; meaningful category→metric examples or documented insufficiency; taxonomy/coverage and version/lineage matrix, sample counts and evidence basis, proposed key relationships with verified source-key availability and open gaps. Do not invent hierarchy or assign categories from current registry. If blocked, report blocked rather than pass. Christian reviews.

### MM-1 review gate (December 31, 2026)

- [x] Read-only source inspection and nine successful production SELECT queries; [findings](MM1_Discovery.md) and [receipts](MM1_Query_Receipts.md).
- [x] Reconcile December 20 and screenshot cohorts; full season/phase evidence coverage; taxonomy, direct/proxy, missing metadata and identity checks; two live lineage traces.
- [x] Product and governance review; recommended versioned query/view plus immutable research runs/results only when justified.
- [ ] Christian reviews results, limitations and open questions and explicitly approves MM-2. No new tables/views, code, Lovable or deployment.

## MM-2 — Product, storage and API contract (planning)

With actual discovery results, present two compact designs within the selected area: expandable category rows vs breadcrumb drilldown. Show validated/eligible, held/missed/mixed/unavailable, signed percentage-point changes, distinct games, provenance and direct vs proxy. Reuse weekly chart when exact subgroup counts exist; preserve a return to area and current game navigation. Agree on which interactions and detail fit V1; defer advanced filters. Keep current Calibration views.

Decide documented data persistence strategy: canonical source + versioned reusable view/query vs a justified new versioned physical research-run/result table (or minimal combined table) and first dev experiment. Compare cost, freshness, replay, access and consumer requirements; if exact immutable experiment replay is needed, specify input membership/hash and outputs. No physical tables or scheduled builders by default, but design separately approved dev artifacts if justified. Select explicit run/result key cardinalities, version identity, uniqueness/referential-integrity checks (BigQuery key constraints alone are not enforcement), and a fail-closed policy for unknown versions. Set exact API fields, unknowns, grain, scope, evidence rules, compatibility and measured performance budget. No code or Lovable contact. 

**Exit:** Christian approves wireframe, hierarchy, minimum useful drilldown, database design and explicit backend boundaries. If storage is not yet determined, do not proceed.

## MM-3 — Backend/data implementation and isolated dev verification (separate approval)

Add only the approved read-only research serving/query layer, additive Admin contract and tests. New data objects, if approved, first in `GameLens_dev` with explicitly resolved source/destination datasets, identity and read/write protections. Keep existing season/week/game fields, existing auth, legacy pilot and current production route unchanged outside approved additive scope. No change to capture, grading, predictions, confidence, schedules, tables holding canonical evidence, or normal workflows. Derive existing totals and breakdowns consistently from same rows. No bulk season text or per-game N+1 requests.

Test weighted rollups, category/metric null/unknown, proxy/direct association, duplicate protection, missing/invalid grades, ungraded games, sparse/zero eligible, phase/week/game identity, observed/reconstructed, distinct-game counting, labels, old client compatibility. Check actual MM-1 counts and provenance, inspect response bytes, query bytes, latency vs baseline. Only if separately approved, deploy isolated dev endpoint and validate authenticated request; do not redirect default dev or production traffic.

**Exit:** fixtures and real dev reconciliation pass, versioned data interface reproducible, cost within reviewed budget, no protected changes; owner approval before frontend.

## MM-4 — Frontend via Christian (separate approval)

Prepare bounded Lovable prompt from verified API. Christian submits it, reviews design and controls publication. Change selected-area diagnostic only. Preserve existing date/phase selection, timeline, existing area comparison, navigation and calibration. Provide category/metric selection, signed deltas, loading/empty/error/fallback, provenance, sample sizes and accessible controls. Verify desktop, light/dark, mobile and keyboard, exact labels, unknown rows, selection reset, accurate drilldown, legacy API fallback, and two real cohorts including a multi-category case. Do not route through production writes for historical checks.

**Exit:** owner-approved frontend draft with screenshots, verified payload/counts and regression evidence; no publication yet.

## MM-5 — Controlled release and close (separate approval)

Recheck main ancestry, deployment/traffic and protected jobs. Record tested revision, authorized rollback, cost/latency baselines, dependency and IAM review. If a production database artifact is approved, migrate only that artifact after reviewing dev evidence; no overwrite of canonical evidence. Stage backend, authenticate and verify existing and new API, then Christian publishes frontend. Verify Claim Trends, calibration views, Last Meeting, normal schedule/capture/grader health. Observe relevant operational window before closure; document failures/limitations and remaining follow-ups; do not claim pending evidence passed. Merge after explicit approval.

**Exit:** product works at approved scope, reconciliation passes, research interface exists, production safeguards intact, receipts recorded, Christian closes project.

## Later research (not sprint gates)

Optional single cohort filter by stored game-level profile/confidence/Matchup Read (verify actual taxonomy); game-level correct/incorrect, No Pick/tie, counts and interval separate from claim validation; legacy reconstructed and observed strata separate. Study chronological later observed games with baseline and fixed comparable coverage; no automatic tuning, test hypotheses before recommending changes. Weekly Movement and Last Meeting CP4 remain separate.

References: [README](README.md), [Architecture](Architecture.md), [Governance](Data_Governance.md), [original matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md), [Learning Lite architecture](../learning_lite/GameLens_Learning_Lite_Architecture.md).
