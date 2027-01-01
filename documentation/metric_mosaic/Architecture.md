# Metric Mosaic — Architecture proposal

**Status:** MM-1 approved; narrow diagnostic scope, no schema or code changes approved. MM-2 planning drafted; pending owner review.

## Reuse first

| Existing asset | Role |
| --- | --- |
| `GameLens.claim_health_games` and `GameLens_dev.claim_health_games` | Canonical stored reports and nested graded claims, game context, lineage, payload hash |
| `pregame_snapshots` in matching GameLens dataset | Frozen original observed input and capture verification |
| `League.schedule` / dev binding | Game identity, season, phase, week, final status |
| [Claim report](../../ops/claim_health/report.py) | Stored metric/category/grade and claim surfaces; unchanged |
| [Extractor](../../agg/gamelens_training/build_claim_training_examples.py) | Emits metric label where available; not a stored claim-grade field |
| [Registry](../../analytics/metric_registry.py) | Canonical current display labels, not retrospective classification |
| [Season report](../../services/admin_claim_health_season.py) and [Admin routes](../../routes/admin_claim_health_routes.py) | Existing Admin scope/auth/query; current query groups only area/grade. Extend additively. |
| [Runtime configuration](../../runtime_config.py) | `gamelens_table` maps dev to GameLens_dev and production to GameLens; explicitly bind schedule, evidence and destination |

Current season service uses production table constants; do not assume a dev endpoint is isolated. Any new dev path must explicitly resolve the environment and permitted read/write sources, verify identity and fail closed. Keep production data access read-only for discovery; no migration or production credential changes.

## Proposed flow

Canonical graded claim rows and game context → validated research projection grouped by area/category/metric and scope → existing Admin read-only aggregates → existing selected area detail and timeline. The same versioned research interface is consumable by SQL and later experiments. Reuse week/game navigation and only request detailed claims when scoped to a game. Keep frozen inputs and grades unchanged; no new permanent Cloud Run service or scheduler is proposed.

### Data persistence decision (MM-2)

Christian wants research data that an algorithm can parse and revisit. Prefer a reversible design with stable keys and explicit versions rather than duplicating grade facts. Options to evaluate:

1. **Versioned logical view** (proposed `nfl-stream-406420.GameLens_dev.v_claim_research_v1`, corresponding production name only with approval). Grain one stored report game × claim_key; expose stored classifications, grade, evidence status, source path/claim type, game context and lineage. Reproducible query logic and current data, not a frozen historical result. Can serve research without a physical table or periodic builder.
2. **Persisted derived aggregate**, only if measured latency, bytes or repeated queries justify it. Freeze approved aggregation dimensions/denominators, versions, freshness and rebuild strategy; no flattening all combinations or duplicating canonical raw claim facts. Keep direct/summary attribution and unknown buckets.
3. **Immutable research result records**, if repeated experiments require point-in-time repeatability or auditability. Candidate table(s): `metric_mosaic_research_runs` (run identity, question, cohort, input versions/hash or immutable membership, parameters/query signature, timestamp, model/ruleset and grading versions, review state), `metric_mosaic_research_results` (run ID + tested group/variant/result identity, counts, distinct games, evidence composition, outcome and uncertainty, baseline comparison). A single combined table may suffice if the result grain is simple. A timestamp and query hash alone do not prove replay; project grades and lineage into the input digest or preserve approved frozen input membership. No new grade store; never auto-promote model changes.

Dev namespace `GameLens_dev` first, production equivalent in `GameLens` only after approved contract, cost/access/retention/replay and isolated acceptance. Decide whether option 1 meets persistence needs, or which bounded physical artifact is justified, explicitly with Christian. No SQL DDL/DML in this document. Physical table/view names and schemas are proposals, not deployed assets.

## Required linkage and version identity (owner requirement, December 31)

Proposed key contract, to finalize after discovery:

| Entity | Candidate identity and linkage |
| --- | --- |
| Canonical report / claim evidence | `game_id` + verified report identity; nested `claim_key` within that report. Retain capture_id where applicable, payload hash, source/evidence kind, grading version, and source lineage. Do not invent capture IDs for reconstructions. |
| Research run | Immutable `research_run_id` (primary join key), cohort identity and input digest, purpose, parameters/query signature, evaluation timestamp, research contract and feature/registry/mapping versions; explicit original model/ruleset identity where known, reconstruction model and evaluation/grading identity when relevant. |
| Research result | Unique `research_result_id` or deterministic composite key scoped to run ID + variant ID + dimension/cohort/metric group; `research_run_id` references exactly one run. Store baseline/candidate variant identities and matching model/ruleset/feature versions as appropriate; counts, coverage, uncertainty and review state. |
| Optional membership/artifact | If exact replay requires it, link `research_run_id` to approved frozen evidence membership/digest (game/report/claim and capture lineage) or immutable source snapshot, and a versioned result input projection. No duplicate raw claim ledger by default. |

Use opaque stable IDs, not a display label or date as a join key. Never update a prior run/result in place to represent a different model; new model/ruleset/feature/grade/query versions produce a new run or explicitly identified variant. A research-run ID identifies an experiment, not the existing Learning Lite learning_run_id; retain that source ID separately where available. Separate model that produced the original read, reconstruction method/model used later, evaluator/grading rules, and development/production deployment revision. Preserve exact available values; unknown versions cannot be treated as the latest model or silently pooled with known-version results. An intentional cross-version comparison must name both cohorts/variants and maintain traceability.

During MM-1, verify which fields are present in reports versus capture records/lineage and which cohorts have trustworthy values. By MM-2 define normalized version keys (e.g., model/ruleset/feature bundle fingerprint) only from proven fields and explicit version definitions; settle composite keys and grain, cardinalities, immutable retries, duplicate/orphan checks, version mismatch checks, and migration/retention strategy. BigQuery primary/foreign key declarations, if later used, are not enforced; verify with queries and controlled tests. No DDL, schema, writes, or new tables authorized by this requirement.

## Additive API and frontend contract

Existing GET Admin claim-health season/week/game routes retain auth and existing fields. Derive old area and new category/metric summaries consistently from canonical stored grades. Weekly integer counts can be summed across the user's selected disjoint periods; calculate rates only after summing. Do not expose full raw season text, issue N+1 requests or compute winner accuracy from claim counts. Specify actual field names, null handling, JSON number handling, payload budget and source precedence at MM-2. For selected game, include stored category/metric/type/path/grade and evidence as available. Registry metric label display only, unknown key fallback; no inferred historical category assignments.

## Future model runway

Game attributes (profile type/strength, confidence, model result, predicted team, gaps) exist in reports; do not assume displayed historical calibration labels match current taxonomy. A future research contract can intersect a single verified cohort filter with a breakdown dimension and compare claim vs distinct decided-game outcomes separately. Experiments use only pre-kickoff predictors, postgame outcomes as targets, versioned features, chronological held-out observed samples with matching coverage; group correlated claims by game. Research outcomes advisory only. Explore confidence intervals and calibrated probabilities separately; neither is implicitly supplied by a label or claim rate.

References: [Learning Lite architecture §6.4](../learning_lite/GameLens_Learning_Lite_Architecture.md#64-views-and-analytical-products---derive-later), [Original Matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md), [Governance](Data_Governance.md).

## MM-1 evidence update — December 31, 2026

See [discovery](MM1_Discovery.md) and [SQL receipts](MM1_Query_Receipts.md). Four observed model-version IDs share the ruleset; 984 reconstructed rows have a builder hash but no original predictor ID. Exact snapshot linkage passed for all 47 observed records. Claim key omits model/grade/payload and summary proxy metric is applied after its creation; use report revision identity plus claim key, never bare claim key across model versions. Recommend hybrid view/query and immutable run/result/membership for approved research; no materialized aggregate unless measured need. Finalize keys, feature bundle identity, cost/freshness and replay policy in MM-2 after owner approval. No data object created.


## Owner decision — MM-1 approved (December 31, 2026 ET)

Christian approved MM-1 and the revised, deliberately smaller product direction: **Group → Identify → Investigate.** The purpose is a personal football-claim diagnostic inside existing Admin Claim Health, not a research platform, issue/service board or another application to maintain.

- Group existing claims by Core Area, stored Category and stored Metric, including honest unassigned buckets.
- Identify changes using comparison counts/rates and signed percentage-point deltas; preserve distinct games and evidence composition.
- Investigate concrete contributing/missed claims and game links; distinguish direct metric claims, summary proxies and broader claims when meaningful. A decline is a descriptive signal, not proof of a model defect.
- Reuse the current Claim Trends experience, existing navigation and canonical data. Start with reusable read-only SQL; no physical research tables, run/result infrastructure, new service, scheduled anomaly detection, tracker, automatic algorithm adjustment or separate dashboard in the initial scope. Retain provenance and version identity, including the distinction between technical build identifier and meaningful algorithm revision; equivalence of recorded identifiers remains unverified.
- Christian explicitly does **not** want to manually maintain a findings file or journal. If an investigation yields a useful conclusion during collaborative work, the assistant can capture it in the existing documentation as part of that work. Lightweight automatic evidence/finding capture may be considered later if real use demonstrates value, but no manual owner-maintained Findings.md, service board, new persistence or automation is an acceptance requirement or authorized now.
- The illustrative interface shown during review was not selected/approved. MM-2 must explore the compact grouped diagnostic within the existing page and obtain owner's approval before implementation. No MM-2 design work or implementation initiated by this approval record.

This decision supersedes the earlier broad research-platform proposal for initial scope; historical query receipts and versioned research possibilities remain documented for later reference. Preserve Learning Lite, Last Meeting and existing calibration views. No cloud/database, code, Lovable or deployment changes authorized.


## MM-2 proposed narrow contract — December 31, 2026

See [MM-2 product/design review](MM2_Product_Design.md#5-minimal-api-proposal-not-implemented) for proposed exact field placement, scope, identity and performance acceptance. Prefer a reusable versioned SELECT in existing Admin service, opt-in `include=mosaic` on the current season/week/game GET, weekly hierarchy and week-scoped contributors, no new physical/logical objects, no research-run infrastructure. Legacy contracts and production workflows remain unchanged. This is a planning recommendation, not an approved implementation. Owner review required before MM-3.
