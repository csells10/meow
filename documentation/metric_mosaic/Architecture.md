# Metric Mosaic — Architecture proposal

**Status:** Draft decision record; no schema or code changes approved. Review after MM-1.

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

## Additive API and frontend contract

Existing GET Admin claim-health season/week/game routes retain auth and existing fields. Derive old area and new category/metric summaries consistently from canonical stored grades. Weekly integer counts can be summed across the user's selected disjoint periods; calculate rates only after summing. Do not expose full raw season text, issue N+1 requests or compute winner accuracy from claim counts. Specify actual field names, null handling, JSON number handling, payload budget and source precedence at MM-2. For selected game, include stored category/metric/type/path/grade and evidence as available. Registry metric label display only, unknown key fallback; no inferred historical category assignments.

## Future model runway

Game attributes (profile type/strength, confidence, model result, predicted team, gaps) exist in reports; do not assume displayed historical calibration labels match current taxonomy. A future research contract can intersect a single verified cohort filter with a breakdown dimension and compare claim vs distinct decided-game outcomes separately. Experiments use only pre-kickoff predictors, postgame outcomes as targets, versioned features, chronological held-out observed samples with matching coverage; group correlated claims by game. Research outcomes advisory only. Explore confidence intervals and calibrated probabilities separately; neither is implicitly supplied by a label or claim rate.

References: [Learning Lite architecture §6.4](../learning_lite/GameLens_Learning_Lite_Architecture.md#64-views-and-analytical-products---derive-later), [Original Matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md), [Governance](Data_Governance.md).
