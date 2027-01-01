# Metric Mosaic — Data governance

**Status:** MM-0/1/2 planning approved January 1, 2027 ET subject to completed documentation. No data changes authorized. MM-3 not begun.

## Ownership, identity and hierarchy

- Claim grain: stored report game_id plus stored claim_key within the accepted unique report; verify duplicate safeguards. Game-level metadata can attach to claims for grouping, not multiply independent game observations.
- Preserve original stored core_area, category, metric, claim_type, source_field_path, area_source and evidence attribution. A category summary may be attributed to its primary driver metric; a Core Area summary may have a metric but no category. A metric can appear across correlated surfaces or inconsistent category groups. Do not silently remap historical records using the current registry or infer a claim from every registered metric.
- Explicitly distinguish unassigned category, no assigned metric within a category, named metric with unknown mapping, unknown label and claimed metric assigned via a proxy. Registry labels are for presentation; retain keys for joins/research. If an approved derived mapping is necessary, version and label it separately.
- Direct and proxy claims count using the existing denominator. Show claim surfaces and distinct games; they are not independent metric predictions. Distinct game counts across overlapping metric/category buckets are non-additive.
- Observed = verified original saved pregame; reconstructed = retrospective analysis, not contemporaneous prediction; unavailable/pending/unknown remain visible as such where required. Verify observed capture lineage/hash/status and pre-kickoff time per existing contract. No data mutation, regrading, model promotion or rewriting original evidence.

## Version and relationship safeguards (required)

- Persist stable research_run_id links between any future run, result and optional membership artifacts. Results must have a unique result key at the declared grain, refer to exactly one valid run, and distinguish baseline/candidate variants. Preserve source game_id, stored claim_key, capture_id when applicable, source learning_run_id where available, evidence type and grade lineage; never use a human-readable label as an identity.
- Preserve original predictor model_version and ruleset_version wherever verifiable, plus grading_version, reconstruction/evaluation identity and research feature/registry/mapping/query/contract versions as applicable. Distinguish original capture from retrospective reconstruction, and algorithm identity from deployment revision. Version changes start new runs or clearly isolated variants; no overwrite, relabel, silent cross-version pooling or substitution of current model for unknown historical lineage.
- MM-1: measure version completeness and joinability by season/phase/evidence, inspect missing/ambiguous values and duplicate/orphan keys, and trace positive observed and reconstructed cases without writes. Do not assume all 2023–2025 backtests share a verified version merely because a UI view appears similar. Historical evidence can be usable for exploratory cohorts without qualifying as an original observed or exact same-version comparison.
- MM-2/3: specify expected cardinalities and validate uniqueness, orphan prevention, variant-scoped model consistency, environment isolation, and immutable retry/replay. Enforce via application logic/reconciliation/tests, not reliance on BigQuery unenforced constraints. Where exact repeatability matters, freeze projected evidence including grades/lineage and membership or approved source snapshot, not just pregame payload hash. Document any unresolved gap before accepting a data contract.

## Scope and denominators

Use same existing season, phase, week, game status and selected periods. For graded claim analysis: eligible = validated + not_validated + actual_neutral_or_mixed. Validation rate = validated / eligible; unavailable counted in total but excluded from eligible. No eligible evidence returns null/dash, not 0%; true 0% requires positive eligible count. Invalid grades are a data-quality/contract error. Sum integer counts before dividing; never average rates. Show signed percentage-point differences only where both ranges have eligible evidence. Do not let pending/ungraded reports distort completed comparisons. Separate source-availability accounting and grade coverage.

For future game-level analysis: one game is one observation; explicitly separate correct/incorrect, No Pick, tie/no decision and unavailable, with decided-pick denominator separate from claim count, coverage visible. An interval on observed historical accuracy is not a model win probability. Any future inference must account for sample sizes and within-game correlation. Do not treat changed claim mix/provenance as causal evidence.

## Environment and safety

- Project `nfl-stream-406420`. Read-only discovery can select approved production data; no writes or new tables/views at MM-0/1. No broad data exports.
- For any approved dev artifact, resolve GameLens_dev and appropriate schedule/analytics/score bindings through runtime config; explicitly check fully qualified destinations, permissions, input sources and fixtures. If dev parity is missing, stop and obtain separate approval for a narrowly scoped fixture or read-only source. Do not assume dev hostname proves write isolation.
- Do not touch pregame snapshots, canonical grades, production capture/grader/schedule, Live/legacy route persistence or existing calibration sources. Avoid historical production /game calls for testing where they may write. Existing Admin authorization stays in place.
- Production equivalents require explicit promotion and verified rollback. Measure scan bytes, payload size, latency/cost vs baseline; review retention and consumers before physical materialization or deletion. Version research queries, mappings, cohort policy and result artifacts; preserve source identity and lineage. Keep immutable input membership/digest when exact research replay is required.

## Discovery and acceptance receipts

Record source commit, project/dataset/table, query, retrieval time, cohort/basis/exclusions, checks, scan bytes, and expected vs actual counts. Reconcile dated December 20 study (Defensive Control 167/246 → 151/254; named 130/192 → 122/201; unassigned 37/54 → 29/53), owner's screenshot cohort separately, full 2026 season phase, and a bounded observed/reconstructed cohort. Inventory category and metric coverage, nulls, duplicate and cross-category membership, labels, direct/proxy and distinct games. Earlier Defensive Control data all reconstructed, later 193 reconstructed + 61 saved; no live-only conclusion. Reconcile aggregate counts to current API, and verify old clients and existing auth. Automated fixtures should cover unknowns, invalid grades, empty/zero samples, duplicate rows, missing source, scope/evidence/surface differences and metric label fallback. If live access unavailable, mark blocked; synthetic fixtures are not live evidence.

Research studies require a defined target, baseline, unit of analysis, selection/coverage, pregame-only inputs, later chronological test cohort, uncertainty, versioned results and explicit human review. No automated production adjustments in Metric Mosaic.

References: [Original Matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md), [Last Meeting governance](../last_meeting/Data_Governance.md), [Architecture](Architecture.md), [Sprint](Sprint.md).

## MM-1 evidence update — December 31, 2026

[Discovery](MM1_Discovery.md) and [receipts](MM1_Query_Receipts.md) verify zero duplicate report and claim groups, missing claim keys/paths, blank category/metric, source area conflicts, duplicate capture IDs or stored report hash mismatches; 47 exact pre-kickoff observed joins; 984 reconstructed rows with unknown original model/ruleset. About 40% of claims have no category, and summary proxy association is common. Preserve all explicit null buckets and do not infer historical category assignments. The source claim key can contain ‘missing’ despite a named proxy metric: no parsing or version joins based on key alone. Warehouse coverage and dated UI reconciliation are verified; new API regression and canonical snapshot rehash are not. The proposed research view cannot by itself guarantee frozen-result replay. Owner review required before MM-2.


## Owner decision — MM-1 approved (December 31, 2026 ET)

Christian approved MM-1 and the revised, deliberately smaller product direction: **Group → Identify → Investigate.** The purpose is a personal football-claim diagnostic inside existing Admin Claim Health, not a research platform, issue/service board or another application to maintain.

- Group existing claims by Core Area, stored Category and stored Metric, including honest unassigned buckets.
- Identify changes using comparison counts/rates and signed percentage-point deltas; preserve distinct games and evidence composition.
- Investigate concrete contributing/missed claims and game links; distinguish direct metric claims, summary proxies and broader claims when meaningful. A decline is a descriptive signal, not proof of a model defect.
- Reuse the current Claim Trends experience, existing navigation and canonical data. Start with reusable read-only SQL; no physical research tables, run/result infrastructure, new service, scheduled anomaly detection, tracker, automatic algorithm adjustment or separate dashboard in the initial scope. Retain provenance and version identity, including the distinction between technical build identifier and meaningful algorithm revision; equivalence of recorded identifiers remains unverified.
- Christian explicitly does **not** want to manually maintain a findings file or journal. If an investigation yields a useful conclusion during collaborative work, the assistant can capture it in the existing documentation as part of that work. Lightweight automatic evidence/finding capture may be considered later if real use demonstrates value, but no manual owner-maintained Findings.md, service board, new persistence or automation is an acceptance requirement or authorized now.
- The illustrative interface shown during review was not selected/approved. MM-2 must explore the compact grouped diagnostic within the existing page and obtain owner's approval before implementation. No MM-2 design work or implementation initiated by this approval record.

This decision supersedes the earlier broad research-platform proposal for initial scope; historical query receipts and versioned research possibilities remain documented for later reference. Preserve Learning Lite, Last Meeting and existing calibration views. No cloud/database, code, Lovable or deployment changes authorized.


## MM-2 governance review — December 31, 2026

See [MM-2 product/design review](MM2_Product_Design.md#5-minimal-api-proposal-not-implemented) for the proposed query-only field contract, strict observed lineage match, exact version tuples, nonadditive distinct-game counts, claim association rules and explicit null buckets. Current accepted report locator is environment + season + game_id, with claim_key scoped within it; retain available exact capture, grade, version, hash and path. No immutable replay or research-run storage promised. Default comparison remains descriptive mixed evidence with composition visible; never claim same-model effect. Existing Admin scope and protected workflows stay unchanged. Owner review required before MM-3; no data objects or code changes authorized.


## Final MM-2 governance refinements — January 1, 2027 ET

Refer to the approved architecture source table and environment matrix, versioned query contract and [Matchup Read verification](MM2_Matchup_Read_Verification.md). Required sources are existing claim_health_games, pregame_snapshots and schedule in matching dev/production bindings; no new table/object. Profile/Matchup Read, category and metric map are orthogonal views, not additive facts. Source label and raw/calibrated confidence distinctions remain explicit. For profile/read outcome performance, accepted game is one observation, decided = correct + incorrect, No Pick/tie/undecided/pending/unavailable/unknown are separate. Distinct games cannot be summed across overlapping metric/category buckets. No mapping historical uncategorized claims into named category buckets. Cohort filters select exact recorded profile strength and confidence across both windows, timeline and contributing games, with unknown/empty semantics; baseline existing calibration remains unchanged. Observed outcome cohorts require exact capture provenance and separate from reconstruction; Q4 verified matching capture/model for 48, not full ruleset/run or rehash of newly observed row. Strict checks and API regression remain MM-3. Prior historic research-run schemas are future candidates only; any immutable experiments require separate written approval, stable IDs and digest of graded evidence, version/membership and chronological evaluation. No automatic model updates.


## Optional logical-view evaluation — January 1, 2027 ET

Owner-approved evaluation only: candidate `GameLens_dev.v_metric_mosaic_evidence_v1` (see Architecture), one game/report context with nested claim projection, exact source/version IDs and profile/read fields. Compare equivalent direct SELECT before any DDL; match schema and data scope, fail closed on duplicate or lineage mismatches, no cross-environment reads, no extra permissions or raw season payload publication. A logical view is not an immutable research snapshot or materialized cache. Narrow dev creation/testing and any production equivalent require explicit checkpoint approval; no new physical tables or data writes.

### Explicit owner approval — development research view (January 1, 2027 ET)

Christian approved exactly `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1` for independent research after E1–E6 equivalence. See [approval and proposed DDL](MM3_View_Evaluation.md#owner-decision--approved-dev-only-view-creation-january-1-2027-et). Existing approved dataset access only; ordinary view, not authorized view or IAM change. Exact dev-only SELECT body, graded scope, no replacement of existing objects, no new physical tables, data writes or production equivalent. Owner executes SQL; assistant maintains source and receipts. Owner-run CREATE succeeded at 3:24:42 PM ET (126 ms, zero bytes processed/billed); Test F passed actual metadata (VIEW), three matching dev-only sources, 1,032 graded reports / 31,071 claims, zero evidence/grade/result errors and exact representative season/week/game digests. Retain the approved view for independent dev research, not production or immutable replay. Retain exact source lineage, strict matching/identity flags and grade/evidence separation; apply scope and select detailed claim text only when needed. Runtime API direct-query approach and protected production workflows remain unchanged.
