# GameLens Learning Lite Findings Log

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. Use this log for finding status and source evidence.

**Created:** 2026-08-26  
**Repository:** `csells10/meow`  
**Authority branch:** `learning-lite`  
**Purpose:** Preserve review findings, observed data gaps, decisions, and resolution evidence without rewriting completed checkpoint history.

This log is append-only. A finding may originate in Learning Lite review without belonging to the implementation scope of the checkpoint that exposed it. Logging a finding does not authorize code, schema, data, deployment, or production changes.

## Status values

- **Open:** observed and not resolved or waived.
- **In review:** bounded diagnosis or correction has been explicitly authorized.
- **Resolved:** correction and required evidence are documented.
- **Waived:** the owner explicitly accepted the stated risk for a defined scope and duration.
- **Superseded:** replaced by a later finding or decision, with a link to that record.

## Finding template

### LL-FIND-### — Short name

**Date discovered:**  
**Status:**  
**Severity:**  
**Discovered during:**  
**Affected surface:**  

**Observation**

**Evidence**

**Product impact**

**Scope and ownership**

**Decision**

**Resolution criteria**

**Data and production effects**

---

## Findings

### LL-FIND-001 — Missing snap totals ranked as real zeroes

**Date discovered:** 2026-08-26  
**Status:** Open as of 2026-09-30; the controlled LL-3 development-proof waiver has expired
**Severity:** Medium; bounded away from Matchup Lean and confidence, but exposed in ranking, tier, context, and possible edge language  
**Discovered during:** Local read-only LL-2 acceptance review  
**Affected surface:** 2026 preseason Facts, Windowed Metrics, Rankings, and any `/game` explanation that consumes the affected ranking rows

**Observation**

Four snap-total metrics use inconsistent missing-value semantics:

- `total_defensive_snaps`;
- `total_offensive_snaps`;
- `total_snaps`;
- `total_special_teams_snaps`.

Some teams have no Fact and a `NULL` Windowed value, so Rankings correctly omit them. Other teams have a Fact value of `0.0`, which Windowed Metrics preserve and Rankings treat as real evidence. Zero total snaps are not credible for a completed NFL game.

**Evidence**

Read-only review of the real scheduled fixture `20260827_PIT@BUF` found:

- the latest eligible `preseason_to_date` ranking date was 2026-08-23;
- BUF had 63 ranked metrics with source data through 2026-08-22;
- PIT had 67 ranked metrics with source data through 2026-08-21;
- the only asymmetric metrics were the four snap totals above;
- BUF had zero Fact rows for those metrics, two Windowed rows per metric with `NULL` values, and no ranking rows;
- PIT had one Fact row per metric, two Windowed rows per metric with `0.0` values, and ranking rows.

The current 2026-08-23 preseason ranking snapshot showed, for each of the four metrics:

- 13 ranked teams;
- 13 zero-valued teams;
- zero positive-valued teams;
- minimum and maximum values both `0.0`.

For PIT, `total_defensive_snaps = 0.0` was ranked first of 13 with tier label `Elite`. Its metadata reported:

- `ranking_usage = edge`;
- `signal_strength = supporting`;
- `edge_language_allowed = true`;
- `include_in_core_area_advantage = false`;
- `confidence_eligible = false`;
- `data_quality_status = good`.

The other three affected metrics were `context_only`, but still received misleading rank/tier descriptions.

**Product impact**

- Matchup Lean and confidence are protected because the affected rows cannot contribute to core-area advantage or confidence.
- `total_defensive_snaps` can still support misleading directional edge language.
- All four metrics can expose misleading rank, percentile, tier, or contextual descriptions.
- A future immutable pregame snapshot would correctly preserve the product response but could permanently preserve this misleading source evidence.

**Scope and ownership**

This is a pre-existing source/data-quality issue. LL-2 did not create or modify the affected metrics, tables, builders, registry policy, route, or frontend. LL-2 contract mechanics passed and are accepted separately.

The exact correction owner must be chosen before implementation. Likely seams include source normalization, Facts validation, Windowed missing-value handling, Rankings eligibility, or registry safety metadata. Do not patch multiple layers without identifying the first trustworthy ownership boundary.

**Decision**

- Accept LL-2 as the side-effect-free pregame safety boundary.
- Track this issue outside LL-2 implementation scope.
- Do not infer or implement a correction from this finding alone.
- Resolve or explicitly waive the finding for a defined proof before LL-3 persists a real-data pregame payload.

**Resolution criteria**

A separately authorized correction or waiver must document:

1. the authoritative meaning of missing, zero, and positive snap totals;
2. the layer responsible for normalizing invalid values;
3. proof that zero/missing snap totals cannot receive a rank, percentile, tier, or edge treatment as real evidence;
4. proof that valid positive snap totals still flow correctly;
5. focused tests and a read-only or development-only data reconciliation;
6. whether affected 2026 tables require a rebuild;
7. unchanged Matchup Lean, confidence, claim language, auth, CORS, routes, frontend, and production behavior unless separately authorized.

**Data and production effects**

Discovery used local tests and read-only BigQuery `SELECT` queries. No table or row was created, altered, or written. No snapshot, claim, outcome, receipt, deployment, schedule, trigger, traffic, route, or production behavior changed.

### LL-FIND-001 status update — 2026-08-26

**Previous status:** Open
**Current status:** Waived for the controlled LL-3 development-fixture proof only
**Approved by:** Christian

**Waiver scope**

- permits one controlled LL-3 proof against the existing development-only `nfl-stream-406420.GameLens_dev.pregame_snapshots` table;
- permits no production snapshot, deployment, scheduling, trigger, traffic, or later-checkpoint use;
- does not treat the snap-total semantics as corrected;
- expires at the LL-3 exit gate, where this finding returns to Open unless separately resolved or waived again.

**Read-only target verification**

- the existing table contained seven rows and seven distinct `capture_id` values;
- no duplicate `capture_id` group was observed;
- the table matched the historical 22-field snapshot contract;
- `captured_at` is the partitioning column;
- clustering is `game_id`, then `season_type`;
- no table or row was created, replaced, altered, deleted, or written during verification.

**Decision**

LL-3 must reuse and verify the existing table. It must not create, replace, migrate, truncate, or delete it. The seven historical rows remain immutable evidence.

---

## LL-FIND-002 — Native JSON integral-float normalization broke lexical payload hashing

**Date discovered:** 2026-08-26
**Status:** Resolved on 2026-09-30 by guarded recovery and corrected development write/read-back/retry proof
**Checkpoint:** LL-3 first controlled development write
**Affected row:** `capture_78f546a459294669fd10da22` for `20260827_PIT@BUF`

**Observation**

The insert-only DML created exactly one development row, but the immediate read-back failed closed because the stored hash did not match a freshly serialized native-JSON payload. Read-only inspection reported one row, semantic payload equality, and 33 path/type differences. Every difference was an integral float read back as an integer, for example `5.0` versus `5`; no football value or payload field changed meaningfully.

**Root cause**

LL-2's original canonical JSON rule preserved Python's lexical distinction between integral floats and integers. BigQuery's native `JSON` representation did not preserve that distinction. The pre-write hash therefore described a representation that could not be reproduced after storage, even though the JSON values were semantically equal.

**Observed hashes**

- original candidate and stored hash: `e49483554d559791611822653f7bc2b335500c462bb5d277840e84c3d1719a20`;
- original-rule fresh read-back hash: `115187701cad1a5fffe511e1108f07234cc8c7a3db461fcb20478a0e2d944c46`.

**Decision and authorization**

Christian approved a bounded LL-2 hash correction plus guarded cleanup of this one failed `GameLens_dev` proof artifact. Integral floats normalize recursively to integers before canonical serialization. Genuine type/value differences remain protected. The recovery must export the full row first, require the unchanged evidence-file SHA-256, and lock deletion to the exact table, row identity, original hash, timestamp, model/ruleset, and tag count. All seven historical rows remain immutable.

**Data and production effects at documentation time**

- one failed proof row exists in `nfl-stream-406420.GameLens_dev.pregame_snapshots`;
- no row has been updated or deleted;
- no table has been created, altered, replaced, migrated, or truncated;
- no production write, deployment, schedule, trigger, route, traffic, or frontend behavior changed.

**Resolution criteria**

1. corrected LL-2 and LL-3/recovery test gates pass locally;
2. the failed row is exported and its evidence SHA-256 recorded;
3. the guarded deletion affects exactly that one row and verifies it is absent;
4. the corrected capture inserts one readable pregame snapshot whose stored hash equals a fresh read-back hash;
5. an identical retry is a no-op and a conflicting retry remains unable to overwrite the row;
6. production behavior and the seven historical rows remain unchanged.

### LL-FIND-001 status update — 2026-09-30

**Previous status:** Waived for the controlled LL-3 development-fixture proof only
**Current status:** Open

The one-proof waiver expired when LL-3 met its development exit gate. The snap-total missing/zero semantics were not corrected by the snapshot work. The controlled development proof used `20261001_PIT@CLE`; its successful canonical capture does not establish that affected snap-total rankings are safe for production. Retain the resolution criteria above before production capture or seek a separately documented scoped decision. No source table, registry, product calculation, or production behavior changed as part of this status update.

---

### LL-FIND-002 resolution — 2026-09-30

**Previous status:** Recovery approved and implemented locally; failed proof row still present
**Current status:** Resolved for the LL-3 development proof

**Recovery and proof evidence**

- Christian exported the complete, locked 22-field `20260827_PIT@BUF` development row outside the repository. The original local evidence-file SHA-256 was `6b6080425a04780c23e7e6789df008a0b54a540918aab6f1f29a4654b868108c`.
- The guarded deletion verified the unchanged live row against that export, affected exactly one row for `capture_78f546a459294669fd10da22`, and read back zero matching rows. The ordinary capture store remained insert-only.
- The corrected path captured Scheduled, Regular Season Week 4 `20261001_PIT@CLE` at `2026-09-30T13:20:59.094384Z`, before `2026-10-02T00:15:00Z` kickoff. It inserted `capture_62ecbfb862ef9f3ed05a5626` in the existing `nfl-stream-406420.GameLens_dev.pregame_snapshots` table. Candidate, stored, and fresh read-back hashes matched `f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b`.
- The identical retry returned `identical_no_op`, made no material change, verified read-back, and retained the first stored timestamp. The read-only inspector found one row and semantic equality. It intentionally reported 19 raw integral-float/int representation differences; the corrected canonical hash normalized those differences.
- A changed in-memory candidate with the same capture ID and its own hash raised `canonical_capture_conflict` through storage reconciliation. A read-only client blocked non-SELECT queries; the stored hash, timestamp, and one-row count remained unchanged.
- Final read-only table inventory: eight rows, eight distinct capture IDs, one new corrected capture, zero failed proof rows, and seven other historical rows. Local focused gates passed: 27 LL-2/product tests and 32 LL-3/recovery tests.

**Data and production effects**

One failed development artifact was deleted after export, and one valid development row was inserted. No historical row was edited; no table was created, replaced, altered, or migrated. Production Schedule, Windowed Metrics, Rankings, and team logos were used as read-only evidence. There was no production table write, deployment, route, scheduling, trigger, traffic, frontend, `/game`, or claim-training change.

**Scope of resolution**

This resolves the BigQuery native-JSON lexical hash mismatch for the proved LL-3 development capture. It does not approve production Learning Lite activation, LL-4, or any change to the separate snap-total issue `LL-FIND-001`.


### LL-FIND-001 planning update — 2026-10-01

**Status:** Open; no new waiver

Christian requested documentation/prompt cleanup only. Source diagnosis and correction remain deferred during this task. This does not reopen the accepted LL-3 development proof, resolve snap-total semantics, or extend the expired waiver.

The observed problem is missing/invalid snap totals reaching downstream evidence as real zeroes; the exact upstream reason and correction owner remain unestablished. Waiting is not evidence that it will correct itself. No current regular-season or PIT–CLE claim-level impact was verified by this documentation update.

Documentation maintenance and a bounded read-only LL-4 readiness review may proceed. That review should report whether affected metrics touch the selected snapshot/claim surfaces, or state that this remains unknown. It should not expand into a whole-pipeline diagnosis. Before accepted real-snapshot LL-4 proof, return a concrete scoped-use decision or correction proposal; before production capture, retain the existing resolution/explicit-review requirement. Controlled synthetic fixtures can prove mechanics without waiving the source issue.

**Data and production effects:** None. No source investigation, metric change, snapshot alteration, claim extraction, data write, deployment, or production activation occurred.

### LL-FIND-001 endpoint evidence update — 2026-10-14

**Status:** Open; cause not yet established; no new waiver

Christian supplied a completed `getNFLBoxScore` response for `20241020_CAR@WSH` and authorized investigation/documentation, not a fix. Its team-level `snapCounts` directly report offense/defense/special-teams totals: CAR `43/69/26`, WSH `69/43/26`. The current unmodified parser at `learning-lite@fa6e762` emitted all six values and derived `total_snaps=138` for each team. The supplied input remained unchanged and all seven existing parser tests passed locally.

This establishes that the endpoint can supply team totals and the current parser handles this positive historical regular-season example. It does not establish current-season/preseason coverage, original ingestion-time values, deployed revision, stored data correctness, or why the previously observed zeroes appeared.

One bounded lead: current Stats reconciliation treats both expected teams having any rows as complete and skips reinsertion, so re-fetching a richer response is not automatically a missing-metric repair. Explicit numeric zeroes are also preserved by the parser. Neither observation proves the origin of the affected rows.

The next diagnostic should trace an actual affected completed source game and one regular-season comparison through original raw evidence, parser output, flat metrics, Facts, Windows, and Rankings. Preserve retrieval-time distinctions and the valid PIT–CLE snapshot. Keep LL-1 through LL-3 accepted.

Detailed evidence, limitations, and a copy-ready read-only diagnostic prompt: [Snap totals evidence and handoff](./GameLens_Learning_Lite_Snap_Totals_Evidence_2026-10-14.md). The existing resolution criteria and later-checkpoint use requirements still apply.

**Data and production effects:** Local in-memory parsing and existing unit tests only; three documentation files added/updated. No application code changed, provider API call, BigQuery access, data repair, replay, snapshot/claim write, deployment, or production activation.

### LL-FIND-001 historical parser mechanism — 2026-10-14

**Status:** Open; historical missing-to-zero mechanism reproduced; existing code correction preserved; data not repaired

Christian's read-only results show `20260813_GB@PIT` has all four zero snap metrics in flat input for both teams (one row per returned metric/value group), with GB/PIT total plays `59/64`; PIT's corresponding Facts also contain the four zeroes. The saved raw artifact at `gs://xtra_point/nfl_boxscore_20260813_GB@PIT.json` omits `snapCounts` for both teams under `$.body.body`. Generation `1786708887408844`, created/updated `2026-08-14T12:01:27.468000Z`, SHA-256 `4218cb02b2fff0465b01b65b09c64a6a01c6376e00dbc03f4baa9d79c956fe2e`.

Historical parser `7bec0d2` defaulted absent snap fields to zero and emitted all four totals. Existing correction `ad5fec518642c85bd2e56c0ad2614ad70c6e78e6` at `2026-08-14T20:00:59Z` removed that behavior. A controlled local comparison with snap groups removed from the supplied CAR–WSH fixture produced eight zero snap rows under the old parser and none under the current parser. This supports legacy data from the old behavior; exact deployed revision remains unverified.

The three other checked PIT/BUF August team/game records have total-play Facts but no selected snap metrics, rather than zero snap rows. The current parser correction should remain completed. Next bound remaining data impact by phase/source date and inspect a regular-season comparison before proposing historical repair. Do not rewrite the parser, replay ingestion, rebuild tables, or alter frozen snapshots by implication. Provider-supplied explicit-zero semantics remain separate from this missing-field case.

Full query observations, provenance, chronology, limits, and the refreshed diagnostic prompt are in [the snap-total evidence note](./GameLens_Learning_Lite_Snap_Totals_Evidence_2026-10-14.md#follow-up-evidence--october-14-affected-august-record). LL-1 through LL-3 retain acceptance; no waiver or finding closure follows from this diagnosis.

**Effects:** Christian performed read-only BigQuery/GCS checks; local controlled parser comparison and GitHub source inspection; two documentation files updated. No application code or cloud data changed.

### LL-FIND-001 later availability and investigation stopping point — 2026-10-14

**Status:** Open; investigation paused by Christian; no new waiver

Facts coverage among team-games with total_plays is 49 preseason games / 98 team-games and 79 regular-season games / 158 team-games. Fourteen preseason team-games have all four snap metrics; the other 84 have none. All 158 regular-season team-games have none. A separate metric aggregation found 14 zero rows per metric, seven games per metric dated August 6–13, and no positive/negative/null rows. Absence of regular-season zero rows must not be mistaken for valid snap coverage.

For completed `20261001_PIT@CLE`, the saved October 2 response omits snapCounts for both teams. Object generation `1790942442728566`, created/updated `2026-10-02T12:00:42.781000Z`, SHA-256 `8137a0ea46a3b73346e133a59792970b07a05ad426303fa24a827aba2c60f464`. Christian's October 14 fresh request with playByPlay=false and fantasyPoints=false returns team offense/defense/special-teams counts PIT 72/64/28 and CLE 64/72/28. This establishes later availability for this game, not the exact publication delay or universal coverage.

The current parser already supports these fields; reviewed ingestion skips insertion once both expected teams have rows, preventing automatic enrichment through that path. Preserve the parser correction. Treat historical zero repair separately from filling absent metrics. Snap totals may inform later matchups or postgame analysis when available, but are not proven dependable for the first postgame run or proven to add predictive value. Later observations must never rewrite pregame evidence.

**Decision:** Stop this investigation at the documented evidence, leave the finding Open, and return to bounded read-only LL-4 readiness inventory. LL-1 through LL-3 remain accepted. Existing real-snapshot claim-use review requirements remain in force. A deferred proposal prompt describes a one-game development approach with provenance, duplicate/retry protection, conflict handling, and existing-value preservation; it authorizes no implementation or repair.

See [coverage, same-game provenance, and deferred handoff](./GameLens_Learning_Lite_Snap_Totals_Evidence_2026-10-14.md#follow-up-evidence--regular-season-coverage-and-later-availability).

**Effects:** User-run read-only BigQuery/GCS checks, one fresh provider GET, and a local evidence file; this commit changes documentation only. No application code, cloud data, deployment, or valid snapshot changed.

### LL-FIND-001 status at the Claim Health checkpoint — 2026-12-13

**Status:** Open. The December receipts establish capture and grading behavior for named games. Metric coverage and the effect of missing snap totals on prospective calibration inputs still require their own evidence. Preserve the original snapshots and keep the expired one-proof waiver in the historical record. See the [December 12 Claim Health handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-12.md).

### LL-FIND-001 status after Sunday capture proof — 2026-12-14

**Status:** Open. The Sunday cohort established production capture coverage. The two-team ATL–CLE box score passed the loader validator and Monday BigQuery exposed 47 accepted grading Facts per side. That check evaluated grade input readiness. Snap-total presence, zero semantics and coverage for enriched pregame features still require their own proof. See the [December 14 Claim Health handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md).

### LL-FIND-003 — Immediate dev schedule refresh retry hit the BigQuery streaming buffer

**Date discovered:** 2026-12-19  
**Status:** Open for unrestricted full-path retry timing. Queue deduplication and snapshot replay are verified.  
**Affected surface:** `League_dev.schedule` replacement DML in signed daily ingestion, before the calendar dispatch hook.

The immediate signed repeat hit a streaming-buffer restriction before it could confirm either date to the planner. No new tasks were created by that attempt. A direct dispatch retry returned four existing task IDs. The later noon signed full-path retry completed and also created zero new tasks. The dev capture repeats independently verified the same saved rows.

Record the interval and per-date refresh outcome on the next rehearsal. Evaluate deliberate backoff or a guarded retry path if necessary. The observed restriction does not change the per-game snapshot semantics or authorize a schema or ingestion change. [December 19 execution and Sunday plan](./GameLens_Week15_Closure_Handoff_2026-12-19.md)
