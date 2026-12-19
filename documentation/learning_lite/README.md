# GameLens Learning Lite Documentation Index

**Current status (2026-12-19):** The first scheduled production grader completed successfully, and the signed-in Admin preview matched BigQuery for SF–LAC. The calendar-driven pregame launcher reached the dev queue through signed ingestion and saved one verified pre-kickoff SEA–PHI snapshot. The same-row retry and CHI–BUF evidence are still open in the [cleanup runbook](./GameLens_Cloud_Run_Cleanup.md). Production pregame capture operates on the half-hour trigger.

**Created:** 2026-08-21  
**Repository:** `csells10/meow`  
**Planning and release preparation:** `learning-lite`  
**Production authority:** `main` for the serving app. The pregame capture job operates separately.  
**Historical Week 1 target:** 2026-09-09. Preserve the distinction between genuine pregame captures and later reconstruction.

Learning Lite is the current planning direction for GameLens learning. It replaces the proposed six-table operational platform as the next implementation path while preserving the completed packet work as evidence and a source of selectively reusable code.

The working principle is:

> Keep the football evidence and learning results. Keep operational plumbing lightweight until real use proves that more is necessary.

## Current stage map

| Stage | Status | Evidence or remaining gate |
| --- | --- | --- |
| LL-0 / LL-1 | Accepted | Direction, archived prototype, and salvage inventory are documented. |
| LL-2 | Accepted | The side-effect-free pregame payload boundary passed its controlled proof. |
| LL-3 | Bounded development gate met | PIT–CLE proved immutable snapshot storage, read-back, retry, and guarded recovery. MIN–NE subsequently supplied the first verified scheduled production snapshot. |
| LL-4 | Bounded development extraction proved | PIT–CLE produced 25 verified capture-linked claims with zero proposed inserts on replay. Broader extraction dispositions remain open in the Sprint. |
| LL-5 | Dev rehearsal in progress | Both Dec. 19 games passed live-payload previews. The bounded rehearsal still needs saved dev rows, same-evidence product parity, extraction dispositions, and runtime/cost evidence. |
| LL-6 | Production trigger operating. Calendar dispatch verified in dev | A signed dev Scheduler request reached ingestion and queued all four expected capture slots. The dev delivery and read-back checks, upstream metric readiness, and pause/rollback evidence remain open. |
| LL-7 | Production cohort capture verified | All 13 Dec. 13 games have one canonical production capture and appeared in Admin. SF–LAC supplied an additional verified Week 15 pre-kickoff capture. Broader extraction and operating evidence remain open. |
| LL-8 | Scheduled production grading and Admin reconciliation verified | Week 14 reconciled to 15 graded finals and 457 claims. The first scheduled run inserted one SF–LAC row, verified 14 existing rows, and had zero pending inputs. BigQuery, the Admin preview, and the read-only replay agreed. The separate pregame-only Feature Enrichment proof remains open. |
| LL-9 | Optional | League Discovery is independent of the release. |
| LL-10 | Deferred | Review a meaningful sample of graded and enriched pregame claims before advisory calibration. |

## Next checkpoint

1. **Review the Dec. 19 dev rehearsal.** The noon retry found four existing task IDs and created zero new tasks. The first SEA–PHI execution inserted one verified dev row. Confirm both games' insert and same-row retry in Cloud Run, then reconcile the 8:25 p.m. ET BigQuery query. Expect exactly one canonical row per game in `GameLens_dev.pregame_snapshots` for cohort `gamelens_2026_calendar_dev_20261219`, with both capture times before kickoff. [Dev ingestion logs](https://console.cloud.google.com/run/detail/us-central1/gamelens-pregame-ingest-dev/logs?project=nfl-stream-406420) · [Dev capture history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture-dev/executions?project=nfl-stream-406420) · [Scheduled BigQuery read-back](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219?project=nfl-stream-406420)
2. **Review Cloud Run cleanup after the dev rehearsal.** Archive the two retirement candidates, verify their dependencies, and obtain approval before removing them. [Cleanup runbook](./GameLens_Cloud_Run_Cleanup.md)
3. **Review readiness for a production calendar cutover.** Record how an immediate retry behaves while newly streamed schedule rows are buffered. Review upstream readiness and pause/rollback evidence, then verify a production snapshot through the calendar path under separate activation approval before pausing the existing half-hour trigger. [Calendar plan and activation gates](https://github.com/csells10/meow/blob/9714f48f8f82069405e35fe4ac6a48e2105bcd47/documentation/learning_lite/GameLens_Pregame_Calendar_Plan.md)
4. **Prepare the next scheduled grader build.** The reviewed daily entry point and its dedicated Dockerfile are tracked under `ops/claim_health`. Use that recipe at the next reviewed deployment and reconcile the image and read-only preview before promoting it. The first production run used the pinned December 18 image. [Grader build instructions](../../ops/claim_health/README.md#scheduled-grader-image) · [First production build](https://console.cloud.google.com/cloud-build/builds/b5073f87-ceed-4f0f-9c34-21d92547c5dd?project=362530996210)

**Quick navigation** · [Dec. 19 evidence](#2026-12-19--first-scheduled-production-grader) · [Dev calendar rehearsal](#2026-12-19--calendar-driven-dev-rehearsal) · [Cloud Run cleanup](./GameLens_Cloud_Run_Cleanup.md) · [Next-chat prompt](#current-next-chat-prompt--verify-the-calendar-rehearsal) · [Sprint gates](./GameLens_Learning_Lite_Sprint.md#5-checkpoint-sequence) · [Open snap-total finding](./GameLens_Learning_Lite_Findings_Log.md#ll-find-001--missing-snap-totals-ranked-as-real-zeroes)

---

## Branch model

- `main` is the production authority.
- `learning-lite` is the integration branch and the source of current Learning Lite documentation.
- `feat/pregame-calendar-planner` contains the calendar launcher implementation under development. The dev image for the Dec. 19 rehearsal was built from [`9714f48`](https://github.com/csells10/meow/commit/9714f48f8f82069405e35fe4ac6a48e2105bcd47).
- `dev` preserves the earlier operationalization prototype at commit `26287205f420f569d81ccfcb28a8e8e0656fc24b` and is a selective salvage source, never a wholesale merge candidate.
- No other long-lived branch is required for the current plan.

---

## Start here

1. Read the stage map and next checkpoint above. Use the [first scheduled grader receipt](#2026-12-19--first-scheduled-production-grader) and [dev calendar rehearsal](#2026-12-19--calendar-driven-dev-rehearsal) for current operations. The [December 14 handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md) preserves the Sunday capture and manual grading proofs.
2. Use the [Sprint](./GameLens_Learning_Lite_Sprint.md#5-checkpoint-sequence) for acceptance gates and the [Architecture](./GameLens_Learning_Lite_Architecture.md) for data ownership and the boundary between pregame features and postgame labels.
3. Use the [Findings Log](./GameLens_Learning_Lite_Findings_Log.md) for known data-quality constraints. The [Salvage Matrix](./GameLens_Learning_Lite_Salvage_Matrix.md) and [September reassessment](./GameLens_Learning_Lite_Reassessment_2026-09-30.md) retain the historical decision and candidate inventory.
4. Use [Claim Health operations](../../ops/claim_health/README.md) for grading, backfills, and the grader image. Use [pregame snapshot operations](../../ops/pregame/README.md) for scheduled capture, single-game previews, and guarded recovery.

Optional references, not prerequisites: [Product Ideas](../GameLens_Product_Ideas.md), the [historical Matchup Lens exploration](./GameLens_Matchup_Lens_Product_Data_and_Implementation_Spec.md), and the [archived packet suite](https://github.com/csells10/meow/tree/26287205f420f569d81ccfcb28a8e8e0656fc24b/documentation/live). For the released Matchup Lens endpoint, use [the frozen contract](../New%20API/GameLens_Matchup_Lens_API_Contract_Decision_Record.md) and [release evidence](../New%20API/handoffs/Chunk_F_Release_Handoff.md).

The README owns current status. The Sprint owns stage acceptance criteria. Dated reassessments and archived prompts preserve their original context.

**October 14 snap-total evidence:** [The supplied box score already contains team snap totals, and the existing parser reads them](./GameLens_Learning_Lite_Snap_Totals_Evidence_2026-10-14.md). This note narrows LL-FIND-001 diagnosis; it does not resolve the finding or reopen LL-3.

---

## Current decision

Learning Lite starts from the production-safe capabilities already on `main` and selectively reuses the smallest valuable pieces from the archived `dev` work.

### Keep as the authority

- the existing Schedule, Stats, and Scores ingestion path;
- Facts, Windowed Metrics, and Rankings;
- `metric_registry.py` metadata and `lens_tags`;
- the current `/game` product response;
- the existing claim extractor, validator, feature worker, and language-calibration worker;
- the existing Claim Health and historical QA evidence;
- the current runtime claim-language support rules, including the backend support translated by the frontend as “Fits matchup.”

### Completed foundation and remaining work

- The approved pregame payload contract and immutable snapshot remain the source of observed claims.
- Single-game extraction and manual grading proofs are recorded in the [PIT–CLE handoff](./Learning-Lite-PIT-CLE-Handoff.md) and the [December 12 Claim Health handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-12.md).
- The Admin preview displays saved and reconstructed evidence with explicit provenance. The [SF–LAC game detail](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261217_SF%40LAC) matched the first scheduled production grade and its saved pregame snapshot. The separate Feature Enrichment proof and `LL-FIND-001` remain open.

### Preserve for optional future use

- League Discovery based on existing rankings and `lens_tags`;
- Postgame Signal Validation based on snapshots, claims, outcomes, and final Facts;
- new pregame features that can later be evaluated by Language Calibration;
- a future algorithm that reads stable observations and versioned training examples without changing the evidence underneath it.

### Do not build initially

- a permanent multi-stage coordinator;
- `stage_runs`, `stage_game_results`, or postgame receipt tables;
- a duplicate outcome ledger;
- a new run-visibility backend or frontend;
- automatic Language Calibration promotion;
- a League Discovery interface;
- a winner-prediction product.

---

<a name="current-next-chat-prompt--sunday-proof"></a>

<a name="current-next-chat-prompt--monday-grading-proof"></a>

## Current next-chat prompt — Verify the calendar rehearsal

> Review the Dec. 19 GameLens dev calendar rehearsal using this README and the pinned calendar plan. Check the signed noon retry, Cloud Run capture execution logs, and the scheduled BigQuery read-back for SEA–PHI and CHI–BUF. Report each capture ID and timestamp, count canonical rows and duplicates, and explain any pending or failed attempt. Check whether the repeat produced four existing task IDs with zero new tasks. If Google Cloud access is unavailable, report the specific blocker and link the evidence. Use the existing dev resources and read-only checks for this review. Record the outcome and any evidence still needed before a production calendar cutover.

[Archived daily grader development prompt](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#copyable-next-chat-prompt)

<a name="current-next-chat-prompt--ll-4-readiness-only"></a>

## Archived October prompt — LL-4 readiness only

This prompt records the October 1 planning state. The calendar rehearsal prompt above reflects the current work.

**Model / effort:** Use the currently selected capable coding/review model; medium reasoning, if selectable, is the default for this bounded review. This is task-sizing guidance, not a requirement to change models or a promise about cost. Use higher effort only for a specific unresolved lineage, leakage, schema, or reconciliation question. Do not launch parallel agents or repeat the full repository audit by default.

**Historical scope:** This prompt requested review only, with implementation deferred. The separately scoped [snap-total diagnostic prompt](./GameLens_Learning_Lite_Snap_Totals_Evidence_2026-10-14.md#copy-ready-diagnostic-prompt--no-fixes) supports LL-FIND-001 investigation and does not start an LL stage.

```text
Review LL-4 readiness in csells10/meow on learning-lite. Do not implement or modify files, tables, data, runtime settings, or production behavior.

Read documentation/learning_lite/README.md first: current stage map, this prompt, and the 2026-09-30 LL-3 closure. Then read the current Sprint LL-4 section, Findings Log status updates, Architecture snapshot/claim boundaries, and Salvage Matrix LL-4 candidates. Use the September 30 reassessment's LL-4 checklist as needed; do not repeat the whole audit.

LL-2 is accepted. LL-3 is complete for its bounded development proof, not production activation. main remains production authority; dev@26287205f420f569d81ccfcb28a8e8e0656fc24b is read-only selective salvage.

Inspect the current extractor/schema owner and only relevant archived adapter, storage, runner, and tests. Identify the smallest development-only path from a stored canonical snapshot to traceable claims. Reuse the existing extractor and current corrected hash contract; exclude legacy replace-run writes, stage receipts, new claim surfaces, and broad refactors.

If read-only BigQuery access is available, inspect current claim-table metadata and the recorded snapshot by capture ID. If unavailable, provide only the exact bounded read-only queries needed for Christian to run; do not guess live schema or widen access. Record remaining unknowns once.

The source proof is capture_62ecbfb862ef9f3ed05a5626 for 20261001_PIT@CLE, with payload hash f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b. Read the frozen record; do not rebuild or recapture it. Extraction after kickoff is valid when the original capture was pre-kickoff.

LL-FIND-001 remains Open. No waiver carries forward. Report what is known about affected snap metrics in the selected snapshot/claim surfaces; if not inspected, say unknown. Do not diagnose or fix the entire source pipeline. Bring any required real-data-use decision back with a concrete recommendation. Synthetic fixtures can support mechanics without declaring the finding resolved.

Return:
1. Ready / ready with listed decisions / blocked, with evidence and unknowns.
2. Exact candidate files, development table, and schema delta or no-change proposal.
3. Capture-scoped key/version policy, null-target boundary, source-path checks, zero-claim behavior, and safe retry/read-back behavior that preserves later grading fields.
4. Focused tests and one bounded proof sequence, including conflict/partial-write handling.
5. Decisions Christian must make, separately from routine implementation choices.

Stop after that reviewable proposal. Do not implement LL-4, correct snap metrics, write claims, deploy, schedule, or activate production.
```

### Later checkpoint handoffs

Do not pre-authorize LL-5 through LL-10 with copy-ready implementation prompts today. At each accepted exit gate, prepare one next-step prompt from the current Sprint: name the objective, verified input evidence, exact allowed files/data effects, explicit exclusions, focused proof, and stopping point. Existing authorization still applies; do not request the same approval twice.

Keep routine documentation work at low/medium effort and bounded implementation at medium initially. Escalate a concrete hard question, not the entire plan. Distinguish planned, implemented, fixture-proven, development-proven, and production-active states. Model/effort notes in archived documents are historical, not instructions to recreate that environment.

---

## Checkpoint history and current closure

The entries below record the latest rollout evidence and preserve the earlier checkpoint history.

### 2026-12-19 — First scheduled production grader

- `Get-NFL-Schedule` returned HTTP 200 at the 8:00 a.m. ET ingestion checkpoint. `gamelens-postgame-daily` dispatched at 8:30 a.m. ET. Execution `gamelens-postgame-grader-bn5xm` finished at 8:31:40 a.m. ET with one successful task and zero retries. The Dec. 12–18 window had 15 finals, with 14 existing grades verified, one SF–LAC insert, and zero pending final inputs. [Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Cloud Run execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-postgame-grader-bn5xm?project=nfl-stream-406420)
- An independent query found one observed SF–LAC row, SF 31–21 LAC, a correct SF pick, and 32 claims with 22 validated, five missed, and five neutral or mixed. The row matched the original capture ID `capture_5a80bccc5b03c7e41da1daba` and the signed-in Admin game detail. The pinned read-only CLI replay verified all 15 grades with zero proposed writes. [BigQuery receipt](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_fdzp9vwUBm962hEhMXTLxWtY0GJ0?project=nfl-stream-406420) · [Admin game detail](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261217_SF%40LAC) · [Pinned CLI source](https://github.com/csells10/meow/commit/cec31fe0af411592a8d77175cfbe962170592f8b)

### 2026-12-19 — Calendar-driven dev rehearsal

- The private dev ingestion service `gamelens-pregame-ingest-dev` served revision `00002-79k` from the planner branch at `9714f48`. The signed dev Scheduler request returned HTTP 200 and created four tasks, with zero failed tasks or uncovered games. SEA–PHI was scheduled for 5:00 p.m. ET with launches at 4:00 and 4:30. CHI–BUF was scheduled for 8:20 p.m. ET with launches at 7:30 and 8:00. Both games built payloads in read-only previews. The live worker targets `GameLens_dev.pregame_snapshots`. [Dev revision](https://console.cloud.google.com/run/detail/us-central1/gamelens-pregame-ingest-dev/revisions?project=nfl-stream-406420) · [Dev queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch-dev/tasks?project=nfl-stream-406420)
- The immediate repeat hit the `League_dev.schedule` streaming buffer during the loader's replacement DML, before planning could confirm either date. A direct retry through the same dispatch adapter received four `ALREADY_EXISTS` responses and created zero new tasks. The noon signed ingestion retry and the 8:25 p.m. ET read-only query were queued for follow-up. The temporary dev Scheduler trigger was paused after the rehearsal requests. [Dev ingestion logs](https://console.cloud.google.com/run/detail/us-central1/gamelens-pregame-ingest-dev/logs?project=nfl-stream-406420) · [Dev capture history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture-dev/executions?project=nfl-stream-406420)
- **Pending at the morning checkpoint:** the noon full-path retry, both live dev snapshots, and the evening BigQuery read-back. Production pregame capture continued on `gamelens-pregame-window`. [Scheduled BigQuery read-back](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219?project=nfl-stream-406420) · [Production Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420)

### 2026-12-18 — Week 15 rollout and Week 14 reconciliation

- SF–LAC had one production snapshot, captured at 7:31:28 p.m. ET before the 8:15 p.m. ET kickoff. Friday ingestion had 47 accepted Facts per team. The production read-only grader gate verified 14 existing grades and proposed one SF–LAC insert. Its production identity and image were verified before the daily schedule was enabled. [Capture and Facts](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_Lodes7co7O4-iOTPRMXGbInkhl2g?project=nfl-stream-406420) · [Friday read-only execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-postgame-grader-qttrz?project=362530996210)
- Week 14 reconciled to 15 graded finals and 457 claims, with 251 validated, 163 missed, and 43 neutral or mixed. The read-only replay found zero pending finals, duplicate rows, or proposed writes. [Week 14 BigQuery totals](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_V_TrWamtcJc5Qgd3jENvtZ8zJJBw?project=nfl-stream-406420)


### 2026-12-14 — ATL–CLE read-only grading preview

- Ran the existing `future_claim_health.py` CLI from `learning-lite@3c3049b` using the signed-in December 13 production BigQuery export and a read-only client adapter. The direct API was unreachable from the shell. The reviewed manifest includes 13 final games and 13 proposed inserts. ATL–CLE had zero existing rows, 47 Facts per side and 30 claims. CLE 27–13 matched the CLE pick. [December 13 BigQuery input export](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_AjTfC11_pONVgdD2sCv_2VAjtH34!3sUS).
- ATL–CLE grade counts and immutable snapshot lineage are in the [Step 2 evidence](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#step-2-evidence--read-only-production-grading). Updated this index, the December 14 handoff and the Sprint. Zero data writes or deployment changes. The code and data recovery baseline remains the reviewed commit and immutable capture.
- Christian then approved ATL–CLE only. BigQuery committed one observed row in `GameLens.claim_health_games`. The original snapshot and all game fields and 30 claims matched an independent read-back. Identical grading replay proposed zero changes. Lovable matched the score, correct pick, Saved pregame provenance, capture time and grade counts. [Write job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_2LH3JoWzHSxOSItdMWSx1FBLDMjd!3sUS) · [Read-back job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_umRJcCf4Byy7iFSiJi78uxUhZtNU!3sUS) · [Lovable detail](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261213_ATL%40CLE).
- Updated this index, the December 14 handoff, the Sprint, and the operator notes. The production write boundary was one new game row. The current operating baseline is morning ingestion and the verified manual grading path. Christian approved the daily cadence as the design direction. Earlier Tank01 polling is deferred. The separate Feature Enrichment proof remains open. `LL-FIND-001` remains Open.

### 2026-12-14 — Daily grading read-only rehearsal

- The existing grader at `learning-lite@d4fb5d9` previewed December 8–14 against production. It found 14 finals and proposed 12 inserts, with MIN–NE and ATL–CLE verified as no-ops. A repeat run on the same export matched. A local delayed-Facts simulation held CHI–MIA until both teams' Facts were available. Updated this index, the handoff and the Sprint. See the [read-only rehearsal](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#daily-grading-rehearsal) for command, scan size, proof limits and next checkpoint.

### 2026-12-14 — Development daily grading overlap

- Two write-mode grader attempts for CHI–MIA used the same deterministic BigQuery job ID. One submitted the insert and the other joined it after a duplicate-job response. Both completed and verified one matching row with 32 claims in the isolated development table. The pending ATL–CLE fixture wrote no row, and a write-mode replay issued zero DML. No production grade or schedule changes. See the [development overlap test](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#development-overlap-test) for the scope, expiry, job receipt and verification boundary.

### 2026-12-15 — PIT–JAX readiness and daily job timing

- Read the production finals and matching Facts, scores, captures and stored report rows using the existing grader and read-only BigQuery calls. PIT–JAX proposed one observed row with 20 validated and 10 missed claims. The seven-day preview proposed 13 inserts and verified two existing rows. The current ingestion scheduler starts at 8:00 a.m. ET, with the last two metric builds finishing by 8:06 a.m. ET. A development job run and the production schedule remain pending. See [December 15 PIT–JAX readiness and job timing](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#december-15-grading-readiness-and-job-timing).

### 2026-12-15 — Development grading job startup result

- Created one unscheduled development preview job with the existing development runtime identity and tagged Admin image. Its single task exited before a BigQuery query because the container could not import `future_claim_health`. No grade write, scheduler change or IAM change. The earlier PIT–JAX BigQuery preview remains the verified baseline. See the [development job startup result](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#development-grading-job-startup-result).

### 2026-12-15 — Grader image and development access

- Built a dedicated development image from `learning-lite@d4fb5d9`. The grader matched the pinned Git blob byte-for-byte, imported without network access, and rejected five disallowed request URLs. Its Cloud Run retry reached BigQuery. The table-level read grant on the two missing inputs needs approval before the next test. Zero production writes, schedule changes or IAM changes. See the [grader image and development access proof](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#verified-grader-image-and-development-access).

### 2026-12-15 — PIT–JAX Cloud Run read-only verification

- Christian approved two table-level BigQuery Data Viewer grants for `gamelens-dev-replay`. After verifying both grants, one Cloud Run preview passed with 47 accepted Facts per team, 20 validated and 10 missed claims, and zero writes. See [PIT–JAX Cloud Run verification](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#read-only-cloud-run-verification).

### 2026-09-27 — Reconcile `main` into `learning-lite`

- Preserved the existing Learning Lite commits and merged `main@41eea7af` into this branch without changing `main`.
- Brought in the released Matchup Lens route, query helpers, service, endpoint tests, and release handoffs. No Learning Lite file was overwritten by the merge.
- Local combined backend test run: `210 passed, 89 subtests passed` using an isolated environment and anonymous Google credentials for import-time clients. No cloud request or data write was used for this verification.
- LL-3's failed development proof and guarded recovery remain a separate unfinished checkpoint. The branch is current with `main`, but Learning Lite is not production-ready solely because of this merge.
- The original `20260827_PIT@BUF` fixture is past kickoff. Its locked failed row can be reviewed/recovered as documented, but a corrected capture proof must use a new eligible game before its actual kickoff; do not backdate or reconstruct the August read.
- `LL-FIND-001` (zero snap totals ranked as evidence) retains only its documented, development-fixture waiver. Resolve or explicitly review it before production capture.

### Checkpoint LL-0 — Direction and documentation

**Status:** Planning complete; implementation not started.

Agreed direction:

- Week 1 scope is the minimum trustworthy pregame evidence path.
- Week 1 may truthfully contain unavailable rankings and zero claim rows.
- The snapshot must preserve that absence rather than manufacture evidence.
- League Discovery does not need to be built for its source data to remain available.
- Language Calibration is the editor of historical claim language, not a catch-all for new ideas.
- New metrics, claims, validation rules, and pregame features stay with their owning code layers.
- New calibration findings remain versioned and advisory until deliberately promoted into runtime behavior.
- The historical `dev` work must remain preserved before any branch replacement or reset.

**Historical next checkpoint:** LL-1 — preserve and inventory.

### Checkpoint LL-1 — Preserve and inventory

**Date:** 2026-08-22
**Status:** Accepted as the current documentation baseline; implementation remains not started
**Branch / commit:** `learning-lite`, created from production `main` at `b93c41c210288b9b4d450b4145e2d596e566aa67`

**Objective**

Preserve the historical development work, establish an isolated Learning Lite branch from the production authority, and prepare a file-by-file salvage decision before implementation begins.

**Files changed**

- `documentation/learning_lite/README.md`
- `documentation/learning_lite/GameLens_Learning_Lite_Architecture.md`
- `documentation/learning_lite/GameLens_Learning_Lite_Sprint.md`
- `documentation/learning_lite/GameLens_Learning_Lite_Salvage_Matrix.md`

**Verification performed**

- verified GitHub `main` at `b93c41c210288b9b4d450b4145e2d596e566aa67`;
- verified historical `dev` at `26287205f420f569d81ccfcb28a8e8e0656fc24b`;
- verified `dev` itself retains the complete historical prototype at that exact commit, so a duplicate archive branch is not required;
- created `learning-lite` from the verified `main` commit and confirmed it was initially identical to `main`;
- kept the BigQuery REST-warning fix isolated from the Learning Lite documentation work.

**Observed evidence**

The historical development state remains recoverable from `dev` and its exact commit permalink. Learning Lite has a clean production-based branch without the 92-file development delta.

**Data and production effects**

No Learning Lite code ran. No BigQuery data was read or written for this checkpoint. No production traffic, Cloud Run configuration, or deployed service was changed by the branch and documentation work.

**Decisions**

- Product name: **Learning Lite**.
- Planning and implementation branch: `learning-lite`.
- Production authority: `main`.
- Historical development source: `dev` at `26287205f420f569d81ccfcb28a8e8e0656fc24b`.
- `dev` is a file-by-file salvage source, never a wholesale merge candidate.
- Checkpoint sequence: LL-2 builds and validates a side-effect-free pregame payload; LL-3 adds the single immutable snapshot store; LL-4 connects Claim Extraction to that snapshot.

**Known limitations / carry-forward**

The file-by-file salvage matrix and focused test mapping are accepted as the current planning baseline. They remain intentionally revisable. LL-2 authorizes no table, persistence, deployment, or production behavior change; implementation still requires a separate explicit start decision.

**Rollback or recovery point**

The clean starting point is `main` at `b93c41c210288b9b4d450b4145e2d596e566aa67`. Historical development work is preserved on `dev` at `26287205f420f569d81ccfcb28a8e8e0656fc24b`.

**Next checkpoint**

Begin LL-2 only: construct and validate the pregame-safe payload boundary without persistence, schema changes, deployment, production wiring, or Matchup Lens implementation. After LL-2 reaches its exit gate, review whether Matchup Lens M1 or LL-3 should be authorized next; neither is authorized by the LL-2 prompt.

---

### Checkpoint LL-2 — Minimal pregame contract

**Date:** 2026-08-26
**Status:** Accepted as the side-effect-free pregame safety boundary after controlled-fixture and local read-only data review
**Branch / commits:** `learning-lite`; `26a93f2fb4c49346da1e487de34539e7c9a66174`, `321f160f809c4cb6af45f500708222c04d8a3b43`, `24db9bb01bfb9ba50ccb8001f5dfd0e05c833511`, and `4102ab7e0a67856d7cb3d5a737db35d0905fcf1c`

**Objective**

Construct and identify the response GameLens would produce before kickoff through one shared product builder, while making final-score queries, completed-game writes, and postgame-shaped payloads unreachable from the pregame boundary.

**Contract flow**

1. Load the game header, metrics, and ranking evidence through the pregame boundary without requesting final score.
2. Build the same pregame product sections as the live `/game` path through one shared response builder.
3. Require matching game identity, Scheduled status, supported season phase, timezone-aware timestamps, and capture before kickoff.
4. Reject postgame-shaped fields before the payload can be identified or hashed.
5. Derive one deterministic capture ID from the stable learning cohort, game ID, and scheduled kickoff.
6. Canonicalize the JSON response and calculate its SHA-256 fingerprint.
7. Return the identified payload in memory without table creation, persistence, Claim Extraction, deployment, or production invocation.

**Files changed**

Implementation and focused proof:

- `services/game_service.py`
- `services/gamelens_pregame_contract.py`
- `tests/_gcp_stubs.py`
- `tests/services/test_game_service_pregame_capture.py`
- `tests/services/test_gamelens_pregame_contract.py`
- `tests/test_game_window_selection.py`

Checkpoint closeout:

- `documentation/learning_lite/README.md`
- `documentation/learning_lite/GameLens_Learning_Lite_Sprint.md`

No query, route, auth, CORS, application-registration, frontend, schema, setup, coordinator, Admin, or persistence file changed.

**Verification performed**

From the repository root:

```text
python -m unittest \
  tests.services.test_gamelens_pregame_contract \
  tests.services.test_game_service_pregame_capture \
  tests.test_game_window_selection \
  tests.test_game_service_confidence_calibration \
  tests.test_qa_calibrated_matchup_lean_parity \
  tests.test_metric_registry
```

Result: `Ran 23 tests — OK`.

```text
python -m py_compile \
  services/gamelens_pregame_contract.py \
  services/game_service.py \
  tests/_gcp_stubs.py \
  tests/services/test_gamelens_pregame_contract.py \
  tests/services/test_game_service_pregame_capture.py \
  tests/test_game_window_selection.py
```

Result: passed with no output.

```text
git diff --check
```

Result: passed with no output.

**Observed evidence**

- Controlled eligible fixture: `20260909_SEA@NE`, Scheduled, 2026 Regular Season Week 1; capture time `2026-09-09T12:00:00Z`, before scheduled kickoff `2026-09-10T00:20:00Z`.
- Deterministic identity: `capture_ca1f097100b6563570b23464`.
- Canonical payload SHA-256: `c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851`.
- Repeating the same fixture, learning-run ID, kickoff, and response produced the same capture ID, hash, and payload.
- Live and pregame entry paths produced equivalent pregame product sections from the same evidence.
- Pregame loading did not call `get_final_score`; pregame construction did not call `save_model_results`.
- Supplied final-score evidence was ignored by pregame mode, and a postgame-shaped builder result raised `postgame_fields_populated` before it could be identified or hashed.
- The shared builder preserved Matchup Lean, confidence, Model Trust, ranking context, matchup breakdown, and claim-language annotations. The focused proof retained `language_boost_allowed`, the backend support rendered by the frontend as “Fits matchup.”
- `lens_tags` remains `REPEATED STRING` in the existing ranking schema, is still normalized/carried as a Python `list`, and serialized as a JSON array. No lens-tag producer or schema file changed.
- `routes/game_routes.py`, `routes/games.py`, `auth/firebase_auth.py`, `app.py`, and all frontend code were unchanged, preserving the existing `/game` route, Firebase authorization, CORS registration, route registration, and frontend contract.

**Data and production effects**

No BigQuery table was created, altered, verified, read, or written by LL-2 proof. The focused tests used controlled in-memory evidence and a local BigQuery import stub. No snapshot, claim, outcome, receipt, or other persistence write occurred. No deployment, scheduling, trigger, traffic, production invocation, merge to `main`, or change to production behavior occurred.

**Decisions**

- Reused the existing `game_service.py` product calculations and inserted only an evidence container, evidence loader, shared builder, and pregame entry point.
- Added a small pure `gamelens_pregame_contract.py` instead of porting the broader archived learning contract. It owns only deterministic capture identity, canonical JSON/SHA-256, postgame-field detection, and fail-closed validation.
- Did not port `queries/gamelens_snapshot_queries.py`, slate selection, canonical retry decisions, snapshot manifests, storage, or any LL-3 behavior. The controlled fixture was sufficient for the LL-2 exit gate.
- Kept the live `get_game_details(game_id)` signature and route unchanged; it now delegates through the shared builder with the existing live defaults.
- Kept bounded behavior commits separate: pure identity/validation, shared response boundary, self-contained window-selection proof, and explicit per-fixture pre-kickoff eligibility enforcement.

**Known limitations / carry-forward**

- LL-2 is proven against controlled fixtures only. It intentionally did not execute a real BigQuery read or invoke the production route.
- LL-2 validates one supplied fixture's game identity, Scheduled status, supported phase, timezone-aware capture time, and pre-kickoff boundary. Slate selection and schedule-to-kickoff assembly are later bounded work.
- LL-2 does not store the response, reconcile retries, select a slate, extract claims, or provide an operator command.
- The exact LL-3 table/dataset/schema and the exact Matchup Lens M1 formula remain unresolved and must not be inferred from this code.

**Rollback or recovery point**

- Pre-LL-2 Learning Lite head: `65f7584c5d8bed1415e4301de86b269a5a5950b9`.
- Production authority remains `main` at `b93c41c210288b9b4d450b4145e2d596e566aa67`.
- Historical salvage source remains `dev` at `26287205f420f569d81ccfcb28a8e8e0656fc24b`.
- LL-2 can be recovered by reverting the four bounded implementation commits above on `learning-lite`; no data or infrastructure recovery is required.

**Next checkpoint**

LL-2 is accepted. No later implementation checkpoint is authorized by that acceptance. Before LL-3 persists a real-data payload, resolve or explicitly waive the open snap-metric finding recorded in the [Learning Lite Findings Log](./GameLens_Learning_Lite_Findings_Log.md), then explicitly authorize the chosen next checkpoint.

### LL-2 review follow-up — 2026-08-26

**Review outcome**

Christian accepted LL-2's contract mechanics as the side-effect-free pregame safety boundary.

**Local verification**

- fast-forwarded local `learning-lite` to `ebba299ee7f5511126ed02f2e164bf4235b4b567`;
- recorded LL-2 acceptance and `LL-FIND-001` in documentation commit `a8954ab33b6a1aec432f19788d6478195b439207`;
- reran the 23 focused tests: `Ran 23 tests — OK`;
- reproduced controlled fixture `20260909_SEA@NE`, capture ID `capture_ca1f097100b6563570b23464`, and payload SHA-256 `c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851`;
- confirmed the fixture is synthetic; the real scheduled opener is `20260909_NE@SEA`.

**Read-only BigQuery evidence**

- Facts contained 33 games and 32 teams through 2026-08-23;
- Windowed Metrics and Rankings each covered 32 teams through the same source date;
- Rankings contained 12,208 rows with zero future-source rows, zero negative-lag rows, and populated `lens_tags` on all 12,208 rows;
- BigQuery reported `lens_tags` as non-null `ARRAY<STRING>`, preserving the required repeated-string shape;
- a real `20260827_PIT@BUF` review found eligible evidence for both teams but exposed systemic zero/missing snap-total semantics, recorded as `LL-FIND-001`.

**Data and production effects**

The follow-up used local tests and read-only BigQuery `SELECT` queries. It created, altered, and wrote no table or row. It invoked no production route, deployment, schedule, trigger, traffic change, snapshot write, claim write, outcome write, or later checkpoint behavior.

**Decision**

LL-2 is accepted because its contract mechanics passed and did not create the discovered source-data problem. The snap-metric issue remains open outside LL-2 implementation scope and must be resolved or explicitly waived before a real-data snapshot is persisted.

---

## Checkpoint documentation contract

Every Learning Lite checkpoint must update this README before the checkpoint is considered closed.

Record all of the following:

1. **Checkpoint identifier and date**
2. **Status** — planning, in progress, blocked, accepted, or superseded
3. **Branch and commit**
4. **Objective**
5. **Files changed**
6. **Tests and commands run**
7. **Observed results** — counts, game IDs, hashes, statuses, or relevant payload evidence
8. **Data effects** — tables read, tables written, rows inserted/updated, and whether production was touched
9. **Product behavior effects** — especially `/game`, Matchup Lean, confidence, language support, and frontend behavior
10. **Decisions made**
11. **Known limitations and honest gaps**
12. **Rollback or recovery point**
13. **Carry-forward work**
14. **Exact next checkpoint**

Use this template:

```markdown
### Checkpoint LL-# — Name

**Date:** YYYY-MM-DD
**Status:**
**Branch / commit:**

**Objective**

**Files changed**

**Verification performed**

**Observed evidence**

**Data and production effects**

**Decisions**

**Known limitations / carry-forward**

**Rollback or recovery point**

**Next checkpoint**
```

Do not mark a checkpoint complete merely because code exists. Completion requires observable evidence and an explicit next-state handoff.

---

## Terminology used in this folder

Use descriptive names in product and planning discussion while retaining the existing Level terminology where code compatibility requires it.

| Descriptive name | Existing term | Purpose |
|---|---|---|
| Pregame Snapshot | Capture boundary / Level 0 context | Preserve exactly what GameLens knew before kickoff |
| Claim Extraction | Level 1 | Convert the frozen product response into claim rows |
| Claim Grading | Level 2 | Compare claims with completed-game evidence |
| Feature Enrichment | Level 3 | Attach pregame-only explanatory features |
| Language Calibration | Level 4 | Evaluate historical reliability and recommend language treatment |

Language Calibration is not a general algorithm layer, feature factory, League Discovery engine, or automatic runtime controller.

---

## Maintenance rules

- This README owns checkpoint status and handoff breadcrumbs.
- The Sprint owns proposed sequence, scope, and acceptance gates.
- The Architecture document owns stable boundaries and terminology.
- Completed evidence must not be silently rewritten; append a dated correction or supersession note.
- Proposed work must never be described as implemented.
- Development evidence must never be described as production behavior.
- If scope changes materially, update all three Learning Lite documents in the same documentation checkpoint.
- Keep the older `documentation/live` packet suite intact as historical evidence.

---

## Historical post-LL-2 decision gate

The following decision list records the post-LL-2 planning state; it is superseded by the September 30 LL-3 closure and current stage map:

1. authorize a bounded correction for `LL-FIND-001`;
2. explicitly waive that finding for a defined proof and authorize LL-3; or
3. explicitly authorize Matchup Lens M1 as a separate checkpoint.

No correction, persistence, Matchup Lens implementation, deployment, or production invocation is authorized by the LL-2 acceptance alone.

---

## Historical LL-3 readiness handoff

This was the pre-implementation handoff for LL-3. LL-3 was subsequently authorized and its bounded development proof accepted on 2026-09-30; retain this prompt as historical planning evidence.

### Preconditions before LL-3 may write

1. Christian explicitly authorizes LL-3.
2. `LL-FIND-001` is either **Resolved** with evidence or **Waived** for a defined scope and duration in the Findings Log.
3. `learning-lite` is current with `origin/learning-lite` and descends from accepted LL-2 baseline `a8954ab33b6a1aec432f19788d6478195b439207`.
4. `main` remains the production authority and `dev` remains read-only salvage at `26287205f420f569d81ccfcb28a8e8e0656fc24b`.
5. The exact development dataset, single snapshot table, schema, permissions, and recovery approach are reviewed before the first table creation or write.
6. The proposed file and focused-test list is reconciled against current code before editing.

### LL-2 seams LL-3 may use

- `GameDetailsEvidence` and the side-effect-free evidence loader;
- the shared live/pregame response builder;
- `get_pregame_game_details(...)` and `get_pregame_game_contract(...)`;
- deterministic capture identity;
- canonical JSON and payload SHA-256;
- pre-kickoff eligibility validation;
- postgame-field fail-closed validation;
- the 23 focused LL-2 regression tests.

LL-3 must not replace these seams with a second product builder or a broader archived service.

### Archived LL-3 prompt — do not execute

Retained verbatim as historical evidence. LL-3 closed on September 30. The authorization wording inside this archived block does not authorize a new run, recovery, write, or implementation.

```text
Start GameLens Learning Lite checkpoint LL-3 in csells10/meow on the learning-lite branch.

This prompt is explicit authorization to implement LL-3 only. Do not begin LL-4, Matchup Lens M1, deployment, scheduling, production invocation, or any later checkpoint.

Before editing:

1. Verify the current GitHub branch state and work only on learning-lite.
2. Treat main as the production authority and do not modify main or dev.
3. Read completely, in order:
   - documentation/learning_lite/README.md
   - documentation/learning_lite/GameLens_Learning_Lite_Architecture.md
   - documentation/learning_lite/GameLens_Learning_Lite_Sprint.md
   - documentation/learning_lite/GameLens_Learning_Lite_Salvage_Matrix.md
   - documentation/learning_lite/GameLens_Learning_Lite_Findings_Log.md
4. Confirm LL-FIND-001 is Resolved or explicitly Waived for this proof. If it remains Open, stop without creating a table or writing data.
5. Inspect current learning-lite/main code first. Use dev at 26287205f420f569d81ccfcb28a8e8e0656fc24b only as a read-only, file-by-file salvage source. Do not merge or cherry-pick dev wholesale.
6. Reconcile the exact LL-3 file, schema, and focused-test list against current code before changing anything.
7. Inspect the current development BigQuery datasets and historical snapshot schema read-only. Propose the exact target dataset, one table name, schema, permissions, and recovery path. Stop for Christian's approval before the first table creation or write unless those exact targets are already explicitly authorized.

LL-3 objective:

Persist the one irreplaceable datum: one immutable, pregame-safe GameLens response per eligible game, using the accepted LL-2 contract without recreating the earlier six-table operational platform.

Required behavior:

- store the complete validated pregame payload;
- retain capture_id, learning_run_id/cohort, game_id, environment, season/phase/week, scheduled_kickoff, captured_at, payload_sha256, full response JSON, ranking availability/reason, source dates, model/ruleset versions, and relevant evidence lineage;
- make the first valid canonical capture immutable;
- treat the same capture ID and same hash as an identical no-op retry;
- reject or quarantine the same capture ID with a different hash without replacing history;
- preserve honest unavailable rankings and missing context;
- provide a manual one-game invocation and read-back verification;
- keep every development write isolated from production tables.

Required proof:

- one approved development or shadow fixture writes exactly one readable snapshot;
- the stored payload passes the LL-2 pregame validator;
- the stored SHA-256 matches a freshly canonicalized read-back payload;
- an identical retry makes no material data change;
- a conflicting retry cannot overwrite the canonical row;
- a postgame-shaped payload cannot be stored;
- existing /game behavior, Matchup Lean, confidence, Model Trust, claim-language support including “Fits matchup,” auth, CORS, routes, frontend behavior, and lens_tags shape remain unchanged.

Hard LL-3 boundaries:

- one snapshot table only; no stage_runs, stage_game_results, receipts, duplicate outcome ledger, coordinator, Admin, frontend, backfill framework, or broad refactor;
- no Claim Extraction or claim-training writes;
- no Matchup Lens formula, service, API, query, dashboard, or frontend implementation;
- no production dataset write, deployment, merge to main, scheduling, trigger change, traffic change, or production invocation;
- do not silently choose the dataset/table/schema or waive LL-FIND-001 through code.

Working method:

- prefer existing main/learning-lite behavior;
- adapt only the smallest useful immutable-write and retry seams from dev;
- keep one behavior per commit;
- run the smallest focused package-style tests from the repository root;
- stop if persistence requires changing the live route or broadening scope.

Before closing LL-3:

- update README.md with the checkpoint date, branch/commits, exact files, schema and table, tests/results, inserted/read row evidence, retry evidence, observed hashes, data and production effects, decisions, gaps, and recovery point;
- update the Sprint if status, sequencing, scope, or acceptance criteria changed;
- update the Findings Log if LL-FIND-001 or another finding changed status;
- explicitly state every table read, created, or written and confirm production behavior did not change;
- stop at the LL-3 exit gate and request review before LL-4, Matchup Lens M1, deployment, or production work.
```

For current work, use the Monday grading prompt above. This archived prompt records the scope of the earlier LL-3 proof.

### LL-3 authorization and verified data target — 2026-08-26

Christian explicitly approved the scoped `LL-FIND-001` waiver for the controlled LL-3 development-fixture proof and approved the existing development destination.

Read-only BigQuery verification established:

- target: `nfl-stream-406420.GameLens_dev.pregame_snapshots`;
- existing grain evidence: seven rows and seven distinct capture IDs;
- duplicate capture IDs: zero observed groups;
- schema: the historical 22-field snapshot contract matches exactly;
- partitioning: daily on `captured_at`;
- clustering: `game_id`, then `season_type`;
- historical rows: preserved; no replacement, migration, truncation, or deletion is authorized.

LL-3 will verify and reuse this table. No setup or table-creation file is needed. The proof remains blocked from any actual write until the bounded code and focused tests pass and Christian runs the explicit local write command.

### LL-3 implementation checkpoint — pre-write

**Date:** 2026-08-26
**Status:** Implemented and focused-test complete locally; awaiting Christian's manual dry-run, development write, read-back, identical retry, and conflict proof
**Branch / implementation commits:** `learning-lite`; `77bc0be`, `5c411d7`, `db045ff`, `e17ce42`, and `d8f843a`

**Objective**

Add one development-only, one-game, insert-only snapshot seam that reuses the accepted LL-2 builder and the verified existing table without adding a coordinator, receipt, stage, Admin, frontend, or later learning behavior.

**Files changed**

- `services/gamelens_pregame_contract.py`;
- `queries/gamelens_snapshot_queries.py`;
- `services/gamelens_snapshot_storage.py`;
- `services/gamelens_snapshot_capture.py`;
- `run_gamelens_snapshot_capture.py`;
- `tests/queries/__init__.py`;
- `tests/queries/test_gamelens_snapshot_queries.py`;
- `tests/services/test_gamelens_pregame_contract.py`;
- `tests/services/test_gamelens_snapshot_storage.py`;
- `tests/services/test_gamelens_snapshot_capture.py`;
- `tests/test_run_gamelens_snapshot_capture.py`;
- the Learning Lite README, Sprint, and Findings Log.

No setup file was added because the exact approved table already exists. No protected live product, route, auth, CORS, application-registration, frontend, Model Trust, claim-language, metric-registry, or live-query file changed.

**Implemented behavior**

- strict canonical JSON rejects unsupported objects and non-finite numbers before hashing or storage;
- one read-only loader fetches one scheduled game, its pregame windowed metrics, and rankings without querying final score;
- the loader may explicitly read production evidence only while the runtime remains development-only;
- storage verifies the exact 22-field schema, `captured_at` partition, and `game_id`, `season_type` clustering before reconciliation;
- insert-only parameterized BigQuery DML uses `WHERE NOT EXISTS` and never issues `UPDATE`, `DELETE`, `TRUNCATE`, `CREATE`, or `REPLACE`;
- every lookup and read-back requires exactly zero or one row for a capture ID and fails closed on duplicates;
- an existing identical payload returns `identical_no_op` without DML;
- an existing different payload/hash raises `canonical_capture_conflict` without mutation;
- the manual runner is dry-run by default and requires `--write` for the one approved development reconciliation;
- capture rechecks schedule identity, Scheduled status, and the pre-kickoff clock immediately before storage.

**Verification performed**

Accepted LL-2/product regression packages:

```text
python -m unittest \
  tests.services.test_gamelens_pregame_contract \
  tests.services.test_game_service_pregame_capture \
  tests.test_game_window_selection \
  tests.test_game_service_confidence_calibration \
  tests.test_qa_calibrated_matchup_lean_parity \
  tests.test_metric_registry
```

Result: `Ran 26 tests — OK`. The accepted 23 tests remain present; three strict JSON-domain tests were added.

Focused LL-3 packages:

```text
python -m unittest \
  tests.queries.test_gamelens_snapshot_queries \
  tests.services.test_gamelens_snapshot_storage \
  tests.services.test_gamelens_snapshot_capture \
  tests.test_run_gamelens_snapshot_capture
```

Result: `Ran 20 tests — OK`.

Python compilation and `git diff --check` passed. Protected product-file blob IDs remain identical to the accepted `58d2a805` starting point, including `services/game_service.py` at `a048842c`.

**Observed evidence and data effects**

- read: `nfl-stream-406420.GameLens_dev.pregame_snapshots` metadata, schema, counts, duplicate check, and non-JSON lineage fields;
- observed: seven rows, seven distinct capture IDs, and zero duplicate groups;
- created tables: none;
- altered or replaced tables: none;
- written, updated, or deleted rows: none;
- production writes, routes, deployments, schedules, triggers, traffic, and invocations: none.

**Recovery point**

Pre-LL-3 implementation head: `58d2a8055e23f0d30ec349209a6bc978228409d8`. The seven historical development rows remain unchanged. The bounded implementation can be recovered by reverting the five LL-3 commits listed above; no data recovery is presently required.

**Next checkpoint**

Christian must fast-forward the local `learning-lite` branch, rerun the two focused test groups, execute the runner without `--write`, review the capture ID/hash/table summary, then explicitly run the one development write and identical retry. Return the structured outputs and the bounded conflict/read-back evidence before LL-3 can reach its exit gate.

### LL-3 first-write finding and guarded recovery — 2026-08-26 through 2026-08-27

**Status:** Hash correction and recovery tooling complete locally; failed row still present; evidence export and deletion not yet executed
**Branch / implementation commits:** `learning-lite`; `9b51c18` and `f0cbae3`

The controlled `20260827_PIT@BUF` write inserted one row for `capture_78f546a459294669fd10da22`, then failed closed during the immediate read-back verification. The read-only inspection established:

- candidate/stored payload SHA-256: `e49483554d559791611822653f7bc2b335500c462bb5d277840e84c3d1719a20`;
- freshly canonicalized native-JSON read-back SHA-256 under the original LL-2 rule: `115187701cad1a5fffe511e1108f07234cc8c7a3db461fcb20478a0e2d944c46`;
- exactly one stored row and 96 lens tags;
- semantic payload equality;
- 33 representation differences, all integral JSON floats such as `5.0` read back as integers such as `5`;
- no missing, added, or meaningfully changed payload value.

The failed row is proof evidence, not an accepted LL-3 canonical capture. It has not been overwritten, edited, or silently accepted.

**Approved correction**

- canonical JSON recursively normalizes only integral floats to integers before SHA-256 calculation and storage serialization;
- non-integral numbers, booleans, strings, nulls, mapping keys, and list order remain distinct;
- unsupported objects and non-finite numbers continue to fail before hashing or storage;
- the storage test fake now reproduces BigQuery's observed integral-float normalization during its JSON write/read cycle.

**Approved recovery boundary**

Christian approved export and guarded deletion of only the failed development proof row. `run_gamelens_snapshot_recovery.py` is hard-locked to the exact project, dataset, table, capture ID, game ID, learning run, model version, ruleset version, original payload hash, stored timestamp, and 96-tag count. It:

1. verifies the unchanged 22-field table contract and exactly one matching row;
2. validates the row as pregame-safe and confirms the corrected read-back hash;
3. exports the complete row to a new evidence file without overwriting an existing file;
4. requires that file's SHA-256 on a separate deletion invocation;
5. regenerates and byte-compares the live-row evidence before DML;
6. uses one parameterized `DELETE` whose predicates name every locked identity field and whose subquery requires exactly one row for the capture ID;
7. requires exactly one affected row and verifies zero matching rows afterward.

The ordinary snapshot storage service remains insert-only and exposes no delete method. The recovery command is a one-capture exception; it cannot target another capture from CLI arguments.

**Verification performed**

- accepted LL-2/product packages: `Ran 27 tests — OK`;
- focused LL-3 packages plus guarded recovery: `Ran 32 tests — OK`;
- dedicated recovery package: `Ran 7 tests — OK`;
- Python compilation and `git diff --check`: passed.

**Data effects as of this checkpoint**

- created or altered tables: none;
- inserted development rows: one failed proof artifact;
- updated or deleted rows: none;
- seven historical development rows: unchanged;
- production reads used by the controlled evidence loader: read-only;
- production writes, routes, deployments, schedules, triggers, traffic, and invocations: none.

**Next proof sequence**

1. publish and fast-forward the correction;
2. rerun the 27-test and 32-test gates locally;
3. export the exact failed row outside the repository and retain its reported file SHA-256;
4. run the guarded one-row deletion with that SHA-256;
5. rerun the corrected one-game write before kickoff and require `inserted` plus verified read-back;
6. rerun the identical command and require `identical_no_op` with no material change;
7. document the completed evidence and stop at the LL-3 exit gate.

### LL-3 development proof closure — 2026-09-30

**Status:** Accepted for the bounded development snapshot proof; no production Learning Lite activation
**Branch / commit:** `learning-lite@c4d2974` for the tested implementation and documentation baseline; this closure is documentation-only

**Objective and files changed**

Complete the approved export-first recovery of one failed development artifact, then prove the corrected immutable snapshot path using a genuinely upcoming game. No implementation file changed during this proof. The closure updates this README, the Learning Lite Sprint, and the Findings Log.

**Verification performed**

- Local `learning-lite` fast-forwarded from `b5a3779` to `c4d2974`; the three incoming commits changed only `documentation/GameLens_Product_Ideas.md` and added `documentation/GameLens_Weekly_Metric_Movement.md`. The untracked local backlog file was left untouched.
- Accepted LL-2/product packages: `Ran 27 tests — OK`.
- Focused LL-3 packages, including guarded recovery: `Ran 32 tests — OK`.
- Both manual runners' `--help` commands loaded successfully.
- Recovery export, guarded deletion, dry-run, first write/read-back, identical retry, read-only inspection, and a read-only-client conflict probe completed locally against BigQuery.
- Final read-only table reconciliation: eight rows, eight distinct capture IDs, one corrected new capture, zero failed August captures, and seven other historical rows.

**Observed evidence**

- Failed `20260827_PIT@BUF` development artifact: `capture_78f546a459294669fd10da22`. The complete 22-field row was exported outside the repository; evidence-file SHA-256 `6b6080425a04780c23e7e6789df008a0b54a540918aab6f1f29a4654b868108c` matched on Christian's machine. The locked recovery affected exactly one row and read back zero rows for that capture ID.
- New eligible game: `20261001_PIT@CLE`, Scheduled, Regular Season Week 4, kickoff `2026-10-02T00:15:00Z`. First stored capture time: `2026-09-30T13:20:59.094384Z`, before kickoff.
- Stable cohort: `gamelens_2026_regular_season_learning_lite_ll3_v1`; model version `game_service_a048842c`; ruleset `learning_lite_ll3_v1`.
- New capture ID: `capture_62ecbfb862ef9f3ed05a5626`; canonical payload SHA-256 `f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b`; ranking context available; 90 distinct lens tags.
- Dry-run reported `material_change=false`. First write reported `inserted`, `material_change=true`, and `readback=verified`. The identical retry reported `identical_no_op`, `material_change=false`, `readback=verified`, the same capture ID/hash, and the unchanged original stored timestamp.
- Read-only inspection found one stored row, matching candidate/stored/fresh read-back hashes, and semantic payload equality. Its 19 raw path/type differences were exclusively integral JSON floats versus integers, which the storage-stable canonical hash intentionally normalizes; the inspection test explicitly retains this diagnostic distinction.
- A deliberately different in-memory payload, with its own valid hash and the same capture ID, raised `canonical_capture_conflict` through the storage reconciliation path. The proof client blocked any non-SELECT query, and a subsequent read found one unchanged row with the original hash and capture timestamp. This is a read-only conflict proof, not a second attempted BigQuery write.

**Data, product, and production effects**

- Read: production `League.schedule`, `Analytics.team_metrics_windowed_2026`, `Analytics.team_metric_rankings_2026`, and `Teams.team_logos` as evidence for the one development capture; development snapshot metadata and rows for verification.
- Written: one new row in the existing `nfl-stream-406420.GameLens_dev.pregame_snapshots` table. Deleted: only the single exported, locked failed development row. No historical row was changed, and no table was created, altered, replaced, or migrated.
- No production table write, deployment, route invocation, scheduling, trigger, traffic, frontend, `/game`, Matchup Lean, confidence, Model Trust, claim-language, auth, CORS, or metric-registry change occurred. No Claim Extraction or LL-4 behavior ran.

**Decisions and known limitations**

LL-3's development exit gate is met. This proves one upcoming game's development capture and recovery path; it does not establish a production destination, production wiring, a slate capture, or claim rows. `LL-FIND-002` is resolved by the corrected hash and read-back proof. The `LL-FIND-001` waiver expires at this exit gate and returns to Open; it must be resolved or explicitly reviewed before production capture. The 19 raw inspection differences are expected representation diagnostics, not a hash or semantic mismatch.

**Rollback or recovery point**

The August failed-row export is preserved outside the repository at Christian's `../ll3-evidence/failed-capture-20260827-PIT-BUF.json`, with the SHA-256 above. The new canonical development capture is immutable at the ID and hash above; no cleanup or replacement of that valid row is authorized by this closure. The LL-3 code rollback baseline remains `58d2a8055e23f0d30ec349209a6bc978228409d8`; production `main` was not moved.

**Next checkpoint**

Review a bounded LL-4 Claim Extraction adapter against this canonical snapshot, with stable claim keys, source paths, null postgame targets, zero-claim honesty, idempotent development reconciliation, and focused tests. Do not infer authorization for LL-4 implementation, production activation, scheduling, or the older Matchup Lens M1 proposal from this development proof.


### Documentation handoff refresh — 2026-10-01

- Reviewed all seven Markdown documents in this folder at `learning-lite@b1add694`; changed only documentation.
- Added one current read-only LL-4 prompt and bounded model/effort guidance; explicitly retired stale LL-2/LL-3 start instructions and the old M1 prerequisite.
- Replaced future-facing preseason/Week 1 deadlines with the Sprint's prospective in-season gates; preserved dated proof and the September 30 reassessment.
- Left LL-FIND-001 Open with diagnosis/correction deferred; no new waiver or source-data conclusion. League Discovery remains optional and off the critical path.
- Checked documentation links, prompt boundaries, and changed-path scope. No application tests, BigQuery reads/writes, implementation, or production operation ran for this update.
- At this October checkpoint, the next action was the archived read-only LL-4 readiness proposal.
