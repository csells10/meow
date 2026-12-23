# GameLens Learning Lite production rollout handoff

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. The docs sync, branch retirement and post-retirement smoke check are complete. See the [cleanup receipt](./GameLens_Cloud_Run_Cleanup.md#github-branches) for those later results.

**Checkpoint:** Tuesday, December 22, 2026, Eastern time. **Project:** `nfl-stream-406420`. **Cloud Run, Scheduler, and Cloud Tasks:** `us-central1`. **BigQuery:** `US`.

The 2026 Claim Health report is live. The production calendar dispatcher is connected to the morning refresh. Live delivery and snapshot evidence are due Thursday, December 24. The half-hour capture remains enabled and the scheduling cutover is pending.

- [Thursday verification and rollback](./GameLens_Pregame_Calendar_Plan.md#production-cutover)
- [GitHub and Google Cloud cleanup runbook](./GameLens_Cloud_Run_Cleanup.md)
- [December 19 baseline and original development receipts](./GameLens_Week15_Closure_Handoff_2026-12-19.md)

## What shipped and what passed

| Work | Evidence |
| --- | --- |
| Calendar planning, operator layout, generated-file cleanup | [#13](https://github.com/csells10/meow/pull/13), [#14](https://github.com/csells10/meow/pull/14), and [#15](https://github.com/csells10/meow/pull/15) landed in `learning-lite`. |
| December 20 production grader | The 8:30 a.m. ET job inserted CHI–BUF (30 claims) and SEA–PHI (32 claims), verified 15 prior grades and had zero pending inputs. Each final had 47 accepted Facts per team and one stored grade linked by capture ID and payload hash to the pre-kickoff production snapshot. Read-only replay verified all 17 rows with zero proposed writes. |
| December 20 calendar load rehearsal | Six slots covered 12 games in dev. The noon execution saved all eight 1 p.m. games pre-kickoff in **120.8 seconds**. The 12:30 p.m. repeat took **36.0 seconds** and reported eight `already_verified` results. BigQuery time travel at 12:29 and 12:35 p.m. showed identical IDs and timestamps. The dev job timeout was increased from 120 to 1,200 seconds to match production. Eleven of 12 Sunday games saved. NYJ–ARI exposed a strict BigQuery JSON number round-trip failure in both environments. |
| Capture repair | [#17](https://github.com/csells10/meow/pull/17) preserves numbers through BigQuery JSON storage and verifies canonical read-back. The focused 61-test suite and a live round-trip for `0.020768` passed. Monday's two dev Cloud Tasks produced one NE–KC snapshot `capture_3e2e774d178b72ea7107c499` at 7:31:51 p.m. ET. The repeat preserved the ID, time, and hash. |
| 2026 report release | [#16](https://github.com/csells10/meow/pull/16) went to `main` at `97ae57e`. [GameLens Admin](https://gamelens.io/admin/claim-health?report=2026) now defaults to the 2026 report from Admin navigation, with `2023–2025` and `2026` tabs. The published app reads the canonical production API and distinguishes saved, reconstructed, and unavailable pregame evidence. |
| Jets–Cardinals repair and replay | [#18](https://github.com/csells10/meow/pull/18) added grader replay handling for the reconstructed report. [#19](https://github.com/csells10/meow/pull/19) synced it to `main` at `a79158c`. The bounded repair updated one production report row. Admin shows **Reconstructed**, NYJ correctly picked (35–14), and 14 of 30 claims validated. Week 15 showed 16 of 16 graded with 223 of 484 validated. Replay `gamelens-postgame-grader-q7bnj` verified 16 rows with zero changes. The reconstruction remains separately labeled from observed pregame evidence. |
| Production capture worker | The tested capture implementation is pinned to image `sha256:620163f4702711251a85e8a21a20713b7806e9213529d392c2764ca9cd064764`. The capture cohort is still `gamelens_2026_observed`. The read-only Texans–Eagles preview ran in **80.3 seconds** and logged `dry_run` with `write:false`. [Cloud Run execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-6xrjz?project=nfl-stream-406420) |
| Production calendar wiring | Approved resource-level IAM was applied and verified. The dispatcher revision `nfl-games-app-main-00165-med` has the `pregame-calendar` tag and zero public traffic. `Get-NFL-Schedule` was retargeted with signed OIDC and keeps its 8 a.m. ET cadence. The planner found both Thursday slots and zero uncovered games. The queue was empty when checked on Tuesday. |
| Registry protection | December month-to-date billing review showed $0.14 in Artifact Registry storage and $0.00 in egress at the time of review. Added the explicit `keep-gamelens-release-20261220` policy for four historical serving, preview, or rollback references. Current active image pins still need protection beyond the rolling retention window before future cleanup. |

## Production operating map

| Resource | Verified role |
| --- | --- |
| `nfl-games-app-main-00162-qov` | Canonical public API revision, 100% of public service traffic. |
| `nfl-games-app-main-00165-med` | Tagged `pregame-calendar` revision, live target of `Get-NFL-Schedule`. Uses the same image digest as `00162-qov` with dispatch enabled. |
| `nfl-games-app-main-00164-hiw` | Tagged `packet4-candidate` revision, zero public traffic. Keep while consumers and rollback value are reviewed. |
| `Get-NFL-Schedule` | Enabled daily at 8 a.m. ET. Existing morning refresh followed by calendar planning and enqueue. |
| `gamelens-pregame-dispatch` | Running production queue. Authenticated HTTP tasks invoke Cloud Run Jobs v2. |
| `gamelens-pregame-window` | Enabled at `:00` and `:30` from 8 a.m. through 10:30 p.m. ET. Direct production capture fallback during the proof. |
| `gamelens-pregame-capture` | Both triggers use this worker. It writes canonical observed evidence to `GameLens.pregame_snapshots`, with a deterministic BigQuery write job ID for the scheduled capture. |
| `gamelens-postgame-daily` → `gamelens-postgame-grader` | Enabled at 8:30 a.m. ET. Scheduled grader uses the versioned dedicated image at `sha256:1442afb5eb373935ee3e956ca29c57f0e0927c6da12118e7c533a99c86f7e700`. |

[Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Cloud Run](https://console.cloud.google.com/run?project=nfl-stream-406420) · [Production queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch/tasks?project=nfl-stream-406420)

## Resume here

1. After Thursday's 8 a.m. ET refresh, verify signed dispatch on `00165-med` and both expected task IDs for `20261224_HOU@PHI`.
2. After the 7:30 and 8:00 p.m. slots complete, match each task to a worker execution. Check one canonical BigQuery snapshot saved before the 8:15 p.m. kickoff. Compare capture ID, time, and hash across the initial capture and repeat where retained receipts permit. Mark any evidence gap explicitly.
3. Report whether calendar delivery and evidence are sufficient for cutover. Keep `gamelens-pregame-window` active pending separate approval. Review the next slate, fresh kickoff changes, and the saved rollback target.
4. Once production is stable, review the named cleanup candidates in order. Carry these Markdown updates into `main` with a docs-only PR and decide when to retire `learning-lite`. Preserve `dev` and the local untracked notes.

### Copy-ready continuation prompt

> Continue GameLens Learning Lite in `csells10/meow`. Read this handoff, the production section of the calendar plan, and the cleanup runbook. Start with the real Thursday, December 24, 2026 Texans–Eagles receipts. Use Eastern time, `nfl-stream-406420`, `us-central1`, and BigQuery `US`. Report the signed morning dispatch, both task IDs and delivery outcomes, their Cloud Run executions and caller identities, and the one pre-kickoff snapshot ID, timestamp, hash, and row count. Distinguish planned, delivered, completed, and persisted. If only the half-hour fallback is proven, report that the calendar proof is incomplete. Keep the fallback enabled. After presenting the evidence, walk Christian through the docs sync and the GitHub/Cloud cleanup inventory. Review specific deletions, retention changes, and production cutover separately. Preserve both local untracked Markdown notes.
