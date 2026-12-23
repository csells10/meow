# GameLens Week 15 closure handoff

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. This document preserves its original checkpoint.

**As of Saturday, December 19, 2026, Eastern time.** Repository `csells10/meow`. Integration branch `learning-lite`. Google Cloud project `nfl-stream-406420`. Cloud Run and Cloud Tasks are in `us-central1`. BigQuery jobs are in `US`.

**Historical checkpoint.** The December 20 tests and the subsequent production wiring are recorded in the [December 22 production handoff](./GameLens_Production_Rollout_Handoff_2026-12-22.md). The Sunday test plan and prompt below preserve what was known and planned at this checkpoint.

## What closed on December 19

| Path | Verified result |
| --- | --- |
| First scheduled production grading | Morning ingestion returned HTTP 200. The 8:30 a.m. grader finished at 8:31:40 a.m. ET with one successful task and no retry. It verified 14 grades, inserted SF–LAC, and reported zero pending inputs across 15 finals. A read-only replay verified all 15 with zero proposed writes. |
| Week 14 reconciliation | 15 graded finals and 457 claims. BigQuery held 251 validated, 163 missed, and 43 neutral or mixed claims. The read-only replay found zero duplicate rows, zero pending finals, and zero proposed writes. |
| First postgame insert through the schedule | SF 31–21 LAC. The correct SF pick and all 32 claims matched BigQuery and the signed-in Admin preview. The claim breakdown was 22 validated, five missed, and five neutral or mixed. The row linked to the original snapshot `capture_5a80bccc5b03c7e41da1daba`. |
| Signed calendar dispatch in dev | The signed morning Scheduler request reached private ingestion, returned HTTP 200, and queued all four expected slots with zero task failures or uncovered games. |
| Dev duplicate handling | An immediate full refresh retry hit the `League_dev.schedule` streaming buffer during replacement DML before planning. A direct queue retry found four existing task IDs and created zero tasks. The noon full-path signed retry then completed and also found four existing task IDs with zero new tasks. |
| Live pregame inserts and repeats | Both games saved once before kickoff. Two later executions logged `already_verified`. The original capture IDs and times survived both repeats. |
| Admin Week 15 | The signed-in [Week 15 view](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&week=15) showed **Saved pregame** for SEA–PHI and CHI–BUF and **Pending final** at the time of the check. The Admin report reads production evidence in `GameLens`. Dev verification reads `GameLens_dev`. Neither the API endpoint nor the frontend URL changed. |

[First scheduled grader](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-postgame-grader-bn5xm?project=nfl-stream-406420) · [SF–LAC BigQuery receipt](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_fdzp9vwUBm962hEhMXTLxWtY0GJ0?project=nfl-stream-406420) · [Week 14 reconciliation](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_V_TrWamtcJc5Qgd3jENvtZ8zJJBw?project=nfl-stream-406420) · [Dev ingestion logs](https://console.cloud.google.com/run/detail/us-central1/gamelens-pregame-ingest-dev/logs?project=nfl-stream-406420)

### December 19 dev receipts

The capture cohort was `gamelens_2026_calendar_dev_20261219` in `GameLens_dev.pregame_snapshots`.

| Game | Capture ET | Kickoff ET | Original capture ID | Cloud Run |
| --- | --- | --- | --- | --- |
| SEA–PHI | 4:00:57 p.m. | 5:00 p.m. | `capture_a5d45ac94309a3103fe0fb73` | [Insert](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-5j5rf?project=nfl-stream-406420) · [4:30 slot verified](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-h5rfw?project=nfl-stream-406420) |
| CHI–BUF | 7:31:34 p.m. | 8:20 p.m. | `capture_f7d046423b400f9c5a6b1a4b` | [Insert](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-mg9rc?project=nfl-stream-406420) · [8:00 slot verified](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-27dc7?project=nfl-stream-406420) |

The exact scheduled SQL passed in a separate operator job at 8:08 p.m. The automatic BigQuery job `verify_gamelens_pregame_dev_20261219` was created and completed at **8:25:00 p.m. ET** with state `DONE` and no job error. Its result cache is private to the service account. An independent rerun of the SQL retrieved from that job showed **one canonical row and one valid pre-kickoff row per game**, with the original IDs above. The scheduled job recorded 372 bytes processed and 10 MiB billed by BigQuery. Those are job metrics, not an invoiced cost.

[Early read-back](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219_early?project=nfl-stream-406420) · [Automatic receipt](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219?project=nfl-stream-406420) · [Exact SQL rerun](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219_handoff?project=nfl-stream-406420)

## Implementations and repository state

| Change | What landed |
| --- | --- |
| [PR #13](https://github.com/csells10/meow/pull/13), merge `eb8c219` | `plan_pregame_capture.py` and `services/gamelens_pregame_dispatch.py`. The daily ingestion hook plans from freshly confirmed calendar dates and game IDs, groups overlapping games by UTC slot, requires the configured signed Scheduler identity for dispatch, and treats an existing task ID as a successful deduplication. Dispatch defaults to `off`. |
| [PR #14](https://github.com/csells10/meow/pull/14), merge `7f32881` | Captures and recovery under `ops/pregame/`. Observed grading, daily grading, shared report generation, historical backfill, and one-off proofs under `ops/claim_health/`. Existing production launch commands still resolve through small root wrappers. The dedicated grader Dockerfile and daily entry point are now versioned. |
| [PR #15](https://github.com/csells10/meow/pull/15), merge `f526d47` | Removed two generated Python cache files and the generated `debug_bad_rows.csv` from Git. Confirmed the existing cache rule and new root CSV rule. Aggregation scripts continue to regenerate the CSV when needed. |

The project has three GitHub branches and zero open PRs at the handoff checkpoint. `learning-lite` is the source for this release, `main` is production, and `dev` still feeds the enabled dev app Cloud Build trigger. Nine merged feature and operations branch refs were deleted after verifying all their commits were reachable from `learning-lite`. The private rehearsal image remains identified by source commit `9714f48`. The user fast-forwarded locally to `eb8c219` and the old remote-tracking refs were pruned. The checkout also contained two untracked documents, `GameLens-Context-Enhancement-Backlog.md` and `documentation/learning_lite/GameLens_Week15_Grading_Handoff_2026-12-17.md`. Preserve both during sync.

For the next rebuild use [Claim Health operations](../../ops/claim_health/README.md). The first scheduled production grader ran the pinned December 18 image. PR #14 built successfully from `3abb643` and its container started with `--help` and networking disabled in Cloud Shell. That smoke test published no image.

## Tests and performance evidence

| Check | Result and implication |
| --- | --- |
| Dec. 11–17 calendar replay | 15 games covered by 10 launches, zero uncovered, versus 210 half-hour opportunities. Dec. 18–Jan. 4 preview projected 38 launches for 39 games versus 540 opportunities. These are planning counts. Production still uses the half-hour trigger. |
| Planner, dispatch, capture, recovery, runtime and Admin | On the exact merged `eb8c219` tree, 42 focused tests passed locally with BigQuery and Firebase SDKs isolated. A 12-game fixture shaped like the current Sunday calendar produced all six expected slots with zero uncovered games. Earlier checks also included the PR #13 Flask ingestion route checks with ingestion dependencies isolated, scheduled CLI compatibility, grader date window, behavior parity across the code moves, and the offline Docker startup check. |
| Cloud Build source upload scope | The file list fell from 10,546,003 to 1,638,917 bytes before compression, about 84% smaller. An 8.4 MB documentation GIF accounted for most of the drop. Existing stored image size and billed spend are separate measurements. |
| Production baseline under load | Last Sunday’s noon Cloud Run execution handled nine due games in **2 minutes 48 seconds**. BigQuery shows nine valid pre-kickoff rows for the 1:00 p.m. slate, saved between 12:01:52 and 12:03:02 ET. The single-game CHI–BUF dev execution took **1 minute 37 seconds**. These are start-to-completion observations. [Nine-game production execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-tnpwt?project=nfl-stream-406420) · [CHI–BUF dev execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-mg9rc?project=nfl-stream-406420) |

## December 20 Sunday test plan

**Status at handoff:** The private signed dev rehearsal trigger is paused. No Sunday capture tasks were queued when checked. Production continues using the half-hour capture trigger. The Sunday rehearsal below is planned. A dev configuration change and signed rehearsal invocation still need to be agreed and performed.

`League.schedule` showed **12 games across four kickoff times**, including **eight at 1:00 p.m. ET**. The planner emits one task per slot. One Cloud Run task processes the due games sequentially. The current dev task timeout is **120 seconds**, with zero task retries. The production task timeout is **1,200 seconds**, with one configured retry. The comparable Sunday setup is to match the dev timeout to production for this rehearsal and record the actual runtime against both budgets. A run can fit within the production timeout and still need more time than Saturday's dev configuration allowed.

| ET on Sunday | Expect | Pass evidence |
| --- | --- | --- |
| Before noon, ideally after the morning schedule refresh | Confirm signed dev ingestion, the dev queue, the dev target and destination, the exact deployment, and a fresh cohort. Proposed cohort `gamelens_2026_calendar_dev_20261220`. Read the current calendar and save the expected game IDs and kickoffs. | For the current Sunday slate, six Sunday tasks, zero queue failures, zero uncovered games, and no write target outside `GameLens_dev`. A second signed request is useful after the streaming buffer clears. |
| 12:00 p.m. | Eight games due for 1:00 p.m. | One execution completes before the 12:30 slot, eight inserts, eight distinct capture IDs, zero errors, and all eight rows before kickoff. Record start, completion, duration, time of last insert, and any cold start or failure. |
| 12:30 p.m. | Same eight games | Eight `already_verified` results and the same eight IDs and timestamps after the repeat. A partial noon run followed by a successful retry is recovery evidence. Record the timeout or missing rows separately. |
| Shortly after 12:30, with execution complete | Read back the early slate in BigQuery | Eight expected, eight valid rows, zero duplicates or omissions, every capture before kickoff. Compare against the receipt captured after noon. |
| 3:30 and 4:00 p.m. | Three games, one at 4:05 and two at 4:25 | First slot saves each game, repeat verifies each frozen row. Confirm actual slate if the schedule moves. |
| 7:30 and 8:00 p.m. | One game at 8:20 | First slot saves the row, repeat verifies it, then read back all 12 expected games after the final repeat. |

For preflight, run the current planner with the signed BigQuery environment:

```bash
python plan_pregame_capture.py --from-date 2026-12-20 --through 2026-12-20
```

Use the morning expected game list as the comparison baseline. The example read-back below uses the current calendar. If a kickoff moves, keep the morning receipt, reconcile the change, and evaluate the row against the authorized updated kickoff. Bind `cohort` to the exact live dev job setting.

```sql
WITH expected AS (
  SELECT DISTINCT gameID AS game_id, SAFE_CAST(gameTime_epoch AS TIMESTAMP) AS kickoff
  FROM `nfl-stream-406420.League.schedule`
  WHERE CAST(season AS STRING) = '2026'
    AND LOWER(TRIM(seasonType)) IN ('regular season', 'postseason')
    AND DATE(SAFE_CAST(gameTime_epoch AS TIMESTAMP), 'America/New_York') = DATE '2026-12-20'
)
SELECT e.game_id, e.kickoff,
  COUNT(s.capture_id) AS rows_saved,
  COUNTIF(s.capture_status = 'captured' AND s.scheduled_kickoff = e.kickoff
    AND s.captured_at < e.kickoff AND LENGTH(s.payload_sha256) = 64) AS valid_pregame_rows,
  ARRAY_AGG(s.capture_id IGNORE NULLS ORDER BY s.captured_at) AS capture_ids,
  MIN(s.captured_at) AS captured_at
FROM expected AS e
LEFT JOIN `nfl-stream-406420.GameLens_dev.pregame_snapshots` AS s
  ON s.game_id = e.game_id AND s.environment = 'dev' AND s.learning_run_id = @cohort
GROUP BY e.game_id, e.kickoff
ORDER BY e.kickoff, e.game_id;
```

Cloud Tasks delivery acknowledges the job request. Use the [dev job execution history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture-dev/executions?project=nfl-stream-406420) for completion, status per game and runtime. If ingestion fails in the schedule buffer, record the failed date and confirm planner and queue behavior for that date. If a capture run times out, inspect completed rows and the remaining queue before deciding on a dev-only retry while there is still time before kickoff. Preserve the original snapshot and avoid post-kickoff capture writes. [Dev queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch-dev/tasks?project=nfl-stream-406420) · [Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420)

### Sunday postgame feedback check

After the **8:30 a.m. ET production grader** for the completed Saturday games, check execution status and reconcile ingest prerequisites, `GameLens.claim_health_games`, and Admin Week 15. Inspect `League.schedule` final state, accepted Facts for both teams, one stored grade per eligible final, and the original **production** snapshot lineage. Record game scores, pick disposition and claim outcome counts. A game with pending inputs needs a reason. A missing production snapshot needs its own provenance. Use a read-only replay to verify already-graded rows have zero proposed changes. After the Sunday slate, use the next scheduled grader with the same reconciliation.

## Remaining work in order

1. **Run and reconcile the Sunday dev rehearsal.** Use the approval already on record for previous work and obtain a decision for any new cloud activation scope. Match the dev timeout for a comparable test and verify stage timing. The exact Sunday setup still needs its own execution receipt.
2. **Review the production cutover independently.** Confirm the same-day refresh and upstream readiness, production OIDC caller and audience, correct production queue and job, and rollback. The signed production Scheduler-to-queue-to-snapshot proof is still open. Pause the repeating trigger only after that proof and separate production approval.
3. **Reconcile Artifact Registry spend.** The displayed 2.6 GB in `meow-main` is mostly the app-image inventory. Compare recent gross and net Billing Reports by service and SKU, inspect layer sharing and retained versions, and size real deletion candidates before an approved change. See [inventory and cost review](./GameLens_Cloud_Run_Cleanup.md#artifact-registry-inventory). The focused grader image is about 64 MB in Registry.
4. **Retire reviewed Cloud Run jobs when approved.** The old pregame production preview and R6 rankings recovery job are candidates. Archive their config and execution receipts and recheck scheduler, queue and active execution references. The preview shares the live capture image, so deleting that job alone does not lower image storage. [Cloud Run cleanup](./GameLens_Cloud_Run_Cleanup.md#archive-and-remove-two-jobs)
5. **Close the remaining learning gaps separately.** The root QA script moves are deferred. Feature Enrichment, extraction dispositions, LL-FIND-001 snap totals, and advisory AI or calibration remain follow-ups. The [football and coaching hypotheses](../GameLens_Football_Hypotheses.md) preserve the ideas for feature selection. For season learning, evaluate features chronologically against the claim history, compare with the existing baseline, and use only evidence available before kickoff as model input. Final scores and Facts are labels for that evaluation.

## Copy-ready prompt for the next chat

```text
Continue GameLens Learning Lite in csells10/meow on learning-lite. Read documentation/learning_lite/README.md and GameLens_Week15_Closure_Handoff_2026-12-19.md first. Use Eastern time, project nfl-stream-406420, Cloud Run and Tasks in us-central1, and BigQuery in US.

Saturday's first scheduled production grader, two-game calendar dev rehearsal, original-row reuse, scheduled BQ receipt, and Week 15 Admin display are already documented. PRs #13, #14, and #15 are merged into learning-lite. Keep the merged Git history and preserve my local untracked Markdown files. The existing production half-hour capture trigger remains active.

Start with Sunday's readiness. The last check found eight 1 p.m. ET games, 12 total, dev timeout 120 seconds, production timeout 1,200 seconds, a paused dev ingestion trigger, and no Sunday dev tasks queued. Check live status and get any needed authorization for a dev-only rehearsal and timeout adjustment. Observe the noon insert and 12:30 same-row repeat, then reconcile one valid pre-kickoff row per game, zero duplicates, and actual execution time against the saved schedule. If these slots have already passed, inspect the evidence that exists and record any missed proof. Reconcile the next scheduled production postgame grade and Admin report for Saturday's completed games.

Then audit actual Artifact Registry charges by SKU and retained image digests. Explain storage versus transfer, scanning and build costs. Protect serving, tagged, scheduled and agreed rollback digests. Review the two Cloud Run retirement candidates with their dependency checks. Bring the production scheduler cutover and any destructive cloud cleanup back for separate approval. Return the next release checkpoint with receipts, remaining gaps and a clear go/no-go.
```
