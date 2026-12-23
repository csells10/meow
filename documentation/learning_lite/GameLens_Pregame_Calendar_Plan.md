# Calendar-driven pregame capture

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. Use this document for ongoing operations.

**Status, December 22:** The 8 a.m. production refresh now targets a tagged dispatcher with the half-hour capture still active. Thursday's live calendar proof is pending. See [production verification](#production-cutover) and the [release handoff](./GameLens_Production_Rollout_Handoff_2026-12-22.md).

## Read-only planner

`plan_pregame_capture.py` reads the NFL calendar from `League.schedule` and prints the proposed capture launches as JSON. Each launch includes its Eastern and UTC time, the games it can cover, and a task ID derived from the UTC slot. The preview uses the deployed half-hour schedule from 8:00 a.m. through 10:30 p.m. Eastern and the existing one-hour lead. It groups games that share a slot into one launch and lists any games the remaining slots cannot cover. An invalid or conflicting kickoff surfaces as an error.

Run from the repository root using BigQuery application default credentials. The default is a live preview for today's Eastern date. Use `--through` to include tomorrow's slots or `--replay` to include past slots and completed games within the requested dates.

```bash
python plan_pregame_capture.py
python plan_pregame_capture.py --from-date 2026-12-11 --through 2026-12-17 --replay
python -m unittest tests.test_plan_pregame_capture tests.test_pregame_window tests.test_runtime_config
```

An 8:15 p.m. kickoff gives 7:30 p.m. and 8:00 p.m. launches. If all games in a slot already have saved captures, the existing job verifies them when dispatched. A date with an empty calendar produces zero launches. The preview performs a BigQuery read and prints the plan. Dispatch is a later step.

## Why change the launch schedule

The current Scheduler trigger starts `gamelens-pregame-capture` 30 times a day. The job then checks whether any regular-season or postseason game is scheduled in the next hour. Starting the job only in eligible windows preserves the same opportunities before kickoff and reduces idle job starts.

| BigQuery calendar replay | Games | Current half-hour slots | Slots with games | Empty slots |
| --- | ---: | ---: | ---: | ---: |
| Dec. 11–17, 2026 | 15 | 210 | 10 | 200 |
| Dec. 18, 2026–Jan. 4, 2027, calendar as of Dec. 18 | 39 | 540 | 38 | 502 |

The planner replay covered all 15 games with 10 launches and zero uncovered. The preflight fixture for Sunday’s 12-game calendar produced six launches, including shared slots for eight 1:00 p.m. games. The focused combined suite passed 42 tests. [Test evidence](./GameLens_Week15_Closure_Handoff_2026-12-19.md#tests-and-performance-evidence)

## Dispatch integration

The daily ingestion hook runs immediately after the schedule stage. It reads only game IDs returned by that refresh for today and tomorrow. A provider-confirmed empty date contributes zero games. A missing or failed refresh date is reported separately and contributes no tasks. The plan covers today's remaining slots and tomorrow's 8:00 a.m. slot, which is due before tomorrow's ingestion can finish.

| Environment setting | Behavior |
| --- | --- |
| `GAMELENS_PREGAME_DISPATCH_MODE=off` | Default. The scheduled ingestion uses its existing path. |
| `GAMELENS_PREGAME_DISPATCH_MODE=preview` | Read the calendar and report the plan without contacting Cloud Tasks. |
| `GAMELENS_PREGAME_DISPATCH_MODE=dispatch` | Require the configured Scheduler identity and enqueue each eligible launch. |

The hook runs on the daily POST without `load_date`. Targeted loads, manual GET tests, and controlled replays skip the hook. The response and `gamelens_pregame_dispatch` log event give the capture plan its own status so queue failures can be diagnosed independently of Scores and Facts ingestion.

### Development setup and acceptance

- The development queue is `gamelens-pregame-dispatch-dev`, targeting `gamelens-pregame-capture-dev` in `us-central1`. Use a capture job with isolated development inputs and outputs or a read-only preview image while validating dispatch. The production queue name is `gamelens-pregame-dispatch`, targeting the existing `gamelens-pregame-capture` job.
- Set `GAMELENS_PREGAME_TASK_INVOKER` to the service account that authenticates Cloud Tasks to Cloud Run. Grant this identity `roles/run.invoker` on the target job. Grant the ingestion runtime permission to enqueue on its queue and to act as the task invoker. Configure the Cloud Tasks service agent for token generation as documented by Google. The queue sends an OAuth token to the Cloud Run Jobs v2 `:run` endpoint.
- Set `GAMELENS_PREGAME_SCHEDULER_CALLER` and `GAMELENS_PREGAME_SCHEDULER_AUDIENCE` to match the Scheduler's OIDC service account and audience. Dispatch checks the signed Google identity token, audience, and verified caller email before reading the plan. This applies even when the ingestion service allows public requests.
- The production `Get-NFL-Schedule` trigger had no authentication header on December 18. It now uses signed OIDC with a tagged revision. [Current configuration](#december-22-configuration-and-approval)
- Test an empty date, a shared slot, an early next-day kickoff, and a moved kickoff. Replanning adds newly eligible slots. An existing task whose games moved can still launch, and the capture job evaluates the live schedule on that execution. Review schedule changes after the morning plan when deciding how to replan during the day.
- Run the development dispatch and verify a scheduled task launches the intended job. Repeat the planning request and verify that duplicate task IDs converge. A task delivery accepts the job request. Check the separate Cloud Run execution for completion. Verify a production game's pregame snapshot with the calendar path before replacing the repeating production trigger.

### Development delivery result · December 18, 2026

The dispatch adapter at commit `389a2b4` submitted one task twice to `gamelens-pregame-dispatch-dev`. Cloud Tasks accepted the first request and returned `ALREADY_EXISTS` for the repeat. The task was due at 6:03:25 p.m. Eastern. Cloud Run recorded exactly one execution, `gamelens-pregame-capture-dev-ltqwh`, created at 6:03:25 p.m. and successful at 6:04:48 p.m.

The log-only December 18 job proved delivery and deduplication. Both December 19 dev captures and repeats passed. December 20 proved the eight-game shared slot and surfaced the NYJ–ARI numeric storage issue, which PR #17 fixed and the Monday dev capture verified. [Dec. 19 proof](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-19-dev-receipts) · [Subsequent proof](./GameLens_Production_Rollout_Handoff_2026-12-22.md#what-shipped-and-what-passed)

## Production cutover

### December 22 configuration and approval

- `Get-NFL-Schedule` is enabled daily at **8 a.m. ET**. It signs a POST to the `pregame-calendar` tag on `nfl-games-app-main-00165-med` with the existing `gamelens-pregame-scheduler` identity. The OIDC audience is the canonical base URL returned by Cloud Run (`https://nfl-games-app-main-ids7lwjjta-uc.a.run.app`) without the revision tag. The public service still routes 100% to `00162-qov`.
- The tagged revision uses `GAMELENS_PREGAME_DISPATCH_MODE=dispatch`. Its other dispatch environment settings name the Scheduler caller, canonical audience, and `gamelens-pregame-tasks` invoker. The existing ingestion runtime was granted queue-level `roles/cloudtasks.enqueuer` and `roles/iam.serviceAccountUser` scoped to the task identity. The task identity received `roles/run.invoker` scoped to `gamelens-pregame-capture`. Christian approved these three grants and they were applied and verified.
- `gamelens-pregame-dispatch` is running in `us-central1`. Its settings are one concurrent dispatch, one dispatch per second, three attempts, and full task operation log sampling. The queue was empty in the December 22 read-back.
- The production capture job uses the fixed `620163f47027` image digest with a 1,200-second timeout and its existing `gamelens_2026_observed` cohort. The calendar and half-hour triggers converge on the worker's deterministic BigQuery write job ID. The half-hour Scheduler and independent **8:30 a.m. ET** grader remain enabled.
- The read-only HOU–PHI worker preview logged `write:false` and `dry_run`. This validates the worker and production input path. The signed morning dispatch and live task deliveries are pending. [Preview receipt](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-6xrjz?project=nfl-stream-406420)

### Thursday, December 24 rehearsal

The read-only production planner found exactly these two slots for `20261224_HOU@PHI` and zero uncovered game IDs. Kickoff is **8:15 p.m. ET**. Task IDs use UTC, so their date rolls into December 25.

| Slot ET | Expected task ID |
| --- | --- |
| 7:30 p.m. | `pregame-20261225T003000Z` |
| 8:00 p.m. | `pregame-20261225T010000Z` |

1. After the 8 a.m. refresh, check the Scheduler execution and the dispatcher log on `00165-med`. Expect a successful schedule refresh and both expected task IDs in `enqueued` or `already_enqueued`. Review `failed_tasks`, `uncovered_game_ids` and `skipped_dates` for the target date. List the production queue before dispatch to confirm task times.
2. After both slots finish, check the queue operation logs and Cloud Run Jobs. Record delivery result, execution ID, caller, start and completion for each slot. The task identity is `gamelens-pregame-tasks`. The direct fallback uses `gamelens-pregame-scheduler`. An accepted Cloud Tasks request starts a job that can still fail afterward.
3. Compare structured capture logs and BigQuery. Expect exactly one canonical `captured` row with a timestamp strictly before the actual kickoff. Confirm the repeat preserves capture ID, time and hash using the execution logs and a before/after table view when available. If the fallback inserts first, record which calendar execution verified the existing row. If both calendar deliveries and clean executions are unproven, or the only successful path was the fallback, keep the cutover gate open. A controlled follow-up proof may be needed to attribute an actual insertion to calendar dispatch.
4. Save the receipts and present the cutover decision to Christian. Verify fresh upcoming slate coverage and cutover timing. Any approval to pause `gamelens-pregame-window` is separate from this rehearsal. After a future approved pause, monitor the next full slate and the following 8:30 a.m. grade.

Examples of read-only checks from Cloud Shell:

```bash
project=nfl-stream-406420
region=us-central1
gcloud logging read   'resource.type="cloud_run_revision" AND resource.labels.revision_name="nfl-games-app-main-00165-med" AND jsonPayload.event="gamelens_pregame_dispatch"'   --project="$project" --freshness=2d --limit=10 --format=json
gcloud tasks list --project="$project" --location="$region"   --queue=gamelens-pregame-dispatch --format='table(name.basename(),scheduleTime)'
gcloud logging read   'resource.type="cloud_tasks_queue" AND resource.labels.queue_id="gamelens-pregame-dispatch" AND (SEARCH("pregame-20261225T003000Z") OR SEARCH("pregame-20261225T010000Z"))'   --project="$project" --freshness=2d --limit=40 --format=json
gcloud run jobs executions list --project="$project" --region="$region"   --job=gamelens-pregame-capture --limit=20
```

Run the snapshot query in BigQuery `US`. If the schedule moves, compare the saved kickoff against the final schedule and record the change.

```sql
SELECT
  COUNT(*) AS canonical_rows,
  COUNTIF(capture_status = 'captured' AND captured_at < scheduled_kickoff)
    AS valid_prekickoff_rows,
  ARRAY_AGG(STRUCT(capture_id, captured_at, scheduled_kickoff,
                   capture_status, payload_sha256)
            ORDER BY captured_at) AS receipts
FROM `nfl-stream-406420.GameLens.pregame_snapshots`
WHERE game_id = '20261224_HOU@PHI'
  AND environment = 'production'
  AND learning_run_id = 'gamelens_2026_observed';
```

### Rollback

If signed ingestion breaks or queue/worker delivery is unreliable, retain the half-hour schedule and review the failure. The prior `Get-NFL-Schedule` target was `https://nfl-games-app-main-362530996210.us-central1.run.app/` using POST with no auth token. Restore the prior URI and clear its OIDC configuration if rolling back the Scheduler change. Verify the 8 a.m. refresh and independently enabled 8:30 a.m. grader afterward. If rolling back after an approved fallback pause, resume `gamelens-pregame-window` before disconnecting calendar dispatch. Review queued tasks separately as a Scheduler retarget only affects future planning requests. The before and after Scheduler configs were saved in Cloud Shell with the December 22 rollout receipts.

- [Production handoff](./GameLens_Production_Rollout_Handoff_2026-12-22.md)
- [Cleanup inventory](./GameLens_Cloud_Run_Cleanup.md)
- [Production queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch/tasks?project=nfl-stream-406420)
- [Pregame capture job](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture/executions?project=nfl-stream-406420)
- [Cloud Tasks HTTP targets](https://docs.cloud.google.com/tasks/docs/create-tasks)
- [Cloud Scheduler target authentication](https://docs.cloud.google.com/scheduler/docs/http-target-auth)
