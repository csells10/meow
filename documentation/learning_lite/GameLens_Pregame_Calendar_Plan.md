# Calendar-driven pregame capture

**Status, December 19:** PR #13 is merged into `learning-lite`. Signed two-game dev dispatch, both live captures, both same-row repeats and the scheduled BigQuery verification are recorded in the [evening handoff](./GameLens_Week15_Closure_Handoff_2026-12-19.md). The production half-hour trigger is active.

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
- The production `Get-NFL-Schedule` trigger had no authentication header when checked on December 18. Adding the Scheduler OIDC identity is a production activation step. Preview mode is available while the current trigger configuration is in use.
- Test an empty date, a shared slot, an early next-day kickoff, and a moved kickoff. Replanning adds newly eligible slots. An existing task whose games moved can still launch, and the capture job evaluates the live schedule on that execution. Review schedule changes after the morning plan when deciding how to replan during the day.
- Run the development dispatch and verify a scheduled task launches the intended job. Repeat the planning request and verify that duplicate task IDs converge. A task delivery accepts the job request. Check the separate Cloud Run execution for completion. Verify a production game's pregame snapshot with the calendar path before replacing the repeating production trigger.

### Development delivery result · December 18, 2026

The dispatch adapter at commit `389a2b4` submitted one task twice to `gamelens-pregame-dispatch-dev`. Cloud Tasks accepted the first request and returned `ALREADY_EXISTS` for the repeat. The task was due at 6:03:25 p.m. Eastern. Cloud Run recorded exactly one execution, `gamelens-pregame-capture-dev-ltqwh`, created at 6:03:25 p.m. and successful at 6:04:48 p.m.

The December 18 job ran one log-only command and verified delivery and deduplication. The December 19 signed rehearsal subsequently verified both durable pre-kickoff snapshots and same-row repeats. The December 20 full-slate runtime and production activation are separate checks. [Dec. 19 receipts](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-19-dev-receipts) · [Sunday test plan](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-20-sunday-test-plan)

## Production cutover

1. Record Sunday dev runtime, fresh schedule coverage, BigQuery row counts, and retry disposition, including the streaming-buffer case. Preserve the original pregame evidence.
2. Review the production Scheduler OIDC identity and audience, production ingestion environment, production queue and Cloud Run job targets, access scope, kickoff checks, and rollback. The half-hour trigger is the active production fallback and the calendar dispatch default is `off`.
3. With separate production authorization, verify signed production ingestion, task delivery, a completed capture execution, and one canonical row before kickoff in `GameLens.pregame_snapshots`. Verify that a repeat preserves the row. Deploy a bounded change and retain the known working path during the proof.
4. After the production proof, pause the repeating trigger and monitor coverage and runtime. Preserve how to re-enable the old trigger and turn calendar dispatch off. If the first production game can only be attributed to the old path, keep the cutover gate open.

The scheduled postgame grader uses its own **8:30 a.m. Eastern** trigger. It grades games with final scores and accepted Facts after morning ingestion. [First scheduled grader receipt](./README.md#2026-12-19--first-scheduled-production-grader)

- [Calendar replay query](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_iSGZzh7MrtivcRzzt5QPcug3joGM?project=nfl-stream-406420)
- [Pregame capture job](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture/executions?project=nfl-stream-406420)
- [Cloud Tasks HTTP targets](https://docs.cloud.google.com/tasks/docs/create-tasks)
- [Cloud Scheduler target authentication](https://docs.cloud.google.com/scheduler/docs/http-target-auth)
