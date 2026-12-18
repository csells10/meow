# Calendar-driven pregame capture

## First implementation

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

The Python planner also replayed the Dec. 11–17 kickoff timestamps from saved BigQuery pregame snapshots. It covered all 15 games with 10 launches and reported zero uncovered games. All 20 focused planner, capture, and runtime configuration tests passed.

## Dispatch integration

1. In the normal 8:00 a.m. Eastern `nfl-games-app-main` ingestion, run the planner after the relevant `League.schedule` refresh succeeds. Use the per-date refresh outcomes to distinguish a confirmed empty day from a failed refresh. Include the next morning when its capture window starts before the next ingestion.
2. Queue one authenticated Cloud Task per UTC slot to invoke the existing `gamelens-pregame-capture` Cloud Run job. Reuse the task ID so ingestion retries converge. The capture job continues to confirm kickoff and verify any existing snapshot at execution time.
3. Compare the preview with the live Scheduler across upcoming slates, including an empty day, a shared window, and an early kickoff. Exercise a moved kickoff and decide how the planner will reconcile later calendar changes before dispatch is enabled.
4. Prove dispatch in development and verify a production game before replacing the repeating production trigger. Keep a rollback path to the existing trigger until the calendar path has passed that check.

The scheduled postgame grader uses a separate 8:30 a.m. Eastern trigger. Its role is to grade games with final scores and accepted Facts after ingestion.

- [Calendar replay query](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.job_iSGZzh7MrtivcRzzt5QPcug3joGM?project=nfl-stream-406420)
- [Pregame capture job](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture/executions?project=nfl-stream-406420)
- [Cloud Tasks HTTP targets](https://docs.cloud.google.com/tasks/docs/create-tasks)
