# GameLens Learning Lite Cloud Run cleanup

**December 19, 2026 · `nfl-stream-406420` · `us-central1`**

This checklist covers the two obsolete Cloud Run jobs identified during the calendar-driven capture rehearsal and records the Artifact Registry inventory. Job removal is pending.

## Close the dev rehearsal

The noon signed repeat completed and found all four task IDs already queued, with zero new tasks. The 4:00 p.m. ET SEA–PHI execution inserted `capture_a5d45ac94309a3103fe0fb73` at 4:00:57 p.m. ET. An independent BigQuery check found one valid pre-kickoff dev row. [First execution](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-dev-5j5rf?project=nfl-stream-406420) · [Dev queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch-dev/tasks?project=nfl-stream-406420)

| Game | First attempt ET | Repeat ET | Kickoff ET |
| --- | --- | --- | --- |
| SEA–PHI | 4:00 p.m. | 4:30 p.m. | 5:00 p.m. |
| CHI–BUF | 7:30 p.m. | 8:00 p.m. | 8:20 p.m. |

For each game, record the Cloud Run execution ID with `inserted` and the later execution ID with `already_verified`. Reconcile both with the 8:25 p.m. ET BigQuery read-back from `GameLens_dev.pregame_snapshots` for cohort `gamelens_2026_calendar_dev_20261219`. Each game must have exactly one valid row with the original capture ID and timestamp before kickoff. If a repeat does not verify the saved row, record the result and keep the rehearsal open. [Dev execution history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture-dev/executions?project=nfl-stream-406420) · [BigQuery read-back](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219?project=nfl-stream-406420)

## Archive and remove two jobs

| Job | Reason for review |
| --- | --- |
| `gamelens-pregame-production-preview` | One-off production-input capture preview. The supported capture and dev rehearsal jobs cover ongoing work. |
| `gamelens-r6-rankings-recovery` | Historical manual recovery job. Its original image tag and the digest from its last successful execution are missing from Artifact Registry. |

1. Save a private, redacted receipt for each job with its configuration, service account name, image reference, labels, and last execution summary. Preserve the relevant logs or their identifying details. Cloud Logging keeps remaining logs according to its retention settings. [Cloud Run job management](https://docs.cloud.google.com/run/docs/managing/jobs#delete-a-job)
2. Recheck enabled Scheduler targets, queued Cloud Tasks, and running executions immediately before removal. Record the affected resource names in the receipt. [Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Dev queue](https://console.cloud.google.com/cloudtasks/queue/us-central1/gamelens-pregame-dispatch-dev/tasks?project=nfl-stream-406420)
3. Obtain Christian's approval for the two named deletions. After removal, verify that the Cloud Run Jobs list contains the four jobs below and that the production capture and grading triggers remain enabled. Save the final inventory with the rehearsal receipt. [Cloud Run Jobs](https://console.cloud.google.com/run/jobs?project=nfl-stream-406420)

## Expected Cloud Run inventory

| Service | Role |
| --- | --- |
| `nfl-games-app-main` | Main app and morning ingestion |
| `nfl-games-app-dev` | General development app |
| `gamelens-pregame-ingest-dev` | Private Learning Lite rehearsal endpoint |

| Job | Role |
| --- | --- |
| `gamelens-pregame-capture` | Production pregame capture |
| `gamelens-postgame-grader` | Production postgame grading |
| `gamelens-pregame-capture-dev` | Learning Lite dev capture |
| `gamelens-postgame-grader-dev-preview` | Manual Learning Lite dev grading preview |

Use the existing resource names to reconcile gross Cloud Run costs in Cost Explorer. The job labels `environment`, `initiative`, and `workload` support comparisons across production, development, and Learning Lite work. Compare gross resource costs with billed charges after savings and credits. Detailed billing export was disabled when checked on Dec. 19. [Cloud Run costs by resource](https://console.cloud.google.com/monitoring/cost-explorer;explorer-filters=type:COST_UTILIZATION,key:logical_product_id,val:b189a270-b9dc-4d00-a672-84551d4038ae,displayVal:Cloud%20Run;duration=P7D?project=nfl-stream-406420) · [Billing labels](https://docs.cloud.google.com/run/docs/configuring/jobs/labels#labels_for_billing_data_and_logging)

## Artifact Registry inventory

On December 19, the `meow-main` repository showed 2.6 GB across nine tagged image versions. The existing cleanup policy keeps the latest three versions per package and includes a delete rule for versions older than seven days. The policy is active. The observed inventory supports keeping the current versions while the dev rehearsal is underway.

| Package | Stored versions | Current use |
| --- | ---: | --- |
| `main` | 3 | Serving app revision, tagged app preview, and the shared image for the pregame capture jobs |
| `dev` | 3 | Serving dev revision, tagged Claim Health preview, and one rollback candidate (`5a5a57e72f6d`) absent from the active and tagged revision references checked |
| `postgame-grader` | 1 | Scheduled production grader (64 MB) |
| `postgame-grader-dev` | 1 | On-demand dev grading preview |
| `pregame-calendar-dev` | 1 | Private calendar rehearsal service, built from PR #13 head `9714f48` |

Removing the one-off production preview job does not free its image layers while the capture jobs share the same digest. Keep the extra dev image available as a rollback candidate until we choose which tested revisions to retain. Before any policy change, record the exact digests for serving, tagged, scheduled, and chosen rollback versions, then review the proposed deletions in dry-run mode. A reduction in future Cloud Build source uploads affects build inputs and leaves the existing Registry images in place. [Meow Artifact Registry](https://console.cloud.google.com/artifacts/docker/nfl-stream-406420/us-central1/meow-main?project=nfl-stream-406420) · [Cleanup policy dry runs](https://docs.cloud.google.com/artifact-registry/docs/repositories/cleanup-policy)

## Production calendar cutover

After separate production approval, verify a real production capture from signed morning ingestion through the production queue, Cloud Run, and BigQuery. Then pause the existing `gamelens-pregame-window` trigger and review whether the private rehearsal service is still needed. [Calendar rollout plan](https://github.com/csells10/meow/blob/9714f48f8f82069405e35fe4ac6a48e2105bcd47/documentation/learning_lite/GameLens_Pregame_Calendar_Plan.md)
