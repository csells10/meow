# GameLens Learning Lite Cloud Run cleanup

**December 19, 2026 · `nfl-stream-406420` · `us-central1`**

This checklist covers the two obsolete Cloud Run jobs identified during the calendar-driven capture rehearsal and records the Artifact Registry inventory. Job removal is pending.

## December 19 rehearsal passed

The signed noon retry found all four expected task IDs already queued and created zero tasks. Both live capture attempts inserted once, both repeats verified the stored rows, and the 8:25 p.m. ET automatic query completed. Its private result cache requires the task identity. The independent exact-SQL read-back confirmed one valid dev row per game with the original pre-kickoff ID and time.

| Game | Captured ET | Repeat ET | Kickoff ET |
| --- | --- | --- | --- |
| SEA–PHI | 4:00:57 p.m. | 4:30 slot, verified | 5:00 p.m. |
| CHI–BUF | 7:31:34 p.m. | 8:00 slot, verified | 8:20 p.m. |

[Capture and repeat receipts](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-19-dev-receipts) · [Automatic BigQuery job](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219?project=nfl-stream-406420) · [Exact SQL read-back](https://console.cloud.google.com/bigquery/admin/jobs-explorer/details;sourceJobId=nfl-stream-406420:US.verify_gamelens_pregame_dev_20261219_handoff?project=nfl-stream-406420)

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

On December 19 the console showed **2.6 GB** for `meow-main`. The CLI reported 2,777.538 MB for `meow-main`, 448.333 MB for `meow-dev` and 705.934 MB for `cloud-run-source-deploy`. The live `meow-main` policy keeps the newest three versions per package and has two delete rules, one for images older than seven days and one for untagged versions. Retention counts and deployed references were checked against the nine tagged versions below. [Artifact Registry inventory](https://console.cloud.google.com/artifacts?project=nfl-stream-406420)

| Package | Stored versions | Current use |
| --- | ---: | --- |
| `main` | 3 | Serving app revision, tagged app preview, and the shared image for the pregame capture jobs |
| `dev` | 3 | Serving dev revision, tagged Claim Health preview, and one rollback candidate (`5a5a57e72f6d`) absent from the active and tagged revision references checked |
| `postgame-grader` | 1 | Scheduled production grader (64 MB) |
| `postgame-grader-dev` | 1 | On-demand dev grading preview |
| `pregame-calendar-dev` | 1 | Private calendar rehearsal service, built from PR #13 head `9714f48` |

Removing the one-off production preview job leaves its image layers in use by the capture jobs. The only version without a current workload or tagged revision reference in the checked inventory is the extra `dev` rollback candidate. Keep it until the rollback requirement is decided. [Meow Artifact Registry](https://console.cloud.google.com/artifacts/docker/nfl-stream-406420/us-central1/meow-main?project=nfl-stream-406420)

### Investigate billed cost before changing retention

1. In Billing Reports, filter to this project and **Artifact Registry**, group by **SKU**, and compare gross usage with net cost after credits over the last complete month and current month. Check storage, transfer, and any scanning separately. Check Cloud Build and Cloud Run as separate services for charges that look related to deployment. Save the period, units, SKU and net amounts. Detailed billing export was disabled when checked. [Cloud Billing Reports](https://console.cloud.google.com/billing/reports) · [Artifact Registry pricing](https://cloud.google.com/artifact-registry/pricing)
2. Reconcile the registry sizes over the same period. Current storage pricing is about $0.10 per GiB-month above a 0.5 GiB-month billing-account free tier. At today's displayed size, `meow-main` alone represents roughly **$0.26/month in gross storage** if held for a full month. This is a rate-based estimate. Actual billing attribution and any excess spend are still open. [Storage pricing](https://cloud.google.com/artifact-registry/pricing#storage)
3. Inspect versions and layer sharing across the three repositories. Pin the exact digests needed by serving revisions, tagged previews, scheduled jobs, and agreed rollbacks before a cleanup-policy change. Compare candidate removals and expected reclaimed bytes in a dry run and review the actual savings before approving deletion. [Cleanup policy dry runs](https://docs.cloud.google.com/artifact-registry/docs/repositories/cleanup-policy)

The reduction in Cloud Build source upload size applies to future build inputs. Existing image versions and their stored layers remain in the registry.

## Production calendar cutover

Use the [Sunday dev test](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-20-sunday-test-plan) and the [production cutover checklist](./GameLens_Pregame_Calendar_Plan.md#production-cutover). After separate production approval, verify a real production snapshot from signed morning ingestion through the production queue and capture job before pausing `gamelens-pregame-window`. Review whether the private rehearsal service is still needed after the cutover.
