# Pregame capture and final-game ingestion checks

Run from the repository root using Git Bash. The main service's existing
`Get-NFL-Schedule` trigger owns Schedule → Stats → Scores and the metric
pipeline. The new Scheduler target invokes a dedicated Cloud Run **job**.
The job reads production evidence. Set `PREGAME_ENVIRONMENT=production`
for `deploy` and `check` to target `nfl-stream-406420.GameLens.pregame_snapshots`.
The controller defaults to `GameLens_dev.pregame_snapshots`.

For the calendar-driven replacement and read-only preview, see the
[pregame calendar plan](../../documentation/learning_lite/GameLens_Pregame_Calendar_Plan.md).

## Current one-game grading check

The [December 14 test plan](../../documentation/learning_lite/Learning-Lite-Claim-Health-Handoff-2026-12-14.md#monday-test-plan) records Sunday's 13-game capture and the completed ATL–CLE production insert, stored-row comparison, no-op replay and signed-in Admin proof. This command rechecks that game's schedule, scored sides, raw stats, Facts and captures against the production destination.

```bash
PREGAME_ENVIRONMENT=production bash ops/claim_health/control.sh check ATL CLE 2026-12-13
```

The operator query checks presence. The plan's verification query also checks the inputs and saved row. The existing grader preview takes a full date range. ATL–CLE replay was a no-op. A date-wide production write has a wider scope and requires review and approval of every proposed change.

```bash
python future_claim_health.py --environment production --from-date 2026-12-13 --through 2026-12-13
```

## Historical December 7 and 10 checks

```bash
bash ops/claim_health/control.sh status
bash ops/claim_health/control.sh check DAL SEA 2026-12-07
bash ops/claim_health/control.sh check MIN NE 2026-12-10
```

For Monday, check the final status and two scored sides, two raw-stat sides
and two fact sides. These are presence checks. If any are missing, inspect
the existing ingestion execution for that game before replaying a whole run.
An empty pregame snapshot array on a final means there is no qualifying saved
snapshot in this table. Keep the final in coverage and label this evidence gap.
For Thursday expect a scheduled game with kickoff at 8:15 p.m. Eastern.
Use the game ID returned by the query for the dry-run.

## Configure and activate

Use the image digest built from the reviewed main commit, the job's runtime
service account, and the existing Scheduler invoker service account. The
runtime account needs BigQuery job creation, read access to production inputs
and write/read access to the selected snapshot table. The invoker
needs permission to run this Cloud Run job. Running a preview with argument
overrides requires the operator's Cloud Run execute-with-overrides permission.
The controls do not grant IAM roles or change service traffic.

```bash
export PREGAME_IMAGE='us-central1-docker.pkg.dev/nfl-stream-406420/meow-main/main@sha256:<image digest>'
export PREGAME_RUNTIME_SA='<runtime service account email>'
export PREGAME_INVOKER_SA='<Scheduler invoker service account email>'
bash ops/claim_health/control.sh deploy
bash ops/claim_health/control.sh preview '<stored Thursday game ID>'
bash ops/claim_health/control.sh enable
```

Confirm the preview execution logs show `dry_run`, the intended kickoff,
version and destination. Confirm the enabled trigger targets the new job.
The deployed production schedule verified on December 13 was `*/30 8-22 * * *`
in `America/New_York`, with a 60-minute lead window. The controller default
is `*/15 * * * *`. Check the live configuration before using the deployment commands.
Thursday's first planned attempt is 7:15 p.m. ET. A Scheduler dispatch
indicates the job was requested. Run `check MIN NE 2026-12-10` at 7:30 p.m.
ET and confirm one row, capture time before kickoff, hash, and versions.
If absent, inspect Cloud Run execution logs. During the window you can
execute the job manually with `gcloud run jobs execute gamelens-pregame-capture
--project=nfl-stream-406420 --region=us-central1 --wait` (one command).
Recheck the table. Pause future dispatches with `bash ops/claim_health/control.sh pause`.

`NFL_SEASON` selects the season. `PREGAME_MODEL_VERSION` defaults to the
exact image digest. Keep the season's `PREGAME_LEARNING_RUN_ID` stable across
image and rule revisions so retries recognize saved games. Redeploy the job
when promoting a new model and confirm its builder matches the serving model.
See the [December 13 production capture receipt](../../documentation/learning_lite/Learning-Lite-Claim-Health-Handoff-2026-12-14.md#sunday-capture-and-admin-read-back) for the first full Sunday slate.
