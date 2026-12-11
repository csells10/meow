#!/usr/bin/env bash
# Run using bash from the main checkout. GCP operations require the operator's existing credentials.
set -euo pipefail
project=nfl-stream-406420
region=${REGION:-us-central1}
season=${NFL_SEASON:-2026}
job=${PREGAME_JOB:-gamelens-pregame-capture}
trigger=${PREGAME_TRIGGER:-gamelens-pregame-window}
lead=${PREGAME_LEAD_MINUTES:-60}
environment=${PREGAME_ENVIRONMENT:-dev}
cron=${PREGAME_CRON:-'*/15 * * * *'}
zone=America/New_York
here=$(cd "$(dirname "$0")" && pwd)
run_flags=(--project="$project" --region="$region")
schedule_flags=(--project="$project" --location="$region")
case "$environment" in
  dev|production) ;;
  *) echo "PREGAME_ENVIRONMENT must be dev or production." >&2; exit 2 ;;
esac
case "${1:-}" in
  status)
    gcloud scheduler jobs list "${schedule_flags[@]}" --format='table(name.basename(),state,schedule,timeZone,lastAttemptTime,status.code)'
    gcloud run jobs list "${run_flags[@]}" --format='table(metadata.name,status.latestCreatedExecution.name)'
    ;;
  check)
    : "${2:?supply away abbreviation}" "${3:?supply home abbreviation}" "${4:?supply local game date YYYY-MM-DD}"
    bq_command=(bq)
    if [[ "${OSTYPE:-}" == msys* ]] && command -v bq.cmd >/dev/null; then
      # Let the Windows SDK select its bundled Python for this command.
      bq_command=(env -u CLOUDSDK_PYTHON -u CLOUDSDK_BQ_PYTHON bq.cmd)
    fi
    snapshot_dataset=GameLens_dev
    if [[ "$environment" == production ]]; then snapshot_dataset=GameLens; fi
    sed "s/\.GameLens_dev\.pregame_snapshots\b/.${snapshot_dataset}.pregame_snapshots/" "$here/check_game.sql" |
    "${bq_command[@]}" query --project_id="$project" --location=US --use_legacy_sql=false --format=prettyjson \
      --parameter="away:STRING:$2" --parameter="home:STRING:$3" \
      --parameter="game_date:DATE:$4" --parameter="season:STRING:$season"
    ;;
  deploy)
    : "${PREGAME_IMAGE:?set a digest-pinned image built from the reviewed main commit}"
    : "${PREGAME_RUNTIME_SA:?set the Cloud Run job service account}"
    [[ "$PREGAME_IMAGE" == *"@sha256:"* ]] || { echo "Pin the image digest." >&2; exit 2; }
    model=${PREGAME_MODEL_VERSION:-${PREGAME_IMAGE##*@}}
    rules=${PREGAME_RULESET_VERSION:-learning_lite_ll3_v1}
    cohort=${PREGAME_LEARNING_RUN_ID:-gamelens_${season}_observed}
    settings="GAMELENS_ENVIRONMENT=$environment,GAMELENS_RUN_MODE=daily,GAMELENS_ACTIVE_SEASON=$season,GAMELENS_PROJECT_ID=$project"
    if [[ "$environment" == dev ]]; then
      settings+=",GAMELENS_LEAGUE_DATASET=League_dev,GAMELENS_SCORES_DATASET=Scores_dev,GAMELENS_ANALYTICS_DATASET=Analytics_dev,GCS_BUCKET_NAME=$project-gamelens-dev-raw"
    fi
    settings+=",PREGAME_MODEL_VERSION=$model,PREGAME_RULESET_VERSION=$rules,PREGAME_LEARNING_RUN_ID=$cohort,PREGAME_LEAD_MINUTES=$lead"
    gcloud run jobs deploy "$job" "${run_flags[@]}" --image="$PREGAME_IMAGE" \
      --command=python --args=run_pregame_window.py,--write --set-env-vars="$settings" \
      --service-account="$PREGAME_RUNTIME_SA" --tasks=1 --parallelism=1 --task-timeout=20m --max-retries=1
    ;;
  preview)
    : "${2:?supply the stored game ID from check}"
    gcloud run jobs execute "$job" "${run_flags[@]}" --args="run_pregame_window.py,--preview-game,$2" --wait
    ;;
  enable)
    : "${PREGAME_INVOKER_SA:?set Scheduler OAuth service account with run.jobs.run on the job}"
    uri="https://run.googleapis.com/v2/projects/$project/locations/$region/jobs/$job:run"
    existing=$(gcloud scheduler jobs list "${schedule_flags[@]}" --format='value(name.basename())')
    verb=create
    if grep -Fxq "$trigger" <<< "$existing"; then verb=update; fi
    gcloud scheduler jobs "$verb" http "$trigger" "${schedule_flags[@]}" --schedule="$cron" \
      --time-zone="$zone" --uri="$uri" --http-method=POST --message-body='{}' \
      --oauth-service-account-email="$PREGAME_INVOKER_SA"
    state=$(gcloud scheduler jobs describe "$trigger" "${schedule_flags[@]}" --format='value(state)')
    if [[ "$state" == PAUSED ]]; then gcloud scheduler jobs resume "$trigger" "${schedule_flags[@]}"; fi
    gcloud scheduler jobs describe "$trigger" "${schedule_flags[@]}" --format='table(name.basename(),state,schedule,timeZone,httpTarget.uri)'
    ;;
  pause)
    gcloud scheduler jobs pause "$trigger" "${schedule_flags[@]}"
    ;;
  *) echo "Usage: bash ops/claim_health/control.sh {status|check AWAY HOME DATE|deploy|preview GAME_ID|enable|pause}" >&2; exit 2 ;;
esac
