"""Discover scheduled NFL games in a moving pre-kickoff window and capture each once."""
import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

from google.cloud import bigquery

from queries.gamelens_snapshot_queries import BigQuerySingleGameEvidenceLoader
from runtime_config import load_runtime_config
from services.gamelens_snapshot_capture import SnapshotCaptureService
from services.gamelens_snapshot_storage import BigQuerySnapshotStorage


class ScheduledStorage(BigQuerySnapshotStorage):
    def already_saved(self, game_id, run_id):
        query = f"""SELECT capture_id FROM `{self.table_id}`
                    WHERE game_id=@game AND learning_run_id=@run"""
        params = [bigquery.ScalarQueryParameter("game", "STRING", game_id),
                  bigquery.ScalarQueryParameter("run", "STRING", run_id)]
        rows = list(self.client.query(query, job_config=bigquery.QueryJobConfig(query_parameters=params)).result())
        if len(rows) > 1:
            raise ValueError(f"Duplicate captures for {game_id}")
        if not rows:
            return False
        self._validate_saved_row(self.read_snapshot(rows[0]["capture_id"]))
        return True

    def _submit_insert(self, candidate):
        # Concurrent executions converge on one BigQuery job per game and cohort,
        # even if the schedule was edited. Retry only definitively failed jobs.
        from google.api_core.exceptions import Conflict, NotFound
        key = candidate["learning_run_id"] + ":" + candidate["game_id"]
        # Keep existing development retry IDs and isolate production jobs.
        namespace = "gamelens_capture_" if self.runtime_config.is_dev else "gamelens_capture_production_"
        prefix = namespace + hashlib.sha256(key.encode()).hexdigest()
        region = self.client.get_table(self.table_id).location
        sql = self._insert_if_absent_sql() + f"""
              AND CURRENT_TIMESTAMP() < @scheduled_kickoff
              AND NOT EXISTS (SELECT 1 FROM `{self.table_id}`
                              WHERE learning_run_id=@learning_run_id AND game_id=@game_id)"""
        attempt = 0
        while datetime.now(timezone.utc) < candidate["scheduled_kickoff"]:
            job_id = f"{prefix}_{attempt}"
            try:
                existing = self.client.get_job(job_id, location=region)
            except NotFound:
                try:
                    return self.client.query(sql, job_id=job_id, location=region,
                                             job_config=self._insert_job_config(candidate), job_retry=None)
                except Conflict:
                    existing = self.client.get_job(job_id, location=region)
            if existing.state != "DONE" or not existing.error_result:
                return existing
            attempt += 1
        raise ValueError("Kickoff passed before snapshot insertion")


def upcoming(client, project, season, minutes):
    sql = f"""SELECT DISTINCT gameID FROM `{project}.League.schedule`
              WHERE CAST(season AS STRING)=@season AND LOWER(TRIM(gameStatus))='scheduled'
                AND LOWER(TRIM(seasonType)) IN ('regular season', 'postseason')
                AND SAFE_CAST(gameTime_epoch AS TIMESTAMP) > CURRENT_TIMESTAMP()
                AND SAFE_CAST(gameTime_epoch AS TIMESTAMP) <=
                    TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL @minutes MINUTE)
              ORDER BY gameID"""
    params = [bigquery.ScalarQueryParameter("season", "STRING", season),
              bigquery.ScalarQueryParameter("minutes", "INT64", minutes)]
    return [r["gameID"] for r in client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).result()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Enable verified snapshot inserts")
    parser.add_argument("--preview-game", help="Dry-run one scheduled game outside the normal window")
    args = parser.parse_args()
    if args.preview_game and args.write:
        parser.error("--preview-game is read-only")
    config = load_runtime_config()
    if config.run_mode != "daily":
        parser.error("Scheduled capture requires daily mode")
    if not config.is_dev and os.environ.get("GAMELENS_ENVIRONMENT", "").strip().lower() != "production":
        parser.error("Set GAMELENS_ENVIRONMENT=production explicitly for production capture")
    minutes = int(os.environ.get("PREGAME_LEAD_MINUTES", "60"))
    if minutes <= 0:
        parser.error("PREGAME_LEAD_MINUTES must be positive")
    model = os.environ["PREGAME_MODEL_VERSION"]
    rules = os.environ["PREGAME_RULESET_VERSION"]
    run_id = os.environ["PREGAME_LEARNING_RUN_ID"]
    if not all(value.strip() for value in (model, rules, run_id)):
        parser.error("Model, ruleset and cohort must be configured")
    client = bigquery.Client(project=config.project_id)
    storage = ScheduledStorage(client=client, runtime_config=config)
    loader = BigQuerySingleGameEvidenceLoader(client=client, runtime_config=config, evidence_source="production")
    service = SnapshotCaptureService(runtime_config=config, evidence_loader=loader, storage=storage)
    games = [args.preview_game] if args.preview_game else upcoming(client, config.project_id, config.active_season, minutes)
    print(json.dumps({"due_games": games, "write": args.write}), flush=True)
    failed = False
    for game in games:
        try:
            if storage.already_saved(game, run_id):
                result = {"game_id": game, "status": "already_verified"}
            else:
                result = service.capture_one(game_id=game, learning_run_id=run_id, model_version=model,
                                             ruleset_version=rules, write=args.write)
            print(json.dumps(result, default=str), flush=True)
        except Exception as exc:
            print(json.dumps({"game_id": game, "error": str(exc)}), file=sys.stderr, flush=True)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
