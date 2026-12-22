"""Read-only reconstruction of the December 20 NYJ-ARI report gap."""

import hashlib
import json
from collections import Counter
from pathlib import Path

from google.cloud import bigquery

from ops.claim_health import report
from ops.claim_health.backfill_historical import history_inputs, reconstruct
from ops.claim_health.grade_observed import (
    REVIEWED_RECONSTRUCTION_GAME,
    action,
    prepare,
    replay_reconstructed_game,
    stored_games,
)
from queries.gamelens_snapshot_queries import BigQuerySingleGameEvidenceLoader, _header_from_row
from runtime_config import gamelens_table, load_runtime_config
from services import game_service


def preview(client):
    gid = REVIEWED_RECONSTRUCTION_GAME
    schedule = report.select(client, f"""
        SELECT gameID, gameDate, gameTime, gameStatus, season, gameWeek, seasonType,
               teamIDAway, away, teamIDHome, home, espnLink
        FROM `{report.PROJECT}.League.schedule`
        WHERE gameID=@game AND CAST(gameDate AS DATE)=DATE '2026-12-20'
          AND CAST(season AS STRING)='2026' AND gameStatus IN ('Final','Final/OT')
          AND away='NYJ' AND home='ARI' AND LOWER(TRIM(seasonType))='regular season'
    """, [bigquery.ScalarQueryParameter("game", "STRING", gid)])
    report.require(len(schedule) == 1, "Expected one final Jets-Cardinals schedule row")
    raw = schedule[0]
    game = dict(game_id=gid, season="2026", game_date=str(raw["gameDate"]),
                game_week=raw["gameWeek"], season_type=raw["seasonType"],
                game_status=raw["gameStatus"], away=raw["away"], home=raw["home"])
    facts, scores, captures = report.final_inputs(client, [game], "2026", environment="production")
    report.require(not captures[gid], "A pre-kickoff capture exists. Review it before reconstruction.")
    schema = report.report_schema()
    table = gamelens_table(report.PROJECT, "production", "claim_health_games")
    saved = stored_games(client, [gid], table=table)
    gap, status = prepare(game, facts[gid], scores[gid], [])
    report.require(
        status == "missing_snapshot" and action(gap, saved, schema) == "verified",
        "Expected the verified production report gap and complete postgame inputs",
    )
    header = _header_from_row(raw)
    metrics, ranks = history_inputs(client, [game], {gid: header}, "2026")
    config = load_runtime_config(dict(
        GAMELENS_ENVIRONMENT="dev", GAMELENS_RUN_MODE="controlled_replay",
        GAMELENS_ACTIVE_SEASON="2026", GAMELENS_REPLAY_DATE="2026-12-20",
        GAMELENS_LEAGUE_DATASET="League_dev", GAMELENS_SCORES_DATASET="Scores_dev",
        GAMELENS_ANALYTICS_DATASET="Analytics_dev", GCS_BUCKET_NAME="nfl-stream-406420-gamelens-dev-raw"))
    loader = BigQuerySingleGameEvidenceLoader(client=client, runtime_config=config, evidence_source="production")
    payload, lineage = reconstruct(game, header, metrics[gid], ranks[gid], loader)
    report.require(payload is not None, "Missing dated pregame inputs")
    builder = Path(game_service.__file__).read_bytes().replace(b"\r\n", b"\n")
    lineage["builder_source_sha256"] = hashlib.sha256(builder).hexdigest()
    candidate = report.game_row(game, payload, lineage, "reconstructed", facts[gid], scores[gid])
    return replay_reconstructed_game(game, facts[gid], scores[gid], [candidate], schema)


if __name__ == "__main__":
    row = preview(bigquery.Client(project=report.PROJECT))
    print(json.dumps({
        "game_id": row["game_id"], "evidence": row["evidence"],
        "predicted_team": row["predicted_team"], "model_result": row["model_result"],
        "final": [row["final_away_total"], row["final_home_total"]],
        "claims": len(row["claims"]),
        "outcomes": dict(Counter(claim["validation_result"] for claim in row["claims"])),
        "payload_sha256": row["payload_sha256"],
        "lineage": json.loads(row["lineage_json"]),
    }, sort_keys=True))
