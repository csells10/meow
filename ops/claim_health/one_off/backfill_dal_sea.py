"""One historical supplement to the frozen Dec 6 batch. Preview unless --write-dev."""
import argparse
import hashlib
from collections import Counter
from pathlib import Path

from google.cloud import bigquery
from ops.claim_health import report as h
from ops.claim_health.backfill_historical import history_inputs, reconstruct
from ops.claim_health.grade_observed import stored_games, write_game
from queries.gamelens_snapshot_queries import BigQuerySingleGameEvidenceLoader, _header_from_row
from runtime_config import load_runtime_config
from services import game_service

GID = "20261207_DAL@SEA"
HASH = "94b267ed11820d6b932405ce127486eb262ac78048ce6d796347b96c3a22b6ba"


def validate(row):
    grades = Counter(c["validation_result"] for c in row["claims"])
    h.require(row["game_id"] == GID and row["evidence"] == "reconstructed"
              and row["status"] == "graded" and row["both_teams_have_facts"]
              and row["payload_sha256"] == HASH, "Unexpected identity, evidence or payload")
    h.require((row["predicted_team"], row["actual_winner"], row["model_result"])
              == ("DAL", "SEA", "incorrect"), "Pick or winner changed")
    h.require(grades == {"validated": 6, "not_validated": 23, "actual_neutral_or_mixed": 3},
              "Grades changed since preview")
    return grades


def build(client):
    rows = h.select(client, f"""
        SELECT gameID, gameDate, gameTime, gameStatus, season, gameWeek, seasonType,
               teamIDAway, away, teamIDHome, home, espnLink
        FROM `{h.PROJECT}.League.schedule`
        WHERE gameID = '{GID}' AND gameStatus IN ('Final','Final/OT')
          AND CAST(gameDate AS DATE) = DATE '2026-12-07' AND CAST(season AS STRING)='2026'
          AND away='DAL' AND home='SEA' AND LOWER(TRIM(seasonType))='regular season'
    """, [])
    h.require(len(rows) == 1, "Expected one final DAL at SEA")
    r = rows[0]
    game = dict(game_id=GID, season="2026", game_date=str(r["gameDate"]),
                game_week=r["gameWeek"], season_type=r["seasonType"],
                game_status=r["gameStatus"], away=r["away"], home=r["home"])
    facts, scores, snaps = h.final_inputs(client, [game], "2026")
    h.require(not snaps[GID], "Found a pregame capture. Review before proceeding.")
    header = _header_from_row(r)
    metrics, ranks = history_inputs(client, [game], {GID: header}, "2026")
    config = load_runtime_config(dict(
        GAMELENS_ENVIRONMENT="dev", GAMELENS_RUN_MODE="controlled_replay",
        GAMELENS_ACTIVE_SEASON="2026", GAMELENS_REPLAY_DATE="2026-12-07",
        GAMELENS_LEAGUE_DATASET="League_dev", GAMELENS_SCORES_DATASET="Scores_dev",
        GAMELENS_ANALYTICS_DATASET="Analytics_dev", GCS_BUCKET_NAME="nfl-stream-406420-gamelens-dev-raw"))
    loader = BigQuerySingleGameEvidenceLoader(client=client, runtime_config=config, evidence_source="production")
    payload, lineage = reconstruct(game, header, metrics[GID], ranks[GID], loader)
    h.require(payload is not None, "Missing historical inputs")
    data = Path(game_service.__file__).read_bytes().replace(b"\r\n", b"\n")
    lineage["builder_source_sha256"] = hashlib.sha256(data).hexdigest()
    return h.game_row(game, payload, lineage, "reconstructed", facts[GID], scores[GID])


def run(client, write):
    h.require(h.TABLE == "nfl-stream-406420.GameLens_dev.claim_health_games", "Unexpected destination")
    row = build(client)
    grades = validate(row)
    print(GID, "reconstructed DAL pick, SEA won", dict(grades), row["payload_sha256"])
    schema = h.report_schema()
    saved = stored_games(client, [GID])
    if saved:
        h.verify_rows([row], saved, schema)
        print("Existing row verified. No write.")
        return
    if not write:
        print("Preview passed. Would insert one reconstructed game with 32 claims.")
        return
    write_game(client, row, "insert", schema, client.get_table(h.TABLE).location)
    h.verify_rows([row], stored_games(client, [GID]), schema)
    print("Verified one reconstructed game and all 32 claims by readback.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-dev", action="store_true")
    run(bigquery.Client(project=h.PROJECT), parser.parse_args().write_dev)
