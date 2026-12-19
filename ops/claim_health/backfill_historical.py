"""Backfill the reviewed Claim Health historical cohort through December 6, 2026.

Run from the repository root in the NFL Python environment.

python -m ops.claim_health.backfill_historical                   # check PIT-CLE and CAR-TB
python -m ops.claim_health.backfill_historical --all             # preview the full cohort
python -m ops.claim_health.backfill_historical --all --write-dev # publish and verify in dev
python -m ops.claim_health.backfill_historical --season 2025 --all
"""

import argparse
import hashlib
import json
import re
from collections import Counter
from datetime import date
from pathlib import Path

from ops.claim_health.report import (
    GAME_FIELDS,
    GRADE_FIELDS,
    PROJECT,
    add_claim_health_target_args,
    final_inputs,
    game_row,
    group,
    observed,
    report_schema,
    require,
    select,
    verify_rows,
)
from runtime_config import gamelens_table

CUTOFF = date(2026, 12, 6)
PIT = "20261001_PIT@CLE"
CAR = "20261130_CAR@TB"
PIT_HASH = "f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b"
CAR_KEYS = "400e6682f23857c618f78c15657513bac1329be9cae8780b37def15fa282aff7"
PIT_KEYS = "6904ef4b2d3721370c91e1016373a04cffebf2b8f15ccd350dd466be595a0004"
COHORT_HASH = "47d3c814a86c1e05c1419cd497bfe90c63700c9785213932d214cbda4473f2b6"


def cohort(games, season):
    require(games and len(games) == len({g["game_id"] for g in games}), "Empty or duplicate schedule")
    require(all(g["season"] == season and date.fromisoformat(g["game_date"]) <= CUTOFF
                and g["game_status"] in {"Final", "Final/OT"}
                and g["season_type"].casefold() in {"regular season", "postseason"}
                for g in games), "Out-of-scope schedule row")
    if season == "2026":
        rows = sorted(({k: g[k] for k in GAME_FIELDS} for g in games), key=lambda g: g["game_id"])
        raw = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
        require(len(rows) == 192 and hashlib.sha256(raw).hexdigest() == COHORT_HASH,
                "Schedule differs from the reviewed 192-game manifest")


def read_schedule(client, season):
    from google.cloud import bigquery as bq
    rows = select(client, f"""
        SELECT gameID, gameDate, gameTime, gameStatus, season, gameWeek, seasonType,
               teamIDAway, away, teamIDHome, home, espnLink
        FROM `{PROJECT}.League.schedule`
        WHERE CAST(season AS STRING)=@season AND gameStatus IN ('Final','Final/OT')
          AND LOWER(TRIM(seasonType)) IN ('regular season','postseason') AND CAST(gameDate AS DATE)<=@cutoff
        ORDER BY gameDate, gameID""", [bq.ScalarQueryParameter("season", "STRING", season),
                                      bq.ScalarQueryParameter("cutoff", "DATE", CUTOFF)])
    games = [dict(game_id=r["gameID"], season=str(r["season"]), game_date=str(r["gameDate"]),
                  game_week=r["gameWeek"], season_type=r["seasonType"], game_status=r["gameStatus"],
                  away=r["away"], home=r["home"]) for r in rows]
    cohort(games, season)
    return games, {r["gameID"]: r for r in rows}


def history_inputs(client, games, headers, season):
    from google.cloud import bigquery as bq
    from queries.gamelens_snapshot_queries import _select_window_type
    teams = []
    for game in games:
        header = headers[game["game_id"]]
        for side in ("away", "home"):
            team = header[side + "_team"]["id"]
            require(team is not None, f"Missing {side} team ID for {game['game_id']}")
            teams.append(dict(gid=game["game_id"], team=str(team), day=game["game_date"],
                              window=_select_window_type(header)))
    scope = """WITH teams AS (
        SELECT JSON_VALUE(j,'$.gid') gid, JSON_VALUE(j,'$.team') team,
               CAST(JSON_VALUE(j,'$.day') AS DATE) day, JSON_VALUE(j,'$.window') win
        FROM UNNEST(JSON_QUERY_ARRAY(@teams)) j)"""
    params = [bq.ScalarQueryParameter("teams", "STRING", json.dumps(teams)),
              bq.ScalarQueryParameter("season", "STRING", season)]
    metrics = select(client, scope + f"""
        SELECT DISTINCT t.gid, m.team_id, m.team_abv, m.metric, m.category, m.core_area, m.value, m.data_date
        FROM teams t JOIN `{PROJECT}.Analytics.team_metrics_windowed_{season}` m
          ON m.team_id=t.team AND m.window_type=t.win AND m.data_date<t.day
        WHERE CAST(m.season AS STRING)=@season
        QUALIFY DENSE_RANK() OVER(PARTITION BY t.gid,m.team_id,m.category,m.metric ORDER BY m.data_date DESC)=1
        ORDER BY gid, team_id, category, metric""", params)
    ranks = select(client, scope + f""",
        dates AS (SELECT DISTINCT as_of_date,window_type FROM
                  `{PROJECT}.Analytics.team_metric_rankings_{season}`),
        snapshots AS (SELECT t.gid, t.win, MAX(d.as_of_date) AS ranking_date
                      FROM teams t JOIN dates d ON d.window_type=t.win AND d.as_of_date<t.day
                      GROUP BY t.gid,t.win)
        SELECT t.gid, r.* FROM teams t JOIN snapshots s ON s.gid=t.gid AND s.win=t.win
        JOIN `{PROJECT}.Analytics.team_metric_rankings_{season}` r
          ON r.team_id=t.team AND r.window_type=t.win AND r.as_of_date=s.ranking_date AND CAST(r.season AS STRING)=@season
        ORDER BY t.gid,r.core_area,r.category,r.metric,r.team_id""", params)
    return group(metrics, "gid"), group(ranks, "gid")

def reconstruct(game, header, metrics, ranks, loader):
    from queries.gamelens_snapshot_queries import _select_window_type
    from services.game_service import GameDetailsEvidence, get_pregame_game_details
    window = _select_window_type(header)
    require(len(metrics) == len({(r["team_id"], r["category"], r["metric"]) for r in metrics}),
            "conflicting latest metric rows")
    require(len(ranks) == len({(r["team_id"], r["metric"]) for r in ranks}), "duplicate ranking rows")
    require(all(not r.get("source_data_date") or str(r["source_data_date"]) < game["game_date"] for r in ranks),
            "ranking includes a source date on or after game day")
    away, home = loader._build_metrics(metrics, header=header, window_type=window)
    if not (any(v["value"] is not None for v in away.values()) and
            any(v["value"] is not None for v in home.values())):
        return None, dict(window=window, reason="missing dated metrics for one or both teams")
    ar, hr, context = loader._build_rankings(ranks, header=header, window_type=window, game_id=game["game_id"])
    evidence = GameDetailsEvidence(header=dict(header, game_status="Scheduled"), away_metrics=away, home_metrics=home, away_rankings=ar,
                                   home_rankings=hr, ranking_context=context, final_score=None)
    payload = get_pregame_game_details(game["game_id"], evidence=evidence)
    return payload, dict(window=window, metric_max_date=max(str(r["data_date"]) for r in metrics),
                         ranking_as_of=context.get("as_of_date"), teams_with_rankings=int(bool(ar))+int(bool(hr)),
                         selection="dated inputs before game day, read at replay time")


def check_reference(game):
    gid = game["game_id"]
    require(game["status"] == "graded" and game["fact_rows"] == 94, f"{gid} reference is incomplete")
    keys = sorted(r["claim_key"] for r in game["claims"])
    key_hash = hashlib.sha256("\n".join(keys).encode()).hexdigest()
    if gid == PIT:
        expected = ("observed", PIT_KEYS, {"validated":11, "not_validated":6, "actual_neutral_or_mixed":8}, "no pick")
        require(game["payload_sha256"] == PIT_HASH, "PIT snapshot changed")
        from ops.claim_health.one_off.preview_pit_cle_grades import check_reference as verify_pit_grades
        verify_pit_grades([{"claim_key": c["claim_key"], "expected": {k: c[k] for k in GRADE_FIELDS}}
                           for c in game["claims"]])
    else:
        expected = ("reconstructed", CAR_KEYS, {"validated":20, "not_validated":12}, "incorrect")
        require((game["predicted_team"], game["actual_winner"], game["final_away_total"], game["final_home_total"]) ==
                ("TB", "CAR", 38, 20), "CAR-TB pick or final score changed")
        areas = Counter((c["core_area"], c["validation_result"]) for c in game["claims"])
        require(areas == {("Scoring Efficiency", "validated"): 12, ("Offensive Output", "validated"): 8,
                         ("Offensive Output", "not_validated"): 1, ("Defensive Control", "not_validated"): 5,
                         ("Disruption and Turnovers", "not_validated"): 6}, "CAR area grades differ")
    actual = (game["evidence"], key_hash, dict(Counter(r["validation_result"] for r in game["claims"])), game["model_result"])
    require(actual == expected, f"{gid} reference mismatch: {actual}")


def publish(client, season, rows, *, environment="dev"):
    from google.api_core.exceptions import Conflict, NotFound
    from google.cloud import bigquery as bq
    schema = report_schema()
    table_id = gamelens_table(PROJECT, environment, "claim_health_games")
    target = bq.Table(table_id, schema=schema)
    target.clustering_fields = ["season", "game_id"]
    table = client.create_table(target, exists_ok=True)
    # Compare logical types, including aliases from BigQuery clients.
    def layout(fields):
        synonyms = {"BOOL": "BOOLEAN", "INT64": "INTEGER", "FLOAT64": "FLOAT"}
        return [(f.name, synonyms.get(f.field_type, f.field_type), f.mode, layout(f.fields)) for f in fields]
    require(layout(schema) == layout(table.schema), f"Unexpected schema in {table_id}")
    params = [bq.ScalarQueryParameter("season", "STRING", season), bq.ScalarQueryParameter("cutoff", "DATE", CUTOFF)]
    def readback():
        return select(client, f"SELECT * FROM `{table_id}` WHERE season=@season AND game_date<=@cutoff", params)
    saved = readback()
    if saved:
        verify_rows(rows, saved, schema)
        print(f"Verified {len(rows)} previously stored games in {table_id}. Inserted 0.")
        return
    config = bq.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND", create_disposition="CREATE_NEVER")
    # All concurrent writers of this historical season converge on one atomic load job.
    # Only a definitively failed load can advance to the next deterministic retry ID.
    attempt = 0
    while True:
        namespace = "claim_health_historical" if environment == "dev" else "claim_health_historical_production"
        job_id = f"{namespace}_{season}_through_20261206_{attempt}"
        try:
            job = client.get_job(job_id, location=table.location)
        except NotFound:
            try:
                job = client.load_table_from_json(rows, table_id, job_id=job_id, location=table.location, job_config=config)
            except Conflict:
                job = client.get_job(job_id, location=table.location)
            job.result()
            break
        if job.state == "DONE" and job.error_result:
            attempt += 1
            continue
        job.result()
        break
    verify_rows(rows, readback(), schema)
    print(f"Verified {len(rows)} stored games and {sum(len(r['claims']) for r in rows)} claim rows in {table_id}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", default="2026")
    parser.add_argument("--all", action="store_true", help="Process the full historical season scope")
    add_claim_health_target_args(parser)
    args = parser.parse_args()
    if args.write_dev and args.environment != "dev":
        parser.error("--write-dev requires --environment dev")
    write = args.write or args.write_dev
    if not re.fullmatch(r"20[0-9]{2}", args.season) or args.season > "2026":
        parser.error("--season must be a historical four-digit season through 2026")
    if not args.all and (write or args.season != "2026"):
        parser.error("--all is required for publication or an earlier season")

    from google.cloud import bigquery
    from queries.gamelens_snapshot_queries import BigQuerySingleGameEvidenceLoader, _header_from_row
    from runtime_config import load_runtime_config
    client = bigquery.Client(project=PROJECT)
    games, schedule = read_schedule(client, args.season)
    if not args.all:
        games = [g for g in games if g["game_id"] in {PIT, CAR}]
    facts, scores, snaps = final_inputs(client, games, args.season, environment=args.environment)
    replay = [g for g in games if not snaps[g["game_id"]]]
    headers = {g["game_id"]: _header_from_row(schedule[g["game_id"]]) for g in replay}
    if replay:
        from services import game_service
        builder_bytes = Path(game_service.__file__).read_bytes().replace(b"\r\n", b"\n")
        builder_sha = hashlib.sha256(builder_bytes).hexdigest()
        metrics, ranks = history_inputs(client, replay, headers, args.season)
        config = load_runtime_config(dict(GAMELENS_ENVIRONMENT="dev", GAMELENS_RUN_MODE="controlled_replay",
            GAMELENS_ACTIVE_SEASON=args.season, GAMELENS_REPLAY_DATE=CUTOFF.isoformat(), GAMELENS_LEAGUE_DATASET="League_dev", GAMELENS_SCORES_DATASET="Scores_dev",
            GAMELENS_ANALYTICS_DATASET="Analytics_dev", GCS_BUCKET_NAME="nfl-stream-406420-gamelens-dev-raw"))
        loader = BigQuerySingleGameEvidenceLoader(client=client, runtime_config=config, evidence_source="production")
    rows = []
    for game in games:
        gid = game["game_id"]
        if snaps[gid]:
            payload, lineage = observed(game, snaps[gid])
            source = "observed"
        else:
            payload, lineage = reconstruct(game, headers[gid], metrics[gid], ranks[gid], loader)
            lineage["builder_source_sha256"] = builder_sha
            source = "reconstructed" if payload is not None else "unavailable"
        row = game_row(game, payload, lineage, source, facts[gid], scores[gid])
        if gid in {PIT, CAR}:
            check_reference(row)
            print(gid, source, dict(Counter(c["validation_result"] for c in row["claims"])), row["model_result"])
        rows.append(row)
    print(f"{len(rows)} games | {sum(len(r['claims']) for r in rows)} claims")
    print("Coverage:", dict(Counter((r["evidence"], r["status"]) for r in rows)))
    for r in rows:
        if r["status"] != "graded" or r["actual_winner"] is None:
            print(r["game_id"], r["status"], "score available:", r["actual_winner"] is not None)
    if write:
        require(any(r["status"] == "graded" for r in rows), "No games could be graded")
        require(all(r["both_teams_have_facts"] and r["actual_winner"] is not None for r in rows),
                "Missing postgame facts or scores. Resolve before publishing this historical cohort.")
        publish(client, args.season, rows, environment=args.environment)
    else:
        print("Read-only preview complete.")


if __name__ == "__main__":
    main()
