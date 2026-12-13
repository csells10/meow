"""GameLens historical Claim Health backfill. Run from the meow checkout in the nfl environment.

python historical_claim_health.py                   # check PIT-CLE and CAR-TB
python historical_claim_health.py --all             # preview all finals through 2026-12-06
python historical_claim_health.py --all --write-dev # publish and verify the same cohort
python historical_claim_health.py --season 2025 --all
"""
import argparse
import hashlib
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

# Also allow a downloaded copy to run from a terminal opened at the repository root.
sys.path.insert(0, str(Path.cwd()))
from agg.gamelens_training.build_claim_training_examples import extract_claim_rows, extract_payload_context
from agg.gamelens_training.update_claim_training_validation import GAME_PROFILE_GROUP_MAP, build_actual_index, validate_training_row
from analytics.metric_registry import CORE_AREAS, METRIC_REGISTRY
from runtime_config import DEFAULT_PROJECT_ID, gamelens_table
from services.gamelens_pregame_contract import canonical_payload_json, payload_sha256, require_eligible_pregame_payload

PROJECT = DEFAULT_PROJECT_ID
TABLE = gamelens_table(PROJECT, "dev", "claim_health_games")
CUTOFF = date(2026, 12, 6)
PIT = "20261001_PIT@CLE"
CAR = "20261130_CAR@TB"
PIT_HASH = "f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b"
CAR_KEYS = "400e6682f23857c618f78c15657513bac1329be9cae8780b37def15fa282aff7"
PIT_KEYS = "6904ef4b2d3721370c91e1016373a04cffebf2b8f15ccd350dd466be595a0004"
COHORT_HASH = "47d3c814a86c1e05c1419cd497bfe90c63700c9785213932d214cbda4473f2b6"
GAME_FIELDS = "game_id season game_date game_week season_type game_status away home".split()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def group(rows, field):
    groups = defaultdict(list)
    for row in rows:
        groups[row[field]].append(row)
    return groups


def select(client, sql, params):
    from google.cloud import bigquery as bq
    cfg = bq.QueryJobConfig(query_parameters=params, use_query_cache=False)
    return [dict(row) for row in client.query(sql, job_config=cfg).result()]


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


def final_inputs(client, games, season, *, environment="dev"):
    from google.cloud import bigquery as bq
    params = [bq.ArrayQueryParameter("ids", "STRING", [g["game_id"] for g in games])]
    facts = select(client, f"""SELECT * FROM `{PROJECT}.Analytics.game_team_metric_facts_{season}`
        WHERE game_id IN UNNEST(@ids) AND value IS NOT NULL AND comparison_direction IN ('higher','lower')""", params)
    scores = select(client, f"""SELECT DISTINCT gameID AS game_id, team_type, awayPts, homePts
        FROM `{PROJECT}.Scores.scores` WHERE gameID IN UNNEST(@ids)""", params)
    snapshot_table = gamelens_table(PROJECT, environment, "pregame_snapshots")
    snaps = select(client, f"""SELECT game_id, capture_id, learning_run_id, model_version, ruleset_version,
        captured_at, scheduled_kickoff, payload_sha256, TO_JSON_STRING(response_payload) AS raw
        FROM `{snapshot_table}`
        WHERE game_id IN UNNEST(@ids) AND captured_at < scheduled_kickoff""", params)
    return group(facts, "game_id"), group(scores, "game_id"), group(snaps, "game_id")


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


def observed(game, snaps):
    require(len(snaps) == 1, "ambiguous pregame captures")
    snap = snaps[0]
    payload = json.loads(snap["raw"])
    if isinstance(payload, str):
        payload = json.loads(payload)
    require(payload_sha256(payload) == snap["payload_sha256"], "snapshot hash mismatch")
    require_eligible_pregame_payload(payload=payload, game_id=game["game_id"],
        captured_at=snap["captured_at"], scheduled_kickoff=snap["scheduled_kickoff"])
    return payload, {k: v for k, v in snap.items() if k not in ("raw", "game_id")}

def resolved_area(row):
    if row["core_area"] in CORE_AREAS:
        return row["core_area"], "payload"
    area = METRIC_REGISTRY.get(row["metric"], {}).get("core_area")
    if area in CORE_AREAS:
        return area, "registry"
    if row["claim_type"] == "game_profile":
        groups = GAME_PROFILE_GROUP_MAP.get(row["claim_name"].lower(), [])
        areas = {v for k, v in groups if k == "core_area"}
        if len(areas) == 1:
            return areas.pop(), "profile_map"
    return "Unclassified", "unclassified"


def check_reference(game):
    gid = game["game_id"]
    require(game["status"] == "graded" and game["fact_rows"] == 94, f"{gid} reference is incomplete")
    keys = sorted(r["claim_key"] for r in game["claims"])
    key_hash = hashlib.sha256("\n".join(keys).encode()).hexdigest()
    if gid == PIT:
        expected = ("observed", PIT_KEYS, {"validated":11, "not_validated":6, "actual_neutral_or_mixed":8}, "no pick")
        require(game["payload_sha256"] == PIT_HASH, "PIT snapshot changed")
        from preview_pit_cle_grades import check_reference as verify_pit_grades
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


CLAIM_TEXT = "claim_key claim_type claim_text metric category claimed_team claimed_side source_field_path source_core_area core_area area_source validation_result actual_team actual_side actual_gap_bucket".split()
GRADE_FIELDS = "validation_result validated_flag elevated_deserved_flag actual_team actual_side actual_gap actual_gap_bucket".split()


def game_row(game, payload, lineage, evidence, facts, scores):
    gid = game["game_id"]
    teams = {("away", game["away"]), ("home", game["home"])}
    require(all(f["game_id"] == gid and (f["team_type"], f["team_abv"]) in teams and f["metric"]
                for f in facts), f"{gid}: unexpected fact identity")
    require(len(facts) == len({(f["team_type"], f["metric"]) for f in facts}),
            f"{gid}: duplicate metric facts")
    both = {f["team_type"] for f in facts} == {"home", "away"}
    index = build_actual_index(facts) if both else {}
    points = {}
    for side in ("away", "home"):
        field = side + "Pts"
        values = {int(r[field]) for r in scores if r["team_type"] == side and r[field] is not None}
        require(len(values) <= 1, f"{gid}: conflicting {side} scores")
        if values:
            points[side] = values.pop()
    away, home = points.get("away"), points.get("home")
    winner = None
    margin = None
    if len(points) == 2:
        margin = abs(away - home)
        winner = "TIE" if away == home else game["away" if away > home else "home"]
    record = dict(game, evidence=evidence, status="missing_pregame_inputs", claims=[], fact_rows=len(facts),
                  both_teams_have_facts=both, final_away_total=away, final_home_total=home,
                  final_margin_abs=margin, actual_winner=winner, grading_version="historical_v1",
                  lineage_json=json.dumps(lineage, default=str, sort_keys=True))
    if payload is None:
        return record
    raw = canonical_payload_json(payload)
    ctx = extract_payload_context(payload, Path(gid), Path(evidence), "historical", lineage.get("model_version"))
    require((ctx["game_id"], ctx["season"], ctx["game_week"], str(ctx["game_date"]), ctx["away_team"], ctx["home_team"]) ==
            (gid, game["season"], game["game_week"], game["game_date"], game["away"], game["home"]),
            f"{gid}: payload and schedule disagree")
    lean = payload["matchup_lean"]
    side = lean["target_side"]
    if side is None:
        require(lean["target_team"] == "None", f"{gid}: ambiguous no-pick")
        predicted = None
    else:
        require(side in {"away", "home"} and ctx["predicted_team"] == game[side], f"{gid}: ambiguous pick")
        predicted = game[side]
    result = "awaiting_score"
    if winner:
        if winner == "TIE":
            result = "no decision"
        elif predicted is None:
            result = "no pick"
        else:
            result = "correct" if predicted == winner else "incorrect"
    claims = []
    for row in extract_claim_rows(payload, ctx, 3):
        grade = validate_training_row(row, index, abs_tol=0.0001, pct_tol=0.02)
        claim = {k: row[k] for k in ("claim_key", "claim_type", "claim_text", "metric", "category",
                                      "claimed_team", "claimed_side", "source_field_path")}
        area, method = resolved_area(row)
        claim.update(source_core_area=row["core_area"], core_area=area, area_source=method)
        claim.update({k: grade[k] for k in GRADE_FIELDS})
        claims.append(claim)
    require(len(claims) == len({c["claim_key"] for c in claims}), f"{gid}: duplicate claims")
    record.update(claims=sorted(claims, key=lambda c: c["claim_key"]),
                  status="graded" if claims and both else "awaiting_facts" if claims else "no_claims",
                  payload_json=raw, payload_sha256=hashlib.sha256(raw.encode()).hexdigest(),
                  profile_type=ctx["profile_type"], profile_strength=ctx["profile_strength_label"],
                  outcome_confidence=ctx["outcome_confidence_label"], core_gap=ctx["core_gap"],
                  signal_gap=ctx["signal_gap"], predicted_team=predicted, model_result=result)
    return record


def report_schema():
    from google.cloud.bigquery import SchemaField as Field
    claim = [Field(k, "STRING") for k in CLAIM_TEXT] + [
        Field("validated_flag", "BOOLEAN"), Field("elevated_deserved_flag", "BOOLEAN"), Field("actual_gap", "FLOAT")]
    names = "evidence status actual_winner grading_version lineage_json payload_json payload_sha256 profile_type profile_strength outcome_confidence predicted_team model_result".split()
    counts = "fact_rows final_away_total final_home_total final_margin_abs signal_gap".split()
    return ([Field(k, "DATE" if k == "game_date" else "STRING", mode="REQUIRED") for k in GAME_FIELDS]
            + [Field(k, "STRING") for k in names] + [Field(k, "INTEGER") for k in counts]
            + [Field("both_teams_have_facts", "BOOLEAN"), Field("core_gap", "FLOAT"),
               Field("claims", "RECORD", mode="REPEATED", fields=claim)])


def verify_rows(expected, stored, schema):
    """Compare every game, nullable field, preserved payload and nested claim after loading."""
    wanted = {r["game_id"]: r for r in expected}
    require(len(expected) == len(wanted) == len(stored) and set(wanted) == {r["game_id"] for r in stored},
            f"Cohort mismatch: expected {len(expected)} games, found {len(stored)} stored rows")
    for row in stored:
        original = wanted[row["game_id"]]
        for field in schema:
            value = row.get(field.name)
            if field.name == "game_date":
                value = str(value)
            require(value == original.get(field.name), f"{row['game_id']}: stored {field.name} differs")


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


def add_claim_health_target_args(parser):
    parser.add_argument("--environment", choices=("dev", "production"), default="dev")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="Write to the selected environment")
    mode.add_argument("--write-dev", action="store_true", help="Write to development only")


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
