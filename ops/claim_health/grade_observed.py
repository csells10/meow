"""Grade final games since December 8, 2026, using verified pre-kickoff captures.

From the meow repository:
    python -m ops.claim_health.grade_observed --through 2026-12-10
    python -m ops.claim_health.grade_observed --through 2026-12-10 --write-dev
    python -m ops.claim_health.grade_observed --through 2026-12-10 --environment production

Dates refer to the NFL schedule. By default every final since the historical
cutoff is rechecked, including games with late-arriving captures or final facts.
"""
import argparse
import hashlib
import json
import re
from collections import Counter
from datetime import date

from google.api_core.exceptions import Conflict, NotFound
from google.cloud import bigquery as bq

from ops.claim_health.report import (
    GAME_FIELDS, PROJECT, TABLE, add_claim_health_target_args, final_inputs, game_row, group,
    observed, report_schema, require, select, verify_rows,
)
from runtime_config import gamelens_table

# Dec 7 is handled separately by ops.claim_health.one_off.backfill_dal_sea.
START = date(2026, 12, 8)
VERSION = "captured_v1"
REVIEWED_RECONSTRUCTION_GAME = "20261220_NYJ@ARI"
REVIEWED_RECONSTRUCTION_HASH = "ae1b5840ae8157211398bc34fb34c0aea98f16b5e3b850d2235ef03f2d94cc32"
REVIEWED_RECONSTRUCTION_LINEAGE = {
    "builder_source_sha256": "95464f59d6321ba7f0f6b39bca72dd075daed19acca511843764ba58ffcd28bf",
    "metric_max_date": "2026-12-13",
    "ranking_as_of": "2026-12-19",
    "selection": "dated inputs before game day, read at replay time",
    "teams_with_rankings": 2,
    "window": "regular_season_to_date",
}


def schedule(client, start, through):
    require(START <= start <= through, f"Choose schedule dates on or after {START}")
    games = select(client, f"""
        SELECT DISTINCT gameID AS game_id, CAST(season AS STRING) AS season,
            CAST(CAST(gameDate AS DATE) AS STRING) AS game_date, gameWeek AS game_week,
            seasonType AS season_type, gameStatus AS game_status, away, home
        FROM `{PROJECT}.League.schedule`
        WHERE CAST(gameDate AS DATE) BETWEEN @start AND @through
          AND gameStatus IN ('Final','Final/OT')
          AND LOWER(TRIM(seasonType)) IN ('regular season','postseason')
        ORDER BY game_date, game_id""", [bq.ScalarQueryParameter("start", "DATE", start),
                                       bq.ScalarQueryParameter("through", "DATE", through)])
    require(len(games) == len({g["game_id"] for g in games}), "Conflicting schedule identities")
    for g in games:
        require(all(g[k] for k in GAME_FIELDS) and re.fullmatch(r"20[0-9]{2}", g["season"])
                and start <= date.fromisoformat(g["game_date"]) <= through, "Invalid schedule row")
    return games


def prepare(game, facts, scores, captures):
    payload, source, lineage = None, "unavailable", {"reason": "missing_snapshot"}
    if captures:
        payload, lineage = observed(game, captures)
        source = "observed"
    row = game_row(game, payload, lineage, source, facts, scores)
    row["grading_version"] = VERSION
    if not captures:
        row["status"] = "missing_snapshot"
    if row["actual_winner"] is None:
        return row, "awaiting_score"
    if not row["both_teams_have_facts"]:
        return row, "awaiting_facts"
    return row, row["status"]


def stored_games(client, ids, *, table=TABLE):
    return select(client, f"SELECT * FROM `{table}` WHERE game_id IN UNNEST(@ids)",
                  [bq.ArrayQueryParameter("ids", "STRING", ids)])


def replay_reconstructed_game(game, facts, scores, saved, schema):
    gid = game["game_id"]
    require(gid == REVIEWED_RECONSTRUCTION_GAME, f"{gid}: unreviewed reconstruction")
    require(len(saved) == 1, f"{gid}: duplicate destination rows")
    stored = saved[0]
    require(
        stored["evidence"] == "reconstructed"
        and stored["status"] == "graded"
        and stored["payload_sha256"] == REVIEWED_RECONSTRUCTION_HASH
        and isinstance(stored["payload_json"], str)
        and isinstance(stored["lineage_json"], str),
        f"{gid}: reconstructed report disagrees with review",
    )
    lineage = json.loads(stored["lineage_json"])
    require(lineage == REVIEWED_RECONSTRUCTION_LINEAGE, f"{gid}: reconstructed lineage changed")
    payload = json.loads(stored["payload_json"])
    row = game_row(game, payload, lineage, "reconstructed", facts, scores)
    require(row["status"] == "graded", f"{gid}: reconstructed report is no longer gradable")
    verify_rows([row], saved, schema)
    return row


def action(row, saved, schema):
    require(date.fromisoformat(row["game_date"]) >= START and row["grading_version"] == VERSION,
            "Outside prospective job scope")
    if not saved:
        return "insert"
    gid = row["game_id"]
    require(len(saved) == 1, f"{gid}: duplicate destination rows")
    current = saved[0]
    if current["status"] == "missing_snapshot" and row["evidence"] == "observed":
        # Promote only our own verified gap row, with the same schedule and postgame facts summary.
        gap = dict(row)
        for field in ("payload_sha256", "payload_json", "profile_type", "profile_strength",
                      "outcome_confidence", "core_gap", "signal_gap", "predicted_team", "model_result"):
            gap[field] = None
        gap.update(evidence="unavailable", status="missing_snapshot", claims=[],
                   lineage_json=json.dumps({"reason": "missing_snapshot"}, sort_keys=True))
        verify_rows([gap], saved, schema)
        return "fill_gap"
    verify_rows([row], [current], schema)
    return "verified"


def encoded_projection(fields, obj):
    types = {"INTEGER": "INT64", "BOOLEAN": "BOOL", "FLOAT": "FLOAT64"}
    columns = []
    for field in fields:
        name = field.name
        if field.mode == "REPEATED":
            inner = encoded_projection(field.fields, "claim")
            expr = (f"ARRAY(SELECT AS STRUCT {inner} FROM "
                    f"UNNEST(JSON_QUERY_ARRAY({obj}, '$.{name}')) AS claim "
                    "WITH OFFSET AS idx ORDER BY idx)")
        else:
            expr = f"CAST(JSON_VALUE({obj}, '$.{name}') AS {types.get(field.field_type, field.field_type)})"
        columns.append(f"{expr} AS `{name}`")
    return ", ".join(columns)


def write_game(client, row, change, schema, location, *, table=TABLE):
    # One deterministic job per game and transition. Concurrent callers of an insert
    # join the same job even when one already has a late capture and the other does not.
    gid = row["game_id"]
    identity = hashlib.sha256(gid.encode()).hexdigest()
    fields = ", ".join(f"`{f.name}`" for f in schema)
    source = f"(SELECT {encoded_projection(schema, '@doc')})"
    if change == "insert":
        sql = f"""INSERT INTO `{table}` ({fields}) SELECT s.* FROM {source} s
            WHERE NOT EXISTS (SELECT 1 FROM `{table}` t WHERE t.game_id=s.game_id)"""
    else:
        require(change == "fill_gap", "Unexpected write action")
        updates = ", ".join(f"`{f.name}`=s.`{f.name}`" for f in schema if f.name not in GAME_FIELDS)
        sql = f"""UPDATE `{table}` t SET {updates} FROM {source} s
            WHERE t.game_id=s.game_id AND t.season=s.season AND t.game_date=s.game_date
              AND t.game_date>=@start AND t.grading_version=@version
              AND t.status='missing_snapshot' AND t.evidence='unavailable' AND t.payload_sha256 IS NULL"""
    params = [bq.ScalarQueryParameter("doc", "STRING", json.dumps(row, allow_nan=False))]
    if change == "fill_gap":
        params += [bq.ScalarQueryParameter("start", "DATE", START),
                   bq.ScalarQueryParameter("version", "STRING", VERSION)]
    config = bq.QueryJobConfig(query_parameters=params)
    namespace = "claim_health_future" if table == TABLE else "claim_health_future_production"
    retry = 0
    while True:
        job_id = f"{namespace}_{change}_{identity}_{retry}"
        try:
            job = client.get_job(job_id, location=location)
        except NotFound:
            try:
                job = client.query(sql, job_id=job_id, location=location, job_config=config, job_retry=None)
            except Conflict:
                job = client.get_job(job_id, location=location)
            job.result()
            return
        if job.state == "DONE" and job.error_result:
            retry += 1
            continue
        job.result()
        return


def run(client, start, through, write, *, environment="dev"):
    table = gamelens_table(PROJECT, environment, "claim_health_games")
    print(f"Report destination: {table}")
    games = schedule(client, start, through)
    print(f"{start} through {through} | {len(games)} final games")
    if not games:
        return
    schema = report_schema()
    location = client.get_table(table).location
    saved = group(stored_games(client, [g["game_id"] for g in games], table=table), "game_id")
    changes = []
    counts = Counter()
    issues = []
    for season, subset in group(games, "season").items():
        facts, scores, captures = final_inputs(client, subset, season, environment=environment)
        for game in subset:
            gid = game["game_id"]
            try:
                row, status = prepare(game, facts[gid], scores[gid], captures[gid])
                if status in {"awaiting_score", "awaiting_facts"}:
                    counts[status] += 1
                    print(gid, status)
                    continue
                existing = saved[gid]
                if status == "missing_snapshot" and existing and existing[0]["evidence"] == "reconstructed":
                    row = replay_reconstructed_game(game, facts[gid], scores[gid], existing, schema)
                    status, change = row["status"], "verified"
                else:
                    change = action(row, existing, schema)
                counts[status] += 1
                counts[change] += 1
                if change != "verified":
                    changes.append((row, change))
                if status == "missing_snapshot" or change != "verified":
                    print(gid, status, f"{len(row['claims'])} claims", change)
            except ValueError as exc:
                issues.append(f"{gid}: {exc}")
    print("Summary:", dict(counts))
    require(not issues, "\n".join(issues))
    if not write:
        print("Read-only preview complete.")
        return
    for row, change in changes:
        gid = row["game_id"]
        write_game(client, row, change, schema, location, table=table)
        found = stored_games(client, [gid], table=table)
        # A concurrent insert may have recorded the gap first.
        if change == "insert" and action(row, found, schema) == "fill_gap":
            write_game(client, row, "fill_gap", schema, location, table=table)
            found = stored_games(client, [gid], table=table)
        verify_rows([row], found, schema)
    print(f"Verified {counts['verified'] + len(changes)} report rows in {table}. "
          f"Pending final inputs: {counts['awaiting_facts'] + counts['awaiting_score']}. "
          f"Rows requiring a write on this run: {len(changes)}.")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--through", required=True, type=date.fromisoformat, help="Inclusive schedule date")
    parser.add_argument("--from-date", default=START, type=date.fromisoformat, help="Optional inclusive lower bound")
    add_claim_health_target_args(parser)
    args = parser.parse_args()
    if args.write_dev and args.environment != "dev":
        parser.error("--write-dev requires --environment dev")
    if not START <= args.from_date <= args.through:
        parser.error(f"--from-date and --through must be ordered and on or after {START}")
    run(bq.Client(project=PROJECT), args.from_date, args.through,
        args.write or args.write_dev, environment=args.environment)


if __name__ == "__main__":
    main()
