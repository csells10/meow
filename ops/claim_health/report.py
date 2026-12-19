"""Shared Claim Health evidence, grading, and report row contracts."""

import hashlib
import json
from collections import defaultdict
from pathlib import Path

from agg.gamelens_training.build_claim_training_examples import extract_claim_rows, extract_payload_context
from agg.gamelens_training.update_claim_training_validation import GAME_PROFILE_GROUP_MAP, build_actual_index, validate_training_row
from analytics.metric_registry import CORE_AREAS, METRIC_REGISTRY
from runtime_config import DEFAULT_PROJECT_ID, gamelens_table
from services.gamelens_pregame_contract import canonical_payload_json, payload_sha256, require_eligible_pregame_payload

PROJECT = DEFAULT_PROJECT_ID
TABLE = gamelens_table(PROJECT, "dev", "claim_health_games")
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


def add_claim_health_target_args(parser):
    parser.add_argument("--environment", choices=("dev", "production"), default="dev")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="Write to the selected environment")
    mode.add_argument("--write-dev", action="store_true", help="Write to development only")
