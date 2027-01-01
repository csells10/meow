"""Owner-run read-only MM-3.4 local API receipt. Not discovered by unittest.

Run from repo root: python -m tests.metric_mosaic_live_receipt --scope week
Uses existing ADC and three approved dev sources only; local Flask test client,
mocked admin verification, actual BigQuery reads. Never starts a server.
"""
import argparse
import copy
import json
import os
import re
import time
from collections import Counter, defaultdict
from unittest.mock import patch

from flask import Flask
from google.cloud import bigquery

from routes.admin_claim_health_routes import admin_claim_health_routes
from services import admin_claim_health_season as season_service
from services.metric_mosaic import approved_tables
from runtime_config import load_runtime_config

ROUTE = "/admin/gamelens/claim-health/season"
DEV_ENV = {
    "GAMELENS_ENVIRONMENT": "dev",
    "GAMELENS_PROJECT_ID": "nfl-stream-406420",
    "GAMELENS_RUN_MODE": "daily",
    "GAMELENS_ACTIVE_SEASON": "2026",
    "GAMELENS_LEAGUE_DATASET": "League_dev",
    "GAMELENS_SCORES_DATASET": "Scores_dev",
    "GAMELENS_ANALYTICS_DATASET": "Analytics_dev",
    "GCS_BUCKET_NAME": "gamelens-dev-fixtures",
    "LOCAL_DEV_AUTH_BYPASS": "false",
}
EXTRA_CLAIM_KEYS = {
    "category_key", "metric_key", "metric_label", "association_kind", "claim_type",
    "source_field_path", "source_core_area", "area_source", "claimed_team", "claimed_side",
    "actual_team", "actual_side", "actual_gap", "actual_gap_bucket",
}
BUDGETS = {"season": 512 * 1024, "week": 128 * 1024, "game": 32 * 1024}


def strip_mosaic(body):
    base = copy.deepcopy(body)
    base.pop("mosaic", None)
    for entry in base.get("weeks", []) + base.get("games", []):
        entry.pop("mosaic", None)
    if "game" in base:
        base["game"].pop("mosaic", None)
        for claim in base["game"].get("claims", []):
            for key in EXTRA_CLAIM_KEYS:
                claim.pop(key, None)
    return base


def job_receipt(job):
    elapsed = ((job.ended - job.started).total_seconds() * 1000
               if job.started and job.ended else None)
    return {
        "job_id": job.job_id, "location": job.location,
        "processed_bytes": job.total_bytes_processed, "billed_bytes": job.total_bytes_billed,
        "cache_hit": job.cache_hit, "job_duration_ms": elapsed,
        "slot_ms": job.slot_millis, "state": job.state,
    }


def outcome_counts(reads, evidence):
    total = Counter()
    for row in reads:
        if row["evidence"] == evidence:
            for key in ("games", "correct", "incorrect", "no_pick", "no_decision", "decided"):
                total[key] += row[key]
    return dict(total)


def area_node(areas, name):
    return next(a for a in areas if a["area"] == name)


def verify_week_contributions(body):
    """Reconcile every compact game leaf and cross-category metric map."""
    grades = ("validated", "not_validated", "neutral_mixed", "unavailable")
    leaf_counts, map_counts = defaultdict(Counter), defaultdict(Counter)
    map_games = defaultdict(set)
    valid = True
    for game in body["games"]:
        contributions = game["mosaic"]
        valid = valid and "metric_map" not in contributions
        per_game = Counter()
        for area in contributions["areas"]:
            for category in area["categories"]:
                for metric in category["metrics"]:
                    key = (area["area"], category["category_key"], metric["metric_key"])
                    counts = metric["counts"]
                    valid = valid and set(counts).issubset(grades)
                    leaf_counts[key].update(counts)
                    map_counts[key[0], key[2]].update(counts)
                    map_games[key[0], key[2]].add(game["game_id"])
                    per_game.update(counts)
        valid = valid and all(per_game[g] == game["claim_counts"][g] for g in grades)
    expected_leaves, expected_maps = set(), set()
    for area in body["mosaic"]["areas"]:
        for category in area["categories"]:
            for metric in category["metrics"]:
                key = (area["area"], category["category_key"], metric["metric_key"])
                expected_leaves.add(key)
                valid = valid and all(leaf_counts[key][g] == metric["counts"][g] for g in grades)
    for area in body["mosaic"]["metric_map"]:
        for metric in area["metrics"]:
            key = (area["area"], metric["metric_key"])
            expected_maps.add(key)
            valid = valid and all(map_counts[key][g] == metric["counts"][g] for g in grades)
            valid = valid and len(map_games[key]) == metric["distinct_games"]
    return valid and set(leaf_counts) == expected_leaves and set(map_counts) == expected_maps


def analyze(body, scope):
    checks = {}
    if scope == "week":
        m = body["mosaic"]
        area = area_node(m["areas"], "Scoring Efficiency")
        cat = next(c for c in area["categories"] if c["category_key"] == "Drive Conversion")
        metric = next(m for m in cat["metrics"] if m["metric_key"] == "third_down_pct")
        picks = outcome_counts(body["mosaic"]["matchup_reads"], "observed")
        summary = {
            "graded_games": body["summary"]["graded"], "claims": body["summary"]["claims"]["total"],
            "observed_matchup_reads": picks,
            "third_down_pct": {"counts": metric["counts"], "distinct_games": metric["distinct_games"]},
            "game_rows": len(body["games"]),
        }
        checks["week14_inventory"] = summary["graded_games"] == 15 and summary["claims"] == 457
        checks["week14_third_down_pct"] = (
            metric["counts"]["validated"], metric["counts"]["eligible"], metric["distinct_games"]
        ) == (14, 26, 15)
        checks["compact_contributors_reconcile"] = verify_week_contributions(body)
        checks["week14_observed_outcomes"] = picks == {
            "games": 15, "correct": 8, "incorrect": 2, "no_pick": 5, "no_decision": 0, "decided": 10,
        }
    elif scope == "season":
        picks = outcome_counts(body["mosaic"]["matchup_reads"], "observed")
        periods = {}
        for start, stop in ((8, 11), (12, 15)):
            held, eligible = 0, 0
            for week in body["weeks"]:
                match = re.search(r"[0-9]+", week["week_label"])
                if week["season_phase"] == "regular" and match and start <= int(match.group()) <= stop:
                    node = area_node(week["mosaic"]["areas"], "Offensive Output")
                    held += node["counts"]["validated"]
                    eligible += node["counts"]["eligible"]
            periods[f"W{start}-{stop}"] = [held, eligible]
        summary = {
            "graded_games": body["summary"]["graded"], "claims": body["summary"]["claims"]["total"],
            "observed_matchup_reads": picks, "offensive_periods": periods, "weeks": len(body["weeks"]),
        }
        checks["season_inventory"] = summary["graded_games"] == 225 and summary["claims"] == 6797
        checks["season_observed_outcomes"] = picks == {
            "games": 48, "correct": 22, "incorrect": 7, "no_pick": 18, "no_decision": 1, "decided": 29,
        }
        checks["offensive_periods"] = periods == {"W8-11": [304, 457], "W12-15": [233, 475]}
    else:
        game = body["game"]
        identity = game["mosaic"]["evidence_identity"]
        traced = next(c for c in game["claims"] if c["claim_type"] == "category_summary"
                      and c["category_key"] == "Drive Conversion" and c["metric_key"] == "third_down_pct")
        summary = {
            "game_id": game["game_id"], "claim_count": len(game["claims"]),
            "capture_id": identity["capture_id"], "grading_version": identity["grading_version"],
            "model_version": identity["model_version"], "ruleset_version": identity["ruleset_version"],
            "raw_confidence": identity["raw_confidence"], "calibrated_confidence": identity["outcome_confidence"],
            "trace_claim_id": traced["claim_id"], "trace_grade": traced["grade"],
            "trace_association": traced["association_kind"],
            "trace_path": traced["source_field_path"],
        }
        checks["game_inventory"] = summary["claim_count"] == 32
        checks["game_capture"] = identity["capture_id"] == "capture_ee4063f6f15a142c81f6dbc0"
        checks["game_confidence"] = (identity["raw_confidence"], identity["outcome_confidence"]) == ("High", "Medium")
        checks["game_trace"] = (traced["grade"], traced["association_kind"], traced["source_field_path"]) == (
            "validated", "summary_proxy", "matchup_breakdown.category_summaries[0]",
        )
    return summary, checks


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope", required=True, choices=("season", "week", "game"))
    args = parser.parse_args()
    scope = args.scope
    query_args = {"season": "2026", "include": "mosaic"}
    if scope == "week":
        query_args.update(phase="regular", week="Week 14")
    elif scope == "game":
        query_args["game_id"] = "20261213_CHI@MIA"
    scope_args = {key: query_args.get(key) for key in ("phase", "week", "game_id")}

    runtime = load_runtime_config(DEV_ENV)
    approved = set(approved_tables(runtime).values())
    jobs, captured = [], {}
    original_query = bigquery.Client.query
    original_read = season_service._read_rows

    def guarded_query(client, query, *positional, **kwargs):
        refs = set(re.findall(r"`([^`]+)`", query))
        without_comments = "\n".join(line for line in query.splitlines()
                                     if not line.lstrip().startswith("--")).lstrip()
        if (client.project != runtime.project_id or client.location != "US" or refs != approved
                or not re.match(r"^(WITH|SELECT)\b", without_comments, re.IGNORECASE)
                or len(jobs) >= 2):
            raise RuntimeError("Refusing non-approved or excess query")
        config = kwargs.get("job_config")
        if config is None or config.destination is not None:
            raise RuntimeError("Expected read-only scoped query configuration")
        expected = {"season": "2026", **scope_args}
        if {p.name: p.value for p in config.query_parameters} != expected:
            raise RuntimeError("Unexpected query scope")
        config.use_query_cache = False
        config.maximum_bytes_billed = 250 * 1024 * 1024  # diagnostic safety ceiling, not acceptance target
        job = original_query(client, query, *positional, **kwargs)
        jobs.append(job)
        return job

    def capture_legacy(*positional, **kwargs):
        if kwargs.get("runtime") != runtime:
            raise RuntimeError("Refusing legacy read without approved dev runtime")
        started = time.perf_counter()
        rows = original_read(*positional, **kwargs)
        captured["legacy_read_ms"] = round((time.perf_counter() - started) * 1000, 2)
        captured["rows"] = rows
        return rows

    app = Flask(__name__)
    app.register_blueprint(admin_claim_health_routes)
    with patch.dict(os.environ, DEV_ENV), patch.object(bigquery.Client, "query", new=guarded_query), \
            patch.object(season_service, "_read_rows", new=capture_legacy), \
            patch("auth.firebase_auth.verify_firebase_request", return_value=(
                {"gamelens_user": {"role": "admin"}}, None)):
        os.environ.pop("GAMELENS_LAST_MEETING_CP2_MODE", None)
        os.environ.pop("GAMELENS_REPLAY_DATE", None)
        started = time.perf_counter()
        response = app.test_client().get(ROUTE, query_string=query_args)
        request_ms = round((time.perf_counter() - started) * 1000, 2)

    result = {
        "scope": scope, "http_status": response.status_code,
        "local_request_ms": request_ms, "legacy_read_ms": captured.get("legacy_read_ms"),
        "jobs": [dict(stage="legacy" if i == 0 else "mosaic", **job_receipt(job))
                 for i, job in enumerate(jobs)],
        "query_count": len(jobs),
    }
    if response.status_code != 200:
        result["error"] = response.get_json()
        print(json.dumps(result, indent=2))
        return 1

    body = response.get_json()
    baseline_started = time.perf_counter()
    base = season_service._build_report_from_rows("2026", captured["rows"], **scope_args)
    with app.app_context():
        base_response = app.json.response(base)
    baseline_ms = round((time.perf_counter() - baseline_started) * 1000, 2)
    delta = len(response.data) - len(base_response.data)
    result.update(
        baseline_assembly_ms=baseline_ms,
        legacy_json_bytes=len(base_response.data), opt_in_json_bytes=len(response.data),
        incremental_json_bytes=delta, incremental_budget_bytes=BUDGETS[scope],
        incremental_payload_within_budget=delta <= BUDGETS[scope],
    )
    if len(jobs) == 2:
        result["incremental_processed_within_budget"] = (
            jobs[1].total_bytes_processed is not None and jobs[1].total_bytes_processed <= 50_000_000)
        result["incremental_billed_within_budget"] = (
            jobs[1].total_bytes_billed is not None and jobs[1].total_bytes_billed <= 60_000_000)
    try:
        summary, checks = analyze(body, scope)
        result["summary"] = summary
    except (KeyError, StopIteration, TypeError) as exc:
        checks = {"expected_response_path": False}
        result["summary_error"] = str(exc)
    checks.update(
        legacy_fields_unchanged=strip_mosaic(body) == base_response.get_json(),
        contract_version=body.get("mosaic", {}).get("contract_version") == "metric_mosaic_v1",
        environment=body.get("mosaic", {}).get("environment") == "dev",
        two_bounded_reads=len(jobs) == 2,
    )
    result["checks"] = checks
    result["correctness_passed"] = all(checks.values())
    print(json.dumps(result, indent=2))
    return 0 if result["correctness_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
