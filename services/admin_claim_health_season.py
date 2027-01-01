"""Read-only season, week, and game reports over the stored GameLens evidence."""

from collections import defaultdict

from google.cloud import bigquery

from runtime_config import DEFAULT_PROJECT_ID, load_runtime_config


REPORTS = f"{DEFAULT_PROJECT_ID}.GameLens.claim_health_games"
SNAPSHOTS = f"{DEFAULT_PROJECT_ID}.GameLens.pregame_snapshots"
SCHEDULE = f"{DEFAULT_PROJECT_ID}.League.schedule"
AREAS = ("Scoring Efficiency", "Offensive Output", "Defensive Control", "Disruption and Turnovers")
EVIDENCE_SOURCES = ("saved_pregame", "reconstructed", "unavailable")
GRADE_KEYS = {
    "validated": "validated",
    "not_validated": "not_validated",
    "actual_neutral_or_mixed": "neutral_mixed",
    "unavailable": "unavailable",
}

REPORT_QUERY = f"""
WITH schedule AS (
  SELECT DISTINCT gameID AS game_id, CAST(gameDate AS DATE) AS game_date,
    TRIM(gameWeek) AS week_label, away AS away_team, home AS home_team,
    LOWER(TRIM(gameStatus)) AS game_status,
    IF(LOWER(TRIM(seasonType)) = 'postseason', 'postseason', 'regular') AS season_phase
  FROM `{SCHEDULE}`
  WHERE CAST(season AS STRING) = @season
    AND LOWER(TRIM(seasonType)) IN ('regular season', 'postseason')
    AND (@game_id IS NULL OR gameID = @game_id)
), games AS (
  SELECT * FROM schedule
  WHERE @week IS NULL OR (season_phase = @phase AND LOWER(week_label) = LOWER(@week))
), captures AS (
  SELECT snap.*, COUNT(*) OVER (PARTITION BY snap.game_id) AS capture_count
  FROM `{SNAPSHOTS}` AS snap
  JOIN (SELECT DISTINCT game_id FROM games) USING (game_id)
  WHERE snap.capture_status = 'captured' AND snap.captured_at < snap.scheduled_kickoff
)
SELECT g.*, r.status AS stored_status, r.evidence, r.model_result, r.actual_winner,
  r.final_away_total AS away_score, r.final_home_total AS home_score,
  COALESCE(r.profile_type, JSON_VALUE(c.response_payload, '$.matchup_lean.profile_type')) AS profile_type,
  COALESCE(r.profile_strength, JSON_VALUE(c.response_payload, '$.matchup_lean.profile_strength.label')) AS profile_strength_label,
  COALESCE(r.outcome_confidence, JSON_VALUE(c.response_payload, '$.matchup_lean.outcome_confidence.label'),
    JSON_VALUE(c.response_payload, '$.matchup_lean.confidence')) AS outcome_confidence_label,
  CASE WHEN r.evidence IN ('observed', 'reconstructed') THEN r.predicted_team
       ELSE NULLIF(JSON_VALUE(c.response_payload, '$.matchup_lean.target_team'), 'None') END AS picked_team,
  JSON_VALUE(c.response_payload, '$.matchup_lean.target_team') = 'None' AS snapshot_no_pick,
  COALESCE(c.capture_id, JSON_VALUE(r.lineage_json, '$.capture_id')) AS capture_id,
  COALESCE(c.captured_at, SAFE_CAST(JSON_VALUE(r.lineage_json, '$.captured_at') AS TIMESTAMP)) AS captured_at,
  COALESCE(c.scheduled_kickoff, SAFE_CAST(JSON_VALUE(r.lineage_json, '$.scheduled_kickoff') AS TIMESTAMP)) AS scheduled_kickoff,
  COALESCE(r.payload_sha256, c.payload_sha256) AS payload_sha256,
  COALESCE(c.model_version, JSON_VALUE(r.lineage_json, '$.model_version')) AS model_version,
  COALESCE(c.ruleset_version, JSON_VALUE(r.lineage_json, '$.ruleset_version')) AS ruleset_version,
  ARRAY(SELECT AS STRUCT core_area, validation_result, COUNT(*) AS claim_count
        FROM UNNEST(r.claims) GROUP BY core_area, validation_result) AS grade_groups,
  ARRAY(SELECT AS STRUCT claim_key AS claim_id, core_area, claim_text, validation_result
        FROM UNNEST(r.claims) WHERE @game_id IS NOT NULL
        ORDER BY core_area, claim_key) AS claim_details
FROM games AS g
LEFT JOIN `{REPORTS}` AS r ON r.game_id = g.game_id AND r.season = @season
LEFT JOIN captures AS c ON c.game_id = g.game_id AND (
  (r.evidence = 'observed' AND c.payload_sha256 = r.payload_sha256
    AND c.capture_id = COALESCE(JSON_VALUE(r.lineage_json, '$.capture_id'), c.capture_id))
  OR ((r.evidence IS NULL OR r.evidence = 'unavailable') AND c.capture_count = 1)
)
WHERE r.game_id IS NOT NULL OR c.capture_id IS NOT NULL OR g.game_status IN ('final', 'final/ot')
ORDER BY g.game_date, g.game_id
"""


def _read_rows(season, phase, week, game_id, *, runtime=None):
    query, project = REPORT_QUERY, DEFAULT_PROJECT_ID
    if runtime is not None:
        from services.metric_mosaic import approved_tables
        tables = approved_tables(runtime)
        for current, target in ((REPORTS, tables['REPORTS']),
                                (SNAPSHOTS, tables['SNAPSHOTS']),
                                (SCHEDULE, tables['SCHEDULE'])):
            query = query.replace(f"`{current}`", f"`{target}`")
        project = runtime.project_id
    params = [bigquery.ScalarQueryParameter(name, "STRING", value) for name, value in (
        ("season", season), ("phase", phase), ("week", week), ("game_id", game_id),
    )]
    config = bigquery.QueryJobConfig(query_parameters=params)
    client = bigquery.Client(project=project, location="US")
    return [dict(row) for row in client.query(query, job_config=config).result()]


def _rate(numerator, denominator):
    return numerator / denominator if denominator else None


def _claim_counts(groups):
    counts = dict.fromkeys(GRADE_KEYS.values(), 0)
    for group in groups:
        counts[GRADE_KEYS[group["validation_result"]]] += group["claim_count"]
    total = sum(counts.values())
    eligible = total - counts["unavailable"]
    return dict(counts, total=total, eligible=eligible,
                validation_rate=_rate(counts["validated"], eligible))


def _area_counts(groups):
    by_area = {area: [] for area in AREAS}
    for group in groups:
        by_area.setdefault(group["core_area"], []).append(group)
    return [{"area": area, **_claim_counts(area_groups)} for area, area_groups in by_area.items()]


def _game(row):
    final = row["game_status"] in {"final", "final/ot"}
    graded = row["stored_status"] == "graded"
    if row["evidence"] == "reconstructed":
        source = "reconstructed"
    elif row["evidence"] == "observed" or row["capture_id"]:
        source = "saved_pregame"
    else:
        source = "unavailable"

    if graded:
        status = "graded"
    elif not final:
        status = "pending_final"
    elif row["stored_status"] and source == "unavailable":
        status = "unavailable"
    else:
        status = "pending_grading"

    pick = row["picked_team"]
    outcome = row["model_result"]
    if pick:
        pick_status = "pick"
        pick_outcome = {"correct": "correct", "incorrect": "incorrect", "no decision": "undecided"}.get(outcome, "pending")
    elif row["evidence"] in {"observed", "reconstructed"} or row["snapshot_no_pick"]:
        pick_status = "no_pick"
        pick_outcome = "no_pick"
    else:
        pick_status = "unavailable"
        pick_outcome = "unavailable"

    groups = row["grade_groups"] if graded else []
    return {
        **{key: row[key] for key in (
            "game_id", "season_phase", "week_label", "away_team", "home_team", "game_status",
            "away_score", "home_score", "actual_winner", "picked_team", "profile_type",
            "profile_strength_label", "outcome_confidence_label",
        )},
        "game_date": row["game_date"].isoformat(),
        "is_final": final,
        "graded": graded,
        "report_status": status,
        "evidence_source": source,
        "pick_status": pick_status,
        "pick_outcome": pick_outcome,
        "claim_counts": _claim_counts(groups),
        "areas": _area_counts(groups),
    }, groups


def _summary(entries):
    games = [game for game, _ in entries]
    groups = [group for _, grades in entries for group in grades]
    picks = dict.fromkeys(("correct", "incorrect", "no_pick", "undecided", "unavailable"), 0)
    for game in games:
        if game["graded"] and game["pick_outcome"] in picks:
            picks[game["pick_outcome"]] += 1
        elif game["report_status"] == "unavailable":
            picks["unavailable"] += 1
    picks["decided"] = picks["correct"] + picks["incorrect"]
    picks["accuracy"] = _rate(picks["correct"], picks["decided"])
    return {
        "games": len(games),
        "finals": sum(game["is_final"] for game in games),
        "graded": sum(game["graded"] for game in games),
        "pending_final": sum(game["report_status"] == "pending_final" for game in games),
        "pending_grading": sum(game["report_status"] == "pending_grading" for game in games),
        "unavailable": sum(game["report_status"] == "unavailable" for game in games),
        "claims": _claim_counts(groups),
        "picks": picks,
        "areas": _area_counts(groups),
    }


def _scope_summary(entries):
    return {
        **_summary(entries),
        "by_evidence": {source: _summary([
            entry for entry in entries if entry[0]["evidence_source"] == source
        ]) for source in EVIDENCE_SOURCES},
        "claims_by_pick": {result: _claim_counts([
            group for game, groups in entries if game["pick_outcome"] == result for group in groups
        ]) for result in ("correct", "incorrect")},
    }


def _build_report_from_rows(season, rows, *, phase=None, week=None, game_id=None):
    if len({row["game_id"] for row in rows}) != len(rows):
        raise ValueError("Multiple report records for one scheduled game")
    if not rows:
        return None
    entries = [_game(row) for row in rows]
    base = {
        "season": int(season),
        "through_date": max((game["game_date"] for game, _ in entries if game["is_final"]), default=None),
    }

    if game_id is not None:
        row = rows[0]
        game = entries[0][0]
        game["capture"] = None
        if row["capture_id"]:
            game["capture"] = {key: row[key] for key in (
                "capture_id", "model_version", "ruleset_version", "payload_sha256",
            )}
            for key in ("captured_at", "scheduled_kickoff"):
                game["capture"][key] = row[key].isoformat() if row[key] else None
        game["claims"] = [{
            "claim_id": claim["claim_id"], "core_area": claim["core_area"],
            "claim_text": claim["claim_text"], "grade": GRADE_KEYS[claim["validation_result"]],
        } for claim in row["claim_details"]] if game["graded"] else []
        return dict(base, view="game", game=game)

    if week is not None:
        return dict(base, view="week", season_phase=phase, week_label=entries[0][0]["week_label"],
                    summary=_scope_summary(entries), games=[game for game, _ in entries])

    weeks = defaultdict(list)
    for entry in entries:
        game = entry[0]
        weeks[game["season_phase"], game["week_label"]].append(entry)
    return dict(base, view="season", summary=_scope_summary(entries), weeks=[
        {"season_phase": season_phase, "week_label": week_label, "summary": _scope_summary(week_entries)}
        for (season_phase, week_label), week_entries in weeks.items()
    ])


def build_season_report(season, *, phase=None, week=None, game_id=None,
                        include_mosaic=False, mosaic_profile_strength=None,
                        mosaic_outcome_confidence=None):
    if not include_mosaic:
        rows = _read_rows(season, phase, week, game_id)
        return _build_report_from_rows(season, rows, phase=phase, week=week, game_id=game_id)
    # The opt-in legacy baseline and new projection must resolve the same environment.
    # Never call the historical hardcoded-production path from a dev Mosaic request.
    from services.metric_mosaic import attach_mosaic, read_mosaic_rows
    runtime = load_runtime_config()
    rows = _read_rows(season, phase, week, game_id, runtime=runtime)
    report = _build_report_from_rows(season, rows, phase=phase, week=week, game_id=game_id)
    if report is None:
        return None
    mosaic_rows = read_mosaic_rows(season, phase, week, game_id, runtime)
    return attach_mosaic(report, rows, mosaic_rows, runtime,
                         profile=mosaic_profile_strength, confidence=mosaic_outcome_confidence,
                         game_id=game_id)
