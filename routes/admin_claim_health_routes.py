import re

from flask import Blueprint, current_app, jsonify, request

from auth.firebase_auth import require_admin_auth
from services.admin_claim_health_service import build_claim_health_response
from services.admin_claim_health_season import build_season_report


admin_claim_health_routes = Blueprint("admin_claim_health_routes", __name__)


@admin_claim_health_routes.get("/admin/gamelens/claim-health/season")
@require_admin_auth
def admin_claim_health_season():
    season = request.args.get("season", "2026")
    phase = request.args.get("phase")
    week = request.args.get("week")
    game_id = request.args.get("game_id")
    if not re.fullmatch(r"20[0-9]{2}", season) or int(season) < 2026:
        return jsonify(error="invalid_season"), 400
    if (phase is None) != (week is None) or (week is not None and game_id is not None):
        return jsonify(error="invalid_scope", message="Use phase and week together, or supply game_id."), 400
    if week is not None and (phase not in {"regular", "postseason"} or not 1 <= len(week) <= 40):
        return jsonify(error="invalid_week"), 400
    if game_id is not None and not re.fullmatch(r"[0-9]{8}_[A-Z0-9]+@[A-Z0-9]+", game_id):
        return jsonify(error="invalid_game_id"), 400

    options = {}
    if request.args.get("include") == "mosaic":
        options["include_mosaic"] = True
        for key in ("mosaic_profile_strength", "mosaic_outcome_confidence"):
            value = request.args.get(key)
            if value is not None and (len(request.args.getlist(key)) != 1
                                      or not 1 <= len(value) <= 80 or value != value.strip()
                                      or any(ord(char) < 32 or ord(char) == 127 for char in value)):
                return jsonify(error="invalid_mosaic_filter", field=key), 400
            options[key] = value

    try:
        report = build_season_report(season, phase=phase, week=week, game_id=game_id, **options)
    except Exception:
        current_app.logger.exception("Could not read GameLens season claim health")
        return jsonify(error="claim_health_query_failed"), 500
    if report is None:
        return jsonify(error="claim_health_scope_not_found"), 404
    return jsonify(report), 200


@admin_claim_health_routes.route("/admin/gamelens/claim-health", methods=["GET"])
@require_admin_auth
def admin_claim_health():
    """
    GET /admin/gamelens/claim-health?run_id=...&season=2025

    Aggregate admin endpoint for GameLens calibration + claim-health matrices.

    Backend-only scope:
    - tab metadata
    - formula metadata
    - aggregate calibration sections
    - preserved legacy claim-health sections

    This endpoint intentionally does not return game-level drilldown rows.
    """

    run_id = request.args.get("run_id")
    season = request.args.get("season", "2025")
    calibration_grain = request.args.get("grain", "week")

    if not run_id:
        return jsonify({
            "error": "missing_run_id",
            "message": "Missing required query parameter: run_id",
            "example": "/admin/gamelens/claim-health?run_id=full_2025_reg_post_claim_matrix_pilot&season=2025",
        }), 400

    try:
        data = build_claim_health_response(
            run_id=run_id,
            season=season,
            calibration_grain=calibration_grain,
        )
        return jsonify(data), 200

    except Exception as e:
        return jsonify({
            "error": "claim_health_query_failed",
            "message": str(e),
        }), 500
