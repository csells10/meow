import os
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch

from flask import Flask

from routes.admin_claim_health_routes import admin_claim_health_routes


ROUTE = "/admin/gamelens/claim-health/season"
CAPTURED_AT = datetime(2026, 12, 11, 0, 31, 36, tzinfo=timezone.utc)


def report_row(**changes):
    return dict({
        "game_id": "20261210_MIN@NE", "game_date": date(2026, 12, 10),
        "season_phase": "regular", "week_label": "Week 14", "game_status": "final",
        "away_team": "MIN", "home_team": "NE", "away_score": 21, "home_score": 14,
        "actual_winner": "MIN", "stored_status": "graded", "evidence": "observed",
        "picked_team": None, "model_result": "no pick", "snapshot_no_pick": True,
        "profile_type": "no_clear_edge", "profile_strength_label": "No Clear Edge",
        "outcome_confidence_label": "Low", "capture_id": "example-capture",
        "captured_at": CAPTURED_AT, "scheduled_kickoff": None, "model_version": None,
        "ruleset_version": None, "payload_sha256": None,
        "grade_groups": [], "claim_details": [],
    }, **changes)


def grades(validated, missed, mixed):
    return [
        {"core_area": "Scoring Efficiency", "validation_result": grade, "claim_count": count}
        for grade, count in zip(("validated", "not_validated", "actual_neutral_or_mixed"),
                                (validated, missed, mixed))
    ]


class TestAdminClaimHealthSeason(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.register_blueprint(admin_claim_health_routes)
        self.client = app.test_client()
        read = patch("services.admin_claim_health_season._read_rows")
        self.read = read.start()
        self.addCleanup(read.stop)
        verify = patch("auth.firebase_auth.verify_firebase_request")
        self.verify = verify.start()
        self.verify.return_value = {"gamelens_user": {"role": "admin"}}, None
        self.addCleanup(verify.stop)
        env = patch.dict(os.environ, {"LOCAL_DEV_AUTH_BYPASS": "false"})
        env.start()
        self.addCleanup(env.stop)

    def test_admin_required_before_read(self):
        self.verify.return_value = {"gamelens_user": {"role": "viewer"}}, None
        self.assertEqual(self.client.get(ROUTE).status_code, 403)
        self.read.assert_not_called()

    def test_game_keeps_observed_no_pick_and_capture_time(self):
        self.read.return_value = [report_row(grade_groups=grades(4, 19, 9), claim_details=[{
            "claim_id": "scoring-1", "core_area": "Scoring Efficiency",
            "claim_text": "A scoring claim", "validation_result": "actual_neutral_or_mixed",
        }])]
        result = self.client.get(ROUTE, query_string={"season": "2026", "game_id": "20261210_MIN@NE"})
        self.assertEqual(result.status_code, 200)
        self.read.assert_called_once_with("2026", None, None, "20261210_MIN@NE")
        game = result.json["game"]
        self.assertEqual((game["evidence_source"], game["pick_outcome"], game["report_status"], game["week_label"]),
                         ("saved_pregame", "no_pick", "graded", "Week 14"))
        self.assertEqual(game["capture"]["captured_at"], CAPTURED_AT.isoformat())
        self.assertEqual(game["claims"][0]["grade"], "neutral_mixed")
        self.assertEqual(game["claim_counts"], {
            "validated": 4, "not_validated": 19, "neutral_mixed": 9, "unavailable": 0,
            "total": 32, "eligible": 32, "validation_rate": 4 / 32,
        })

    def test_week_exposes_reconstructed_result_without_individual_claims(self):
        self.read.return_value = [report_row(
            game_id="20261207_DAL@SEA", week_label="Week 13", grade_groups=grades(6, 23, 3),
            evidence="reconstructed", picked_team="DAL", model_result="incorrect", capture_id=None,
        )]
        result = self.client.get(ROUTE, query_string={"phase": "regular", "week": "Week 13"})
        self.assertEqual(result.status_code, 200)
        game = result.json["games"][0]
        self.assertEqual((game["evidence_source"], game["pick_outcome"]), ("reconstructed", "incorrect"))
        self.assertNotIn("claims", game)
        self.assertEqual(result.json["summary"]["picks"]["accuracy"], 0.0)

    def test_pending_capture_and_phase_do_not_distort_season_kpis(self):
        self.read.return_value = [report_row(grade_groups=grades(4, 19, 9)), report_row(
            game_id="20270110_MIN@NE", week_label="Week 14", season_phase="postseason",
            game_status="scheduled", stored_status=None, evidence=None, model_result=None,
        )]
        result = self.client.get(ROUTE)
        self.assertEqual(result.status_code, 200)
        summary = result.json["summary"]
        self.assertEqual((summary["finals"], summary["graded"], summary["pending_final"]), (1, 1, 1))
        self.assertEqual(summary["claims"]["total"], 32)
        self.assertEqual(summary["picks"]["no_pick"], 1)
        self.assertIsNone(summary["picks"]["accuracy"])
        self.assertEqual([week["season_phase"] for week in result.json["weeks"]], ["regular", "postseason"])

    def test_invalid_scope_and_missing_game(self):
        self.assertEqual(self.client.get(ROUTE, query_string={"week": "Week 13"}).status_code, 400)
        self.read.assert_not_called()
        self.read.return_value = []
        self.assertEqual(self.client.get(ROUTE, query_string={"game_id": "20261210_MIN@NE"}).status_code, 404)

    def test_legacy_route_still_requires_pilot_run_id(self):
        response = self.client.get("/admin/gamelens/claim-health")
        self.assertEqual((response.status_code, response.json["error"]), (400, "missing_run_id"))
