import sqlite3
import unittest
from concurrent.futures import TimeoutError
from datetime import date
from unittest.mock import Mock, patch

from tests._gcp_stubs import install_bigquery_stub
install_bigquery_stub()

from queries import previous_meeting as pm
from runtime_config import load_runtime_config
from tests.services.test_game_service_pregame_capture import HEADER, evidence
from services import game_service


class TestPreviousMeeting(unittest.TestCase):
    def setUp(self):
        self.header = HEADER
        self.target = pm._target(self.header)
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE schedule(gameID TEXT, gameDate TEXT, teamIDAway TEXT,
                teamIDHome TEXT, away TEXT, home TEXT, seasonType TEXT, gameStatus TEXT);
            CREATE TABLE scores(gameID TEXT, team_type TEXT, awayPts, homePts);
        """)
        config = Mock()
        config.league_table.return_value = "schedule"
        config.scores_table.return_value = "scores"
        # Run the same relational query on fixture data. SQLite uses named
        # parameters too; date columns in this fixture are ISO text.
        self.sql = pm.previous_meeting_sql(config)

    def tearDown(self):
        self.db.close()

    def schedule(self, gid="prior", day="2025-12-07", aid="2", hid="1",
                 away="NE", home="SEA", phase="Regular Season", status="Final"):
        self.db.execute("INSERT INTO schedule VALUES (?,?,?,?,?,?,?,?)",
                        (gid, day, aid, hid, away, home, phase, status))

    def score(self, gid="prior", away=24, home=20):
        self.db.executemany("INSERT INTO scores VALUES (?,?,?,?)",
                            [(gid, "away", away, None), (gid, "home", None, home)])

    def result(self):
        game_id, game_date, away_id, home_id = self.target
        rows = list(self.db.execute(self.sql, dict(game_id=game_id, game_date=str(game_date),
                                                  away_id=away_id, home_id=home_id)))
        return pm.verify_rows(rows, self.target)

    def test_reverse_venue_prior_season(self):
        self.schedule()
        self.score()
        self.assertEqual(self.result(), ({
            "game_id": "prior", "game_date": "2025-12-07",
            "away_team": "NE", "home_team": "SEA", "away_score": 24, "home_score": 20,
        }, "available"))

    def test_latest_postseason_ignores_preseason_current_future_and_nonfinal(self):
        self.schedule()
        self.score()
        self.schedule("playoff", "2026-01-13", phase="Postseason", status="Final/OT")
        self.score("playoff", 7, 26)
        for gid, day, phase, status in [
            ("pre", "2026-08-08", "Preseason", "Final"),
            ("scheduled", "2026-09-01", "Regular Season", "Scheduled"),
            (HEADER["game_id"], "2026-09-09", "Regular Season", "Final"),
            ("future", "2026-09-10", "Regular Season", "Final"),
        ]:
            self.schedule(gid, day, phase=phase, status=status)
            self.score(gid)
        self.assertEqual(self.result()[0]["game_id"], "playoff")

    def test_no_prior(self):
        self.schedule(aid="3")
        self.score()
        self.assertEqual(self.result(), (None, "no_prior_game"))

    def test_tie_zero_and_agreeing_duplicates(self):
        self.schedule()
        self.schedule()
        self.score(away=0, home=0)
        self.score(away=0, home=0)
        payload, reason = self.result()
        self.assertEqual(reason, "available")
        self.assertEqual((payload["away_score"], payload["home_score"]), (0, 0))

    def test_newest_without_scores_does_not_fall_back(self):
        self.schedule()
        self.score()
        self.schedule("newest", "2026-01-01")
        self.assertEqual(self.result(), (None, "score_unavailable_or_conflicting"))

    def test_newest_conflicting_scores_does_not_fall_back(self):
        self.schedule()
        self.score()
        self.schedule("newest", "2026-01-01")
        self.score("newest", 7, 26)
        self.score("newest", 8, 26)
        self.assertEqual(self.result(), (None, "score_unavailable_or_conflicting"))

    def test_duplicate_schedule_disagreement_not_filtered_out(self):
        self.schedule()
        self.schedule(status="Scheduled")
        self.score()
        self.assertEqual(self.result(), (None, "ambiguous_schedule"))

    def test_equally_recent_distinct_ids_are_not_guessed(self):
        self.schedule()
        self.schedule("other")
        self.score()
        self.score("other")
        self.assertEqual(self.result(), (None, "ambiguous_schedule"))

    def test_invalid_score(self):
        for bad in (-1, 2.5, "garbage"):
            with self.subTest(bad=bad):
                self.db.execute("DELETE FROM scores")
                self.schedule()
                self.score(away=bad)
                self.assertEqual(self.result(), (None, "invalid_score"))

    def test_dev_tables_and_bound_parameters(self):
        config = load_runtime_config({
            "GAMELENS_ENVIRONMENT": "dev", "GAMELENS_RUN_MODE": "daily",
            "GAMELENS_ACTIVE_SEASON": "2026", "GAMELENS_LEAGUE_DATASET": "League_dev",
            "GAMELENS_SCORES_DATASET": "Scores_dev",
            "GAMELENS_ANALYTICS_DATASET": "Analytics_dev", "GCS_BUCKET_NAME": "xtra-dev",
        })
        sql = pm.previous_meeting_sql(config)
        self.assertIn("League_dev.schedule", sql)
        self.assertIn("Scores_dev.scores", sql)
        self.assertNotIn("Analytics.", sql)
        client = Mock()
        job = client.query.return_value
        job.result.return_value = []
        job.total_bytes_processed = 120
        job.total_bytes_billed = 1000
        with patch.object(pm.game_queries, "client", client), patch.object(
            pm.game_queries, "RUNTIME_CONFIG", config
        ), patch.object(pm, "log_event") as log:
            self.assertIsNone(pm.get_previous_meeting(self.header))
        args = client.query.call_args
        self.assertEqual(args.args[0], sql)
        params = args.kwargs["job_config"].query_parameters
        self.assertEqual(len(params), 4)
        self.assertEqual(args.kwargs["timeout"], pm.LOOKUP_TIMEOUT_SECONDS)
        self.assertIsNone(args.kwargs["retry"])
        self.assertLessEqual(job.result.call_args.kwargs["timeout"], pm.LOOKUP_TIMEOUT_SECONDS)
        self.assertEqual(log.call_args.kwargs["bytes_processed"], 120)
        self.assertEqual(log.call_args.kwargs["outcome"], "no_prior_game")

    def test_lookup_returns_verified_payload(self):
        self.schedule()
        self.score()
        game_id, game_date, away_id, home_id = self.target
        rows = list(self.db.execute(self.sql, dict(game_id=game_id, game_date=str(game_date),
                                                  away_id=away_id, home_id=home_id)))
        client = Mock()
        client.query.return_value.result.return_value = rows
        with patch.object(pm.game_queries, "client", client), patch.object(pm, "log_event") as log:
            payload = pm.get_previous_meeting(self.header)
        self.assertEqual(payload, self.result()[0])
        self.assertEqual(log.call_args.kwargs["outcome"], "available")

    def test_dependency_and_timeout_degrade_to_null(self):
        for error, reason in [(RuntimeError("unavailable"), "dependency_failure"),
                              (TimeoutError(), "timeout")]:
            with self.subTest(reason=reason):
                client = Mock()
                client.query.return_value.result.side_effect = error
                with patch.object(pm.game_queries, "client", client), patch.object(pm, "log_event") as log:
                    self.assertIsNone(pm.get_previous_meeting(self.header))
                self.assertEqual(log.call_args.kwargs["outcome"], reason)

    def test_missing_header_does_not_query(self):
        with patch.object(pm.game_queries, "client", Mock()) as client:
            self.assertIsNone(pm.get_previous_meeting({}))
            client.query.assert_not_called()

    def test_live_only_and_existing_payload_unchanged(self):
        fixed = evidence()
        original = game_service.build_game_details_from_evidence(fixed, pregame_only=False)
        prior = {"game_id": "prior", "game_date": "2025-12-07", "away_team": "NE",
                 "home_team": "SEA", "away_score": 24, "home_score": 20}
        with patch.object(game_service, "load_game_details_evidence", return_value=fixed), patch.object(
            game_service, "get_previous_meeting", return_value=prior
        ) as lookup:
            live = game_service.get_game_details(HEADER["game_id"])
            self.assertEqual(live.pop("previous_meeting"), prior)
            self.assertEqual(live, original)
            pregame = game_service.get_pregame_game_details(HEADER["game_id"], evidence=fixed)
            self.assertNotIn("previous_meeting", pregame)
            lookup.assert_called_once_with(fixed.header)


    def test_isolated_replay_pair_omits_legacy_persistence_and_only_adds_lookup(self):
        from tests.test_runtime_config import RuntimeConfigTests

        fixed = evidence(header={**HEADER, "game_status": "Final"})
        prior = {"game_id": "prior", "game_date": "2025-12-07", "away_team": "NE",
                 "home_team": "SEA", "away_score": 24, "home_score": 20}
        payloads = {}
        for mode in ("baseline", "candidate"):
            cfg = load_runtime_config(RuntimeConfigTests._dev_env(GAMELENS_LAST_MEETING_CP2_MODE=mode))
            with patch.object(pm.game_queries, "RUNTIME_CONFIG", cfg), patch.object(
                game_service, "load_game_details_evidence", return_value=fixed
            ), patch.object(game_service, "save_model_results") as save, patch.object(
                game_service, "get_previous_meeting", return_value=prior
            ) as lookup, patch.object(game_service, "log_event") as log:
                payloads[mode] = game_service.get_game_details(HEADER["game_id"])
                save.assert_not_called()
                self.assertTrue(any(call.args[1] == "last_meeting_cp2_legacy_persistence_suppressed"
                                    for call in log.call_args_list if len(call.args) > 1))
                if mode == "baseline":
                    self.assertNotIn("previous_meeting", payloads[mode])
                    lookup.assert_not_called()
                else:
                    self.assertEqual(payloads[mode].pop("previous_meeting"), prior)
                    lookup.assert_called_once_with(fixed.header)
                pregame = game_service.get_pregame_game_details(HEADER["game_id"], evidence=fixed)
                self.assertNotIn("previous_meeting", pregame)
                save.assert_not_called()
        self.assertEqual(payloads["baseline"], payloads["candidate"])

    def test_normal_final_route_keeps_legacy_persistence(self):
        from tests.test_runtime_config import RuntimeConfigTests

        fixed = evidence(header={**HEADER, "game_status": "Final"})
        for cfg in (load_runtime_config({}), load_runtime_config(RuntimeConfigTests._dev_env())):
            with self.subTest(environment=cfg.environment), patch.object(
                pm.game_queries, "RUNTIME_CONFIG", cfg
            ), patch.object(game_service, "load_game_details_evidence", return_value=fixed), patch.object(
                game_service, "save_model_results"
            ) as save, patch.object(game_service, "get_previous_meeting", return_value=None) as lookup:
                payload = game_service.get_game_details(HEADER["game_id"])
                save.assert_called_once()
                lookup.assert_called_once_with(fixed.header)
                self.assertIn("previous_meeting", payload)
                self.assertIsNone(payload["previous_meeting"])

if __name__ == "__main__":
    unittest.main()
