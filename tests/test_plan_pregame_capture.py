import unittest
from datetime import date, datetime, timezone
from unittest.mock import Mock, patch

from tests._gcp_stubs import install_bigquery_stub

install_bigquery_stub()

from plan_pregame_capture import plan_slots, read_calendar
from runtime_config import load_runtime_config
from google.cloud import bigquery


DAY = date(2026, 12, 17)


def game(game_id, kick):
    return {"game_id": game_id, "kickoff": datetime.fromisoformat(kick)}


class PlanSlotsTests(unittest.TestCase):
    def test_thursday_kickoff_has_two_slots_and_one_task_per_shared_slot(self):
        matchup = game("20261217_SF@LAC", "2026-12-18T01:15:00+00:00")
        same_slot = game("another-game", "2026-12-17T20:20:00-05:00")
        rows = [same_slot, matchup, matchup]
        plan = plan_slots(rows, DAY, DAY)

        self.assertEqual(plan, plan_slots(list(reversed(rows)), DAY, DAY))
        self.assertEqual(plan["uncovered_game_ids"], [])
        self.assertEqual([slot["scheduled_at_et"] for slot in plan["slots"]], [
            "2026-12-17T19:30:00-05:00", "2026-12-17T20:00:00-05:00",
        ])
        self.assertEqual([slot["task_id"] for slot in plan["slots"]], [
            "pregame-20261218T003000Z", "pregame-20261218T010000Z",
        ])
        self.assertEqual(plan["slots"][0]["game_ids"], ["20261217_SF@LAC", "another-game"])

    def test_boundary_includes_one_hour_and_excludes_exact_kickoff(self):
        plan = plan_slots([game("noon", "2026-12-17T12:00:00-05:00")], DAY, DAY)
        self.assertEqual([slot["scheduled_at_et"] for slot in plan["slots"]], [
            "2026-12-17T11:00:00-05:00", "2026-12-17T11:30:00-05:00",
        ])

    def test_empty_day_and_early_next_day_are_distinct(self):
        tomorrow = date(2026, 12, 18)
        self.assertEqual(plan_slots([], DAY, DAY), {"slots": [], "uncovered_game_ids": []})
        rows = [game("early", "2026-12-18T07:45:00-05:00"), game("first-slot", "2026-12-18T08:15:00-05:00")]
        plan = plan_slots(rows, DAY, tomorrow)
        self.assertEqual(plan["uncovered_game_ids"], ["early"])
        [slot] = plan["slots"]
        self.assertEqual(slot["scheduled_at_et"], "2026-12-18T08:00:00-05:00")

    def test_late_preview_skips_past_slots_and_played_games(self):
        rows = [game("past", "2026-12-17T13:00:00-05:00"), game("tonight", "2026-12-17T20:15:00-05:00")]
        now = datetime(2026, 12, 18, 0, 45, tzinfo=timezone.utc)
        plan = plan_slots(rows, DAY, DAY, not_before=now)
        self.assertEqual(plan["uncovered_game_ids"], [])
        [slot] = plan["slots"]
        self.assertEqual(slot["game_ids"], ["tonight"])
        self.assertEqual(slot["scheduled_at_et"], "2026-12-17T20:00:00-05:00")

    def test_moved_kickoff_recomputes_slots_and_daylight_offset(self):
        before = plan_slots([game("game", "2026-10-31T13:00:00-04:00")], date(2026, 10, 31), date(2026, 10, 31))
        after = plan_slots([game("game", "2026-11-01T13:00:00-05:00")], date(2026, 11, 1), date(2026, 11, 1))
        self.assertEqual(before["slots"][0]["task_id"], "pregame-20261031T160000Z")
        self.assertEqual(after["slots"][0]["task_id"], "pregame-20261101T170000Z")

    def test_conflicting_or_missing_kickoff_fails_instead_of_reporting_empty_day(self):
        rows = [game("same", "2026-12-17T13:00:00-05:00"), game("same", "2026-12-17T20:15:00-05:00")]
        with self.assertRaisesRegex(ValueError, "conflicting kickoffs"):
            plan_slots(rows, DAY, DAY)
        with self.assertRaisesRegex(ValueError, "valid kickoff"):
            plan_slots([{"game_id": "missing", "kickoff": None}], DAY, DAY)


class ReadCalendarTests(unittest.TestCase):
    def test_uses_season_and_status_params_and_keeps_query_failures_visible(self):
        client = Mock()
        config = load_runtime_config({"GAMELENS_ACTIVE_SEASON": "2026"})
        client.query.return_value.result.return_value = []
        with patch.object(bigquery, "ScalarQueryParameter", wraps=bigquery.ScalarQueryParameter) as scalar, \
                patch.object(bigquery, "ArrayQueryParameter", wraps=bigquery.ArrayQueryParameter) as array:
            self.assertEqual(read_calendar(client, config, DAY, DAY, replay=False), [])
            scalar.assert_any_call("season", "STRING", "2026")
            array.assert_called_once_with("statuses", "STRING", ("scheduled",))

            read_calendar(client, config, DAY, DAY, replay=True)
            self.assertIn("final/ot", array.call_args.args[2])

        query = client.query.call_args.args[0]
        self.assertIn("nfl-stream-406420.League.schedule", query)
        self.assertIn("('regular season', 'postseason')", query)

        client.query.side_effect = RuntimeError("calendar unavailable")
        with self.assertRaisesRegex(RuntimeError, "calendar unavailable"):
            read_calendar(client, config, DAY, DAY, replay=False)
