import unittest
from dataclasses import replace
from datetime import datetime
from unittest.mock import Mock, patch

from tests._gcp_stubs import install_bigquery_stub

install_bigquery_stub()

from runtime_config import load_runtime_config
from services import gamelens_pregame_dispatch as dispatch


NOW = datetime.fromisoformat("2026-12-18T08:05:00-05:00")
CONFIG = load_runtime_config({})
PROJECT = CONFIG.project_id
SETTINGS = {
    "GAMELENS_PREGAME_DISPATCH_MODE": "dispatch",
    "GAMELENS_PREGAME_TASK_INVOKER": f"test-invoker@{PROJECT}.iam.gserviceaccount.com",
    "GAMELENS_PREGAME_SCHEDULER_CALLER": f"test-caller@{PROJECT}.iam.gserviceaccount.com",
    "GAMELENS_PREGAME_SCHEDULER_AUDIENCE": "https://test-scheduler-target.run.app",
}


def row(game_id, kickoff):
    return {"game_id": game_id, "kickoff": datetime.fromisoformat(kickoff)}


class RefreshPlannerTests(unittest.TestCase):
    def test_off_and_controlled_replays_do_not_read_or_enqueue(self):
        replay = replace(CONFIG, environment="dev", run_mode="controlled_replay")
        with patch.object(dispatch, "read_calendar") as read, patch.object(dispatch, "enqueue_capture_slots") as enqueue:
            self.assertIsNone(dispatch.plan_after_refresh(CONFIG, {}, environ={}, now=NOW))
            self.assertIsNone(dispatch.plan_after_refresh(replay, {}, environ=SETTINGS, now=NOW))
        read.assert_not_called()
        enqueue.assert_not_called()

    def test_empty_dates_and_missing_refresh_have_different_statuses(self):
        settings = {"GAMELENS_PREGAME_DISPATCH_MODE": "preview"}
        with patch.object(dispatch, "read_calendar") as read:
            result = dispatch.plan_after_refresh(CONFIG, {}, environ=settings, now=NOW)
            empty = dispatch.plan_after_refresh(
                CONFIG, {"refreshed_game_ids": {"20261218": [], "20261219": []}}, environ=settings, now=NOW,
            )
        self.assertEqual(result["status"], "calendar_unavailable")
        self.assertEqual(result["skipped_dates"], ["20261218", "20261219"])
        self.assertEqual(empty["status"], "complete")
        self.assertEqual(empty["slots"], [])
        read.assert_not_called()

    def test_preview_reads_only_fresh_games_and_keeps_tomorrows_first_slot(self):
        settings = {"GAMELENS_PREGAME_DISPATCH_MODE": "preview"}
        refresh = {"refreshed_game_ids": {
            "20261217": ["yesterday"], "20261218": ["tonight"],
            "20261219": ["early-tomorrow", "late-tomorrow"], "20261220": ["later"],
        }}
        rows = [row("tonight", "2026-12-18T20:15:00-05:00"),
                row("early-tomorrow", "2026-12-19T08:45:00-05:00"),
                row("late-tomorrow", "2026-12-19T16:00:00-05:00")]
        with (
            patch("google.cloud.bigquery.Client"),
            patch.object(dispatch, "read_calendar", return_value=rows) as read,
            patch.object(dispatch, "enqueue_capture_slots") as enqueue,
        ):
            result = dispatch.plan_after_refresh(CONFIG, refresh, environ=settings, now=NOW)

        self.assertEqual(read.call_args.kwargs["game_ids"], ["early-tomorrow", "late-tomorrow", "tonight"])
        self.assertEqual([slot["scheduled_at_et"] for slot in result["slots"]], [
            "2026-12-18T19:30:00-05:00", "2026-12-18T20:00:00-05:00", "2026-12-19T08:00:00-05:00",
        ])
        self.assertEqual(result["uncovered_game_ids"], [])
        enqueue.assert_not_called()

    def test_verified_scheduler_can_enqueue_for_the_successful_date(self):
        refresh = {"refreshed_game_ids": {"20261218": ["tonight"]}}
        rows = [row("tonight", "2026-12-18T20:15:00-05:00")]
        receipt = {"enqueued": ["first"], "already_enqueued": ["second"], "failed_tasks": []}
        with (
            patch("google.cloud.bigquery.Client"),
            patch("google.oauth2.id_token.verify_oauth2_token", return_value={
                "email": SETTINGS["GAMELENS_PREGAME_SCHEDULER_CALLER"], "email_verified": True,
            }) as verify,
            patch.object(dispatch, "read_calendar", return_value=rows),
            patch.object(dispatch, "enqueue_capture_slots", return_value=receipt) as enqueue,
        ):
            result = dispatch.plan_after_refresh(CONFIG, refresh, authorization="Bearer sample-token",
                                                 environ=SETTINGS, now=NOW)

        self.assertEqual(verify.call_args.kwargs["audience"], SETTINGS["GAMELENS_PREGAME_SCHEDULER_AUDIENCE"])
        enqueue.assert_called_once_with(CONFIG, SETTINGS["GAMELENS_PREGAME_TASK_INVOKER"], result["slots"])
        self.assertEqual(result["status"], "partial_failure")
        self.assertEqual(result["skipped_dates"], ["20261219"])
        self.assertEqual(result["already_enqueued"], ["second"])

    def test_missing_token_wrong_sender_and_invalid_token_block_dispatch(self):
        with (
            patch("google.oauth2.id_token.verify_oauth2_token", return_value={
                "email": "wrong@example.com", "email_verified": True,
            }) as verify,
            patch.object(dispatch, "read_calendar") as read,
            patch.object(dispatch, "enqueue_capture_slots") as enqueue,
        ):
            for token in ("", "Bearer sample-token"):
                with self.subTest(token=token), self.assertRaises(PermissionError):
                    dispatch.plan_after_refresh(CONFIG, {}, authorization=token, environ=SETTINGS, now=NOW)
            verify.side_effect = ValueError("invalid OAuth token")
            with self.assertRaisesRegex(PermissionError, "verification failed"):
                dispatch.plan_after_refresh(CONFIG, {}, authorization="Bearer invalid", environ=SETTINGS, now=NOW)
        read.assert_not_called()
        enqueue.assert_not_called()


class EnqueueTests(unittest.TestCase):
    def test_create_tasks_uses_oauth_deduplicates_and_reports_partial_errors(self):
        from requests import HTTPError

        config = replace(CONFIG, environment="dev")
        slots = [{"task_id": name, "scheduled_at_utc": "2026-12-18T20:00:00+00:00"}
                 for name in ("first", "duplicate", "broken")]
        api = Mock()
        duplicate = Mock(status_code=409)
        duplicate.json.return_value = {"error": {"status": "ALREADY_EXISTS"}}
        failed = Mock(status_code=403)
        failed.raise_for_status.side_effect = HTTPError("permission denied")
        api.post.side_effect = [Mock(status_code=200), duplicate, failed]

        with (
            patch("google.auth.default", return_value=(Mock(), PROJECT)),
            patch("google.auth.transport.requests.AuthorizedSession") as session,
        ):
            session.return_value.__enter__.return_value = api
            invoker = SETTINGS["GAMELENS_PREGAME_TASK_INVOKER"]
            receipt = dispatch.enqueue_capture_slots(config, invoker, slots)

        self.assertEqual(receipt, {"enqueued": ["first"], "already_enqueued": ["duplicate"],
                                   "failed_tasks": [{"task_id": "broken", "error": "permission denied"}]})
        first = api.post.call_args_list[0]
        self.assertEqual(first.args[0], f"https://cloudtasks.googleapis.com/v2/projects/{PROJECT}/locations/us-central1/queues/gamelens-pregame-dispatch-dev/tasks")
        task = first.kwargs["json"]["task"]
        self.assertTrue(task["name"].endswith("/gamelens-pregame-dispatch-dev/tasks/first"))
        self.assertEqual(task["scheduleTime"], slots[0]["scheduled_at_utc"])
        request = task["httpRequest"]
        self.assertEqual(request["httpMethod"], "POST")
        self.assertTrue(request["url"].endswith("/jobs/gamelens-pregame-capture-dev:run"))
        self.assertEqual(request["oauthToken"], {"serviceAccountEmail": invoker,
                                                 "scope": "https://www.googleapis.com/auth/cloud-platform"})
