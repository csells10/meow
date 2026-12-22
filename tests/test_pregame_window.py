import contextlib
import io
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tests._gcp_stubs import install_bigquery_stub

install_bigquery_stub()
import run_pregame_window as runner


class WindowTests(unittest.TestCase):
    def run_window(self, args, games, *, is_dev=True, environment=None):
        env = {"PREGAME_MODEL_VERSION": "test", "PREGAME_RULESET_VERSION": "rules",
               "PREGAME_LEARNING_RUN_ID": "season"}
        if environment is not None:
            env["GAMELENS_ENVIRONMENT"] = environment
        config = SimpleNamespace(is_dev=is_dev, run_mode="daily", project_id="test", active_season="2026")
        with contextlib.ExitStack() as stack:
            for ctx in (patch.dict(os.environ, env, clear=True), patch.object(sys, "argv", ["capture", *args]),
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()),
                        patch.object(runner, "load_runtime_config", return_value=config),
                        patch.object(runner.bigquery, "Client"), patch.object(runner, "BigQuerySingleGameEvidenceLoader")):
                stack.enter_context(ctx)
            discover = stack.enter_context(patch.object(runner, "upcoming", return_value=games))
            storage = stack.enter_context(patch.object(runner, "ScheduledStorage")).return_value
            service = stack.enter_context(patch.object(runner, "SnapshotCaptureService")).return_value
            storage.already_saved.side_effect = lambda game, run: game == "saved"
            service.capture_one.side_effect = lambda **kw: ({"status": "ok"} if kw["game_id"] != "broken"
                                                              else self.fail("fixture game failed"))
            result = runner.main()
        return result, discover, service.capture_one

    def test_repeat_and_partial_failure_do_not_block_other_games(self):
        result, _, capture = self.run_window(["--write"], ["saved", "broken", "next"])
        self.assertEqual(result, 1)
        self.assertEqual([c.kwargs["game_id"] for c in capture.call_args_list], ["broken", "next"])
        self.assertTrue(capture.call_args.kwargs["write"])

    def test_preview_runs_one_game_read_only(self):
        result, discover, capture = self.run_window(["--preview-game", "min-ne"], [])
        discover.assert_not_called()
        self.assertEqual(result, 0)
        self.assertFalse(capture.call_args.kwargs["write"])
        with self.assertRaises(SystemExit):
            self.run_window(["--preview-game", "min-ne", "--write"], [])

    def test_clock_window_excludes_kickoff_and_includes_lead_boundary(self):
        client = MagicMock()
        client.query.return_value.result.return_value = [{"gameID": "min-ne"}]
        self.assertEqual(runner.upcoming(client, "test", "2026", 60), ["min-ne"])
        sql = client.query.call_args.args[0]
        self.assertIn("> CURRENT_TIMESTAMP()", sql)
        self.assertIn("<=\n", sql)
        self.assertIn("INTERVAL @minutes MINUTE", sql)

    def test_production_requires_explicit_environment(self):
        with self.assertRaises(SystemExit):
            self.run_window(["--write"], ["next"], is_dev=False)
        result, _, capture = self.run_window(
            ["--write"], ["next"], is_dev=False, environment="production"
        )
        self.assertEqual(result, 0)
        self.assertTrue(capture.call_args.kwargs["write"])

    def test_failed_insert_job_advances_and_running_job_is_shared(self):
        from types import ModuleType
        api = ModuleType("google.api_core.exceptions")
        api.NotFound = type("NotFound", (Exception,), {})
        api.Conflict = type("Conflict", (Exception,), {})
        store = object.__new__(runner.ScheduledStorage)
        store.client = MagicMock()
        store.table_id = "test.dev.snapshots"
        store.runtime_config = SimpleNamespace(is_dev=False)
        running = SimpleNamespace(state="RUNNING", error_result=None)
        store.client.get_job.side_effect = [SimpleNamespace(state="DONE", error_result={"reason": "error"}), running]
        with patch.dict(sys.modules, {"google.api_core.exceptions": api}):
            actual = store._submit_insert({"game_id": "min-ne", "learning_run_id": "season",
                                           "scheduled_kickoff": datetime.now(timezone.utc) + timedelta(minutes=5)})
        self.assertIs(actual, running)
        self.assertTrue(store.client.get_job.call_args.args[0].endswith("_1"))
        self.assertTrue(store.client.get_job.call_args.args[0].startswith("gamelens_capture_production_"))
        store.client.query.assert_not_called()
