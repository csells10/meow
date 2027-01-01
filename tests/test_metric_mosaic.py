"""Local fixture tests; no live BigQuery, Firebase or deployment."""
import os
import unittest
from collections import Counter
from datetime import date, datetime, timezone
from unittest.mock import patch

from flask import Flask

from routes.admin_claim_health_routes import admin_claim_health_routes
from runtime_config import load_runtime_config
from services import metric_mosaic
from services import admin_claim_health_season as season_service


ROUTE = "/admin/gamelens/claim-health/season"
DEV_ENV = {
    "GAMELENS_ENVIRONMENT": "dev", "GAMELENS_PROJECT_ID": "nfl-stream-406420",
    "GAMELENS_RUN_MODE": "daily", "GAMELENS_ACTIVE_SEASON": "2026",
    "GAMELENS_LEAGUE_DATASET": "League_dev", "GAMELENS_SCORES_DATASET": "Scores_dev",
    "GAMELENS_ANALYTICS_DATASET": "Analytics_dev", "GCS_BUCKET_NAME": "gamelens-dev-fixtures",
    "LOCAL_DEV_AUTH_BYPASS": "false",
}
READ_MOSAIC = metric_mosaic.read_mosaic_rows
READ_LEGACY = season_service._read_rows
AREA = "Offensive Output"
CAPTURE = datetime(2026, 12, 13, 16, 0, tzinfo=timezone.utc)
KICKOFF = datetime(2026, 12, 13, 18, 0, tzinfo=timezone.utc)


def group(category, metric, association, grade, n=1):
    return dict(core_area=AREA, category_key=category, metric_key=metric,
                association=association, validation_result=grade, claim_count=n)


def fixture(game_id, groups, *, evidence="observed", model_result="correct", strength="Strong Profile",
            confidence="Medium", status="graded", game_status="final"):
    observed = evidence == "observed"
    pick = "CHI" if model_result in {"correct", "incorrect"} else None
    row = dict(season="2026", game_id=game_id, game_date=date(2026, 12, 13),
               season_phase="regular", week_label="Week 14", game_status=game_status,
               stored_status=status, evidence=evidence, model_result=model_result,
               predicted_team=pick, actual_winner="CHI", final_away_total=17, final_home_total=10,
               profile_type="example", profile_strength=strength, outcome_confidence=confidence,
               matchup_label=f"{strength} / {confidence} Outcome Confidence" if strength else None,
               raw_confidence="High" if observed else confidence,
               grading_version="captured_v1" if observed else "historical_v1",
               model_version="model-1" if observed else None, ruleset_version="rules-1" if observed else None,
               learning_run_id="run-1" if observed else None,
               builder_source_sha256=None if observed else "builder-1",
               payload_sha256="hash-1", capture_id="capture-1" if observed else None,
               captured_at=CAPTURE if observed else None, scheduled_kickoff=KICKOFF if observed else None,
               lineage_ok=True, identity_count=1, grade_groups=groups, claim_details=[],
               detail_lineage_json=None)
    old = dict(game_id=game_id, game_date=row["game_date"], season_phase="regular", week_label="Week 14",
               game_status=game_status, away_team="CHI", home_team="MIA", away_score=17, home_score=10,
               actual_winner="CHI", stored_status=status, evidence=evidence, model_result=model_result,
               picked_team=pick, snapshot_no_pick=model_result == "no pick", profile_type="example",
               profile_strength_label=strength, outcome_confidence_label=confidence,
               capture_id=row["capture_id"], captured_at=row["captured_at"],
               scheduled_kickoff=row["scheduled_kickoff"], model_version=row["model_version"],
               ruleset_version=row["ruleset_version"], payload_sha256=row["payload_sha256"],
               grade_groups=[{k: g[k] for k in ("core_area", "validation_result", "claim_count")}
                             for g in groups], claim_details=[])
    return old, row


def detail(key, g):
    return dict(claim_key=key, claim_text="Stored football claim", claim_type="metric_highlight",
                core_area=g["core_area"], category=g["category_key"], metric=g["metric_key"],
                source_field_path="matchup_breakdown.metric_highlights[0]", area_source="payload",
                source_core_area=None, claimed_team="CHI", claimed_side="away", actual_team="CHI",
                actual_side="away", actual_gap_bucket="clear_edge", association=g["association"],
                validation_result=g["validation_result"], actual_gap=0.1)


class TestMetricMosaic(unittest.TestCase):
    def setUp(self):
        app = Flask(__name__)
        app.register_blueprint(admin_claim_health_routes)
        self.client = app.test_client()
        for path, name in (
            ("services.admin_claim_health_season._read_rows", "legacy"),
            ("services.metric_mosaic.read_mosaic_rows", "mosaic"),
            ("auth.firebase_auth.verify_firebase_request", "verify"),
        ):
            p = patch(path)
            setattr(self, name, p.start())
            self.addCleanup(p.stop)
        self.verify.return_value = {"gamelens_user": {"role": "admin"}}, None
        p = patch.dict(os.environ, DEV_ENV, clear=True)
        p.start()
        self.addCleanup(p.stop)
        self.a, self.ma = fixture("20261213_CHI@MIA", [
            group("Offensive Rhythm", "1st_down_rate", "direct_metric", "validated"),
            group(None, "1st_down_rate", "summary_proxy", "not_validated"),
        ])
        self.b, self.mb = fixture("20261213_IND@PHI", [
            group("Offensive Rhythm", "1st_down_rate", "direct_metric", "actual_neutral_or_mixed"),
            group(None, None, "no_metric", "unavailable"),
        ], evidence="reconstructed", model_result="no decision", strength="No Clear Edge", confidence="Low")
        self.pending, _ = fixture("20261214_PIT@JAX", [], evidence=None, model_result=None,
                                  strength=None, confidence=None, status=None, game_status="scheduled")
        self.unavailable, _ = fixture("20261213_ATL@CLE", [], evidence="unavailable", model_result=None,
                                      strength=None, confidence=None, status="unavailable")
        self.legacy.return_value = [self.a, self.b, self.pending, self.unavailable]
        self.mosaic.return_value = [self.ma, self.mb]

    def test_legacy_not_opted_in_is_unchanged_and_no_new_read(self):
        r = self.client.get(ROUTE)
        self.assertEqual(r.status_code, 200)
        self.assertNotIn("mosaic", r.json)
        self.legacy.assert_called_once_with("2026", None, None, None)
        self.mosaic.assert_not_called()

    def test_week_counts_filters_versions_pending_and_no_decision(self):
        base = self.client.get(ROUTE, query_string={"phase": "regular", "week": "Week 14"}).json
        r = self.client.get(ROUTE, query_string={"phase": "regular", "week": "Week 14", "include": "mosaic"})
        self.assertEqual(r.status_code, 200, r.json)
        body = r.json
        self.assertEqual(body["summary"], base["summary"])
        self.assertEqual(len(body["games"]), 4)
        runtime = self.legacy.call_args.kwargs["runtime"]
        self.assertEqual(runtime.environment, "dev")
        self.mosaic.assert_called_once_with("2026", "regular", "Week 14", None, runtime)
        m = body["mosaic"]
        self.assertEqual(m["contract_version"], "metric_mosaic_v1")
        area = m["areas"][0]
        self.assertEqual(area["counts"]["total"], 4)
        self.assertEqual(area["counts"]["eligible"], 3)
        self.assertEqual(area["counts"]["validation_rate"], 1/3)
        met = m["metric_map"][0]["metrics"][0]
        self.assertEqual(met["metric_key"], "1st_down_rate")
        self.assertEqual((met["counts"]["eligible"], met["distinct_games"]), (3, 2))
        self.assertEqual(met["association_counts"], {"direct_metric": 2, "summary_proxy": 1})
        self.assertEqual(len(m["versions"]), 2)
        outcomes = {row["evidence"]: row for row in m["matchup_reads"]}
        self.assertEqual(outcomes["observed"]["correct"], 1)
        self.assertEqual(outcomes["reconstructed"]["no_decision"], 1)
        self.assertIsNone(outcomes["reconstructed"]["accuracy"])
        self.assertEqual(outcomes["unknown"]["pending"], 1)
        self.assertEqual(outcomes["unavailable"]["unavailable"], 1)
        filtered = self.client.get(ROUTE, query_string={
            "phase": "regular", "week": "Week 14", "include": "mosaic",
            "mosaic_profile_strength": "Strong Profile", "mosaic_outcome_confidence": "Medium",
        }).json
        self.assertEqual(filtered["summary"], base["summary"])
        self.assertEqual(filtered["mosaic"]["areas"][0]["counts"]["eligible"], 2)
        self.assertEqual(sum(g["mosaic"]["matches_filters"] for g in filtered["games"]), 1)
        empty = self.client.get(ROUTE, query_string={
            "phase": "regular", "week": "Week 14", "include": "mosaic",
            "mosaic_profile_strength": "Strong Profile", "mosaic_outcome_confidence": "Low",
        }).json
        self.assertEqual(empty["mosaic"]["matchup_reads"], [])
        self.assertEqual(empty["mosaic"]["areas"], [])
        unknown = self.client.get(ROUTE, query_string={
            "include": "mosaic", "mosaic_profile_strength": "__unknown__",
        }).json
        self.assertEqual(sum(g["games"] for g in unknown["mosaic"]["matchup_reads"]), 2)

    def test_compact_contributors_reconstruct_metric_map_without_duplication(self):
        body = self.client.get(ROUTE, query_string={
            "phase": "regular", "week": "Week 14", "include": "mosaic",
        }).json
        grade_totals, associations, contributing = Counter(), Counter(), set()
        for game in body["games"]:
            mosaic = game["mosaic"]
            self.assertNotIn("metric_map", mosaic)
            for area in mosaic["areas"]:
                self.assertNotIn("counts", area)
                for category in area["categories"]:
                    for metric in category["metrics"]:
                        self.assertTrue(set(metric["counts"]).issubset(metric_mosaic.GRADES.values()))
                        if area["area"] == AREA and metric["metric_key"] == "1st_down_rate":
                            grade_totals.update(metric["counts"])
                            associations.update(metric["association_counts"])
                            contributing.add(game["game_id"])
        map_node = body["mosaic"]["metric_map"][0]["metrics"][0]
        self.assertEqual(dict(grade_totals), {
            "validated": 1, "not_validated": 1, "neutral_mixed": 1,
        })
        self.assertEqual(dict(associations), map_node["association_counts"])
        self.assertEqual(len(contributing), map_node["distinct_games"])
        self.assertEqual(sum(grade_totals.values()), map_node["counts"]["total"])

    def test_season_contains_week_breakdown_no_game_details(self):
        r = self.client.get(ROUTE, query_string={"include": "mosaic"})
        self.assertEqual(r.status_code, 200, r.json)
        self.assertEqual(r.json["mosaic"]["matchup_reads"][0]["games"], 1)
        self.assertEqual(r.json["weeks"][0]["mosaic"]["areas"][0]["counts"]["total"], 4)
        self.assertNotIn("games", r.json["weeks"][0])

    def test_game_detail_preserves_claim_ids_calibrated_and_raw_labels(self):
        self.ma["claim_details"] = [detail(f"claim-{i}", g) for i, g in enumerate(self.ma["grade_groups"])]
        self.ma["detail_lineage_json"] = '{"capture_id":"capture-1"}'
        self.a["claim_details"] = [dict(claim_id=d["claim_key"], core_area=d["core_area"],
                                        claim_text=d["claim_text"], validation_result=d["validation_result"])
                                   for d in self.ma["claim_details"]]
        self.legacy.return_value = [self.a]
        self.mosaic.return_value = [self.ma]
        r = self.client.get(ROUTE, query_string={"include": "mosaic", "game_id": self.a["game_id"]})
        self.assertEqual(r.status_code, 200, r.json)
        game = r.json["game"]
        identity = game["mosaic"]["evidence_identity"]
        self.assertEqual(identity["raw_confidence"], "High")
        self.assertEqual(identity["outcome_confidence"], "Medium")
        self.assertEqual(identity["capture_id"], "capture-1")
        self.assertEqual(game["claims"][0]["claim_id"], "claim-0")
        self.assertEqual(game["claims"][0]["metric_key"], "1st_down_rate")
        self.assertEqual(game["claims"][1]["association_kind"], "summary_proxy")
        self.assertIsNone(game["claims"][1]["category_key"])

    def test_invalid_filter_and_auth_rejected_before_reads(self):
        self.assertEqual(self.client.get(ROUTE, query_string={
            "include": "mosaic", "mosaic_profile_strength": " "
        }).status_code, 400)
        self.verify.return_value = {"gamelens_user": {"role": "viewer"}}, None
        self.assertEqual(self.client.get(ROUTE, query_string={"include": "mosaic"}).status_code, 403)
        self.legacy.assert_not_called()
        self.mosaic.assert_not_called()

    def test_lineage_duplicate_missing_and_invalid_grade_fail_closed(self):
        for candidate in ([dict(self.ma, lineage_ok=False), self.mb],
                          [self.ma, self.ma, self.mb],
                          [self.ma],
                          [dict(self.ma, grade_groups=[group(None, None, "no_metric", "invalid")]), self.mb]):
            with self.subTest(candidate=candidate):
                self.mosaic.return_value = candidate
                r = self.client.get(ROUTE, query_string={"include": "mosaic"})
                self.assertEqual(r.status_code, 500)
                self.assertEqual(r.json["error"], "claim_health_query_failed")

    def test_dev_queries_bind_both_reads_to_dev_and_scope_parameters(self):
        runtime = load_runtime_config(DEV_ENV)
        self.assertEqual(metric_mosaic.approved_tables(runtime)["SCHEDULE"], "nfl-stream-406420.League_dev.schedule")
        with patch("services.metric_mosaic.bigquery.Client") as client:
            client.return_value.query.return_value.result.return_value = []
            READ_LEGACY("2026", "regular", "Week 14", None, runtime=runtime)
            READ_MOSAIC("2026", "regular", "Week 14", None, runtime)
            calls = client.return_value.query.call_args_list
            self.assertEqual(len(calls), 2)
            for call in calls:
                query = call.args[0]
                for table in metric_mosaic.approved_tables(runtime).values():
                    self.assertIn(table, query)
                self.assertNotIn("nfl-stream-406420.GameLens.", query)
                self.assertNotIn("nfl-stream-406420.League.", query)
                self.assertNotIn("v_metric_mosaic_evidence_v1", query)
                self.assertEqual({p.name: p.value for p in call.kwargs["job_config"].query_parameters},
                                 {"season": "2026", "phase": "regular", "week": "Week 14", "game_id": None})
            self.assertIn("EXCEPT(detail_lineage_json,claim_details)", calls[1].args[0])
        production = load_runtime_config({})
        self.assertEqual(metric_mosaic.approved_tables(production)["REPORTS"], "nfl-stream-406420.GameLens.claim_health_games")
        self.assertEqual(metric_mosaic.approved_tables(production)["SCHEDULE"], "nfl-stream-406420.League.schedule")
        from dataclasses import replace
        with self.assertRaises(ValueError):
            metric_mosaic.approved_tables(replace(runtime, league_dataset="League"))
        with self.assertRaises(ValueError):
            metric_mosaic.approved_tables(replace(runtime, project_id="other-project"))


if __name__ == "__main__":
    unittest.main()
