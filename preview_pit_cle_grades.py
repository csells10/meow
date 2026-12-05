"""Read-only Week 4 development grading proof. Run from the learning-lite repo root."""
import hashlib
import json
from collections import Counter
from agg.gamelens_training.update_claim_training_validation import build_actual_index, validate_training_row

GAME = "20261001_PIT@CLE"
CAP = "capture_62ecbfb862ef9f3ed05a5626"
RUN = "gamelens_2026_regular_season_learning_lite_ll3_v1"
DIGEST = "f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b"
EXPECTED = {"validated": 11, "not_validated": 6, "actual_neutral_or_mixed": 8, "unavailable": 0}

def preview(claims, facts):
    keys = sorted(r["claim_key"] for r in claims)
    if len(keys) != 25 or hashlib.sha256("\n".join(keys).encode()).hexdigest() != "6904ef4b2d3721370c91e1016373a04cffebf2b8f15ccd350dd466be595a0004":
        raise ValueError("The stored keys differ from the verified 25 claims.")
    if any((r["game_id"],r["capture_id"],r["learning_run_id"],r["source_payload_sha256"]) != (GAME,CAP,RUN,DIGEST) for r in claims):
        raise ValueError("Stored claim lineage differs.")
    seen = set()
    for f in facts:
        pair = (f["team_type"], f["metric"])
        if f["game_id"] != GAME or (f["team_type"], f["team_abv"]) not in (("away","PIT"),("home","CLE")) or not f["metric"] or pair in seen:
            raise ValueError(f"Unexpected or duplicate postgame fact: {pair}")
        seen.add(pair)
    idx = build_actual_index(facts)
    grades = {r["claim_key"]:validate_training_row(r,idx,abs_tol=.0001,pct_tol=.02)["validation_result"] for r in claims}
    counts = Counter(grades.values())
    return {"game": GAME, "mode":"read_only", "saved_claims": len(claims), "fact_rows":len(facts),
            "previously_graded":sum(r.get("validation_result") is not None for r in claims),
            "grades":{k:counts[k] for k in sorted(set(EXPECTED) | set(counts))},
            "matches_reference_counts":counts == Counter(EXPECTED)}

def main():
    from google.cloud import bigquery as bq
    client=bq.Client(project="nfl-stream-406420")
    def read(sql, **params):
        cfg=bq.QueryJobConfig(query_parameters=[bq.ScalarQueryParameter(k,"STRING",v) for k,v in params.items()])
        return [dict(r) for r in client.query(sql,job_config=cfg).result()]
    claims=read("""SELECT * FROM `nfl-stream-406420.GameLens_dev.claim_training_examples`
                  WHERE game_id=@game AND learning_run_id=@run AND capture_id=@capture""",game=GAME,run=RUN,capture=CAP)
    facts=read("""SELECT * FROM `nfl-stream-406420.Analytics.game_team_metric_facts_2026`
                 WHERE game_id=@game AND value IS NOT NULL AND comparison_direction IN ('higher','lower')""",game=GAME)
    result=preview(claims,facts)
    print(json.dumps(result,indent=2))
    if not result["matches_reference_counts"]:
        raise SystemExit("Reference counts differ; inspect the facts and individual grades before proceeding.")

if __name__=="__main__":
    main()
