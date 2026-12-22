"""One-game LL4 proof. Run from the Meow repo root. Default: SELECT only."""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path.cwd()))
from agg.gamelens_training.build_claim_training_examples import extract_claim_rows, extract_payload_context
from services.gamelens_pregame_contract import payload_sha256

PROJECT = "nfl-stream-406420"
DEV = PROJECT + ".GameLens_dev"
DEST = f"`{DEV}.claim_training_examples`"
SNAP = f"`{DEV}.pregame_snapshots`"
GAME = "20261001_PIT@CLE"
CAP = "capture_62ecbfb862ef9f3ed05a5626"
RUN = "gamelens_2026_regular_season_learning_lite_ll3_v1"
HASH = "f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b"
MODEL = "game_service_a048842c"
MUTABLE = frozenset({'feature_build_stage', 'feature_status', 'feature_notes', 'pregame_abs_raw_gap', 'pregame_abs_percentile_gap', 'core_area_metric_count', 'same_direction_metric_count', 'opposing_signal_count', 'near_even_metric_count', 'core_area_agreement_rate', 'directional_edge_flag', 'elevated_candidate_flag', 'strong_language_allowed_flag', 'offense_finish_score', 'defensive_suppression_score', 'two_way_edge_score', 'disruption_upside_score', 'hidden_lean_score', 'confidence_cap_reason', 'feature_formula_version', 'actual_team', 'actual_side', 'validation_result', 'validated_flag', 'elevated_deserved_flag', 'actual_gap', 'actual_rank_gap', 'actual_percentile_gap', 'actual_gap_bucket', 'predicted_team', 'actual_winner', 'model_result', 'is_tie', 'final_away_total', 'final_home_total', 'final_margin_abs', 'final_margin_bucket', 'qa_read_v2', 'headline_claim_validation_rate', 'unique_claim_validation_rate', 'created_at', 'updated_at', 'extracted_at'})
def require(condition, message):
    if not condition:
        raise ValueError(message)

def candidates(payload):
    require(payload_sha256(payload) == HASH, "Payload no longer matches frozen evidence")
    ctx = extract_payload_context(payload, Path(CAP), Path(RUN), RUN, MODEL)
    ctx.update(source_payload_run=RUN, source_payload_path=f"{DEV}.pregame_snapshots#{CAP}")
    rows = extract_claim_rows(payload, ctx, 3)
    keys = sorted(r["claim_key"] for r in rows)
    require(len(set(keys)) == len(keys) == 25 and hashlib.sha256("\n".join(keys).encode()).hexdigest()
            == "6904ef4b2d3721370c91e1016373a04cffebf2b8f15ccd350dd466be595a0004", "Claim extraction differs from proof")
    for r in rows:
        require(r["game_id"] == GAME and r["season"] == "2026" and r["validation_result"] is None, "Unexpected claim context")
        r.update(learning_run_id=RUN, capture_id=CAP, source_payload_sha256=HASH,
                 extraction_version="ll4_pit_cle_proof_v1", extracted_at=datetime.now(timezone.utc).isoformat())
    return rows

def main():
    from google.cloud import bigquery as bq
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--write-dev", action="store_true")
    args = p.parse_args()
    client = bq.Client(project=PROJECT)
    def query(sql, params=(), job_id=None):
        cfg = bq.QueryJobConfig(query_parameters=[bq.ScalarQueryParameter(k,"STRING",v) for k,v in params])
        return list(client.query(sql,job_config=cfg,job_id=job_id).result())
    evidence = query(f"""SELECT TO_JSON_STRING(response_payload) AS raw, payload_sha256, game_id,
        learning_run_id, captured_at < scheduled_kickoff AS pregame, model_version
        FROM {SNAP} WHERE capture_id=@capture""",[("capture",CAP)])
    require(len(evidence)==1, "Expected exactly one captured row")
    e=evidence[0]
    require((e.game_id,e.learning_run_id,e.payload_sha256,e.model_version,e.pregame)==(GAME,RUN,HASH,MODEL,True),"Snapshot mismatch")
    payload=json.loads(e.raw)
    rows=candidates(json.loads(payload) if isinstance(payload,str) else payload)
    layout=query(f"""SELECT ordinal_position,column_name,data_type,is_nullable,is_partitioning_column,
      clustering_ordinal_position FROM `{DEV}.INFORMATION_SCHEMA.COLUMNS`
      WHERE table_name='claim_training_examples' AND ordinal_position IS NOT NULL ORDER BY ordinal_position""")
    sig="\n".join("|".join(str(v) if v is not None else "-" for v in x.values()) for x in layout)
    require(hashlib.sha256(sig.encode()).hexdigest()=="3d60a8909d598723c4d55d55c7bc6b30dd4293320be14f009a8cdd4a3e26cbcf","Destination schema changed")
    fields=[x.column_name for x in layout[:117]]
    for r in rows:
        require(all(r.get(x.column_name) is not None for x in layout if x.is_nullable=="NO"),"Missing required value")
    projections=", ".join(f"CAST(JSON_VALUE(j, '$.{x.column_name}') AS {x.data_type}) AS `{x.column_name}`" for x in layout[:117])
    expected=f"SELECT {projections} FROM UNNEST(JSON_QUERY_ARRAY(@claims)) j"
    scope="capture_id=@capture OR ((learning_run_id=@run OR run_id=@run) AND (game_id=@game OR STARTS_WITH(claim_key,CONCAT(LOWER(@game),'|'))))"
    imm=", ".join(f"`{f}`" for f in fields if f not in MUTABLE)
    stored=f"SELECT * FROM {DEST} WHERE {scope}"
    missing=f"SELECT {imm} FROM ({expected}) EXCEPT DISTINCT SELECT {imm} FROM ({stored})"
    params=[("claims",json.dumps(rows,allow_nan=False)),("capture",CAP),("run",RUN),("game",GAME)]
    def preview():
        q=query(f"SELECT (SELECT COUNT(*) FROM ({stored})) AS n,(SELECT COUNT(*) FROM ({missing})) AS m",params)[0]
        require((q.n,q.m) in ((0,25),(25,0)),f"Conflicting or partial destination: {q.n} overlapping, {q.m} unmatched")
        print(json.dumps(dict(game=GAME,existing=q.n,proposed_inserts=q.m,claim_keys=sorted(r['claim_key'] for r in rows)),indent=2))
        return q.m
    if preview() and args.write_dev:
        cols=", ".join(f"`{f}`" for f in fields)
        query(f"""BEGIN TRANSACTION;
          ASSERT (SELECT COUNT(*) FROM ({stored}))=0 AS 'Overlapping claims';
          INSERT INTO {DEST} ({cols}) {expected};
          ASSERT (SELECT COUNT(*) FROM ({stored}))=25 AND (SELECT COUNT(*) FROM ({missing}))=0 AS 'Readback mismatch';
          COMMIT TRANSACTION;""",params,job_id="ll4_pit_cle_claims_62ecbfb862ef_v1")
        require(preview()==0,"Fresh readback failed")
if __name__=="__main__":
    main()
