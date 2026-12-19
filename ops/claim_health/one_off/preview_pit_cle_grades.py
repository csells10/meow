"""Week 4 development grading proof. Default: read-only. Run from the learning-lite repo root."""
import argparse
import hashlib
import json
import struct
from collections import Counter
from agg.gamelens_training.update_claim_training_validation import build_actual_index, validate_training_row

GAME = "20261001_PIT@CLE"
CAP = "capture_62ecbfb862ef9f3ed05a5626"
RUN = "gamelens_2026_regular_season_learning_lite_ll3_v1"
DIGEST = "f7b37766f17aedd41b52293ed829241c355ca7600654c314eac81777fb5e804b"
EXPECTED = {"validated": 11, "not_validated": 6, "actual_neutral_or_mixed": 8, "unavailable": 0}

GRADE_FIELDS = (
    "validation_result", "validated_flag", "elevated_deserved_flag",
    "actual_team", "actual_side", "actual_gap", "actual_gap_bucket",
)


def compare_grade(row, proposed):
    stored = {field: row[field] for field in GRADE_FIELDS}
    expected = {field: proposed[field] for field in GRADE_FIELDS}
    if stored == expected:
        status = "already_matches"
    elif all(value is None for value in stored.values()):
        status = "would_update"
    else:
        status = "conflict"
    return {
        "claim_key": row["claim_key"], "status": status,
        "stored": stored, "expected": expected,
    }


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
    proposals = []
    for row in sorted(claims, key=lambda row: row["claim_key"]):
        proposed = validate_training_row(row, idx, abs_tol=.0001, pct_tol=.02)
        proposals.append(compare_grade(row, proposed))
    counts = Counter(p["expected"]["validation_result"] for p in proposals)
    statuses = Counter(p["status"] for p in proposals)
    return {"game": GAME, "mode":"read_only", "saved_claims": len(claims), "fact_rows":len(facts),
            "previously_graded":sum(r.get("validation_result") is not None for r in claims),
            "grades":{k:counts[k] for k in sorted(set(EXPECTED) | set(counts))},
            "matches_reference_counts":counts == Counter(EXPECTED),
            "would_update": statuses["would_update"],
            "already_matches": statuses["already_matches"],
            "conflicts": statuses["conflict"], "proposals": proposals}

PROJECT = "nfl-stream-406420"
DEST = "`nfl-stream-406420.GameLens_dev.claim_training_examples`"
FACTS = "`nfl-stream-406420.Analytics.game_team_metric_facts_2026`"
CAPTURE_SCOPE = "game_id=@game AND learning_run_id=@run AND capture_id=@capture"
WRITE_SCOPE = CAPTURE_SCOPE + " AND source_payload_sha256=@digest"
REFERENCE_GRADES = "27d8596c679e7910ce995e16ec08a4d6f3aba2531dbee7cfc04c3f62ea884f96"


def check_reference(proposals):
    # Hash the reviewed (claim key, seven fields) tuples. Use exact float bits.
    reviewed = []
    for proposal in sorted(proposals, key=lambda item: item["claim_key"]):
        grade = proposal["expected"].copy()
        if grade["actual_gap"] is not None:
            grade["actual_gap"] = struct.pack(">d", grade["actual_gap"]).hex()
        reviewed.append([proposal["claim_key"], *(grade[f] for f in GRADE_FIELDS)])
    encoded = json.dumps(reviewed, separators=(",", ":")).encode()
    if hashlib.sha256(encoded).hexdigest() != REFERENCE_GRADES:
        raise ValueError("Per-key grades differ from the reviewed December 6 preview.")


def write_dev(query, proposals):
    # The reference check and preview have already verified exactly 25 distinct keys.
    types = {"validated_flag": "BOOL", "elevated_deserved_flag": "BOOL", "actual_gap": "FLOAT64"}
    payload = []
    for item in proposals:
        row = {"claim_key": item["claim_key"], **item["expected"]}
        if row["actual_gap"] is not None:
            row["actual_gap"] = repr(row["actual_gap"])
        payload.append(row)
    columns = ", ".join(
        f"CAST(JSON_VALUE(j, '$.{f}') AS {types.get(f, 'STRING')}) AS {f}"
        for f in ("claim_key", *GRADE_FIELDS)
    )
    empty = " AND ".join(f"t.{f} IS NULL" for f in GRADE_FIELDS)
    equal = " AND ".join(f"(t.{f} IS NOT DISTINCT FROM e.{f})" for f in GRADE_FIELDS)
    assignments = ", ".join(f"{f} = e.{f}" for f in GRADE_FIELDS)
    joined = f"(SELECT * FROM {DEST} WHERE {WRITE_SCOPE}) t JOIN expected e USING (claim_key)"
    sql = f"""
        DECLARE changed INT64;
        DECLARE conflicting_keys STRING;
        BEGIN TRANSACTION;
        CREATE TEMP TABLE expected AS
          SELECT {columns} FROM UNNEST(JSON_QUERY_ARRAY(@grades)) j;
        ASSERT (SELECT COUNT(*) FROM {DEST} WHERE {CAPTURE_SCOPE}) = 25
          AS 'Game/run/capture row count changed';
        ASSERT (SELECT COUNT(DISTINCT t.claim_key) FROM {joined}) = 25
          AS 'Missing, duplicate, or mismatched development claim identity';
        SET conflicting_keys = (
          SELECT STRING_AGG(t.claim_key, ', ' ORDER BY t.claim_key) FROM {joined}
          WHERE NOT ({empty}) AND NOT ({equal})
        );
        IF conflicting_keys IS NOT NULL THEN
          RAISE USING MESSAGE = CONCAT('Conflicting stored grade(s): ', conflicting_keys);
        END IF;
        UPDATE {DEST} AS t SET {assignments} FROM expected AS e
          WHERE {WRITE_SCOPE} AND t.claim_key=e.claim_key AND {empty};
        SET changed = @@row_count;
        ASSERT (SELECT COUNTIF({equal}) FROM {joined}) = 25
          AS 'Per-key grade verification failed inside transaction';
        COMMIT TRANSACTION;
        SELECT changed AS changed_rows;
    """
    receipt = query(sql, game=GAME, run=RUN, capture=CAP, digest=DIGEST,
                    grades=json.dumps(payload, allow_nan=False))
    return receipt[0]["changed_rows"]


def main():
    from google.cloud import bigquery as bq

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-dev", action="store_true", help="Save the reviewed PIT-CLE grades in development")
    args = parser.parse_args()
    client = bq.Client(project=PROJECT)

    def query(sql, **params):
        config = bq.QueryJobConfig(use_query_cache=False, query_parameters=[
            bq.ScalarQueryParameter(name, "STRING", value) for name, value in params.items()
        ])
        return [dict(row) for row in client.query(sql, job_config=config).result()]

    def read_claims():
        return query(f"SELECT * FROM {DEST} WHERE {CAPTURE_SCOPE}", game=GAME, run=RUN, capture=CAP)

    facts = query(f"""SELECT * FROM {FACTS} WHERE game_id=@game AND value IS NOT NULL
                   AND comparison_direction IN ('higher','lower')""", game=GAME)
    result = preview(read_claims(), facts)
    if not args.write_dev or result["conflicts"]:
        print(json.dumps(result, indent=2))
    if result["conflicts"]:
        raise SystemExit("Conflicting grade fields. See the claim keys above.")
    if result["fact_rows"] != 94 or not result["matches_reference_counts"]:
        raise SystemExit("Facts or grade counts differ from the reference.")
    check_reference(result["proposals"])
    if args.write_dev:
        changed = write_dev(query, result["proposals"])
        readback = preview(read_claims(), facts)
        check_reference(readback["proposals"])
        if readback["already_matches"] != 25:
            mismatches = [p for p in readback["proposals"] if p["status"] != "already_matches"]
            raise SystemExit("Fresh readback mismatch: " + json.dumps(mismatches))
        print(json.dumps({"game": GAME, "mode": "write_dev", "changed_rows": changed,
                          "verified_claim_keys": readback["already_matches"],
                          "conflicts": readback["conflicts"], "grades": readback["grades"]}, indent=2))


if __name__ == "__main__":
    main()
