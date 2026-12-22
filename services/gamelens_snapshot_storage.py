"""Single-table, insert-only storage for Learning Lite LL-3."""

from __future__ import annotations

import json
from typing import Any, Mapping, Optional

from google.cloud import bigquery

from runtime_config import RuntimeConfig, gamelens_table
from services.gamelens_pregame_contract import (
    canonical_payload_json,
    payload_sha256,
    require_eligible_pregame_payload,
)


PREGAME_SNAPSHOTS_TABLE = "pregame_snapshots"

SNAPSHOT_SCHEMA_SIGNATURE = (
    ("capture_id", "STRING", "REQUIRED"),
    ("learning_run_id", "STRING", "REQUIRED"),
    ("game_id", "STRING", "REQUIRED"),
    ("environment", "STRING", "REQUIRED"),
    ("season", "STRING", "NULLABLE"),
    ("season_type", "STRING", "NULLABLE"),
    ("game_week", "STRING", "NULLABLE"),
    ("game_status", "STRING", "NULLABLE"),
    ("scheduled_kickoff", "TIMESTAMP", "REQUIRED"),
    ("captured_at", "TIMESTAMP", "REQUIRED"),
    ("capture_status", "STRING", "REQUIRED"),
    ("payload_sha256", "STRING", "REQUIRED"),
    ("response_payload", "JSON", "REQUIRED"),
    ("evidence_context", "JSON", "REQUIRED"),
    ("lens_tags", "STRING", "REPEATED"),
    ("ranking_context_available", "BOOLEAN", "NULLABLE"),
    ("ranking_context_reason", "STRING", "NULLABLE"),
    ("metric_source_date", "DATE", "NULLABLE"),
    ("ranking_as_of_date", "DATE", "NULLABLE"),
    ("metric_pipeline_run_id", "STRING", "NULLABLE"),
    ("model_version", "STRING", "NULLABLE"),
    ("ruleset_version", "STRING", "NULLABLE"),
)

SNAPSHOT_COLUMNS = tuple(field[0] for field in SNAPSHOT_SCHEMA_SIGNATURE)


class SnapshotStorageError(RuntimeError):
    pass


class SnapshotConflictError(SnapshotStorageError):
    pass


class SnapshotIntegrityError(SnapshotStorageError):
    pass


def _json_value(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


def _canonical_evidence_json(value: Mapping[str, Any]) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )


def _encoded_snapshot_json(row: Mapping[str, Any]) -> dict[str, str]:
    return {
        "response_payload": canonical_payload_json(row["response_payload"]),
        "evidence_context": _canonical_evidence_json(row["evidence_context"]),
    }


def _schema_signature(schema) -> tuple:
    return tuple(
        (field.name, field.field_type, field.mode)
        for field in schema
    )


def _display_json_value(value: Any) -> str:
    rendered = repr(value)
    return rendered if len(rendered) <= 160 else rendered[:157] + "..."


def _json_differences(candidate: Any, saved: Any, path: str = "$") -> list[dict]:
    differences = []
    if isinstance(candidate, Mapping) and isinstance(saved, Mapping):
        for key in sorted(set(candidate) | set(saved)):
            child_path = f"{path}.{key}"
            if key not in candidate or key not in saved:
                differences.append(
                    {
                        "path": child_path,
                        "candidate_type": (
                            type(candidate[key]).__name__
                            if key in candidate
                            else "missing"
                        ),
                        "saved_type": (
                            type(saved[key]).__name__
                            if key in saved
                            else "missing"
                        ),
                        "candidate_value": _display_json_value(
                            candidate.get(key)
                        ),
                        "saved_value": _display_json_value(saved.get(key)),
                    }
                )
                continue
            differences.extend(
                _json_differences(candidate[key], saved[key], child_path)
            )
        return differences

    if isinstance(candidate, list) and isinstance(saved, list):
        if len(candidate) != len(saved):
            differences.append(
                {
                    "path": path,
                    "candidate_type": "list",
                    "saved_type": "list",
                    "candidate_value": f"length={len(candidate)}",
                    "saved_value": f"length={len(saved)}",
                }
            )
        for index, (candidate_item, saved_item) in enumerate(
            zip(candidate, saved)
        ):
            differences.extend(
                _json_differences(
                    candidate_item,
                    saved_item,
                    f"{path}[{index}]",
                )
            )
        return differences

    if type(candidate) is not type(saved) or candidate != saved:
        differences.append(
            {
                "path": path,
                "candidate_type": type(candidate).__name__,
                "saved_type": type(saved).__name__,
                "candidate_value": _display_json_value(candidate),
                "saved_value": _display_json_value(saved),
            }
        )
    return differences


class BigQuerySnapshotStorage:
    """Verify and reconcile one immutable row in the configured snapshot table."""

    def __init__(
        self,
        *,
        client: bigquery.Client,
        runtime_config: RuntimeConfig,
    ):
        self.client = client
        self.runtime_config = runtime_config
        self.table_id = gamelens_table(
            runtime_config.project_id, runtime_config.environment, PREGAME_SNAPSHOTS_TABLE
        )

    def verify_table_contract(self) -> dict:
        """Fail closed unless the existing table matches the approved shape."""
        table = self.client.get_table(self.table_id)
        actual_schema = _schema_signature(table.schema)
        if actual_schema != SNAPSHOT_SCHEMA_SIGNATURE:
            raise SnapshotIntegrityError(
                f"snapshot_schema_mismatch:{actual_schema}"
            )

        partitioning = getattr(table, "time_partitioning", None)
        partition_field = getattr(partitioning, "field", None)
        if partition_field != "captured_at":
            raise SnapshotIntegrityError(
                f"snapshot_partition_mismatch:{partition_field}"
            )

        clustering = list(getattr(table, "clustering_fields", None) or [])
        if clustering != ["game_id", "season_type"]:
            raise SnapshotIntegrityError(
                f"snapshot_clustering_mismatch:{clustering}"
            )

        return {
            "status": "verified",
            "table": self.table_id,
            "field_count": len(actual_schema),
            "partition_field": partition_field,
            "clustering_fields": clustering,
        }

    def read_capture_rows(self, capture_id: str) -> list[dict]:
        columns = ", ".join(SNAPSHOT_COLUMNS)
        query = f"""
            SELECT {columns}
            FROM `{self.table_id}`
            WHERE capture_id = @capture_id
            ORDER BY captured_at
        """
        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(
                    "capture_id", "STRING", str(capture_id)
                )
            ]
        )
        rows = self.client.query(query, job_config=config).result()
        return [self._normalize_row(dict(row)) for row in rows]

    def read_snapshot(self, capture_id: str) -> Optional[dict]:
        rows = self.read_capture_rows(capture_id)
        if len(rows) > 1:
            raise SnapshotIntegrityError(
                f"duplicate_canonical_capture:{capture_id}:{len(rows)}"
            )
        return rows[0] if rows else None

    def inspect_existing_candidate(self, row: Mapping[str, Any]) -> dict:
        """Compare one candidate with its stored row without running DML."""
        candidate = self._validate_candidate_row(row)
        self.verify_table_contract()
        saved_rows = self.read_capture_rows(candidate["capture_id"])
        if len(saved_rows) != 1:
            raise SnapshotIntegrityError(
                "inspection_canonical_row_count:"
                f"{candidate['capture_id']}:{len(saved_rows)}"
            )

        saved = saved_rows[0]
        saved_payload = saved.get("response_payload")
        if not isinstance(saved_payload, Mapping):
            raise SnapshotIntegrityError("stored_payload_not_json_object")
        require_eligible_pregame_payload(
            payload=saved_payload,
            game_id=saved.get("game_id"),
            captured_at=saved.get("captured_at"),
            scheduled_kickoff=saved.get("scheduled_kickoff"),
        )
        differences = _json_differences(
            candidate["response_payload"],
            saved_payload,
        )
        return {
            "inspection": "read_only",
            "row_count": 1,
            "stored_payload_sha256": saved.get("payload_sha256"),
            "fresh_readback_sha256": payload_sha256(saved_payload),
            "candidate_payload_sha256": candidate["payload_sha256"],
            "payloads_semantically_equal": (
                candidate["response_payload"] == saved_payload
            ),
            "payload_difference_count": len(differences),
            "payload_differences": differences[:25],
            "payload_differences_truncated": len(differences) > 25,
            "stored_captured_at": saved.get("captured_at"),
        }

    def reconcile_snapshot(self, row: Mapping[str, Any]) -> dict:
        """Insert once; return no-op for identity; reject every conflict."""
        candidate = self._validate_candidate_row(row)
        self.verify_table_contract()

        existing_rows = self.read_capture_rows(candidate["capture_id"])
        if len(existing_rows) > 1:
            raise SnapshotIntegrityError(
                "duplicate_canonical_capture:"
                f"{candidate['capture_id']}:{len(existing_rows)}"
            )
        if existing_rows:
            return self._classify_existing(candidate, existing_rows[0])

        self._verify_json_round_trip(candidate)
        job = self._submit_insert(candidate)
        job.result()
        affected = getattr(job, "num_dml_affected_rows", None)
        if affected not in {0, 1}:
            raise SnapshotIntegrityError(
                f"unexpected_insert_count:{affected}"
            )

        saved_rows = self.read_capture_rows(candidate["capture_id"])
        if len(saved_rows) != 1:
            raise SnapshotIntegrityError(
                "canonical_row_count_after_insert:"
                f"{candidate['capture_id']}:{len(saved_rows)}"
            )

        classification = self._classify_existing(candidate, saved_rows[0])
        if classification["status"] != "identical_no_op":
            raise SnapshotIntegrityError("insert_readback_not_identical")
        if affected == 1:
            classification["status"] = "inserted"
            classification["material_change"] = True
        return classification

    def _verify_json_round_trip(self, candidate: dict) -> None:
        # BigQuery's exact parser can reject Python FLOAT64 values with a
        # different decimal spelling. Check the parsed values before DML.
        encoded = _encoded_snapshot_json(candidate)
        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(name, "STRING", value)
                for name, value in encoded.items()
            ]
        )
        query = """
            SELECT
                TO_JSON_STRING(PARSE_JSON(@response_payload, wide_number_mode => 'round'))
                    AS response_payload,
                TO_JSON_STRING(PARSE_JSON(@evidence_context, wide_number_mode => 'round'))
                    AS evidence_context
        """
        parsed = next(iter(self.client.query(query, job_config=config).result()))
        parsed_payload = canonical_payload_json(_json_value(parsed["response_payload"]))
        if parsed_payload != encoded["response_payload"]:
            raise SnapshotIntegrityError("response_payload_changed_by_bigquery_json_parse")
        parsed_evidence = _json_value(parsed["evidence_context"])
        if parsed_evidence != json.loads(encoded["evidence_context"]):
            raise SnapshotIntegrityError("evidence_context_changed_by_bigquery_json_parse")

    def _submit_insert(self, candidate):
        return self.client.query(
            self._insert_if_absent_sql(), job_config=self._insert_job_config(candidate)
        )

    def _classify_existing(self, candidate: dict, saved: dict) -> dict:
        saved_payload_json = self._validate_saved_row(saved)
        candidate_payload_json = canonical_payload_json(
            candidate["response_payload"]
        )
        same_hash = (
            saved["payload_sha256"] == candidate["payload_sha256"]
        )
        same_payload = saved_payload_json == candidate_payload_json
        if not same_hash or not same_payload:
            raise SnapshotConflictError(
                "canonical_capture_conflict:"
                f"{candidate['capture_id']}:"
                f"stored={saved['payload_sha256']}:"
                f"candidate={candidate['payload_sha256']}"
            )

        return {
            "status": "identical_no_op",
            "material_change": False,
            "table": self.table_id,
            "capture_id": candidate["capture_id"],
            "payload_sha256": candidate["payload_sha256"],
            "row_count": 1,
            "stored_captured_at": saved["captured_at"],
        }

    def _validate_candidate_row(self, row: Mapping[str, Any]) -> dict:
        candidate = dict(row)
        missing = [
            field
            for field in (
                "capture_id",
                "learning_run_id",
                "game_id",
                "environment",
                "scheduled_kickoff",
                "captured_at",
                "capture_status",
                "payload_sha256",
                "response_payload",
                "evidence_context",
                "model_version",
                "ruleset_version",
            )
            if candidate.get(field) in (None, "")
        ]
        if missing:
            raise ValueError(
                "snapshot row missing required fields: " + ",".join(missing)
            )
        if candidate["environment"] != self.runtime_config.environment:
            raise ValueError("snapshot row environment must match the capture environment")
        if candidate["capture_status"] != "captured":
            raise ValueError("snapshot row capture_status must be captured")
        if not isinstance(candidate["response_payload"], Mapping):
            raise TypeError("response_payload must be a mapping")
        if not isinstance(candidate["evidence_context"], Mapping):
            raise TypeError("evidence_context must be a mapping")

        tags = candidate.get("lens_tags") or []
        if not isinstance(tags, list) or any(
            not isinstance(tag, str) or not tag.strip()
            for tag in tags
        ):
            raise ValueError("lens_tags must be nonblank strings")
        candidate["lens_tags"] = tags

        require_eligible_pregame_payload(
            payload=candidate["response_payload"],
            game_id=candidate["game_id"],
            captured_at=candidate["captured_at"],
            scheduled_kickoff=candidate["scheduled_kickoff"],
        )
        fresh_hash = payload_sha256(candidate["response_payload"])
        if candidate["payload_sha256"] != fresh_hash:
            raise ValueError(
                "candidate_payload_hash_mismatch:"
                f"stored={candidate['payload_sha256']}:fresh={fresh_hash}"
            )
        _canonical_evidence_json(candidate["evidence_context"])
        return candidate

    def _validate_saved_row(self, saved: dict) -> str:
        payload = saved.get("response_payload")
        if not isinstance(payload, Mapping):
            raise SnapshotIntegrityError("stored_payload_not_json_object")
        require_eligible_pregame_payload(
            payload=payload,
            game_id=saved.get("game_id"),
            captured_at=saved.get("captured_at"),
            scheduled_kickoff=saved.get("scheduled_kickoff"),
        )
        fresh_hash = payload_sha256(payload)
        if saved.get("payload_sha256") != fresh_hash:
            raise SnapshotIntegrityError(
                "stored_payload_hash_mismatch:"
                f"stored={saved.get('payload_sha256')}:fresh={fresh_hash}"
            )
        return canonical_payload_json(payload)

    def _insert_job_config(self, row: dict):
        values = {
            "capture_id": ("STRING", row["capture_id"]),
            "learning_run_id": ("STRING", row["learning_run_id"]),
            "game_id": ("STRING", row["game_id"]),
            "environment": ("STRING", row["environment"]),
            "season": ("STRING", row.get("season")),
            "season_type": ("STRING", row.get("season_type")),
            "game_week": ("STRING", row.get("game_week")),
            "game_status": ("STRING", row.get("game_status")),
            "scheduled_kickoff": ("TIMESTAMP", row["scheduled_kickoff"]),
            "captured_at": ("TIMESTAMP", row["captured_at"]),
            "capture_status": ("STRING", row["capture_status"]),
            "payload_sha256": ("STRING", row["payload_sha256"]),
            "ranking_context_available": (
                "BOOL",
                row.get("ranking_context_available"),
            ),
            "ranking_context_reason": (
                "STRING",
                row.get("ranking_context_reason"),
            ),
            "metric_source_date": ("DATE", row.get("metric_source_date")),
            "ranking_as_of_date": ("DATE", row.get("ranking_as_of_date")),
            "metric_pipeline_run_id": (
                "STRING",
                row.get("metric_pipeline_run_id"),
            ),
            "model_version": ("STRING", row.get("model_version")),
            "ruleset_version": ("STRING", row.get("ruleset_version")),
        }
        values.update(
            (name, ("STRING", value))
            for name, value in _encoded_snapshot_json(row).items()
        )
        parameters = [
            bigquery.ScalarQueryParameter(name, type_name, value)
            for name, (type_name, value) in values.items()
        ]
        parameters.append(
            bigquery.ArrayQueryParameter(
                "lens_tags", "STRING", row.get("lens_tags") or []
            )
        )
        return bigquery.QueryJobConfig(query_parameters=parameters)

    def _insert_if_absent_sql(self) -> str:
        return f"""
            INSERT INTO `{self.table_id}` (
                {", ".join(SNAPSHOT_COLUMNS)}
            )
            SELECT
                @capture_id,
                @learning_run_id,
                @game_id,
                @environment,
                @season,
                @season_type,
                @game_week,
                @game_status,
                @scheduled_kickoff,
                @captured_at,
                @capture_status,
                @payload_sha256,
                PARSE_JSON(@response_payload, wide_number_mode => 'round'),
                PARSE_JSON(@evidence_context, wide_number_mode => 'round'),
                @lens_tags,
                @ranking_context_available,
                @ranking_context_reason,
                @metric_source_date,
                @ranking_as_of_date,
                @metric_pipeline_run_id,
                @model_version,
                @ruleset_version
            FROM (SELECT 1) AS source
            WHERE NOT EXISTS (
                SELECT 1
                FROM `{self.table_id}`
                WHERE capture_id = @capture_id
            )
        """

    @staticmethod
    def _normalize_row(row: dict) -> dict:
        row["response_payload"] = _json_value(row.get("response_payload"))
        row["evidence_context"] = _json_value(row.get("evidence_context"))
        row["lens_tags"] = list(row.get("lens_tags") or [])
        return row
