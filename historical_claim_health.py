"""Compatibility for earlier historical Claim Health commands and imports."""

import sys
from pathlib import Path

# Historical copies were also run from a terminal opened at the checkout.
sys.path.insert(0, str(Path.cwd()))

from ops.claim_health.backfill_historical import (
    CAR, CAR_KEYS, COHORT_HASH, CUTOFF, PIT, PIT_HASH, PIT_KEYS,
    check_reference, cohort, history_inputs, main, publish, read_schedule, reconstruct,
)
from ops.claim_health.report import (
    CLAIM_TEXT, GAME_FIELDS, GRADE_FIELDS, PROJECT, TABLE, add_claim_health_target_args,
    final_inputs, game_row, group, observed, report_schema, require, resolved_area, select, verify_rows,
)


if __name__ == "__main__":
    main()
