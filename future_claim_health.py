"""Compatibility entry point for `python -m ops.claim_health.grade_observed`."""
import sys

from ops.claim_health import grade_observed as implementation


if __name__ == "__main__":
    implementation.main()
else:
    sys.modules[__name__] = implementation
