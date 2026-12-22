"""Compatibility entry point for `python -m ops.pregame.capture_snapshot`."""
import sys

from ops.pregame import capture_snapshot as implementation


if __name__ == "__main__":
    raise SystemExit(implementation.main())
else:
    sys.modules[__name__] = implementation
