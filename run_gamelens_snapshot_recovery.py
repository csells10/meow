"""Compatibility entry point for `python -m ops.pregame.recover_snapshot`."""
import sys

from ops.pregame import recover_snapshot as implementation


if __name__ == "__main__":
    raise SystemExit(implementation.main())
else:
    sys.modules[__name__] = implementation
