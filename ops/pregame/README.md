# Pregame snapshot operations

Run the commands from the repository root in the NFL Python environment.

| Operation | Entry point |
| --- | --- |
| Run the same lead-window capture selection as Cloud Run | `python -m ops.pregame.capture_window` |
| Build a read-only preview for one scheduled game | `python -m ops.pregame.capture_window --preview-game GAME_ID` |
| Preview a single-game capture with explicit version and cohort settings | `python -m ops.pregame.capture_snapshot --help` |
| Inspect the narrowly scoped failed-snapshot recovery | `python -m ops.pregame.recover_snapshot --help` |
| Check runtime status and stored evidence | [`../claim_health/control.sh`](../claim_health/control.sh) and [the control runbook](../claim_health/README.md#configure-and-activate-pregame-capture) |

`capture_window.py` handles the scheduled capture execution. `capture_snapshot.py` handles an operator-directed game, and `recover_snapshot.py` handles the guarded repair workflow. The Cloud Run controller still uses the compatibility entry point [`run_pregame_window.py`](../../run_pregame_window.py), which supports the currently deployed image and the reorganized checkout. The other two existing pregame script paths also forward to these modules.

For the calendar-driven Cloud Tasks rollout and its evidence, start with the [Learning Lite index](../../documentation/learning_lite/README.md).
