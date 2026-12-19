# Meow / GameLens

## Find the code by task

| Task | Start here |
| --- | --- |
| Capture, preview, or recover a pregame snapshot | [Pregame operator guide](ops/pregame/README.md) and [`ops/pregame/`](ops/pregame) |
| Grade finished games, run a historical backfill, or build the grader image | [Claim Health operator guide](ops/claim_health/README.md) and [`ops/claim_health/`](ops/claim_health) |
| Find the PIT–CLE proofs and December 7 backfill | [Claim Health one-off tools](ops/claim_health/README.md#one-off-proofs-and-backfills) |
| Look up the rollout, current stage, or a past verification | [Learning Lite index](documentation/learning_lite/README.md) |
| Change the app, HTTP routes, product services, or BigQuery queries | [`app.py`](app.py), [`routes/`](routes), [`services/`](services), and [`queries/`](queries) |
| Change ranking, Facts, or claim-training logic | [`analytics/`](analytics) and [`agg/`](agg) |

## Start the app locally

```bash
export LOCAL_DEV_AUTH_BYPASS=true
export LOCAL_DEV_EMAIL=csells10@gmail.com
python app.py
```
