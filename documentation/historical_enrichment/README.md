# GameLens Historical Data Enrichment (2023–2025)

**December 29, 2026 ET · Production backfill complete and independently reconciled; Last Meeting destination testing resumes separately**

This independent analytical workstream was discovered during [Last Meeting Checkpoint 1](../last_meeting/Implementation_Plan.md#checkpoint-1--agree-on-the-contract-and-test-cases). It is not a prerequisite for the Last Meeting score-and-link feature and must not change its API contract, release scope, or the production grade shown on historical pages.

## Objective and scope

Reuse the existing GameLens algorithm against dated historical inputs and pair its replay outputs with verified postgame facts and final scores. Preserve these results as explicitly reconstructed historical evidence for analysis, training-data preparation, and future model research. The 2023–2025 seasons supplied development data for the algorithm in 2026; the owner confirms that the intended algorithm is unchanged. Pin the exact checked-in builder and dependencies before running any replay; this confirmation is not a substitute for version provenance.

Record all 855 qualifying regular-season and postseason finals in the coverage denominator, including 48 Week 1 games without sufficient same-season pregame evidence. The original planning scope was 807 candidate replays. The completed production backfill subsequently confirmed all 807 were reconstructed and graded (see closeout below).

### Checkpoint 1 — read-only audit results

| Season | Finals | Legacy records present | No legacy record | Legacy records without recognized terminal code | Claim Health production / dev records | Eligible pre-kickoff captures | Replay candidates |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 | 285 | 14 | 271 | 0 | 0 / 0 | 0 | 269 |
| 2024 | 285 | 18 | 267 | 4 | 0 / 0 | 0 | 269 |
| 2025 | 285 | 139 | 146 | 22 | 0 / 0 | 0 | 269 |
| Total | 855 | 171 | 684 | 26 | 0 / 0 | 0 | 807 |

No duplicate legacy game IDs were found in this cohort. The terminal-code screen tested the exact codes correct, incorrect, no_pick, tie, and no_decision; a nonmatching or null code is not proof of a failed prediction. Legacy rows are not proof of a pre-kickoff capture, and must not be overwritten or counted as observed evidence. Legacy absence and Claim Health absence are distinct measures.

| Dated evidence requirement | 2023 | 2024 | 2025 | Total |
| --- | ---: | ---: | ---: | ---: |
| Verified scores | 285 | 285 | 285 | 855 |
| Both teams' postgame facts | 285 | 285 | 285 | 855 |
| Both teams' dated prior metrics | 269 | 269 | 269 | 807 |
| Both teams' dated rankings | 269 | 269 | 269 | 807 |
| Candidate without legacy record | 257 | 254 | 134 | 645 |
| Candidate with legacy record | 12 | 15 | 135 | 162 |
| Week 1 unavailable (including 2 / 3 / 4 existing legacy rows) | 16 | 16 | 16 | 48 |

Candidate coverage is 807/855 = 94.4%. There are 39 Week 1 games with no legacy record, and 9 with a legacy record. The tested screen found no conflicting latest metrics, duplicate/improperly dated ranking rows, or duplicate/wrong-team eligible postgame fact rows. All nine required Analytics season input tables exist. The screen checks the presence and integrity of eligible rows, not successful payload reconstruction or full metric-registry compatibility on every game. Those required pilot and full-batch execution, now completed below.

Read-only BigQuery evidence (US, project nfl-stream-406420):

- [Inventory and table presence](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_cW092WMes47CoNfBAsFq-anUemAo!3sUS!23sWELCOME_PAGE)
- [Dated metrics, rankings, facts, scores and candidate counts](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_fUuA__PQaR2Z-BR49IPmmtpC4o5Q!3sUS!23sWELCOME_PAGE)
- [Legacy overlap, source sizes and pilot input readiness](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_0rWtlmMsP-CflC_f-f7POKph1NQW!3sUS!23sWELCOME_PAGE)
- [Audit job metadata and billed bytes](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_ygdKamfxCEegNx-HLnQmMkt64IFx!3sUS!23sWELCOME_PAGE)

The three main jobs were SELECT statements: 62,914,560; 123,731,968; and 136,314,880 billed bytes (322,961,408 bytes total, 308 MiB). The nine Analytics tables total 1,017,190,730 logical bytes and 1,804,550 rows. At an illustrative $6.25/TiB, one full scan of those nine tables is about $0.006; this is not a measured cloud charge and excludes other tables, repeat scans, minimum billing, compute, and storage. Measure the actual replay cost and runtime before scaling.

## Week 1 research backlog — deferred, not discarded

**Opportunity:** Week 1 is a separate predictive modeling problem, not merely a missing-data cleanup. Each year's 16 Week 1 finals lack qualifying same-season pregame metrics/ranks under the current strict earlier-date window. Preserve all 48 scores and postgame fact records; retain an explicit unavailable reason, not a synthetic No Pick or incorrect prediction. They remain part of the historical denominator but not of the replay accuracy denominator.

Research in a separate future initiative:
- Establish the Week 1 input contract and investigate previous-season metrics, roster/coaching/QB changes, and whether preseason evidence adds signal.
- Compare a dedicated Week 1 approach with the present unavailable/no-action baseline and evaluate confidence/calibration separately; avoid hindsight and use season-held-out or forward-time tests.
- Investigate historical input availability and dates before proposing algorithm changes. No method, implementation, or production release is authorized by this backlog.

This omission is acceptable for the current workstream but material to interpreting any full-season performance claim. Document the exclusion on all historical performance reports.

## Data governance and production safeguards

- Production inputs are SELECT-only: League.schedule, Scores.scores, Analytics.team_metrics_windowed_YYYY, Analytics.team_metric_rankings_YYYY, Analytics.game_team_metric_facts_YYYY. Use only prior-date metrics/rankings for the builder, including the correct postseason window. Keep scores and postgame facts separate and use only in grading. Separate tables alone do not prove time correctness; enforce metric data_date < game_date, ranking as_of_date < game_date and source_data_date < game_date where present. Preserve the lineage and dated selection.
- Use the existing [historical backfill](../../ops/claim_health/backfill_historical.py), [shared report](../../ops/claim_health/report.py) and [pregame builder](../../services/game_service.py) as references. The historical path constructs pregame-only evidence with final_score=None; the report grades against separately fetched facts/scores. The builder avoids the live completed-game path that can insert legacy model outcomes.
- Keep replay evidence labeled reconstructed (not observed, not original saved pregame). Store the replay input dates, builder source hash, pinned commit/dependency versions, payload hash, result and grading version. No invented pre-kickoff capture times or snapshot IDs. The 2023–2025 seasons were development data, so historical replay accuracy is not independent prospective performance; do not silently mix it with observed 2026 results or train on test targets without time-aware validation.
- The original audit and pilots were read-only with no production writes. Following the successful full preview and an empty-destination inventory, the owner elected to perform a specifically scoped additive 2023–2025 production backfill into existing GameLens.claim_health_games. This supersedes the pilot-only no-insert restriction for that completed operation only. No further production writes, updates, deletes, schema changes, live endpoint calls that may write, deployments, scheduler/IAM changes, or merges to main are authorized by this closeout. No Tank01 fetches or algorithm/frontend changes. Preserve legacy and existing 2026 records.
- The existing CLI permits earlier seasons with --all and defaults to dev, but it has no narrowly scoped earlier-season pilot flag. Its existing --write-dev path targets the shared GameLens_dev.claim_health_games table and publishes a season-sized cohort, while --write can target production. **Do not use either write flag for this pilot.** Reuse existing functions in a narrowly allowlisted local runner after approval. Derive output from exact historical IDs; no writes to existing shared dev or production tables.
- For pilot, prefer a temporary local artifact only, with write operations blocked by construction. If a separate development persistence demonstration is desired, propose a dedicated isolated dev table (e.g. GameLens_dev.historical_enrichment_pilot) and verify the identity cannot write production, target is explicit, schema and idempotency tested, maximum bytes billed configured, and permission separately approved. The example table does not exist by implication and must not be created at Checkpoint 2.

## Delivery checkpoints

1. **Read-only audit — complete.** Inventory source and outcome records, identify 807 candidates/48 exclusions, review historical code and estimate scan size. No application data writes.
2. **Documentation — complete when committed and verified.** Record this evidence, governance, Week 1 research and proposed pilot in this branch only. No application code or cloud configuration changes.
3. **Review and approval — complete.** Owner approved the isolated three-game pilot with read-only cloud access and local-only results, then approved additional controls and the subsequent expansion separately.
4. **Isolated pilot — complete.** Three approved cases plus two additional controls passed. The owner subsequently ran the three full-season read-only previews, then the separately approved production append after checking target inventory. Details below.

### Original pilot (Checkpoint 4, executed)

| Game ID | NFL season / phase | Verified final (away–home) | Why |
| --- | --- | --- | --- |
| 20230924_IND@BAL | 2023 regular | IND 22–19 BAL | Older-season final/OT; missing legacy record |
| 20240113_MIA@KC | 2023 postseason | MIA 7–26 KC | Wild Card postseason window; missing legacy record |
| 20241201_TEN@WSH | 2024 regular | TEN 19–42 WSH | Second season; missing legacy record |

All three passed the dated-input presence, rankings, facts, and score screen. This is the three-game initial subset of the Last Meeting pending cases from 2023–2025; it does not cover every season or verify any live destination. Before any 807-game expansion, add an approved 2025 control, a Week 1 unavailable control, and reconcile replay outputs for the existing legacy cohort without overwriting it. The two 2026 pending Last Meeting destinations are outside this enrichment scope.

Pilot acceptance:
- Exact ID allowlist; no extra game processed; verify historical team order and final totals.
- Each candidate produces a valid reconstructed payload from qualifying prior-day inputs; rankings and facts validate; record model pick/No Pick/tie, outcome, claim counts/grades, hashes, date/version lineage and missing-input reasons.
- Replay twice using the same pinned inputs and code; compare canonical payload hashes and grading results. Metadata timestamps may differ, analytical results must not.
- Verify score/grade independently, preserve originals, and measure wall time, BigQuery processed/billed bytes and output size. Abort on ambiguous identity, conflicting/missing inputs, unexpectedly broad query, permission failure, or any attempted write.
- Record whether all local results can become reusable training examples later; do not deploy or train/change the production model as part of the pilot.

## Last Meeting linkage

The December 29 spot-check reran the eight-game sample: all eight verified scores, three previously passed signed-in destination checks, zero failures and five pending. Each pending route still had zero legacy outcomes; opening a completed production matchup may insert a legacy record. This enrichment exploration does not retroactively pass those destination checks, does not fill original verified-pregame evidence, and does not close Last Meeting Checkpoint 1. [Refreshed destination sample](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_LOxNaLM81AbFFuNQ3P_mOtzWpm8O!3sUS!23sWS_URL_PARAM).

**Historical enrichment is complete.** Resume Last Meeting Checkpoint 1; Week 1 research is deferred and no further backfill or production writes are authorized by this closeout.


## December 29 execution and production closeout

### Reproducible pilot and controls

Source code pinned to `b5c6428351f006c2fb59df9bf8697c5df4b6dfeb`; planning branch `ff6aa07fcef993748cfd2c81b22707e82ac9b154` contained documentation-only differences. Offline tests used Python 3.10.11 and BigQuery dependency 3.26.0. Both independent runs matched canonical analytical rows and claim grades; network and cloud client operations were blocked. Source query jobs: `job_gt9a0WF5ZlnyzWw1RWAoVnrhpKA7` (914 rows, 558 MB billed) and user-executed `job_OgRTxWa4eQYwx1GkNjkOYIHMQo1Z` (372 rows; billing not independently verified). Local receipts and evidence remain in the local project workspace, not tracked in Git.

| Game ID | Final | Replay pick / grade | Claims | Validated / not validated / mixed |
| --- | --- | --- | ---: | --- |
| 20230924_IND@BAL | IND 22–19 BAL | No Pick | 26 | 10 / 4 / 12 |
| 20240113_MIA@KC | MIA 7–26 KC | MIA / Incorrect | 30 | 5 / 18 / 7 |
| 20241201_TEN@WSH | TEN 19–42 WSH | WSH / Correct | 32 | 31 / 0 / 1 |
| 20251207_NO@TB | NO 24–20 TB | TB / Incorrect | 27 | 5 / 17 / 5 |
| 20250904_DAL@PHI | DAL 20–24 PHI | Unavailable (Week 1) | 0 | 0 / 0 / 0 |
| Total | | | 115 | 51 / 39 / 25 |

The Saints replay agrees with the previously observed UI grade, but does not establish a contemporaneous pick; preserve the legacy No Pick separately. The Week 1 predictor was never invoked. Independent directional claim spot checks passed for all four graded games. The exact CLI entry point was also exercised offline with both 2025 controls and six mocked SELECT paths; no write function was invoked.

### Full preview and additive production backfill

The owner executed `python -m ops.claim_health.backfill_historical --season YYYY --all --environment dev` for 2023, 2024, 2025 sequentially. The preview produced exactly the expected 269 graded and 16 unavailable games per season. A separate destination SELECT confirmed zero 2023–2025 Claim Health rows and 240 existing 2026 rows (47 observed, 177 reconstructed, 16 unavailable; 224 graded; zero duplicates).

Following owner approval, the owner executed the existing CLI sequentially for the three historical seasons with `--environment production --write`. Its `WRITE_APPEND` path inserts only an empty season, verifies existing cohorts instead of overwriting, uses deterministic load job IDs, and compares persisted fields, payloads and nested claims with generated rows. Target: `nfl-stream-406420.GameLens.claim_health_games`. All three CLI readbacks succeeded. The owner then independently ran an aggregate SELECT on the production destination and provided the results below.

| Season | Total records | Unique games | Duplicate records | Observed | Reconstructed | Unavailable | Graded | Claims |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 | 285 | 285 | 0 | 0 | 269 | 16 | 269 | 8,078 |
| 2024 | 285 | 285 | 0 | 0 | 269 | 16 | 269 | 8,129 |
| 2025 | 285 | 285 | 0 | 0 | 269 | 16 | 269 | 8,067 |
| Historical subtotal | 855 | 855 | 0 | 0 | 807 | 48 | 807 | 24,274 |
| 2026 | 240 | 240 | 0 | 47 | 177 | 16 | 224 | 6,767 |
| All seasons | 1,095 | 1,095 | 0 | 47 | 984 | 64 | 1,031 | 31,041 |

**PASS:** 94.4% historical reconstruction coverage; exact per-season claim counts match the preview; 48 Week 1 rows have unavailable status and verified final scores but no invented predictions; zero duplicate IDs within seasons; 2026 record/evidence/status counts match the pre-write baseline. Existing 2026 content was not independently hashed before and after; the historical write path targets only the requested historical seasons. No legacy outcome table, snapshots, application code, algorithm, or frontend was written by this command. Production query/load job IDs, measured runtime, and costs for the full batch were not supplied; the evidence is owner-provided CLI readback and independent aggregate output.

The stored reports retain evidence status, dates, builder-source hash for replay cases, payload hash when available, and grading version under the existing schema/CLI. Full-batch dependency versions, exact input export hashes and retrospective aggregate construction were not independently verified. Aggregate reconciliation is not a proof of independent prospective accuracy, leakage-free historical aggregation, or exact equality of all preview and production payloads. The 2023–2025 seasons were model development data. Historical accuracy and training analysis can be assessed later with these provenance limitations.

### Return to Last Meeting

No need for another historical replay or backfill. The 181/224 dated Last Meeting score coverage is a different denominator; do not assert 100% of target matchups have an earlier qualifying game. Historical coverage adds reconstructed reports but does not create observed captures or guarantee signed-in destination rendering. The live completed-game route can still insert a legacy outcome when one is absent even if Claim Health has a reconstructed report. Recheck the original five pending destination IDs against the legacy table or use a verified read-only environment before opening; verify ID, date, historical home/away order and final score, recording displayed grade separately from original evidence. See [Last Meeting Checkpoint 1](../last_meeting/Implementation_Plan.md#checkpoint-1--agree-on-the-contract-and-test-cases). Do not advance to Week 1 research or optional pick outcome until the respective separate decisions.
