# GameLens Historical Data Enrichment (2023–2025)

**December 29, 2026 ET · Checkpoint 2 documentation; pilot not approved or executed**

This independent analytical workstream was discovered during [Last Meeting Checkpoint 1](../last_meeting/Implementation_Plan.md#checkpoint-1--agree-on-the-contract-and-test-cases). It is not a prerequisite for the Last Meeting score-and-link feature and must not change its API contract, release scope, or the production grade shown on historical pages.

## Objective and scope

Reuse the existing GameLens algorithm against dated historical inputs and pair its replay outputs with verified postgame facts and final scores. Preserve these results as explicitly reconstructed historical evidence for analysis, training-data preparation, and future model research. The 2023–2025 seasons supplied development data for the algorithm in 2026; the owner confirms that the intended algorithm is unchanged. Pin the exact checked-in builder and dependencies before running any replay; this confirmation is not a substitute for version provenance.

Record all 855 qualifying regular-season and postseason finals in the coverage denominator, including 48 Week 1 games without sufficient same-season pregame evidence. The approved planning scope is 807 candidate replays, not a claim that 807 predictions have already been generated.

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

Candidate coverage is 807/855 = 94.4%. There are 39 Week 1 games with no legacy record, and 9 with a legacy record. The tested screen found no conflicting latest metrics, duplicate/improperly dated ranking rows, or duplicate/wrong-team eligible postgame fact rows. All nine required Analytics season input tables exist. The screen checks the presence and integrity of eligible rows, not successful payload reconstruction or full metric-registry compatibility on every game. Those require pilot execution.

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
- No production inserts, updates, deletes, table creation, schema edits, endpoint calls that can write, deployments, scheduler changes, IAM changes, or merges to main. No Tank01 fetches required or authorized. Do not alter the production algorithm or frontend. Preserve all 171 legacy rows and existing 2026 Claim Health records.
- The existing CLI permits earlier seasons with --all and defaults to dev, but it has no narrowly scoped earlier-season pilot flag. Its existing --write-dev path targets the shared GameLens_dev.claim_health_games table and publishes a season-sized cohort, while --write can target production. **Do not use either write flag for this pilot.** Reuse existing functions in a narrowly allowlisted local runner after approval. Derive output from exact historical IDs; no writes to existing shared dev or production tables.
- For pilot, prefer a temporary local artifact only, with write operations blocked by construction. If a separate development persistence demonstration is desired, propose a dedicated isolated dev table (e.g. GameLens_dev.historical_enrichment_pilot) and verify the identity cannot write production, target is explicit, schema and idempotency tested, maximum bytes billed configured, and permission separately approved. The example table does not exist by implication and must not be created at Checkpoint 2.

## Delivery checkpoints

1. **Read-only audit — complete.** Inventory source and outcome records, identify 807 candidates/48 exclusions, review historical code and estimate scan size. No application data writes.
2. **Documentation — complete when committed and verified.** Record this evidence, governance, Week 1 research and proposed pilot in this branch only. No application code or cloud configuration changes.
3. **Review and approval — pending.** Owner reviews this document and authorizes the exact next step. Confirm the source commit, pilot game IDs, local-only output, expected costs, and abort conditions. Any persistent dev write requires a distinct approval; production writes are excluded.
4. **Isolated pilot — pending.** Run the three approved IDs with the existing algorithm and strict dated inputs, in a local read-only-source replay, then independently compare outputs. No full-season job, production page check, or deployment. An expansion decision follows the pilot, not automatically.

### Proposed pilot (Checkpoint 4, not executed)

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

**Stop after Checkpoint 2 for owner review.** Do not infer approval for the pilot, full historical replay, or publication from this documentation commit.
