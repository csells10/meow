# MM-3.4 — Additive Admin Claim Health integration

**Date:** January 1, 2027 ET. **Status:** backend source implemented; 14 owner-run fixtures and all three live dev scopes passed correctness and payload gates; protected offline regression passed; MM-3 owner performance decision pending, not deployed. MM-3.3 verified the approved development research view; no production view. The API uses direct, version-controlled SQL, not the research view. The owner confirmed no additional API routes.

## Existing endpoint only

`GET /admin/gamelens/claim-health/season`

Same Admin authentication, current 2026+ season validation, existing scope and legacy response, with explicit opt-in only:
- Season: `?season=2026&include=mosaic`
- Week: `?season=2026&phase=regular&week=Week%2014&include=mosaic`
- Game: `?season=2026&game_id=20261213_CHI@MIA&include=mosaic`
- Optional exact cohort selections: `mosaic_profile_strength=Strong%20Profile`, `mosaic_outcome_confidence=Medium`. Omitted means all; reserved `__unknown__` selects a null stored key, not all; empty/whitespace/control chars/duplicate filter values return 400 when opted in. Values are exact, case-sensitive; a valid but unrepresented pair returns an empty Mosaic breakdown. No legacy behavior change for clients not opting in. Filters never change the legacy summary, week list or game membership.

## Source and path

- `routes/admin_claim_health_routes.py`: existing auth/scope gates; pass Mosaic options only for exact `include=mosaic`. Legacy run_id endpoint unchanged.
- `services/admin_claim_health_season.py`: existing query and response builders remain; no-opt-in still calls the original read signature/query. Opt-in resolves validated runtime and uses the same dev/production bindings for both reads, checks legacy scope, and attaches Mosaic fields. Existing production workflow not deployed/changed. The legacy no-opt-in fixed production binding is intentionally untouched; only opt-in dev path is isolated.
- `services/metric_mosaic.py`: approved project/environment-bound identifiers, existing SQL template (`queries/metric_mosaic_evidence_v1.sql`) and typed request scope parameters, two bounded SELECTs total per opt-in request (none if scope missing after first read), no per-game reads. Explicitly omit detailed lineage and claim text outside game scope. Cohort filtering and grouped aggregation reuse the bounded data in memory. Compare graded game identities, status, outcome/profile context and area-grade counts between reads; reject conflicting identities, missing/mismatched lineage or invalid grades, and match individual detail keys, exact stored claim fields and group counts in game scope. No external score, fact, box-score or API dependency. Never treat No Pick or No Decision as incorrect, no mean of percentages.
- Pending/unavailable are represented from the existing scope, not included in graded claim totals. For ungraded games Mosaic uses explicit unknown profile/confidence rather than repurpose the legacy snapshot fallback label; pending and unavailable outcome counts stay separate. Three existing dev-only scheduled keys remain outside scope when legacy query excludes future games with no report/capture; no DML.
- Response: top-level `mosaic.contract_version`, environment, cohort selectors and pre-filter available combinations, exact version dictionary (request-scoped references). Season `mosaic.matchup_reads` and `weeks[].mosaic` hierarchy/map/reads; week `mosaic.areas/metric_map/matchup_reads` and compact `games[].mosaic` group counts and selection marker; game `game.mosaic.evidence_identity` and additive stored details on existing `game.claims[]` entries. Game detail carries exact raw lineage JSON and independent raw/calibrated confidence. Each node exact claim counts, independently distinct games, association counts, scope-level evidence and version counts. Category and metric null buckets are explicit; display labels from current registry (raw key fallback, no inferred classification). SQL no_metric and other_metric_association codes map to contract broader_claim/unknown, never to guessed metric. Matchup Reads group by observed/reconstructed/unknown/unavailable and exact stored profile/confidence/label, with version-specific outcome counts. Default visible observed metadata; no silent pool across evidence kinds.

## Fixtures and outstanding checks

`tests/test_metric_mosaic.py` adds existing-route fixtures: no-opt-in signature/shape, auth and invalid filters before reads, exact cohort/empty/unknown filters, claim counts vs decided outcomes, distinct games for overlapping metric buckets, category/metric map attribution, version/source identity and raw vs calibrated confidence, pending/unavailable, game detail and fail closed (missing/duplicate/invalid lineage/grade), both SQL query bindings and typed scope parameters without relying on the view. Existing `tests/test_admin_claim_health_season.py` is retained unchanged. No new app routes or test production calls.

**Execution not verified in this assistant session:** Windows Store Python launcher and both existing repo virtual environment executables could not start their base Python process under current workspace permissions (access unavailable). The fixtures are written, not passed. Run from a checkout of this feature branch using the working Python environment: `python -m unittest -v tests.test_metric_mosaic tests.test_admin_claim_health_season`. Explicit dotted module names avoid the existing tests/queries package shadowing the application queries package during discovery with -s tests. Then test selected real development API responses without deploying unless explicitly approved; the owner can run one BigQuery validation at a time if needed. No live BigQuery queries or cloud deployment in this implementation step.

Still required for MM-3 acceptance: actual fixture execution and review/fixes, representative live response exact counts and versions, no-opt-in/auth/calibration/Last Meeting regressions, query bytes/billing and incremental payload sizes (season 512 KiB/week 128 KiB/game 32 KiB) and warm p95/cold timings. The two-read strategy and summary column pruning must be measured; E4/E5/E6 wide diagnostic scans cannot be treated as incremental API checks, and F cost/time missing. No end-to-end approval, no MM-4, no deployment or production traffic changes. Review budget before adding infrastructure.

## Owner-run offline fixture receipt — January 1, 2027

Owner fast-forwarded local main (already current), fetched metric-mosaic and added isolated detached worktree `../meow-mm34-6224347` at exact implementation SHA `62243476c103478add696f6e353b438c7e4fe61a`. Initial unittest discovery with `-s tests` failed on the existing queries package shadowing by tests/queries; source file physically exists. No application-code change required. Correct invocation:

```bash
python -m unittest -v tests.test_metric_mosaic tests.test_admin_claim_health_season
```

**13 tests passed in 0.282 s** (7 Metric Mosaic and 6 existing seasonal Claim Health); terminal returned `OK`. Negative lineage, duplicate/missing coverage and invalid grade fixtures intentionally logged ValueError/HTTP 500, and each passed. Dev table binding, existing auth, no-opt-in behavior, exact scope/filter rules and game details pass fixture assertions. No actual BigQuery query or deployment in this receipt. This supersedes the earlier local-runner blocker, but not live API/performance acceptance.

## Owner-run local dev API receipt (pending)

`tests/metric_mosaic_live_receipt.py` is a manual lightweight receipt script, not a scheduled job or a generated production endpoint. Call explicitly from the feature worktree:
```bash
python -m tests.metric_mosaic_live_receipt --scope week
```
One representative scope at a time (week first; optional season and game later). Uses a local Flask test client with only Admin verification mocked; real existing endpoint, service builders and actual BigQuery reads with owner's existing application-default credentials. It never starts or deploys a service. An explicit runtime guard permits exactly the three dev table identifiers, US, expected scope parameters, read-only WITH/SELECT and at most two jobs; query cache disabled for this diagnostic, 250 MiB/statement safety cap. No production query, IAM/bucket mutation, additional API, table or view. It compares the opt-in response after stripping documented additive fields to the existing response serialization from the *same* dev legacy rows, so no extra baseline query; captures response byte delta, exact selected counts/lineage and per-job processed/billed bytes/time. Incremental cost is the second query; payload limits and cost flags are shown separately from correctness. The local timing is not a deployed API warm p95 or network result. One receipt does not prove percentile latency. If ADC unavailable, stop rather than fall back to production or change credentials automatically.

Week expected 15 graded games, 457 claims, 8 correct/2 incorrect/5 No Pick, selected Scoring Efficiency / Drive Conversion / Third Down % 14/26 (15 distinct games); existing API fields unchanged, contract version and dev binding, two reads exactly. Current data could change since earlier receipts; reconcile any differences. Report exact JSON receipt, not raw claim text. After this, assess payload/query cost and fix if needed before broader season/game/live regression and MM-3 review. No deployment authorization.

### First actual development API receipt — Week 14 (January 1, 2027 ET)

Owner ran `python -m tests.metric_mosaic_live_receipt --scope week` at `a0948d4c36540dbbb59a3ab59690d58aaa8e5fce`. **HTTP 200, all seven correctness checks passed**, including exact 15 graded games / 457 claims; observed game outcomes eight correct, two incorrect, five No Pick, zero No Decision (8/10 decided); Third Down % 14/26 with nine missed, three mixed, zero unavailable, 15 distinct games. Existing legacy fields exactly equal baseline serialization; only additive fields. Two actual US dev read jobs, cache_hit=false for both.

| Measurement | Legacy | Metric Mosaic increment |
| --- | ---: | ---: |
| BigQuery job | 857d336f-4a89-49d0-a513-57969d0b2966 | 9f75de28-d436-48bb-a2a6-9b3ba02e064e |
| Processed bytes | 3,352,288 | 59,365,013 |
| Billed bytes | 31,457,280 | 59,768,832 |
| Job duration | 826 ms | 759 ms |
| Slot-ms | 13,621 | 5,900 |
| JSON size | 22,549 B baseline | 249,418 B incremental (271,967 B total) |

Processed increment exceeds provisional 50,000,000 B; billed increment is within 60,000,000 B. Weekly incremental JSON exceeds 131,072 B target by 118,346 B (~1.90x); performance acceptance pending. End-to-end local uncached request 14,067.44 ms, legacy read wall 9,524.77 ms, local baseline assembly 0.67 ms; backend BigQuery job time far smaller than local request wall (includes ADC/client/network/polling), not a Cloud Run or warm p95 measurement. No production access or deployment.

### Compact contributor representation — performance refinement (verified Week 14)

Weekly response previously repeated parent totals, map totals, labels, rates and distinct-game counts on every game. Keep full week/season hierarchy and Metric Map, evidence/version lineage and exact individual game details unchanged. For week `games[].mosaic`, retain `matches_filters`, `evidence`, `version_ref`, `areas[]` paths with exact category/metric null buckets. Each area has `area` and `categories[]`; each category has `category_key` and `metrics[]`; each metric leaf has exact `metric_key`, sparse `counts` grade integers and sparse `association_counts` integers. Missing grade/association keys mean 0; eligible = validated + not_validated + neutral_mixed, rate derived from counts or null when eligible=0. Area/category count sums and cross-category map contributions derive directly from per-game leaves; distinct games count game IDs once. No redundant per-game metric_map, parent counts, repeated labels/ratios or identity; display labels live at week hierarchy and evidence/version at enclosing game. No N+1, no new route, no loss of grade or association facts, same requested game list. Root hierarchy/Metric Map retains full node counts. This refines the approved compact per-game contributor contract before frontend use; nothing deployed.

Added a fourteenth offline fixture checking that compact contributor leaves reconstruct the metric map exactly across category boundaries, including distinct games and association counts. Live receipt now also reconciles every compact game grade total, aggregate category/metric leaf and alternative metric-map count/unique game membership. Owner reran both at exact commit 180b6f9604796534f648764f7cdd14f2d25cae88; see receipt below.

No SQL or query target change in this optimization. The projection reads the exact original combined Matchup Read label from stored payload_json; removing those source fields or substituting inferred labels solely to shave scan bytes would compromise the approved lineage contract. If the processed threshold still misses, measure column scan attribution with a bounded dry-run if useful and bring the tradeoff to the owner; do not create new physical objects or change source schema. Billed increment currently meets its provisional limit, but no full scope performance gate passed yet.

### Compacted Week 14 owner receipt — January 1, 2027, ~5:00 PM ET

At `180b6f9604796534f648764f7cdd14f2d25cae88`, explicit dotted-module invocation returned **14 tests OK in 0.129 s**. Expected fail-closed errors were logged by the negative tests. Local dev API returned HTTP 200 and all eight correctness checks passed, including compact per-game leaf/map reconciliation, same exact 15 games/457 claims, 8 correct/2 incorrect/5 No Pick/0 No Decision and Third Down % 14/26 across 15 games. All legacy fields unchanged.

| Measurement | Legacy | Mosaic increment |
| --- | ---: | ---: |
| BigQuery job (US) | 0b3041ec-3146-407f-9f0e-53e9d45c72d5 | f3f79bc1-1ba0-45dc-a6d5-1699a2e718aa |
| Processed bytes | 3,352,288 | 59,365,013 |
| Billed bytes | 31,457,280 | 59,768,832 |
| Job duration | 959 ms | 1,086 ms |
| Slot-ms | 12,064 | 6,260 |
| JSON size | 22,549 B | 73,835 B increment (96,384 B total) |

Both queries DONE, cache_hit=false; two bounded dev-only reads. Incremental JSON down from 249,418 to 73,835 B (70.4% smaller), within 131,072 B weekly budget. 57,237 B headroom. Local request 10,050.19 ms, legacy read 5,267.99 ms, baseline assembly 0.78 ms; not deployed latency or a warm p95. Processed increment still exceeds 50,000,000 B provisional target; billed within 60,000,000 B. No SQL change, no production reads, no deployment. Preserve exact raw label and provenance; review measured scan tradeoff with owner after season and single-game receipts. Next owner-run command (same implementation SHA): `python -m tests.metric_mosaic_live_receipt --scope season`. Game follows separately, then protected regressions and MM-3 review. No MM-4 authorization.

### Season-to-date owner receipt — January 1, 2027 ET

Owner ran `python -m tests.metric_mosaic_live_receipt --scope season` at implementation SHA `180b6f9604796534f648764f7cdd14f2d25cae88`. HTTP 200; all seven correctness checks passed, two bounded dev-only reads, same legacy fields. Exact 225 graded reports/games, 6,797 claims, 17 week rows. Observed Matchup Reads: 48 games, 22 correct, 7 incorrect, 18 No Pick, 1 No Decision, 29 decided (75.86% accuracy). Offensive Output claim-validation comparison independently reconciles 304/457 (Weeks 8–11, 66.52%) and 233/475 (Weeks 12–15, 49.05%), a decline of 17.47 percentage points. Winner-prediction accuracy remains separate from claim-validation rates.

| Measurement | Legacy | Mosaic increment |
| --- | ---: | ---: |
| BigQuery job (US) | b8de01a6-6ff3-4147-8e46-3bffcc22aaa3 | f103f10e-532d-4355-8a60-06f0f836aceb |
| Processed bytes | 3,352,288 | 59,365,013 |
| Billed bytes | 31,457,280 | 59,768,832 |
| Job duration | 918 ms | 1,233 ms |
| Slot-ms | 13,213 | 7,665 |
| JSON size | 76,203 B | 396,096 B increment (472,299 B total) |

Both jobs DONE, cache_hit=false. Seasonal increment within 524,288 B payload budget (128,192 B headroom). Incremental scan and billing are identical to Week 14; processed exceeds 50,000,000 B target, billed within 60,000,000 B target. Local request 12,790.79 ms, legacy read 5,903.88 ms, baseline assembly 12.58 ms; not deployed latency or warm p95. No code changes or production access. Next owner-run test: `python -m tests.metric_mosaic_live_receipt --scope game`; then review protected regression coverage and scan/latency tradeoffs before explicit MM-3 acceptance. No deployment or MM-4.

### Individual game owner receipt — January 1, 2027 ET

Owner ran `python -m tests.metric_mosaic_live_receipt --scope game` at `180b6f9604796534f648764f7cdd14f2d25cae88`. HTTP 200, all eight correctness checks passed. CHI@MIA (20261213_CHI@MIA), 32 claims; capture `capture_ee4063f6f15a142c81f6dbc0`, grading `captured_v1`, model `sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467`, ruleset `learning_lite_ll3_v1`. Raw High vs calibrated Medium preserved independently. Traced stored claim `20261213_chi@mia|category_summary|supporting|drive_conversion|missing|chi|1|e5882d29ff` is validated, summary_proxy, source path `matchup_breakdown.category_summaries[0]`. Matches MM-3.2 D. Legacy fields unchanged.

| Measurement | Legacy | Mosaic increment |
| --- | ---: | ---: |
| BigQuery job (US) | 2f26aa94-d446-4e5d-a98d-bf72138688fb | 2600a1c0-81ed-4b5b-ac61-8c062da7ef6f |
| Processed bytes | 5,015,486 | 54,912,107 |
| Billed bytes | 31,457,280 | 55,574,528 |
| Job duration | 1,358 ms | 993 ms |
| Slot-ms | 4,828 | 3,598 |
| JSON size | 8,443 B | 15,210 B increment (23,653 B total) |

Both jobs DONE, cache_hit=false. Two dev-only bounded reads. Incremental payload within 32,768 B limit (17,558 B headroom); processed exceeds 50,000,000 B, billed within 60,000,000 B. Local request 9,633.22 ms, legacy read 5,188.04 ms, baseline assembly 0.23 ms.

### Cross-scope performance review (owner decision pending)

| Scope | Incremental JSON / budget (B) | Incremental processed (B) | Incremental billed (B) | Mosaic job (ms) | Local request (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Week 14 | 73,835 / 131,072 | 59,365,013 | 59,768,832 | 1,086 | 10,050.19 |
| Season 2026 | 396,096 / 524,288 | 59,365,013 | 59,768,832 | 1,233 | 12,790.79 |
| CHI@MIA | 15,210 / 32,768 | 54,912,107 | 55,574,528 | 993 | 9,633.22 |

All three live scope correctness and payload checks passed (23 checks in total); two-read and billed-byte budgets passed in all three. Processed increments exceed the provisional 50 MB target by 18.73% (week/season) and 9.82% (game). Same week/season scan suggests column scans dominate; exact payload JSON source labels remain required, but per-column scan attribution has not been measured. Recommend owner review of a bounded 60,000,000 B processed-byte planning guardrail, rather than introducing tables, caching or infrastructure; no budget change authorized yet. Actual wall time after subtracting the legacy read is 4,782.20 / 6,886.91 / 4,445.18 ms respectively; this includes local auth/client/polling/response assembly, not an isolated incremental API latency test. Warm p95 overhead <=2s remains unverified and must be reviewed/explicitly deferred to separately approved isolated deployment; one observation per scope cannot establish p95. No new physical objects or production activity.

Next: run focused existing offline regression fixtures for calibration/report parity, runtime isolation, Last Meeting and frozen pregame builders. Then review MM-3 exit conditions with owner. No further paid BigQuery query needed for these fixtures; no deployment or MM-4.

## Protected regression receipt — January 1, 2027 ET

Christian ran the following modules from the isolated worktree at `180b6f9604796534f648764f7cdd14f2d25cae88`, using the active local Python environment:

```bash
python -m unittest -v tests.test_confidence_calibration tests.test_qa_calibrated_matchup_lean_parity tests.test_runtime_config &&
python -m unittest -v tests.services.test_previous_meeting tests.services.test_game_service_pregame_capture
```

Both returned OK. First group 13 tests in 0.013 s (2 confidence calibration, 2 calibrated Matchup Read parity, 9 runtime environment guards); second group 22 tests in 0.078 s (16 Last Meeting and 6 pregame response/capture contracts). **35/35 additional offline tests passed; combined with the 14 MM-3/legacy Admin tests at the same implementation SHA, 49/49 unique selected offline tests passed.** No new live reads in this regression run. These are fixtures, not a full production end-to-end check.

Read-only Git comparison of MM-3 starting SHA `d463ddad715b062353795775c1b9c4b762ef936e` to receipt head `e5b528ec58ba8172a20d8b99927b091637c767a1`: 20 commits ahead, zero behind; 26 changed files comprise Metric Mosaic documentation/SQL, one new query template, existing Admin Claim Health route and season service, additive Mosaic service and two receipt/test modules. No files in calibration, Last Meeting, capture/grading jobs, frontend, deployment or production workflow implementation changed in this comparison.

## MM-3 review checkpoint — ready for explicit owner decision (not closed)

- [x] Dev-only schema/graded coverage parity after approved targeted refresh (1,032 graded, 31,071 claims; 48 observed). Residual 286 gameStatusCode differences and three dev-only Scheduled keys were outside approved refresh and do not affect the verified graded scopes; not claiming complete schedule table parity.
- [x] Reusable version-controlled SQL; A–D exact reconciliation; view equivalence and owner-approved dev-only logical view creation/actual contents verified. Direct-query API remains independently usable without a view. No production equivalent.
- [x] Existing Admin endpoint opt-in, no new endpoint; full approved hierarchy, Metric Map, cohort dimensions and separate weekly/season winner-outcomes, compact contributor and exact detail provenance.
- [x] Selected offline fixtures 49/49; actual local dev season/week/game requests HTTP 200 with 23/23 correctness assertions; unchanged existing fields; all incremental JSON, billed-byte and query-count targets passed.
- [ ] Owner decision on provisional incremental processed target: observed maximum 59,365,013 B exceeds 50,000,000 B planning guardrail by 18.73%. Recommend accepting measured result with a revised 60,000,000 B processed-byte planning guardrail for this dataset/test baseline, retaining 60,000,000 B billed, two reads and response-size limits. Revisit if seasonal growth or usage warrants; don't create physical objects or remove exact source metadata merely to meet the old threshold.
- [ ] Owner decision on timing: measured Mosaic job durations 993–1,233 ms, but single uncached local request observations 9.63–12.79 s. Deployed incremental warm p95 <=2s not established. Recommend deferring representative warm/cold authenticated latency measurements to a separately authorized isolated dev deployment, retaining the 2s target as provisional. No actual production latency claim or deployment authorization.
- [ ] Explicit Christian approval to close MM-3 under these reviewed conditions. Until then no MM-4, frontend/Lovable contact or deployment, no additional data writes.

No new paid BigQuery checks recommended as a prerequisite for the owner review; follow-up measurement belongs to a separately approved isolated testing step. Recommend closing backend implementation after explicit acceptance of both performance dispositions, not claiming every original target passed.

**Owner handoff follow-up (January 1, 2027):** Christian requested a plain-English explanation of processed-byte versus billing/response-size budgets and the deferred latency check, plus a next-chat prompt. [MM-4 handoff](MM4_Handoff.md) records both explanations, total versus incremental billing, the limited headroom in the proposed scan guardrail, and a safe next-chat starting checkpoint. No new budget, MM-3 closure, MM-4 work or deployment approved in this follow-up.
