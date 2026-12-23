# Learning Lite Claim Health handoff | December 14, 2026

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. This document preserves its original checkpoint.

**Current checkpoint** • The read-only development job passed for PIT–JAX and all 13 December 13 games. The daily job's implementation and scheduling remain pending. Times are Eastern.

The goal is one Claim Health report per NFL season covering regular season and postseason. It preserves what GameLens showed before kickoff and grades those claims after the game. Historical reconstruction stays explicitly labeled. See the [December 12 release handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-12.md) for PR #12, backend tests, the tagged dev API, the Lovable draft, and the earlier PIT–CLE and MIN–NE proofs. The [Sprint](./GameLens_Learning_Lite_Sprint.md#5-checkpoint-sequence) defines full checkpoint acceptance.

## Sunday capture and Admin read-back

The production `gamelens-pregame-window` trigger checked every 30 minutes from 8:00 a.m. through 10:30 p.m. ET for games kicking off within 60 minutes. Its Cloud Run job saved **13 of 13** Sunday games to `nfl-stream-406420.GameLens.pregame_snapshots`. There was one canonical row per game, zero missing captures, and zero duplicates. Nine games kicked off at 1 p.m. Every row passed the repository's pregame payload contract, deterministic capture ID and canonical SHA-256 checks. The rows were stored 33.4–58.1 minutes before kickoff. [Coverage query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_IFJYxeCgXX7QeGzuqtAIg5zn-8GC!3sUS!23sDEFAULT_STUDIO_NAVIGATION) · [Snapshot export query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_DKFTh2r3_-KDNOWng9mbL_lgLjgw!3sUS!23sDEFAULT_STUDIO_NAVIGATION).

The signed-in [Week 14 Admin dev preview](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&week=14) showed all 13 Sunday games as **Saved pregame** and **Pending final**. MIN–NE was the one graded Week 14 game. The [ATL–CLE detail](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261213_ATL%40CLE) showed the capture at **12:01:52 p.m. ET**, the **1:00 p.m. ET** kickoff, and **Picked CLE edge**. Sunday grades were still pending.

### Per-game production capture receipt

These timestamps are on December 13 in Eastern time, rounded to the displayed second. Each disposition is **captured and verified** for run `gamelens_2026_observed`.

| Game ID | Kickoff ET | Capture ET | Capture ID | Canonical payload SHA-256 |
|---|---|---|---|---|
| `20261213_ATL@CLE` | 13:00:00 | 12:01:52 | `capture_35b385101f43d4c366c9a4e1` | `3c8ad0865802378533652b9585d49c044f1adcd96997aaa09b74b860aefdf412` |
| `20261213_CHI@MIA` | 13:00:00 | 12:02:01 | `capture_ee4063f6f15a142c81f6dbc0` | `54f1f6c6a1e47b53f897b975fd9e94f29e8ccd74a91e602709e050159dff72b0` |
| `20261213_DEN@NYJ` | 13:00:00 | 12:02:10 | `capture_1eff011c2dcb372fb88c2719` | `762c3b3fbb26b51e0ec951704e1953afd956ccc4883eba6bf67fe2306dc2f92b` |
| `20261213_HOU@WSH` | 13:00:00 | 12:02:19 | `capture_1ad105ec6055ac12241762d8` | `7e3af2aabb6288ddc9fdcadb0b1b72fa76e72f87aa016dd17a4b450ff673af09` |
| `20261213_IND@PHI` | 13:00:00 | 12:02:27 | `capture_053299de5404f0db7ae27c02` | `cb94189ba589cc7d51f4ae997f4abf0eb6d8f8721dbf933a157434bb4cc1c0d7` |
| `20261213_KC@CIN` | 13:00:00 | 12:02:37 | `capture_8163bdc1406f2f01ff9b3a02` | `c5afcc731a26bb8ef734516616692c670caf82f79552e5cb6abbf80ac21b3e69` |
| `20261213_NO@CAR` | 13:00:00 | 12:02:45 | `capture_d17f6fac7e8d932ca01c7154` | `2c12d85f27e3e7b0b2fe10ad64149db87c947c8d2cbd729a89870bdf9336742d` |
| `20261213_TB@BAL` | 13:00:00 | 12:02:54 | `capture_3edbc2225490351e8dc8cb58` | `981bcf0e383e084505e0346606678e5bceed3db5506945ccaf7da2a9c505294a` |
| `20261213_TEN@DET` | 13:00:00 | 12:03:02 | `capture_cd57639b6e444d39401f4797` | `42e609d82d495fdc16952446203fdfed0566c006c939da7b5ea677b630210570` |
| `20261213_LAC@LV` | 16:05:00 | 15:31:34 | `capture_046e5865d2ec893ac86e82c6` | `f234a676cc5b1659806925f516c4e4ad61633d653e0a000811af4e18ff307d1b` |
| `20261213_LAR@SF` | 16:25:00 | 15:31:43 | `capture_563d98c4f955c67dd3e23e8f` | `888ffb36e28b175db7b1b65c7bdd9126cb3ea02f901fff86e4e5ce5b6ddf2bf5` |
| `20261213_NYG@SEA` | 16:25:00 | 15:31:55 | `capture_5bf2237e5a986f0e633887da` | `0f5bd712b577b7a15b26e7d2f34f571d88aac45fcac01f12841a9feff1bd77ec` |
| `20261213_BUF@GB` | 20:20:00 | 19:31:09 | `capture_b79c9ee562cc862d0c7f9801` | `f5e8075a5b835d59106650680c20f4386e653a144f1500feb9a03b3648aecfc4` |

## Tank01 and BigQuery timing

| Observation | Evidence |
|---|---|
| Sunday around 8:04 p.m. | The grader's BigQuery schedule filter returned zero Sunday finals. The CLI was run locally with that exported zero-row result and exited before grading. ATL–CLE had no scores or Facts at the Sunday read. [Sunday query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_DKFTh2r3_-KDNOWng9mbL_lgLjgw!3sUS!23sDEFAULT_STUDIO_NAVIGATION) |
| Sunday by 8:22 p.m. | Christian's `getNFLBoxScore` response for `20261213_ATL@CLE` reported `Completed`, status code `2`, and CLE 27–13. Both teams' box-score stats passed the repository's validator. The later Sunday `getNFLScoresOnly` response agreed, including quarter scores that added to both final totals. |
| Monday 8:47:56 a.m. | BigQuery showed ATL–CLE `Final`, ATL 13 and CLE 27, raw stats for both sides, and 47 accepted Facts per team. There were zero invalid Fact identities or empty metric keys, zero duplicate side/metric keys, the original pregame capture, and zero ATL–CLE rows in the production grade table. [Monday SELECT evidence](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_GhgnWtiFuBxsvN_qOMhVlhxLT7Yk!3sUS!23sDEFAULT_STUDIO_NAVIGATION) |

The observations establish when each data source was checked and ready. Tank01's exact first-ready time, the interval between the two endpoints becoming usable, and the first BigQuery-ready timestamp remain unmeasured. `Get-NFL-Schedule` is scheduled for 8:00 a.m. ET daily. [Cloud Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420)

## Monday test plan

1. **Readiness — complete.** The Monday SELECT checked `League.schedule`, `Scores.scores`, `Analytics.game_metrics_flat`, `Analytics.game_team_metric_facts_2026`, `GameLens.pregame_snapshots`, and `GameLens.claim_health_games` in `nfl-stream-406420`. The Facts use the same non-null value and higher/lower comparison-direction filter as the grader. Reuse the recorded result unless input freshness affects the next step.
2. **Read-only grading — complete.** The whole date proposed 13 inserts. ATL–CLE proposed one observed grade row with 30 claims and the correct CLE pick. See the [Step 2 evidence](#step-2-evidence--read-only-production-grading) for grade counts, lineage and the full proposed scope.
3. **Approved write and no-op retry — complete.** The authorized ATL–CLE-only transaction inserted one game row. A fresh SELECT and the existing grader verified the stored row and returned zero proposed changes on an identical replay.
4. **Admin grade read-back — complete.** The signed-in Lovable detail matched CLE 27–13, **Saved pregame**, the original capture time, the correct CLE pick, and all four grade counts.
5. **Automation design — cadence selected.** Christian chose one daily pass after ingestion. Earlier Tank01 polling is deferred. The bounded read-only rehearsal and the development write-overlap test passed using the existing grader.

```bash
python future_claim_health.py --environment production --from-date 2026-12-13 --through 2026-12-13
```

## Step 2 evidence · read-only production grading

The production API was unreachable from the local shell. A signed-in BigQuery SELECT exported the production schedule, accepted Facts, scores, eligible captures and existing grade rows for the full December 13 date. The existing `future_claim_health.py` CLI at `learning-lite@3c3049b` ran locally with `--environment production --from-date 2026-12-13 --through 2026-12-13`, using the export through a read-only client adapter. Its existing `prepare` and `action` helpers supplied the ATL–CLE detail. The export query ran in `US`. [December 13 BigQuery input export](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_AjTfC11_pONVgdD2sCv_2VAjtH34!3sUS).

- **ATL–CLE** · `observed`, `graded`, `captured_v1`. Thirty claims from the original capture yielded **12 validated, 12 missed, 6 neutral/mixed and 0 unavailable**. Facts were 47 per team. GameLens picked CLE with a Thin Edge and Low confidence. CLE won 27–13, making the pick correct.
- **Snapshot** · `capture_35b385101f43d4c366c9a4e1` from `gamelens_2026_observed`, captured at 12:01:52.932162 p.m. ET before the 1:00 p.m. kickoff. The grader verified the canonical hash `3c8ad0865802378533652b9585d49c044f1adcd96997aaa09b74b860aefdf412`. Model `sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467`. Ruleset `learning_lite_ll3_v1`.
- **Preview scope** · ATL–CLE had zero saved rows and proposed one insert with 30 nested claims into `nfl-stream-406420.GameLens.claim_health_games`. The date-wide preview proposed 13 inserts with 395 nested claims, zero updates and zero pending games. The preview executed zero data writes.

| Game ID proposed for insert | Claims |
|---|---:|
| `20261213_ATL@CLE` | 30 |
| `20261213_BUF@GB` | 31 |
| `20261213_CHI@MIA` | 32 |
| `20261213_DEN@NYJ` | 31 |
| `20261213_HOU@WSH` | 30 |
| `20261213_IND@PHI` | 31 |
| `20261213_KC@CIN` | 31 |
| `20261213_LAC@LV` | 28 |
| `20261213_LAR@SF` | 31 |
| `20261213_NO@CAR` | 28 |
| `20261213_NYG@SEA` | 28 |
| `20261213_TB@BAL` | 32 |
| `20261213_TEN@DET` | 32 |

## Steps 3 and 4 evidence · stored row, replay and Admin

- **Production insert, 9:21 a.m.** Christian approved ATL–CLE only. The signed-in BigQuery console executed the existing writer's one-game INSERT projection in a guarded transaction. It checked the reviewed schedule, accepted Facts, scores and capture against the live inputs and required an absent destination row. The one-row assertion and commit both succeeded. The other 12 date-wide proposals stayed outside the transaction. [Write job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_2LH3JoWzHSxOSItdMWSx1FBLDMjd!3sUS).
- **Independent read-back and replay.** A fresh production SELECT returned one row in `nfl-stream-406420.GameLens.claim_health_games` for `20261213_ATL@CLE`. The existing verifier matched every stored column, including the canonical payload and original capture lineage, and all 30 nested claims to the preview. Regrading with the fresh inputs and running the existing reconciliation helper returned `verified` with zero proposed changes. [Read-back job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_umRJcCf4Byy7iFSiJi78uxUhZtNU!3sUS).
- **Signed-in Admin.** ATL–CLE showed Cleveland 27–13, **Saved pregame**, capture at **12:01:52 p.m. EST**, the correct Cleveland pick, and **12 validated, 12 missed, 6 neutral/mixed, 0 unavailable**. The area counts also agreed (Scoring 3/10, Offense 1/8, Defense 5/5, Disruption 3/7 validated). [Lovable game detail](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261213_ATL%40CLE).

## Postgame automation proposal

**Decision, December 14.** One daily grading job is sufficient for the Admin report. Earlier scores have no immediate product need, so additional Tank01 finals polling is deferred. Run grades after the existing morning ingestion has committed scores and accepted Facts for both teams. If ingestion moves into a shared nightly batch, place grading after it in the same sequence. The schedule and rollout remain pending.

**Daily grading design.** Use the existing grader and its game-scoped reconciliation and write logic. Choose the start time from ingestion completion logs and verify actual inputs on every run. The 8:00 a.m. trigger starts ingestion. On December 14, ATL–CLE was ready by the 8:47:56 a.m. check. The first BigQuery-ready time and normal completion margin still need measuring.

| Option | What runs | Timing and operating cost |
|---|---|---|
| Daily after ingestion | Run the existing grader once on a bounded recent schedule-date range, starting with a seven-day lookback capped at the prospective cutoff. Reuse production Schedule, Scores, Facts and snapshots. | Morning updates, one grading pass and no additional Tank01 requests. The lookback covers delayed inputs and the existing date flags support bounded operator replay. |
| Earlier after final | During a bounded slate window, call `getNFLScoresOnly` once per poll for the slate date. For newly final games, validate `getNFLBoxScore` through the existing validator, ingest through the existing path, and wait for persisted scores and both teams' accepted Facts. Batch ready games per pass. | Can improve same-night freshness. Requires additional scoreboard polls, calls and retries for final box scores, plus BigQuery and compute work. The current Facts builder replaces the season table, so measure one batched refresh and coordinate with morning ingestion before running repeated refreshes. |

- **Readiness and retries.** Require BigQuery `Final` or `Final/OT`, both final scores, and accepted Facts for both expected teams with valid identity and unique side/metric keys. Claim grades need an authentic, hash-verified capture. Preserve explicit unavailable evidence and historical reconstruction labels. Keep incomplete games pending and retry within the lookback. If raw stats were accepted but the Facts build failed, surface the failed stage for recovery. A later ingestion run can skip the metric rebuild when it accepts no new stats.
- **Repeatability.** Use the existing reconciliation and deterministic write job IDs in the automated path. Log inserts, verified rows, pending scores or Facts, and conflicts. Exercise delayed final data, rerun and overlap, and an incomplete sibling in a development or read-only rehearsal. The current CLI aborts before writes on a reconciliation conflict. Record and investigate that conflict before resuming the batch.
- **Deferred option.** If earlier grades become useful, keep the daily run as the fallback and measure one slate first. On that slate, record first observed scoreboard final, first validator-accepted box score, first persisted scores and Facts, and first successful grade. Count Tank01 requests, BigQuery bytes, and compute run time. Use the measured lead over the daily run and its cost to decide whether earlier polling is worth deploying.

The bounded ATL–CLE grading and Admin cycle is verified. The Sprint retains the separate pregame-only Feature Enrichment proof and broader extraction and operating gates. `LL-FIND-001` stays Open. The daily cadence is accepted as the design. The read-only rehearsal and development write-overlap test are complete. Implementation, schedule and deployment remain pending.

## Daily grading rehearsal

On December 14 at **3:51 p.m. ET**, a fresh production BigQuery SELECT and the existing grader at `learning-lite@d4fb5d9` covered the seven schedule dates from December 8 through December 14. The CLI ran directly in read-only production mode and agreed with a local replay against the signed-in SELECT export. [BigQuery input export](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_f9AEF2t_RvI2sYtbO73BIZ4C748d!3sUS).

```bash
python future_claim_health.py --environment production --from-date 2026-12-08 --through 2026-12-14
```

- **14 final games** were eligible to grade. The CLI proposed **12 inserts**, verified MIN–NE and ATL–CLE with **zero changes**, and had zero actual finals awaiting scores or Facts at the time of the read. Monday's PIT–JAX was still Scheduled and outside the final-game filter.
- A repeat preview on identical exported inputs returned identical results. In a local simulation, withholding Miami's home Facts put CHI–MIA in `awaiting_facts` while every other game retained its result. Restoring the Facts restored the original insert proposal.
- The combined BigQuery SELECT processed **27.79 MB**, showed **50 MB billed**, and ran in about **2 seconds**. The scheduled job's separate-query scan and compute cost remain unmeasured. The rehearsal made **zero Tank01 calls and zero production writes**.
- The development write-overlap proof below exercised the pending-input and replay cases. The production recovery point remains the verified ATL–CLE row and the existing manual grader. Daily scheduling and the separate Feature Enrichment gate are pending. `LL-FIND-001` remains Open.

## Development overlap test

On December 14, two workers ran the existing grader in development write mode over the December 8–14 window using two fixtures from the verified production SELECT export. The test harness restricted the grader to the two games, pinned the write destination to an isolated development table, and prefixed the generated job ID for the test. It left the grader's eligibility, reconciliation, INSERT and conflict recovery logic intact. [Input export](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_f9AEF2t_RvI2sYtbO73BIZ4C748d!3sUS).

- **Simultaneous attempts.** Both workers saw the CHI–MIA row and its deterministic job ID absent. The harness held them at the initial lookup until both reached the same point. One submitted the BigQuery job. The other got a duplicate-job response and joined the same job. Both finished successfully. [BigQuery write job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sll_overlap_7f9360ca08a7_claim_health_future_insert_a2f418b247a4a8a31e0aedf23791a111644fb45fc045b4ccf44bb7fe10758e99_0!3sUS).
- **Stored result.** BigQuery reported one affected row. A fresh read of the whole development table found exactly one CHI–MIA row, and the existing verifier matched every field and all 32 claims to the candidate.
- **Pending sibling and replay.** The test withheld one team's accepted Facts for the ATL–CLE fixture. It remained `awaiting_facts` with zero stored rows. A repeat in write mode issued zero DML because CHI–MIA verified and ATL–CLE remained pending.
- **Scope and recovery.** The only test destination was `nfl-stream-406420.GameLens_dev.claim_health_overlap_7f9360ca08a7`, which expires December 16 at 3:55 p.m. ET. The test proves write overlap and replay through the existing grader with fixed inputs. The scheduled job and its runtime identity remain untested. No production writes, deployments or schedule changes. `LL-FIND-001` remains Open.

## December 15 grading readiness and job timing

- Christian confirmed Monday Night Football was imported in the frontend. The 1:20 p.m. ET production grading preview found `20261214_PIT@JAX` Final, **Jacksonville 27–9**, and **47 accepted Facts per team**. It proposed one observed report row with **20 validated, 10 missed, 0 neutral/mixed and 0 unavailable**. The pregame profile was **No Clear Edge** with Low confidence and no pick. The production report had zero PIT–JAX rows. [Final schedule](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sbc63318f-cd47-47ae-b8f0-e823a4b28147!3sUS) · [Facts](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2s04fe511d-41fb-42a6-9b6d-57048a8dd346!3sUS) · [Scores](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2s012aa2ec-a451-46d9-a7e8-eb3f3349fe22!3sUS) · [Grades read](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2seb3fb9ee-7dc6-4c78-8067-275374bf4426!3sUS).
- The original pregame capture was saved on December 14 at **7:31:50 p.m. ET** before the **8:15 p.m. ET** kickoff. The grader verified `capture_fbe68f1aad7eb248227be4da` against canonical SHA-256 `59f5277133c3d0be1071436acb982ce7edde3bd34412402b734c3367cae3f4fe`. [Capture read](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2seae481ba-3a4a-4988-bc91-e340a96bb8a7!3sUS).
- Across December 9–15, **15 finals** yielded **13 proposed inserts** and **2 verified existing rows**, with zero pending finals. The 13 proposals include PIT–JAX and the 12 remaining December 13 games. These were read-only previews. Zero grades were written.
- Cloud Scheduler showed `Get-NFL-Schedule` enabled daily at **8:00 a.m. ET**. The production `gamelens_metric_pipeline_complete` event recorded completion at **8:05:15 a.m.** on December 14 and **8:04:50 a.m.** on December 15. These two runs support **8:30 a.m. ET as a candidate** once the job itself passes development testing. Use actual final scores and accepted Facts to gate each game and leave delayed games eligible for a later pass. If ingestion moves into an overnight sequence, put grading after the Facts build there. Earlier Tank01 polling remains deferred. [Cloud Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Cloud Logging](https://console.cloud.google.com/logs/query?project=nfl-stream-406420).
- The next proposed step is one manually invoked, unscheduled development Cloud Run job using the existing grader with writes disabled. Use its intended runtime identity to verify access and that PIT–JAX's proposal matches this preview. Then review a bounded development write and the production schedule separately. Feature Enrichment and `LL-FIND-001` remain open.

## Development grading job startup result

- On December 15, Cloud Run accepted one execution, `gamelens-postgame-grader-dev-preview-b2546`, at **1:26:45 p.m. ET**. The unscheduled job used the tagged dev API image pinned at `sha256:631213e8aa0912585c8f435870f46b7fb739d056b09bd7d77e2a3529fcff1910` and the existing `gamelens-dev-replay` service account. The one task failed with `ModuleNotFoundError: No module named 'future_claim_health'` before issuing any input queries. The Cloud Run test produced zero grades. [Cloud Run execution and task logs](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-postgame-grader-dev-preview/executions?project=nfl-stream-406420).
- The grader file is present on `learning-lite`. The current Dockerfile copies the checkout and the current `.dockerignore` does not exclude the file. The deployed API image has not been established as a grader artifact. A new grader image should be built from a pinned `learning-lite` commit and checked with an import smoke test before any further execution. The schedule, IAM and production report were untouched.
- Automatic review blocked local follow-up while citing potential Visual Studio telemetry with an unverified payload. The existing Cloud Run execution and task error were verified through read-only inspection. No rerun was attempted. Review image contents and outbound requirements before approving a new runtime attempt. The earlier BigQuery preview remains **20 validated, 10 missed**, and the service-account grading reads remain unverified.

## Verified grader image and development access

- Cloud Build packaged the existing grader and its source dependencies from pinned commit `d4fb5d9faf19a99baec3994d1f4bda8f22af8000` into `us-central1-docker.pkg.dev/nfl-stream-406420/meow-main/postgame-grader-dev@sha256:c470b6b3cd36e67e5b41bd05eb7b8511b82c7c85faf9fa5f0501b84c152e4f42`. The first checksum test caught Windows line-ending conversion in the archive. The successful build read Git blobs directly and matched the exact grader SHA-256. The import and CLI help ran offline. The import attempted zero socket or DNS calls, and five disallowed HTTP destinations, including the telemetry test URL, were rejected before connecting. The preview's application transport permits only the Google metadata endpoint and BigQuery. [Successful build](https://console.cloud.google.com/cloud-build/builds/0beae985-f37b-4337-a10e-8ddd7cbad518?project=362530996210).
- The existing unscheduled development job used the new digest and the same `gamelens-dev-replay` runtime identity. Execution `gamelens-postgame-grader-dev-preview-kbbl9` found the scheduled final via BigQuery. BigQuery then denied the read of `Analytics.game_team_metric_facts_2026`, so the job stopped before computing grades. No production grades were written. The prior operator preview of 20 validated and 10 missed claims remains the comparison baseline. [Cloud Run execution history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-postgame-grader-dev-preview/executions?project=nfl-stream-406420) · [Denied Fact query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sb34a79d6-cd74-4cc8-a322-bb6601d26670!3sUS).
- The IAM inspection found explicit table reader grants for the development account on `League.schedule`, `GameLens.pregame_snapshots` and `GameLens.claim_health_games`. It has the project-level BigQuery Job User role. No table, dataset, or project data reader binding was found for that principal on `Analytics.game_team_metric_facts_2026` or `Scores.scores`. The runtime confirmed the Facts denial and stopped before the Scores query. The proposed next change is BigQuery Data Viewer on those two exact tables for `gamelens-dev-replay`, followed by one read-only PIT–JAX preview. The approved grants and resulting read-only preview are recorded below. `LL-FIND-001` remains Open.

## Read-only Cloud Run verification

- Christian approved BigQuery Data Viewer on `Analytics.game_team_metric_facts_2026` and `Scores.scores` for `gamelens-dev-replay`. Both table-level bindings were verified after applying the change.
- The pinned-image development execution `gamelens-postgame-grader-dev-preview-lwxs7` completed one task successfully at **5:14 p.m. ET**. It reproduced Jacksonville's **27–9** win, no GameLens pick, **47 accepted Facts per team**, and **20 validated and 10 missed claims** from the original pregame snapshot. The preview proposed one insert, reported zero existing PIT–JAX rows and wrote zero grades. Its request log listed the Google metadata endpoint and BigQuery. [Cloud Run execution history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-postgame-grader-dev-preview/executions?project=nfl-stream-406420).
- This verifies the runtime identity and pinned image for the single-game read-only path. Local automatic review blocked the terminal status check over an unexpected telemetry endpoint, and the existing execution's outcome was verified in Cloud Run. The daily job's rolling-window entry point, write mode and production schedule remain pending. `LL-FIND-001` remains Open.

## December 13 slate Cloud Run preview

On December 15 at 5:18 p.m. ET, Cloud Run execution `gamelens-postgame-grader-dev-preview-4w26l` completed one task using the same pinned grader image and development service account. A one-time argument override scoped the existing grader to the 13 December 13 finals and allowed SELECT queries only. The request log showed the Google metadata endpoint and BigQuery.

All **13 games** matched their observed pregame snapshots. The preview graded **395 claims**, including **227 validated, 134 missed, 34 neutral/mixed and 0 unavailable**. **8 of 10 winner picks were correct**, with 3 no-picks. ATL–CLE verified against its stored row. The other 12 games proposed inserts. The preview wrote zero grades. [Cloud Run execution history](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-postgame-grader-dev-preview/executions?project=nfl-stream-406420).

| Matchup | Final (away–home) | Validated | Missed | Neutral/mixed | Winner pick | Proposed action |
|---|---:|---:|---:|---:|---|---|
| ATL@CLE | 13–27 | 12 | 12 | 6 | CLE correct | Verified |
| BUF@GB | 40–37 | 21 | 5 | 5 | BUF correct | Insert |
| CHI@MIA | 29–23 | 25 | 6 | 1 | CHI correct | Insert |
| DEN@NYJ | 24–22 | 23 | 5 | 3 | No pick | Insert |
| HOU@WSH | 19–22 | 13 | 17 | 0 | No pick | Insert |
| IND@PHI | 27–0 | 3 | 28 | 0 | PHI incorrect | Insert |
| KC@CIN | 20–30 | 16 | 10 | 5 | No pick | Insert |
| LAC@LV | 41–18 | 8 | 20 | 0 | LV incorrect | Insert |
| LAR@SF | 12–27 | 22 | 7 | 2 | SF correct | Insert |
| NO@CAR | 35–52 | 21 | 4 | 3 | CAR correct | Insert |
| NYG@SEA | 10–38 | 23 | 5 | 0 | SEA correct | Insert |
| TB@BAL | 33–32 | 17 | 11 | 4 | TB correct | Insert |
| TEN@DET | 24–31 | 23 | 4 | 5 | DET correct | Insert |

## December 16 Week 14 production write proposal

A fresh production preview from December 10–14 reproduced the 13 games pending grading in Admin. Of 15 finals, MIN–NE and ATL–CLE already have matching report rows. The other games have final scores, both teams' accepted Facts, and verified pregame captures. The existing grader proposes 13 inserts into `nfl-stream-406420.GameLens.claim_health_games`, with 395 claims across the proposed rows. [BigQuery report-row read](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2s111c8ef2-809e-4255-ac77-f62d852f7172!3sUS).

| Date | Proposed game rows |
|---|---|
| December 13 | `BUF@GB`, `CHI@MIA`, `DEN@NYJ`, `HOU@WSH`, `IND@PHI`, `KC@CIN`, `LAC@LV`, `LAR@SF`, `NO@CAR`, `NYG@SEA`, `TB@BAL`, `TEN@DET` |
| December 14 | `PIT@JAX` |

The December 13 Cloud Run run and December 14 PIT–JAX test calculated and verified grades in preview mode. The remaining one-time production insert is pending approval. Before writing, recheck the 13 game IDs and their proposed actions. After writing, verify all 15 Week 14 finals have one matching stored row and confirm the signed-in Admin report shows zero pending grades. The daily job remains a separate rollout.

## December 16 Week 14 write progress

Christian approved the 13 production grade inserts. A fresh read found one reconciled stored row for eight Week 14 games. Those include MIN–NE and ATL–CLE from earlier proofs and BUF–GB, CHI–MIA, DEN–NYJ, HOU–WSH, IND–PHI, and KC–CIN from the approved write. BigQuery still showed seven missing rows at the time of that read. [BigQuery read-back](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_LofOaGnXaRfgDPret8H2Ea2YWXBB!3sUS).

The remaining authorized games are LAC–LV, LAR–SF, NO–CAR, NYG–SEA, TB–BAL, TEN–DET, and PIT–JAX. The console transaction checks that all seven still match the reviewed inputs, verifies their row scope, and requires exactly seven inserts before commit. Automatic review interrupted terminal polling because of an unexpected Visual Studio telemetry endpoint. Loading the prepared SQL requires a manual paste into the BigQuery editor. Reconcile the stored rows and check the signed-in Admin Week 14 view after the transaction completes.

## Copyable next-chat prompt

```text
Continue GameLens Learning Lite in csells10/meow on learning-lite. Read documentation/learning_lite/README.md, Learning-Lite-Claim-Health-Handoff-2026-12-14.md and the Sprint for checkpoint acceptance. The goal remains one Claim Health report per NFL season with authentic pre-kickoff evidence and postgame grading. Keep reconstructions labeled separately, and keep LL-FIND-001 Open.

Sunday December 13 saved and hash-verified all 13 pregame snapshots. For ATL–CLE, Tank01, BigQuery and the signed-in Lovable preview agreed on CLE 27–13. Monday's bounded production write inserted exactly one observed ATL–CLE row from capture_35b385101f43d4c366c9a4e1, with a correct CLE pick and 12 validated, 12 missed, 6 neutral/mixed and 0 unavailable. Fresh BigQuery read-back matched the full preview, replay was a no-op, and Lovable matched the grade counts and 12:01:52 p.m. ET capture. The other 12 proposals were outside the approved write. The separate pregame-only Feature Enrichment proof and other Sprint gates remain open.

Christian chose one daily grading pass after ingestion. Earlier Tank01 finals polling is deferred. The December 8–14 read-only rehearsal passed with 14 finals, 12 proposed inserts, 2 no-ops, and a local delayed-Facts simulation. The development overlap test also passed. Two workers shared one BigQuery write job, wrote one CHI–MIA row, skipped the pending sibling, and replayed with zero DML. On December 15, PIT–JAX previewed 20 validated and 10 missed claims from its verified pregame snapshot. The morning ingestion trigger is still 8 a.m. ET. The first dev image was missing the grader. The pinned development image passes the offline import and outbound-request guard tests. Its Cloud Run preview reached BigQuery, then failed on the denied Facts read. Christian approved the table-level reads on Analytics.game_team_metric_facts_2026 and Scores.scores. The pinned-image PIT–JAX preview then succeeded under the development identity. A second preview covered all 13 December 13 finals with 395 claims, 12 proposed inserts and one existing row verified. Both previews wrote zero grades. Review the rolling-window daily job, write mode and production scheduling separately. The existing ingestion starts at 8 a.m. ET. If ingestion moves into a shared nightly batch, run grading after it in the same sequence. Treat implementation, deployment, scheduling and any additional production rows as separate approvals. Keep the Monday proof and its linked job receipts intact.
```
