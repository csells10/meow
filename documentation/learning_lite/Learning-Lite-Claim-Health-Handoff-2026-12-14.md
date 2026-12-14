# Learning Lite Claim Health handoff | December 14, 2026

**Current checkpoint** • Sunday capture and pregame Admin read-back are verified. Monday's ATL–CLE grading preview is verified. The next step is review of the proposed single-game production insert. Times are Eastern.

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
3. **Approved write and no-op retry — pending.** Confirm the intended target, `nfl-stream-406420.GameLens.claim_health_games`, and the exact proposed row scope. The current CLI is date-scoped. Before any write, verify the approved scope matches every proposed change or select the single game through a verified game-scoped path. Read back one ATL–CLE row with the same snapshot lineage and grades. Repeat the preview and require zero proposed changes for that game.
4. **Admin grade read-back — pending.** Reload the [same signed-in Lovable game](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261213_ATL%40CLE). Compare CLE 27–13, **Saved pregame**, the original capture time, the correct CLE pick, and grade counts against the saved row. If the view has not refreshed, check the dev API's data target and freshness before treating it as a grading discrepancy.
5. **Automation design — after the proof.** Record the result, compare the two operating options below, then propose the smallest verified next change.

```bash
python future_claim_health.py --environment production --from-date 2026-12-13 --through 2026-12-13
```

## Step 2 evidence · read-only production grading

The production API was unreachable from the local shell. A signed-in BigQuery SELECT exported the production schedule, accepted Facts, scores, eligible captures and existing grade rows for the full December 13 date. The existing `future_claim_health.py` CLI at `learning-lite@3c3049b` ran locally with `--environment production --from-date 2026-12-13 --through 2026-12-13`, using the export through a read-only client adapter. Its existing `prepare` and `action` helpers supplied the ATL–CLE detail. The export query ran in `US`. [December 13 BigQuery input export](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_AjTfC11_pONVgdD2sCv_2VAjtH34!3sUS).

- **ATL–CLE** · `observed`, `graded`, `captured_v1`. Thirty claims from the original capture yielded **12 validated, 12 missed, 6 neutral/mixed and 0 unavailable**. Facts were 47 per team. GameLens picked CLE with a Thin Edge and Low confidence. CLE won 27–13, making the pick correct.
- **Snapshot** · `capture_35b385101f43d4c366c9a4e1` from `gamelens_2026_observed`, captured at 12:01:52.932162 p.m. ET before the 1:00 p.m. kickoff. The grader verified the canonical hash `3c8ad0865802378533652b9585d49c044f1adcd96997aaa09b74b860aefdf412`. Model `sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467`. Ruleset `learning_lite_ll3_v1`.
- **Write scope** · ATL–CLE had zero saved rows and proposes one insert with 30 nested claims into `nfl-stream-406420.GameLens.claim_health_games`. The full date proposes 13 inserts with 395 nested claims, zero updates and zero pending games. The bounded proof is awaiting approval for ATL–CLE only through a verified game-scoped path. The preview executed zero data writes.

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

## Postgame automation design to review

- **Daily baseline.** Run the existing grader after the regular ingestion has produced final scores and both teams' accepted Facts. Leave incomplete games pending and retry them on a later run.
- **Earlier grading option.** During a bounded slate window, check `getNFLScoresOnly` by game date for newly final games. Fetch `getNFLBoxScore` by game ID for candidates and reuse the existing box-score validator and ingestion path. Confirm persisted final scores and accepted Facts for both teams before grading. A final status by itself only identifies a candidate.
- **Decision evidence.** Measure first observed final score, first accepted box score, first available BigQuery Facts, and API and BigQuery cost on a future slate. Cover delayed stats, partial failures, overlapping runs, and repeat-safe grade writes. Keep the morning ingestion as a fallback while evaluating earlier processing.

This receipt records read-only verification. Production write approval, the grade write, no-op replay and UI grade read-back are still open for ATL–CLE. Scheduling and deployment require their own approval. LL-7's Sunday capture accounting is proved. Extraction and operating evidence remain subject to the Sprint, and LL-FIND-001 stays Open.

## Copyable next-chat prompt

```text
Continue GameLens Learning Lite in csells10/meow on learning-lite. It is Monday, December 14, 2026, Eastern time. Read documentation/learning_lite/README.md and Learning-Lite-Claim-Health-Handoff-2026-12-14.md in that folder. Use the Sprint for checkpoint acceptance. The goal is one trustworthy Claim Health report per NFL season, from authentic pre-kickoff snapshots to postgame grades and an Admin read-back. Keep historical reconstruction labeled separately.

Verified so far: PR #12 consolidated the backend on learning-lite. PIT–CLE proved development grading and an identical no-op. MIN–NE proved one manually graded production game in the signed-in Admin dev preview. On December 13, all 13 Sunday games each had exactly one canonical, hash-verified pre-kickoff production snapshot, with zero missing or duplicates. Lovable Week 14 showed all 13 as Saved pregame and Pending final. Tank01 getNFLBoxScore and getNFLScoresOnly agreed that Cleveland beat Atlanta 27–13, and the box score passed GameLens validation Sunday night.

Step 1 is complete. The Monday 8:47:56 a.m. ET BigQuery check found 20261213_ATL@CLE Final, ATL 13 and CLE 27, two raw-stat sides, 47 accepted Facts per team, zero duplicate Fact keys or invalid Fact rows, the saved capture_35b385101f43d4c366c9a4e1, and zero rows for this game in GameLens.claim_health_games. The snapshot was captured Sunday at 12:01:52 p.m. ET before the 1 p.m. kickoff. The pregame pick was CLE. The evidence links and full capture manifest are in the handoff.

Step 2 is complete. The production SELECT export and existing grader CLI verified all 13 date-scoped proposals. ATL–CLE was observed and graded against the original hash-verified snapshot. It had 12 validated, 12 missed, 6 neutral/mixed and 0 unavailable claims, and correctly picked CLE 27–13. It proposed one insert into GameLens.claim_health_games. The date-wide command would insert 13 rows. Review the Step 2 evidence and wait for explicit approval of the exact write scope. For an ATL–CLE-only approval, use a verified one-game path.

After I approve a specific write scope, verify the write path selects only the approved game or shows every proposed game before any date-wide write. Read back the stored row, confirm the same game is a no-op on repeat, and compare final score, Saved pregame provenance, capture time, pick result, and grade totals in the signed-in Lovable preview:
https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026&game=20261213_ATL%40CLE

Then draft the smallest postgame automation design. Compare a daily grader after the current ingestion with an earlier Tank01 finals check, box-score ingest, and a readiness check for both teams' Facts. Cover measured timing, retries, cost, idempotency, and the daily fallback. Treat implementation, deployment, scheduling and production writes as separately approved actions. Preserve LL-FIND-001 as Open. Record each verified result and update the handoff, README and Sprint as the checkpoint advances.
```
