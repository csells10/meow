# Last Meeting implementation plan

[Project README](./README.md) · [Data governance](./Data_Governance.md)

## Product behavior

Render a compact **Last Meeting** row on the authenticated Matchup Details page. Use the historical away and home teams with their own scores, even when the current game reverses the venue. The displayed score is the prior final.

| Page state | Placement and behavior |
| --- | --- |
| Upcoming game | Place the row after the header’s date, week, and actions and before **Understand the matchup**. |
| Completed game | Place the row below the current **Final Score** and before the analysis cards. If the current final score is absent, place it before the analysis cards. |
| Narrow screen | Keep the score readable and let the date and **View game** wrap. Use a keyboard-accessible link with a visible focus state. |
| Prior record unavailable | Omit the entire row and its spacing. |
| Verified pick unavailable | Show the date, final score, and link. Reserve the second line for a verifiable pregame outcome. |

Use the existing `/matchup/:id` route for **View game** and supply the prior game ID and date using the existing navigation convention. The link opens the original GameLens Matchup Details page. Its final score must match the Last Meeting row. Available analysis depends on the historical game’s data. [Verified prior matchup](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07)

## Proposed API shape

Add nullable `previous_meeting` to the authenticated `GET /game/<game_id>` response. The frontend should also tolerate an omitted field during rollout. The score-and-link checkpoint delivers the ID, date, teams, and scores. The later checkpoint adds optional `pregame_pick`.

The example below uses the verified previous meeting for Cleveland at Pittsburgh on November 1, 2026. [BigQuery evidence](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_MMI9B1B4_V7lHP8iGgfARUxEaM3R!3sUS!23sWELCOME_PAGE)

```json
{
  "previous_meeting": {
    "game_id": "20261001_PIT@CLE",
    "game_date": "2026-10-01",
    "away_team": "PIT",
    "home_team": "CLE",
    "away_score": 24,
    "home_score": 27,
    "pregame_pick": {
      "team": null,
      "outcome": "no_pick"
    }
  }
}
```

Use `correct`, `incorrect`, `no_pick`, and `tie` for the optional outcome. For a tie, keep the saved pick team when present and show the tied-game result. Map the existing report’s `no decision` label to `tie` only when the verified scores are equal. Return a null pick object when the result is unavailable. [Existing grading behavior](../../ops/claim_health/report.py#L114-L145)

| Verified state | Suggested copy |
| --- | --- |
| Correct | GameLens picked Cleveland · Correct |
| Incorrect | GameLens picked Cleveland · Missed |
| No pick | GameLens made no pick |
| Tie with a saved team pick | GameLens picked Cleveland · Game tied |
| Tie without a team pick | GameLens made no pick · Game tied |

## Delivery checkpoints

### Checkpoint 1 — Agree on the contract and test cases

- Confirm the nullable response shape, mobile and desktop placement, and fallback rules.
- Prepare fixtures for reversed venue, a postseason final, a prior season, no earlier meeting, tied or zero scores, duplicate rows that agree, and conflicting or absent scores. Include a newer eligible final with no usable score and confirm that the lookup declines to show an older meeting in its place.
- Spot-check a repeatable sample across seasons, including a playoff game and a reversed venue. For each destination, record the historical game ID, date, away and home teams, final score, and any grade shown. A **View game** link passes when it opens the intended matchup through the normal sign-in flow and the page shows the same final score and team order as the verified prior-game record. Record a wrong matchup, missing score, or mismatched score as a failure.
- Record the grade shown on the historical page and whether Claim Health verifies the original pre-kickoff outcome. A missing or unverified grade can still pass the score-and-link check. Any Last Meeting copy about how the original pick did requires the saved pre-kickoff evidence in the governance rules. [Pick evidence rules](./Data_Governance.md#verify-an-original-pregame-outcome)
- Keep this check read-only. The completed-game route can insert a legacy outcome when one is absent. Confirm an existing outcome before opening a completed production game. Use a verified read-only environment for the remaining page checks, and mark any untested destinations as pending. [Completed-game write path](../../services/game_service.py#L2413-L2421)
- **Exit.** Record expected results for each fixture and reproduce or explain differences from the dated coverage baseline. Summarize which destinations passed, failed, or remain pending before starting implementation. [Score evidence rules](./Data_Governance.md#select-and-verify-the-prior-final)

#### December 24, 2026 destination spot-check

The BigQuery sample included five repeatably selected prior games and three controls. All eight had verified final scores. Three had existing legacy outcome records and were opened in signed-in GameLens. All three opened the intended matchup and displayed the matching score. The other five, including the playoff example and the Falcons–Browns verified-pick control, are pending live destination checks. [BigQuery sample](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_Q5gIPb3lF7u97Z3wo0om1aHc_-Ff!3sUS)

| Game | GameLens final score | Grade shown | Verified original outcome |
| --- | --- | --- | --- |
| [Saints at Buccaneers, Dec. 7, 2025](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) | NO 24–20 TB | Incorrect, picked TB | Unverified. The legacy outcome says No Pick. |
| [Cardinals at Seahawks, Nov. 9, 2025](https://gamelens.io/matchup/20251109_ARI@SEA?date=2025-11-09) | ARI 22–44 SEA | No Pick | Unverified |
| [Steelers at Browns, Oct. 1, 2026](https://gamelens.io/matchup/20261001_PIT@CLE?date=2026-10-01) | PIT 24–27 CLE | No Pick | Verified No Pick |

#### December 29, 2026 checkpoint resumption

The separate [historical enrichment](../historical_enrichment/README.md#december-29-execution-and-production-closeout) backfill is complete: 855 historical report rows, 807 reconstructed/graded, 48 unavailable, 24,274 claims, no duplicates, and unchanged 2026 aggregate baseline. It did not change the Last Meeting contract, legacy outcomes, observed capture evidence, or frontend. The December 23 score coverage remains 181/224 target games; the 43 without eligible prior games are not missing final scores. The prior-meeting prediction distribution is a dated baseline and has not yet been recomputed after enrichment.

| Check | Expected result / status |
| --- | --- |
| Eight-game score sample | PASS — all eight verified in the December 29 read-only sample |
| Three previously opened signed-in destinations | PASS — correct ID, final and order; displayed grades recorded above |
| `20230924_IND@BAL` | PENDING — IND 22–19 BAL; reconstructed No Pick is not observed evidence |
| `20240113_MIA@KC` | PENDING — MIA 7–26 KC; reconstructed Incorrect is not observed evidence; postseason control |
| `20241201_TEN@WSH` | PENDING — TEN 19–42 WSH; reconstructed Correct is not observed evidence |
| `20261213_ATL@CLE` | PENDING — ATL 13–27 CLE; saved pregame pick CLE is a positive control; verify original outcome and visible grade independently |
| `20261115_JAX@TEN` | PENDING — JAX 40–23 TEN; reconstructed JAX / Correct is not observed evidence |
| Destination failures | None observed; pending is not pass |
| Safety | Recheck an existing legacy outcome immediately before opening each production destination, or use a verified read-only environment; Claim Health backfill is not a substitute |

[Refreshed eight-game sample, Dec. 29](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_LOxNaLM81AbFFuNQ3P_mOtzWpm8O!3sUS!23sWS_URL_PARAM). A fresh owner-executed read-only SELECT after production enrichment confirmed all five pending IDs have zero legacy rows and matching Claim Health final totals. All five live destination checks are blocked: the current completed-game builder calls `save_model_results`, which can insert to the hardcoded production `Analytics.game_model_outcomes` and `Analytics.game_model_trust_details` tables. A dev URL alone is not evidence of write isolation. No pending production destinations were opened. Record actual grade shown separately from verified observation when a write-protected environment is available.

Fresh post-backfill destination evidence (owner-provided query output; December 29 ET):

| Game ID | Away–home final | Claim Health evidence | Stored pick / result | Legacy rows | Live page grade |
| --- | --- | --- | --- | ---: | --- |
| 20230924_IND@BAL | 22–19 | reconstructed | No Pick | 0 | Not checked |
| 20240113_MIA@KC | 7–26 | reconstructed | MIA / Incorrect | 0 | Not checked |
| 20241201_TEN@WSH | 19–42 | reconstructed | WSH / Correct | 0 | Not checked |
| 20261115_JAX@TEN | 40–23 | reconstructed | JAX / Correct | 0 | Not checked |
| 20261213_ATL@CLE | 13–27 | observed | CLE / Correct | 0 | Not checked |

The ATL–CLE observed row agrees with the previously documented pre-kickoff capture and graded result; it is the positive original-pick control. The fresh SELECT alone is not a full capture-hash/timestamp verification. The other four rows are reconstructed, not proof of original predictions. Production scores match the original sample in all five cases.

**Fixture expectations for review (not implementation test results):**

| Fixture | Expected behavior |
| --- | --- |
| Home/away reversal | Match unordered stable team-ID pair; present historical venue order and its scores |
| Postseason / prior season | Qualifying earlier final can be the latest regardless of season or regular/postseason |
| No qualifying prior meeting | Hide row and spacing |
| Tie / zero final points | Valid when both totals are verified nonnegative integers |
| Duplicate schedule/score rows that agree | Collapse; return one unambiguous prior game |
| Conflicting schedule, score, or equally recent unordered candidates | Hide row |
| Newest eligible game has absent/conflicting score; older final has good score | Hide row; never fall back to older meeting |
| Missing/unverified or reconstructed pick | Score/link render if verified; omit original pick line |

**Checkpoint 1 disposition:** all eight score checks pass; three live destinations passed and five are blocked/pending, zero observed destination failures. Earlier fixture expectations are recorded; implementation tests remain future work. **Owner approved closure on December 29, 2026 ET.** Checkpoint 1 is closed; the five blocked live validations are explicitly deferred to Checkpoint 3 release gates in a verified write-protected environment. The historical enrichment work is complete and will not be reopened. Do not mark these live destinations passed or reopen them in production without safe verification. Week 1 modeling and historical accuracy analysis remain deferred.

### Checkpoint 2 — Wire the score into the existing API

**Status: APPROVED AND CLOSED — December 30, 2026 ET.** Earlier dated receipts below preserve their original as-of status; the final owner disposition supersedes the open gates except for the explicitly deferred cold HTTP comparison and the previously deferred Checkpoint 3 destinations.

- Add one parameterized schedule-and-score lookup using the header’s team IDs and date. Resolve dataset names through the existing runtime configuration.
- Attach the optional result at the live `get_game_details()` boundary, after the existing response is built. The shared builder also feeds frozen pregame capture, so the live wrapper is the entry point for this display field.
- Verify the configured dev runtime can read the source tables. Compare cold and warm game-detail latency and BigQuery bytes with the dev baseline. Set an optional-read time budget from that measurement. Record lookup timing and failure outcomes so a missing result or timeout can return a null field while the page still loads.
- **Exit.** The standard route serves the expected field for a verified case and a null field for unavailable data or lookup failure. Existing game fields and frozen pregame output pass comparison checks. [Live route](../../routes/game_routes.py#L19-L30) · [Live and pregame service paths](../../services/game_service.py#L2444-L2485) · [Runtime configuration](../../runtime_config.py)


#### Checkpoint 2 implementation receipt (December 29, 2026 ET)

Starting point: a27cd24. The authenticated route itself and shared response builder remain unchanged. The live service adds a nullable previous_meeting field after building its existing response. The new query uses configured schedule and score tables, parameterized stable team IDs and strictly earlier date; it selects the latest date before joining scores, verifies all versions of each selected schedule ID and returns null rather than falling back. Same-date ambiguous candidates are declined. No pregame_pick is supplied until Checkpoint 4.

- Local validation: 37 focused tests passed (SQLite relational fixtures plus mocked BigQuery calls, live wrapper and existing pregame/runtime tests). Covers reversed venue, postseason and prior year, preseason/current/future/nonfinal exclusion, zero/tied scores, agreeing duplicates, conflicting schedule/score, missing score with older valid candidate, invalid score, no history, configured dev tables, timeout and dependency fallback.
- Original vs candidate frozen pregame fixture contracts compared byte-for-byte in canonical identity and payload; identical SHA-256: c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851. No optional lookup called by the frozen path.
- One optional SELECT; no new persistence, no legacy outcome modifications, no historical enrichment rerun. Timeout is provisionally 2 seconds, attempted with query RPC timeout, remaining result timeout, disabled retries and BigQuery best-effort job timeout. Structured logs include duration, processed/billed bytes when available, and result/failure classification. The transport budget is not a measured end-to-end guarantee.
- **Originally open at implementation:** verify dev read access, run positive/null SQL controls, measure baseline/candidate route performance, and run authenticated integration. The following validation receipt records progress and remaining gates.
- No deployment or production/DEV data changes. Stop at code review until the remaining checks are approved/completed; do not start Checkpoint 3 yet.

#### December 29, 2026 ET — read-only dev validation

The Cloud Run console showed default dev traffic (100%) on `nfl-games-app-dev-00160-gkt` and the tagged `00162-nec` revision at 0%. The default revision uses controlled replay, active season 2025, replay date 2025-09-18, League_dev, Scores_dev, Analytics_dev, and serving identity `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com`. Neither revision contains this new Last Meeting implementation. [Dev revisions](https://console.cloud.google.com/run/detail/us-central1/nfl-games-app-dev/revisions?project=nfl-stream-406420)

**Accuracy and coverage:** The dev schedule/score coverage scan shows 285/285 games with score rows in 2023 and 2024, 332/332 in 2025 (including preseason), and only 2/322 in 2026. These are score-row presence counts, not verified final totals. 2026 dev does not mirror production; do not interpret stale dev 2026 records as production failures. [Coverage query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_J8LqBzhlhZAt5kSDvztzaYcLyke2!3sUS)

The actual candidate SQL was run in BigQuery Studio against the configured dev tables under the owner's identity, substituting verified target header literals for its four bound parameters. Two controls passed; returned rows were also passed through the actual Python verifier offline.

| Control | Result | Job duration | Processed | Billed |
| --- | --- | ---: | ---: | ---: |
| `20251207_NO@TB` | `20251026_TB@NO`, TB 23–3 NO; reversed venue, both totals accepted | 887 ms | 149.04 KB | 20 MB |
| `20261224_HOU@PHI` | No rows; verifier returns null | 800 ms | 149.04 KB | 20 MB |
| Repeat positive | BigQuery cached result | 182 ms | 0 B | 0 B |

[Positive query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_-RMjkSmk3IZgkiiijItM7VihhdQi!3sUS) · [Null query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_l-95la4O6t9ro1lZ8KAtCTwqKY1p!3sUS) · [Cached repeat](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_mnohf73_GS5wf1FzdqOUGbNhkvZr!3sUS)

**Safety:** Google Cloud IAM Policy Troubleshooter evaluated the currently serving dev identity; `bigquery.tables.getData` granted on both dev schedule and scores, `bigquery.jobs.create` granted in the project, and `bigquery.tables.updateData` not granted on either production `Analytics.game_model_outcomes` or `Analytics.game_model_trust_details`. This is current IAM evidence, not a production write attempt or a blanket guarantee for arbitrary future revisions. No IAM changes, API calls, deployment, or persistent data writes occurred. Do not open the five deferred destination pages yet.

**Remaining gate:** the owner-run SQL results establish query correctness on the selected controls and preliminary query cost/latency; job duration is not end-to-end application latency. Confirm an authenticated baseline and candidate with identical read sources, the same verified dev serving identity, and no production traffic. A separately approved no-traffic tagged dev candidate or equivalent verified write-protected runtime is needed; recheck identity/runtime configuration before use. Measure full route cold/warm latency, verify field present/null and auth behavior, confirm failure fallback and adjust the provisional timeout if needed. Checkpoint 2 remains open; do not start Checkpoint 3 or deploy to production.

#### December 29, 2026 ET — isolated candidate deployment

Owner approved a tagged dev-only candidate for the remaining Checkpoint 2 integration gate. Built the exact reviewed commit `ca5e73a8530dbe6cc1df9065495cf7cd72fc4daa` using a dedicated manual-only trigger pinned to that SHA. Build `c5f316c7-e259-4b83-8a41-d18b2b25a2df` verified the SHA, built and pushed the image; Cloud Run showed the new revision and its tagged API responded. [Build receipt](https://console.cloud.google.com/cloud-build/builds;region=global/c5f316c7-e259-4b83-8a41-d18b2b25a2df?project=nfl-stream-406420).

| Verified control | Result |
| --- | --- |
| Candidate revision | `nfl-games-app-dev-lm-cp2-ca5e73a`, 0% default traffic |
| Tagged endpoint | https://last-meeting-cp2---nfl-games-app-dev-ids7lwjjta-uc.a.run.app |
| Existing default dev | `nfl-games-app-dev-00160-gkt`, 100% traffic |
| Existing tagged revision | `nfl-games-app-dev-00162-nec`, 0% traffic, existing tag unchanged |
| Image digest | `sha256:c21d95efa67b90b3be5a6d6f4023dfc37c62f69899c332f477127966d82223a4` |
| Serving identity | `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com` |
| Runtime settings | dev; controlled_replay; 2025; 2025-09-18; League_dev, Scores_dev, Analytics_dev; nfl-stream-406420-gamelens-dev-raw |
| Unauthenticated candidate smoke test | `GET /game/20251207_NO@TB` returned `{"error":"unauthorized","message":"Missing Authorization Bearer token"}` |

The Cloud Run revision list and selected revision configuration confirmed the traffic, identity, and nine environment variables. The prior IAM verification applies to this same identity; no IAM permissions were added or modified. The one-off manual Cloud Build trigger `last-meeting-cp2-isolated` (ID `6a6bd6dc-8b5b-47ec-abdd-19f563c345d6`) used the existing build service account, guarded the SHA, and passed `--no-traffic`. It was disabled after the candidate was created; existing dev and main triggers remain enabled and unchanged. No production deployment or historical enrichment rerun, no authenticated game request, and no intended production writes. The candidate is not a separate service or a production release.

**Remaining Checkpoint 2 gate:** run approved Firebase-authenticated baseline and candidate controls with identical read sources, verify positive and null behavior, compare existing fields and cold/warm full-route latency, and review failure fallback and logs. Dev 2026 coverage is incomplete. The unauthenticated smoke test does not prove authenticated integration or end-to-end data safety. Do not start Checkpoint 3 or open its five pending destinations until Checkpoint 2 is reviewed and closed.


#### December 30, 2026 ET — fresh preflight safety receipt (Checkpoint 2 remains open)

The December 29 handoff is the starting point; no historical enrichment was reopened. On December 30 the live Cloud Console was inspected read-only because the local gcloud credential database was inaccessible in the current execution environment. The GitHub branch was confirmed identical to handoff SHA `cc1313cca26debe88a2600ea8a2f3d7e15f19e1b` before recording this receipt.

| Control | Fresh result |
| --- | --- |
| Candidate revision/tag | `nfl-games-app-dev-lm-cp2-ca5e73a` / `last-meeting-cp2`, 0% default traffic; image digest matches December 29 receipt |
| Baseline | `nfl-games-app-dev-00160-gkt`, 100% default traffic; other existing tag unchanged at 0% |
| Both revision identities | Same `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com` |
| Both runtime configurations | Same nine environment values: dev, controlled_replay, 2025, replay date 2025-09-18, project nfl-stream-406420, League_dev, Scores_dev, Analytics_dev, nfl-stream-406420-gamelens-dev-raw |
| Dedicated build trigger | Disabled (console offers Enable); manual invocation, branch last-meeting |
| `bigquery.tables.getData` on League_dev.schedule and Scores_dev.scores | Both granted by IAM Policy Troubleshooter |
| `bigquery.jobs.create` on project | Granted |
| `bigquery.tables.updateData` on Analytics.game_model_outcomes and Analytics.game_model_trust_details | Both **Cannot access**; no IAM allow policy grants access |

[Revision evidence](https://console.cloud.google.com/run/detail/us-central1/nfl-games-app-dev/revisions?project=nfl-stream-406420) · [Disabled trigger](https://console.cloud.google.com/cloud-build/triggers;region=global/edit/6a6bd6dc-8b5b-47ec-abdd-19f563c345d6?project=nfl-stream-406420) · [IAM write evaluations](https://console.cloud.google.com/iam-admin/troubleshooter;principal=gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com;resources=%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FAnalytics%2Ftables%2Fgame_model_outcomes,%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FAnalytics%2Ftables%2Fgame_model_trust_details;permissions=bigquery.tables.updateData,bigquery.tables.updateData/result?project=nfl-stream-406420) · [IAM read evaluations](https://console.cloud.google.com/iam-admin/troubleshooter;principal=gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com;resources=%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FLeague_dev%2Ftables%2Fschedule,%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FScores_dev%2Ftables%2Fscores;permissions=bigquery.tables.getData,bigquery.tables.getData/result?project=nfl-stream-406420).

These checks verify the two known legacy production write targets, not blanket proof for every possible permission or later revision. No IAM change, traffic change, deployment, authenticated game request, or production-data operation was performed. The earlier 37 tests, frozen fixture hash, unauthenticated smoke result and BigQuery controls are carried forward, not rerun.

**Remaining integration procedure:** Use a current Firebase ID token for the owner's active allowlisted GameLens account (not a Google Cloud access/identity token). Keep it in the owner's local session; never paste it into chat, a repository, logs, or a URL. Compare only these two fixed dev endpoints:

- Baseline: `https://nfl-games-app-dev-362530996210.us-central1.run.app`
- Candidate: `https://last-meeting-cp2---nfl-games-app-dev-ids7lwjjta-uc.a.run.app`

Run the positive control `GET /game/20251207_NO@TB` first: expected candidate prior ID `20251026_TB@NO`, date 2025-10-26, away TB 23, home NO 3; baseline has no previous_meeting field. Compare top-level keys and existing field values, investigating any differences (baseline is an older deployed build, not an otherwise identical source commit). Then test `GET /game/20261224_HOU@PHI`; expected explicit null if a valid header is returned. Dev 2026 scores are sparse: if the current matchup itself cannot be assembled, do not count that as a valid null-history pass; use a verified eligible dev target with no earlier meeting instead. Do not open any of the five deferred destination IDs.

For each valid target, record HTTP status, field presence/value, added/removed fields, differing existing field names and full route wall time, with first observed request and at least three warm repetitions per endpoint. Alternate baseline/candidate order across repeats. Only classify an initial request as a true cold start if Cloud Run instance/startup logs corroborate it; otherwise call it first observed. Review candidate structured lookup result, duration, bytes billed/processed, errors and timeout/fallback evidence. Compare against the provisional 2-second lookup budget separately from full route time. Do not simulate a dependency failure via IAM edits or production data changes; existing mocked fallback tests remain offline evidence if no real failure is safely observed. Review the results with the owner before closing Checkpoint 2.

**Disposition:** Fresh infrastructure/IAM preflight passed. Authenticated accuracy, response regression, route performance and correlated request/lookup logs remain pending; no Firebase-authenticated test result was available in this execution session. Checkpoint 2 is **open**; Checkpoint 3 and production are out of scope.


#### December 30, 2026 ET — first authenticated baseline request blocked

Owner ran the approved paired request script using a locally entered, hidden Firebase token. The first request was to the existing default dev revision, `nfl-games-app-dev-00160-gkt`, for `20251207_NO@TB`. It returned HTTP 500; the loop stopped before the candidate was called. Logs Explorer shows request at 15:08:05.362 ET, server latency 21.895 s, startup/autoscaling at 15:08:05.410 ET and successful TCP startup probe at 15:08:21.337 ET. The application traceback at 15:08:27.514 ET confirms Firebase wrapper passed control to the route; `get_game_details` called `save_model_results`, which attempted its existing production-table SELECT and got BigQuery 403 Access Denied on `Analytics.game_model_outcomes` (job `366b9a80-4c0e-4cb6-9294-c8c5e84131f2`, US). This is pre-existing baseline behavior, not evidence of a Last Meeting regression. The 21.895 s is a failed cold request, not a successful latency baseline. [Log window](https://console.cloud.google.com/logs/query;cursorTimestamp=2026-12-30T20:08:27.496177Z;duration=PT5M?project=nfl-stream-406420).

Do not grant production permissions or retry completed-game requests blindly. Candidate source also invokes the shared legacy final-game persistence path before the new lookup. First select verified non-final dev targets via read-only schedule/score checks (one valid prior final, one no history); validate the normal authenticated route without triggering that legacy persistence path. If comparable completed-game coverage requires code changes, bring a dev-only isolation proposal for owner review. No candidate call or production deploy was performed; the failed legacy read did not reach its insert. Checkpoint 2 remains open.


#### December 30, 2026 ET — alternate fixture search and dependency blocker

Read-only BigQuery search selected non-final regular/postseason targets with unique schedule identities, matched unordered stable team IDs, used the latest qualifying prior date, and checked distinct nonnegative integral away/home scores. Ten controls returned (five positive, five null); all returned targets were season 2026. Examples: `20260910_SF@LAR` Scheduled -> `20251109_LAR@SF` (LAR 42–26 SF); `20260913_TB@CIN` Scheduled -> no prior final. Neither was called through the API. [Fixture query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_mMotDzS2-tQ9VzAeMwuREZlSQEc8!3sUS).

A separate schedule status inventory confirmed that all stored 2023–2025 games are Final/Final/OT, including 2025 preseason; no non-final 2025 replay target exists. [Status inventory](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_F2vtZCNqlDTHEQ-XbW41geKWxUgK!3sUS). Analytics_dev INFORMATION_SCHEMA inventory (job `job_97dSC__uQxsGLi_aMTWBY4DJv4u7`) returned only `team_metrics_windowed_2025` and `team_metric_rankings_2025`; corresponding 2026 tables are absent. [Metric inventory, exact job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_97dSC__uQxsGLi_aMTWBY4DJv4u7!3sUS).

The candidate's existing `get_team_metrics` resolves the table from the requested game's season (not active replay season) and does not catch a missing table. Thus a non-final 2026 fixture can avoid the legacy write path but cannot be considered a valid full-route integration control in this dev environment. Do not create/copy production data or grant production permissions merely to make the test pass.

**Recommendation pending owner approval:** use two zero-default-traffic tagged dev replay revisions built from a common source, with legacy persistence explicitly suppressed only in controlled dev replay; isolate the Last Meeting lookup on/off comparison with otherwise identical code and 2025 datasets. Keep production behavior and existing dev traffic unchanged. Run both positive and null 2025 completed-game fixtures after read-only verification, then review logs and response/latency parity. The old default revision is not a functioning completed-game comparator under its restricted identity. This is a proposed test isolation change, not an approved or deployed change. CP2 remains open; no authenticated retry, IAM changes, data writes, or production deployment.


#### December 30, 2026 ET — owner-approved isolated replay pair, code receipt

Owner approved using 2025 development data and proceeding with the isolated matched pair. Added explicit `GAMELENS_LAST_MEETING_CP2_MODE=baseline|candidate`, accepted only in validated dev controlled_replay; absent mode retains normal current behavior. Invalid mode, production, and dev daily mode fail configuration validation before cloud access. Both modes suppress the completed-game legacy persistence call before any query/write to the hardcoded outcome tables and emit `last_meeting_cp2_legacy_persistence_suppressed` with game ID and test mode. Baseline returns the original payload with no optional lookup or field; candidate adds the existing nullable lookup. Neither changes the frozen capture path. No production default, table, or existing dev settings changed.

Local focused suite: **40/40 passed** (previous 37 plus three new tests for validated runtime opt-in, paired final-route payload parity and persistence suppression, and unchanged normal final-route persistence). The same frozen fixture was compared across production-default, isolated baseline and isolated candidate configurations; complete identity/payload equality and the previously recorded SHA-256 `c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851` all match. This is offline evidence, not a live integration pass. Python 3.14 bundled Cloud SDK interpreter was used because the local Windows Store Python venv launcher was unavailable.

Manual build recipe `ops/last_meeting/cloudbuild-cp2-pair.yaml` is pinned by expected commit SHA; it runs the focused suite, builds one image, and deploys two zero-default-traffic revisions with identical dev replay environment and serving identity. The only mode difference is baseline/candidate. It checks that the existing default revision still has 100% traffic before and after each deploy and does not modify IAM, production or the original candidate tag. The recipe is not an automatic trigger. Deployment and authenticated checks remain pending until runtime verification. Use positive `20251207_NO@TB` (prior TB 23–3 NO), select a verified no-history 2025 final separately, then measure paired requests and inspect logs. Checkpoint 2 remains open.

#### December 30, 2026 ET — pinned build submission

Created dedicated manual-only global trigger `last-meeting-cp2-pair` (`0fc56add-ed8b-4406-b8b8-4a9440971e2d`), using the existing build identity `362530996210-compute@developer.gserviceaccount.com` and the repository recipe. Submitted exact commit `ce2bba2dbc6b05823642f68ad6edb1cee5a68abc`, with matching `_EXPECTED_SHA`. Build [`a154f14b-0ee0-4ce8-aff0-169730febb4f`](https://console.cloud.google.com/cloud-build/builds;region=global/a154f14b-0ee0-4ce8-aff0-169730febb4f?project=nfl-stream-406420) started at 15:24:26 ET, passed the pinned-source gate and reached the container-image build after the test stage. Immediately disabled the manual trigger and verified both dedicated CP2 triggers are Disabled; ordinary dev/main trigger settings remain unchanged. Build completion, both tagged revision identities/traffic, unauthenticated controls, and authenticated tests are still to be verified. No Firebase token needed until those checks pass.

#### December 30, 2026 ET — build failed safely before deployment

Build `a154f14b-0ee0-4ce8-aff0-169730febb4f` completed in 4m23s with pinned-source gate, Python 3.12 tests, Docker build and image push all successful. Deployment step failed at 15:28:37 ET in the initial traffic check (`environment: line 3: python3: command not found` in the Cloud SDK container), before either deploy command was reached. Cloud Run revision history independently confirmed `nfl-games-app-dev-00160-gkt` still serves 100% default traffic, original `last-meeting-cp2` remains 0%, and the preexisting claim health tag remains 0%; no new revisions were present. Both manual CP2 triggers were already disabled. No runtime or production changes occurred.

The tested image is available at `us-central1-docker.pkg.dev/nfl-stream-406420/meow-main/dev@sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6`. To avoid rebuilding and repeating the failed SDK-container guard, use the owner-run Windows PowerShell recovery script `ops/last_meeting/deploy-cp2-pair.ps1`. It checks existing traffic and both existing tags before and after each deployment, uses the exact immutable digest and original replay identity/settings, deploys only zero-traffic tagged revisions, verifies image, environment, identity and Ready status, and returns sanitized URLs/evidence, with no Firebase token. Script syntax verified locally; live execution pending. Do not rerun the original Cloud Build recipe as-is. For subsequent BigQuery integration, provide read-only SQL for the owner to run and share exported results; no agent-run BigQuery queries unless specifically requested. CP2 remains open.

#### December 30, 2026 ET — owner-run zero-traffic deployment passed

Owner executed the pinned recovery script from commit `fdf32489ee737173e02637743081eab552c9291c` and returned the PowerShell output. Both deployments completed successfully, Ready=True; the script verified the replay service account, all declared replay environment settings, mode, source image digest and both existing tagged destinations before/after deployment. Default traffic remained 100% on the original dev revision; each new revision serves 0%. Both revisions use image `sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6` and `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com`.

- Baseline: `nfl-games-app-dev-lm-cp2-base-ce2bba2` — [tagged URL](https://last-meeting-cp2-baseline---nfl-games-app-dev-ids7lwjjta-uc.a.run.app).
- Candidate: `nfl-games-app-dev-lm-cp2-cand-ce2bba2` — [tagged URL](https://last-meeting-cp2-candidate---nfl-games-app-dev-ids7lwjjta-uc.a.run.app).

Next: owner runs read-only `ops/last_meeting/cp2-select-fixtures.sql` to verify a positive control and find up to five no-prior-game 2025 finals with current scores in the controlled replay datasets. The query is a fixture selector, not a replacement for backend validation. Recheck unauthenticated rejection and relevant IAM controls before authenticated requests. No authenticated test or CP3 action has occurred.

#### December 30, 2026 ET — owner-run fixture query passed

Owner ran `ops/last_meeting/cp2-select-fixtures.sql` against the dev datasets and supplied JSON: six rows, one positive and five null controls. The positive target `20251207_NO@TB` (2025-12-07) has exactly one latest qualifying prior row, `20251026_TB@NO` (2025-10-26), TB away 23, NO home 3, with one distinct score per side. Null targets `20251005_DEN@PHI`, `20251005_DET@CIN`, `20251005_MIN@CLE`, `20251005_TB@SEA`, and `20251005_TEN@ARI` each returned no prior ID/date/teams/scores. Select `20251005_DEN@PHI` as the primary null test; other rows remain alternatives. Null means no qualifying earlier game in the configured dataset, not proof the franchises have never met. This is independent BigQuery fixture evidence, not authenticated API proof. Next: preflight unauthenticated rejection at both new tagged routes and confirm the same restricted identity's relevant IAM permissions before signed-in requests. CP2 remains open.
 
#### December 30, 2026 ET — authenticated-test preflight passed

Owner ran unauthenticated requests to both new tagged routes for `20251207_NO@TB`; baseline HTTP 401, candidate HTTP 401. Attempted read-only CLI Policy Troubleshooter check returned SERVICE_DISABLED for both production targets (owner declined enabling the API). This was a diagnostic-tool limitation, not an IAM decision. The existing Console Policy Troubleshooter was rerun for the runtime principal: both `Analytics.game_model_outcomes` and `Analytics.game_model_trust_details` have no IAM allow grant for `bigquery.tables.updateData`; both `League_dev.schedule` and `Scores_dev.scores` have an IAM allow grant for `bigquery.tables.getData`. No IAM changes, API enablement, production data writes or production deployments. Previous project jobs.create grant carried forward for same identity; the validated CP2 runtime also suppresses the shared legacy persistence call.

Authenticated local test harness `ops/last_meeting/test-cp2-pair.ps1` accepts one hidden Firebase token locally, strips optional Bearer prefix, prints sanitized evidence only, alternates request order for four paired rounds per fixture, and stops on any non-200 or contract mismatch. It records UTC correlation times, full-route client latency, UTF-8 response body bytes (not compressed network transfer), nullable payload, field additions/removals and serialized existing-field value differences. Array order is intentionally preserved; object-key ordering differences, if seen, require review. PowerShell syntax checked; live execution has not occurred. Since the earlier unauthenticated probes may have initialized instances, first observed requests cannot be called true cold starts without confirming startup logs. Review the logs and safety evidence before CP2 sign-off.
 
#### December 30, 2026 ET — authenticated paired replay passed; log review pending

Owner ran the pinned local harness, supplied sanitized results for all 8 pairs (16 HTTP 200 responses), between 15:54:13 and 15:55:24 ET. Both controls passed 4/4 rounds: positive `20251207_NO@TB` returned exactly prior `20251026_TB@NO`, date 2025-10-26, TB 23 away, NO 3 home; null `20251005_DEN@PHI` returned explicit `previous_meeting: null`. Baseline omitted the field every time. Candidate added only `previous_meeting`; no fields removed or differing existing serialized top-level values in any pair. No full API payload or Firebase credential persisted. Sanitized per-pair results: [cp2-client-results-2026-12-30.json](../../ops/last_meeting/cp2-client-results-2026-12-30.json).

| Client wall-clock group | Pairs | Baseline avg ms | Candidate avg ms | Added avg ms | Relative |
|---|---:|---:|---:|---:|---:|
| All | 8 | 3760.5 | 5077.25 | 1316.75 | +35.0% |
| First round (not proven cold) | 2 | 4583 | 6522.5 | 1939.5 | +42.3% |
| Rounds 2–4 (repeat; warm pending instance evidence) | 6 | 3486.3 | 4595.5 | 1109.2 | +31.8% |
| Positive repeats | 3 | 3748 | 4513.3 | 765.3 | +20.4% |
| Null repeats | 3 | 3224.7 | 4677.7 | 1453 | +45.1% |

First observed authenticated request per revision was the positive fixture (4579 baseline / 6939 candidate ms, +2360 ms); round one also includes the subsequent null fixture, so is not a cold-start measurement. Previous 401 probes may have warmed instances. Paired overhead range +237 to +2360 ms, median +1565 ms overall. Client wall time includes more than the optional lookup and is not a direct measurement of BigQuery or the 2s lookup budget. All positive response bodies grew by 138 UTF-8 bytes (54444 to 54582); null bodies grew by 24 bytes (55892 to 55916). No wire compression claim. Small sample, alternating order, not a statistically robust global latency benchmark. Recommend investigating the roughly 1.1s repeat overhead and reviewing lookup outcomes/duration/billing and persistence-suppression logs before approval; verify instance startup correlation separately. CP2 remains open; production and CP3 untouched.

#### December 30, 2026 ET — Cloud Run log correlation and performance disposition

Owner supplied 46 log entries filtered to both isolated revisions from 15:30–15:56 ET. All 16 authenticated request logs matched client time windows, game IDs, revision and 200 status. Both earlier unauthenticated probes returned 401. There were 16 persistence suppression events (8 baseline, 8 candidate), 8 candidate-only lookup events (4 available, 4 no_prior_game), all with null error_type, no observed timeout/fallback, and no other error entries in the requested filter/window. No baseline lookup events. Logs substantiate bypass of the known production persistence call, not a comprehensive audit of every possible write. [Sanitized Cloud Run evidence](../../ops/last_meeting/cp2-cloud-log-results-2026-12-30.json) contains instance aliases in place of long IDs; all original logs were correlated to exactly one instance per revision.

| Measurement | Result |
|---|---:|
| Cloud Run server latency, all 8 pairs | Baseline 3422.0 ms / candidate 4781.2 ms (+1359.2 ms) |
| Cloud Run server latency, rounds 2–4 | Baseline 3155.3 ms / candidate 4312.6 ms (+1157.2 ms) |
| Candidate lookup avg, all 8 | 848.6 ms |
| Candidate lookup avg, first per fixture | 1609.1 ms |
| Candidate lookup avg, repeats (6) | 595.1 ms |
| Candidate lookup min/max | 385.6 / 1829.5 ms |
| 2s lookup budget | 8/8 under budget; max has 170.5 ms headroom |
| BigQuery bytes processed / billed | 305244 / 41943040 bytes (40 MiB billed total) |
| Repeat query billing | 6/6 reported zero processed/billed bytes; consistent with result cache, not definitive cache-hit metadata |

Deployment startup probes: baseline instance started 15:38:43.371 ET, Ready TCP probe 15:38:51.869 ET (~8.498s); candidate started 15:39:09.463 ET, probe 15:39:18.712 ET (~9.249s). These are single deployment-startup observations, not cold HTTP route benchmarks. Both 401 probes at 15:43 and all authenticated tests at 15:54–15:55 used those same already-started instances. Thus **all authenticated comparisons were instance-warm**; first lookup for each distinct game incurred billing and was slower than repeats. There is no verified cold authenticated end-to-end pair. The full-route added time cannot be attributed wholly to the optional lookup, especially with independent server variance and a small sample.

**Review recommendation:** functional accuracy, null handling, existing response parity and explicit legacy persistence suppression pass; lookup met its provisional 2-second budget in this sample. Warm-route overhead is material (~1.11s client average); preserve measurement for future optimization, especially first lookup close to timeout. Complete one true cold authenticated pair on the existing zero-traffic endpoints after confirming idle scale-down and verify new-instance startup logs, or obtain explicit owner approval to accept the startup-only evidence and defer the cold HTTP comparison. Do not alter traffic, IAM or production to force a cold test. CP2 is ready for review of the remaining cold measurement decision, not approved/closed; CP3 stays blocked.

#### December 30, 2026 ET — targeted cold attempt blocked by authentication

Owner attempted a targeted positive-control cold comparison. Initial secure entry contained only one masked character and the attempt was canceled. The second run stopped on the first (baseline) request with application response `unauthorized: Invalid or expired Firebase token`; candidate was not reached, no successful authenticated cold route latency captured. No token was disclosed. The rejected baseline request may itself have started/warmed the baseline instance, so immediate retry is not a valid way to guarantee an equivalent cold pair. This does not invalidate the prior 16 successful authenticated calls or 8 lookup results. No evidence of a Last Meeting failure from this attempt.

Recommendation for owner review: accept the measured warm-route latency, lookup budget compliance and deployment-startup probe evidence for CP2, explicitly defer the unmeasured authenticated cold HTTP comparison as a performance follow-up, and proceed to CP3 planning only after owner approval. Alternatively, obtain fresh Firebase token after both isolated instances idle and repeat, confirming startup logs. No changes to IAM, traffic, or production; CP2 remains open pending owner review.

#### December 30, 2026 ET — Checkpoint 2 owner approval and closure

Owner explicitly approved Checkpoint 2 and accepted the exception to defer a true authenticated cold-start HTTP comparison as a non-blocking performance follow-up. This is a waiver of that remaining measurement, not a pass or a claimed cold end-to-end result. The attempted comparison stopped at expired/invalid Firebase authentication. Deployment startup probes are available separately; all successful authenticated requests used already-started instances.

**Exit disposition: APPROVED AND CLOSED.** 40/40 focused automated tests, unchanged frozen pregame contract, verified positive/null BigQuery fixtures, matched 0%-traffic dev replay revisions, 2/2 unauthenticated HTTP 401 controls, 16/16 authenticated HTTP 200 calls across 8 paired comparisons, no removed or differing existing response fields, and 16/16 persistence-suppression events. All eight candidate lookups returned expected outcomes within the provisional 2s budget; no errors/timeouts. Actual dependency-failure fallback remains established by automated tests, not artificially induced in live testing. Warm repeat average client latency 3.49s baseline / 4.60s candidate (+1.11s); keep this overhead and true cold comparison in performance follow-up scope. No production deployment, production data mutation, or frozen-payload changes; existing dev traffic remains 100% on its existing default revision. See [client evidence](../../ops/last_meeting/cp2-client-results-2026-12-30.json) and [log evidence](../../ops/last_meeting/cp2-cloud-log-results-2026-12-30.json).

The next checkpoint is frontend planning, not a production cutover. Five deferred destination validations still belong to Checkpoint 3 in a verified write-protected environment. Do not reopen Checkpoint 1 or the completed historical enrichment. Checkpoint 4 is the optional verified original-pregame outcome line. No changes to prediction logic or production are authorized by this closure.

### Checkpoint 3 — Render and verify the score and link

**Status: OWNER APPROVED AND CLOSED — released December 30, 2026 ET.** Earlier dated receipts below retain their as-of states; the production release receipt supersedes prior pending gates. Start by reviewing the existing frontend component and agreeing on the row design and dev validation plan; keep production and default dev traffic unchanged.

- Release gate carried forward from Checkpoint 1: validate all five pending destination IDs listed above in a verified write-protected environment. Record actual signed-in score, historical team order, intended ID, and displayed grade separately from original-pick evidence. Do not open them on production while the legacy write path is unguarded.
- Render the row in Lovable’s Matchup Details component. Use the existing link route and verify placement on an upcoming page and a completed page.
- Check keyboard navigation, mobile wrapping, the score display, and access through the normal sign-in gate. Verify the missing-history case has neither a row nor an empty slot.
- **Exit.** Clicking **View game** from the rendered Last Meeting row opens the intended signed-in Matchup Details page and shows the same final score in the same team order. Use the Checkpoint 1 samples, including the December 7, 2025 Saints–Buccaneers 24–20 final. The December 24, 2026 Texans–Eagles case shows no row. This is the first release-ready checkpoint. [Historical page](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) · [Missing-history proof](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_7PzM3HB9oWBHTH8wujwGWB8stp4d!3sUS)

#### December 30, 2026 ET — Checkpoint 3 owner-approved Option D design

Read-only source review at Lovable published commit `ba907e9343cf39ab5b02ce5a25a7f33d4dc66383`: `src/pages/Matchup.tsx` supports the proposed placements, and `src/lib/nfl-api.ts` currently hardcodes the production API URL. Independent product marketing and UX reviews agreed on compact, factual, subordinate historical context; no new prediction signal. Owner selected Option D (combining strip, scoreboard and disclosure) and approved professional, restrained GameLens color. 

- **Collapsed by default for all game statuses**: history icon, “Last Meeting —”, historical away/score/home summary (e.g. TB 23–3 NO), chevron. Keep score always visible and neutral with tabular numbers, use existing cool accent sparingly; no rainbow or winner-colored prediction cues.
- Expanded: historical date, compact scoreboard with historical away/home labels, team logos if available from existing safe assets, and internal View game link with prior ID and date. No historical pick or result line before Checkpoint 4.
- Respect original placements; hide entire component and spacing on missing/null/invalid data. Valid zero/tied final scores must render. Keep keyboard disclosure and link accessible, mobile score together, and reset disclosure on changing game ID.
- Implementation authorized **in an isolated Lovable draft only**: [Last Meeting — Checkpoint 3 draft](https://lovable.dev/projects/a37ecb52-9bbe-4bac-a777-e82669f80951?thread=thr_tdf5ffabo9bl), draft ID `drft_01mb4de1rhf4w9t6ssmf61ymqb`. Draft created from published frontend commit above. Request accepted by Lovable; implementation and automated test results not yet verified at this receipt. No merge, publish, production API configuration change, real authenticated request, BigQuery change or traffic change authorized. Mock all data/network dependencies when testing this draft; do not sign into the draft to open historical destinations while production API remains hardcoded. The five deferred destination checks remain pending until verified write-protected runtime/backend coverage (including 2026 metrics) and safe frontend routing are established. CP2 remains closed; CP4 remains out of scope.

#### December 30, 2026 ET — isolated frontend draft implementation receipt

Lovable reports draft commit `e1a586c1369a3a3b77ca7710c9d044f78a2de0d9` completed. Connector diff independently confirms exactly three changed frontend files: `src/lib/nfl-api.ts` (+10), `src/pages/Matchup.tsx` (+133/-9), and new `src/test/last-meeting.test.tsx` (+259). Source diff confirms collapsed summary, historical order, semantic disclosure, existing primary accent tint/border, registry-only logos, expanded two-row scoreboard, route/date link, and null/invalid guard. Actual placement is above the “Understand the matchup” caption when current final score is absent, and directly below Final Score when present. Published and main frontend remain at `ba907e9343cf39ab5b02ce5a25a7f33d4dc66383` (connector verified). 

Lovable-reported evidence: 15/15 new mocked tests; 80/80 focused regression tests (includes new suite); recorded build OK; full suite 324 pass / 9 fail, all in the Matchup Lab continuity suite with jsdom AbortSignal errors. Lovable reports those are known pre-existing failures; baseline rerun has not independently established this in this review. Do not call full suite green. Mobile wrap checked structurally only, not a signed-in or device visual pass. No real authenticated requests, destination openings or production changes reported. The draft remains unmerged and unpublished. The existing hardcoded production API is unchanged: do not sign into the draft or exercise historical routes until a verified write-protected routing method is approved. Next: review design/fixture rendering safely; resolve or independently confirm the continuity baseline if necessary, then plan the five pending live destination checks in a safe environment. No Checkpoint 3 closure/release authorization or Checkpoint 4 changes.

#### December 30, 2026 ET — draft routing, historical cascade and five deferred destination checks

Owner requested that subsequent Lovable work use copy/paste prompts and a plan-review approval cycle, not direct connector calls. Lovable reported draft-only exact-host API routing for `id-preview-2--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app` to the existing CP2 candidate, including /me and distinct persisted cache version; other hosts retain production, separate season Claim Health origin unchanged (Admin outside scope). Reported mocked routing tests 17/17, full suite 351 pass/9 known continuity failures, build OK. No acceptance or publication authorized. Owner successfully signed in and used the isolated draft. Positive API response for `20251207_NO@TB` contained exactly previous `20251026_TB@NO`, 2025-10-26, TB 23–3 NO. Owner screenshots verified collapsed and expanded layout and historical team orientation; clicked View game and reached the October 26 final, which offered `20250105_NO@TB` NO 19–27 TB. This is a recursive use of the existing game endpoint, not a separate API.

Initial January 5 destination failed with HTTP 500 on the exact candidate tag; Cloud Run request timestamp 2026-12-31T00:10:21.812579Z, latency 2.0036s, revision `nfl-games-app-dev-lm-cp2-cand-ce2bba2`. Application traceback at 00:10:23.817361Z: `get_team_metrics` raised BigQuery NotFound for `Analytics_dev.team_metrics_windowed_2024`, job `9e39de8f-72d1-4af4-9c0b-ff0d47c056e8`. Failure occurred before optional prior-meeting lookup; Jan 5, 2025 belongs to NFL season 2024. October 26 candidate logs showed legacy persistence suppressed and successful lookup. Owner-run metadata query confirmed production metrics/rankings for seasons 2023–2026, dev only 2025. Read-only schedule/score comparison found matching verified finals for four 2023/2024-season destinations; 2026 JAX/TEN and ATL/CLE were Scheduled in dev with no score rows.

Owner approved narrowly scoped development data preparation rather than relaxing fail-closed runtime targets or creating a new service. Six missing `Analytics_dev` tables copied using CREATE TABLE COPY, no overwrite; all seven statements (including absence assertion) succeeded. Metadata row-count parity: rankings 2023 431600, 2024 439708, 2026 438493; windowed metrics 2023 132986, 2024 132986, 2026 147314. Total 1,723,087 rows and 937.60 MiB source metadata sizing. Existing 2025 tables untouched. Owner retry screenshot showed January 5 destination loaded NO 19–27 TB, available Game Profile, and another Last Meeting (TB 51–27 NO). No rebuild needed. Owner then ran guarded transaction updating only two `League_dev.schedule` statuses to Final and inserting four score rows from production into `Scores_dev.scores`; assertions passed and transaction committed. Read-only verification: JAX 40–23 TEN and ATL 13–27 CLE, each Final with two score rows. No production data modifications, default dev traffic change, deployments, permission expansion or historical enrichment rerun performed by this work. Dev copies are point-in-time, not full 2026 coverage; document retention/cleanup at release review.

**Deferred destination checks — owner-supplied signed-in screenshots from the isolated draft:**

| ID | Displayed final (away–home) | Analysis | Displayed Model Trust | Original-pick evidence from prior report | Disposition |
| --- | --- | --- | --- | --- | --- |
| 20230924_IND@BAL | IND 22–19 BAL | Available | No Pick | Reconstructed No Pick | PASS |
| 20240113_MIA@KC | MIA 7–26 KC | Available | Incorrect | Reconstructed MIA/Incorrect | PASS |
| 20241201_TEN@WSH | TEN 19–42 WSH | Available | Correct | Reconstructed WSH/Correct | PASS |
| 20261115_JAX@TEN | JAX 40–23 TEN | Available | Correct | Reconstructed JAX/Correct | PASS |
| 20261213_ATL@CLE | ATL 13–27 CLE | Available | Correct | Observed CLE/Correct control | PASS |

All five intended destination screenshots showed matching final totals/team order, analysis and grade consistent with prior report evidence. These are live destination display checks, not independent per-request log captures for each screenshot or new proof of canonical pregame lineage; the four reconstructed grades are not original observed picks. CP4 evidence rules unchanged. The earlier three passed destinations plus these five satisfy the deferred CP1 sample destination gate in the isolated replay environment. No production opening of the five destinations undertaken. CP3 remains open: owner wants a less vertically bulky expanded strip, retain the collapsed score summary and use a compact date/logo/score/link layout. Review Lovable plan before implementing; complete live null control and safe upcoming/mobile visual checks (mock upcoming if replay schedule coverage limits live verification), review full-suite continuity failures, plan safe release and cleanup separately. Do not accept or publish draft or begin CP4 without owner approval.

#### December 30, 2026 ET — null control and approved visual refinement

Owner signed-in screenshot of `20251005_DEN@PHI` in isolated draft showed DEN 21–17 PHI with analysis and no Last Meeting row or empty space; live null control PASS. No further BigQuery changes needed for frontend work. Owner approved Option D refinement following independent web designer review: preserve collapsed Last Meeting score, replace duplicated expanded scoreboard with historical date and internal link only, recessed theme-aware surface, restrained teal accent, no new tokens. Lovable plan was reviewed and approved via owner-submitted prompt. Lovable-reported draft checkpoint `84c04be`: changed `src/pages/Matchup.tsx`, `src/test/last-meeting.test.tsx`, `roadmap.md`; existing routing, auth, validation, placement and cascade unchanged. 89/89 focused tests passed; full suite 342 passed / 9 failed, with the same 9 continuity failures established by fresh pre-change baseline; no new failures. Type/build checks and production build reported successful. Blocked-network actual-component fixture screenshots at desktop/375px/320px in light and dark themes showed no overflow, 44px link target, readable contrast, keyboard disclosure/focus and reduced-motion behavior. Mocked fixtures do not establish live upcoming or real-device visual coverage. Owner then supplied signed-in actual final `20251207_NO@TB` screenshots: current NO 24–20 TB, collapsed TB 23–3 NO, expanded date Oct 26, 2025 and View game only, correct placement beneath current Final Score. This is live visual confirmation; link behavior was previously verified and retained by mocked regression after refinement. Owner expressed satisfaction; visual design complete subject to release review. No acceptance/merge/publication/deployment or CP4 work authorized. Next: release review/checkpoint closure decision, with upfront treatment of remaining live upcoming/mobile coverage (mocked), prior baseline continuity failures, temporary exact-host dev routing removal, backend production readiness, production-safe rollout and cleanup. Do not treat approval of visual design as production deployment approval.

#### December 30, 2026 ET — production release and Checkpoint 3 closeout

**Status: OWNER APPROVED AND CLOSED — score/link feature released, owner confirmed refresh on actual GameLens domain.** Release approval was explicit; frontend visual design and five deferred historical destinations are complete, and live null behavior passed. No Checkpoint 4/original-pick presentation or prediction-logic integration authorized. Upcoming placement confirmed by owner during production refresh; detailed mobile/light theme checks were blocked-network actual-component fixtures, not independently captured final production screenshots. The nine continuity-test failures were reproduced on the fresh pre-change Lovable baseline; no new full-suite failures after the visual refinement. The true authenticated cold HTTP measurement waived in CP2 remains deferred.

**Release sequence and evidence (owner-run operations):**

- Frontend: owner accepted the Lovable Last Meeting draft containing the exact-host test routing configuration and recessed minimal disclosure at Lovable checkpoint `84c04be`. Main project preview defaults to production. After backend release, owner recognized the frontend also required publication, published in Lovable and confirmed they obtained the intended result when refreshing their actual domain. The owner confirmation is the production frontend smoke-test evidence; no independent final screenshot or published frontend SHA was supplied. Temporary exact-preview-host routing and dev cache branch are still present pending cleanup; all other hosts use production by design.
- Backend: compared `main` `b5c6428351f006c2fb59df9bf8697c5df4b6dfeb` to `last-meeting` `859a017335d79c607ba54e01d389d3b11799a060` (29 commits ahead, zero behind, 16 changed files). Production trigger enabled for `^main# Last Meeting implementation plan

[Project README](./README.md) · [Data governance](./Data_Governance.md)

## Product behavior

Render a compact **Last Meeting** row on the authenticated Matchup Details page. Use the historical away and home teams with their own scores, even when the current game reverses the venue. The displayed score is the prior final.

| Page state | Placement and behavior |
| --- | --- |
| Upcoming game | Place the row after the header’s date, week, and actions and before **Understand the matchup**. |
| Completed game | Place the row below the current **Final Score** and before the analysis cards. If the current final score is absent, place it before the analysis cards. |
| Narrow screen | Keep the score readable and let the date and **View game** wrap. Use a keyboard-accessible link with a visible focus state. |
| Prior record unavailable | Omit the entire row and its spacing. |
| Verified pick unavailable | Show the date, final score, and link. Reserve the second line for a verifiable pregame outcome. |

Use the existing `/matchup/:id` route for **View game** and supply the prior game ID and date using the existing navigation convention. The link opens the original GameLens Matchup Details page. Its final score must match the Last Meeting row. Available analysis depends on the historical game’s data. [Verified prior matchup](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07)

## Proposed API shape

Add nullable `previous_meeting` to the authenticated `GET /game/<game_id>` response. The frontend should also tolerate an omitted field during rollout. The score-and-link checkpoint delivers the ID, date, teams, and scores. The later checkpoint adds optional `pregame_pick`.

The example below uses the verified previous meeting for Cleveland at Pittsburgh on November 1, 2026. [BigQuery evidence](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_MMI9B1B4_V7lHP8iGgfARUxEaM3R!3sUS!23sWELCOME_PAGE)

```json
{
  "previous_meeting": {
    "game_id": "20261001_PIT@CLE",
    "game_date": "2026-10-01",
    "away_team": "PIT",
    "home_team": "CLE",
    "away_score": 24,
    "home_score": 27,
    "pregame_pick": {
      "team": null,
      "outcome": "no_pick"
    }
  }
}
```

Use `correct`, `incorrect`, `no_pick`, and `tie` for the optional outcome. For a tie, keep the saved pick team when present and show the tied-game result. Map the existing report’s `no decision` label to `tie` only when the verified scores are equal. Return a null pick object when the result is unavailable. [Existing grading behavior](../../ops/claim_health/report.py#L114-L145)

| Verified state | Suggested copy |
| --- | --- |
| Correct | GameLens picked Cleveland · Correct |
| Incorrect | GameLens picked Cleveland · Missed |
| No pick | GameLens made no pick |
| Tie with a saved team pick | GameLens picked Cleveland · Game tied |
| Tie without a team pick | GameLens made no pick · Game tied |

## Delivery checkpoints

### Checkpoint 1 — Agree on the contract and test cases

- Confirm the nullable response shape, mobile and desktop placement, and fallback rules.
- Prepare fixtures for reversed venue, a postseason final, a prior season, no earlier meeting, tied or zero scores, duplicate rows that agree, and conflicting or absent scores. Include a newer eligible final with no usable score and confirm that the lookup declines to show an older meeting in its place.
- Spot-check a repeatable sample across seasons, including a playoff game and a reversed venue. For each destination, record the historical game ID, date, away and home teams, final score, and any grade shown. A **View game** link passes when it opens the intended matchup through the normal sign-in flow and the page shows the same final score and team order as the verified prior-game record. Record a wrong matchup, missing score, or mismatched score as a failure.
- Record the grade shown on the historical page and whether Claim Health verifies the original pre-kickoff outcome. A missing or unverified grade can still pass the score-and-link check. Any Last Meeting copy about how the original pick did requires the saved pre-kickoff evidence in the governance rules. [Pick evidence rules](./Data_Governance.md#verify-an-original-pregame-outcome)
- Keep this check read-only. The completed-game route can insert a legacy outcome when one is absent. Confirm an existing outcome before opening a completed production game. Use a verified read-only environment for the remaining page checks, and mark any untested destinations as pending. [Completed-game write path](../../services/game_service.py#L2413-L2421)
- **Exit.** Record expected results for each fixture and reproduce or explain differences from the dated coverage baseline. Summarize which destinations passed, failed, or remain pending before starting implementation. [Score evidence rules](./Data_Governance.md#select-and-verify-the-prior-final)

#### December 24, 2026 destination spot-check

The BigQuery sample included five repeatably selected prior games and three controls. All eight had verified final scores. Three had existing legacy outcome records and were opened in signed-in GameLens. All three opened the intended matchup and displayed the matching score. The other five, including the playoff example and the Falcons–Browns verified-pick control, are pending live destination checks. [BigQuery sample](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_Q5gIPb3lF7u97Z3wo0om1aHc_-Ff!3sUS)

| Game | GameLens final score | Grade shown | Verified original outcome |
| --- | --- | --- | --- |
| [Saints at Buccaneers, Dec. 7, 2025](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) | NO 24–20 TB | Incorrect, picked TB | Unverified. The legacy outcome says No Pick. |
| [Cardinals at Seahawks, Nov. 9, 2025](https://gamelens.io/matchup/20251109_ARI@SEA?date=2025-11-09) | ARI 22–44 SEA | No Pick | Unverified |
| [Steelers at Browns, Oct. 1, 2026](https://gamelens.io/matchup/20261001_PIT@CLE?date=2026-10-01) | PIT 24–27 CLE | No Pick | Verified No Pick |

#### December 29, 2026 checkpoint resumption

The separate [historical enrichment](../historical_enrichment/README.md#december-29-execution-and-production-closeout) backfill is complete: 855 historical report rows, 807 reconstructed/graded, 48 unavailable, 24,274 claims, no duplicates, and unchanged 2026 aggregate baseline. It did not change the Last Meeting contract, legacy outcomes, observed capture evidence, or frontend. The December 23 score coverage remains 181/224 target games; the 43 without eligible prior games are not missing final scores. The prior-meeting prediction distribution is a dated baseline and has not yet been recomputed after enrichment.

| Check | Expected result / status |
| --- | --- |
| Eight-game score sample | PASS — all eight verified in the December 29 read-only sample |
| Three previously opened signed-in destinations | PASS — correct ID, final and order; displayed grades recorded above |
| `20230924_IND@BAL` | PENDING — IND 22–19 BAL; reconstructed No Pick is not observed evidence |
| `20240113_MIA@KC` | PENDING — MIA 7–26 KC; reconstructed Incorrect is not observed evidence; postseason control |
| `20241201_TEN@WSH` | PENDING — TEN 19–42 WSH; reconstructed Correct is not observed evidence |
| `20261213_ATL@CLE` | PENDING — ATL 13–27 CLE; saved pregame pick CLE is a positive control; verify original outcome and visible grade independently |
| `20261115_JAX@TEN` | PENDING — JAX 40–23 TEN; reconstructed JAX / Correct is not observed evidence |
| Destination failures | None observed; pending is not pass |
| Safety | Recheck an existing legacy outcome immediately before opening each production destination, or use a verified read-only environment; Claim Health backfill is not a substitute |

[Refreshed eight-game sample, Dec. 29](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_LOxNaLM81AbFFuNQ3P_mOtzWpm8O!3sUS!23sWS_URL_PARAM). A fresh owner-executed read-only SELECT after production enrichment confirmed all five pending IDs have zero legacy rows and matching Claim Health final totals. All five live destination checks are blocked: the current completed-game builder calls `save_model_results`, which can insert to the hardcoded production `Analytics.game_model_outcomes` and `Analytics.game_model_trust_details` tables. A dev URL alone is not evidence of write isolation. No pending production destinations were opened. Record actual grade shown separately from verified observation when a write-protected environment is available.

Fresh post-backfill destination evidence (owner-provided query output; December 29 ET):

| Game ID | Away–home final | Claim Health evidence | Stored pick / result | Legacy rows | Live page grade |
| --- | --- | --- | --- | ---: | --- |
| 20230924_IND@BAL | 22–19 | reconstructed | No Pick | 0 | Not checked |
| 20240113_MIA@KC | 7–26 | reconstructed | MIA / Incorrect | 0 | Not checked |
| 20241201_TEN@WSH | 19–42 | reconstructed | WSH / Correct | 0 | Not checked |
| 20261115_JAX@TEN | 40–23 | reconstructed | JAX / Correct | 0 | Not checked |
| 20261213_ATL@CLE | 13–27 | observed | CLE / Correct | 0 | Not checked |

The ATL–CLE observed row agrees with the previously documented pre-kickoff capture and graded result; it is the positive original-pick control. The fresh SELECT alone is not a full capture-hash/timestamp verification. The other four rows are reconstructed, not proof of original predictions. Production scores match the original sample in all five cases.

**Fixture expectations for review (not implementation test results):**

| Fixture | Expected behavior |
| --- | --- |
| Home/away reversal | Match unordered stable team-ID pair; present historical venue order and its scores |
| Postseason / prior season | Qualifying earlier final can be the latest regardless of season or regular/postseason |
| No qualifying prior meeting | Hide row and spacing |
| Tie / zero final points | Valid when both totals are verified nonnegative integers |
| Duplicate schedule/score rows that agree | Collapse; return one unambiguous prior game |
| Conflicting schedule, score, or equally recent unordered candidates | Hide row |
| Newest eligible game has absent/conflicting score; older final has good score | Hide row; never fall back to older meeting |
| Missing/unverified or reconstructed pick | Score/link render if verified; omit original pick line |

**Checkpoint 1 disposition:** all eight score checks pass; three live destinations passed and five are blocked/pending, zero observed destination failures. Earlier fixture expectations are recorded; implementation tests remain future work. **Owner approved closure on December 29, 2026 ET.** Checkpoint 1 is closed; the five blocked live validations are explicitly deferred to Checkpoint 3 release gates in a verified write-protected environment. The historical enrichment work is complete and will not be reopened. Do not mark these live destinations passed or reopen them in production without safe verification. Week 1 modeling and historical accuracy analysis remain deferred.

### Checkpoint 2 — Wire the score into the existing API

**Status: APPROVED AND CLOSED — December 30, 2026 ET.** Earlier dated receipts below preserve their original as-of status; the final owner disposition supersedes the open gates except for the explicitly deferred cold HTTP comparison and the previously deferred Checkpoint 3 destinations.

- Add one parameterized schedule-and-score lookup using the header’s team IDs and date. Resolve dataset names through the existing runtime configuration.
- Attach the optional result at the live `get_game_details()` boundary, after the existing response is built. The shared builder also feeds frozen pregame capture, so the live wrapper is the entry point for this display field.
- Verify the configured dev runtime can read the source tables. Compare cold and warm game-detail latency and BigQuery bytes with the dev baseline. Set an optional-read time budget from that measurement. Record lookup timing and failure outcomes so a missing result or timeout can return a null field while the page still loads.
- **Exit.** The standard route serves the expected field for a verified case and a null field for unavailable data or lookup failure. Existing game fields and frozen pregame output pass comparison checks. [Live route](../../routes/game_routes.py#L19-L30) · [Live and pregame service paths](../../services/game_service.py#L2444-L2485) · [Runtime configuration](../../runtime_config.py)


#### Checkpoint 2 implementation receipt (December 29, 2026 ET)

Starting point: a27cd24. The authenticated route itself and shared response builder remain unchanged. The live service adds a nullable previous_meeting field after building its existing response. The new query uses configured schedule and score tables, parameterized stable team IDs and strictly earlier date; it selects the latest date before joining scores, verifies all versions of each selected schedule ID and returns null rather than falling back. Same-date ambiguous candidates are declined. No pregame_pick is supplied until Checkpoint 4.

- Local validation: 37 focused tests passed (SQLite relational fixtures plus mocked BigQuery calls, live wrapper and existing pregame/runtime tests). Covers reversed venue, postseason and prior year, preseason/current/future/nonfinal exclusion, zero/tied scores, agreeing duplicates, conflicting schedule/score, missing score with older valid candidate, invalid score, no history, configured dev tables, timeout and dependency fallback.
- Original vs candidate frozen pregame fixture contracts compared byte-for-byte in canonical identity and payload; identical SHA-256: c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851. No optional lookup called by the frozen path.
- One optional SELECT; no new persistence, no legacy outcome modifications, no historical enrichment rerun. Timeout is provisionally 2 seconds, attempted with query RPC timeout, remaining result timeout, disabled retries and BigQuery best-effort job timeout. Structured logs include duration, processed/billed bytes when available, and result/failure classification. The transport budget is not a measured end-to-end guarantee.
- **Originally open at implementation:** verify dev read access, run positive/null SQL controls, measure baseline/candidate route performance, and run authenticated integration. The following validation receipt records progress and remaining gates.
- No deployment or production/DEV data changes. Stop at code review until the remaining checks are approved/completed; do not start Checkpoint 3 yet.

#### December 29, 2026 ET — read-only dev validation

The Cloud Run console showed default dev traffic (100%) on `nfl-games-app-dev-00160-gkt` and the tagged `00162-nec` revision at 0%. The default revision uses controlled replay, active season 2025, replay date 2025-09-18, League_dev, Scores_dev, Analytics_dev, and serving identity `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com`. Neither revision contains this new Last Meeting implementation. [Dev revisions](https://console.cloud.google.com/run/detail/us-central1/nfl-games-app-dev/revisions?project=nfl-stream-406420)

**Accuracy and coverage:** The dev schedule/score coverage scan shows 285/285 games with score rows in 2023 and 2024, 332/332 in 2025 (including preseason), and only 2/322 in 2026. These are score-row presence counts, not verified final totals. 2026 dev does not mirror production; do not interpret stale dev 2026 records as production failures. [Coverage query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_J8LqBzhlhZAt5kSDvztzaYcLyke2!3sUS)

The actual candidate SQL was run in BigQuery Studio against the configured dev tables under the owner's identity, substituting verified target header literals for its four bound parameters. Two controls passed; returned rows were also passed through the actual Python verifier offline.

| Control | Result | Job duration | Processed | Billed |
| --- | --- | ---: | ---: | ---: |
| `20251207_NO@TB` | `20251026_TB@NO`, TB 23–3 NO; reversed venue, both totals accepted | 887 ms | 149.04 KB | 20 MB |
| `20261224_HOU@PHI` | No rows; verifier returns null | 800 ms | 149.04 KB | 20 MB |
| Repeat positive | BigQuery cached result | 182 ms | 0 B | 0 B |

[Positive query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_-RMjkSmk3IZgkiiijItM7VihhdQi!3sUS) · [Null query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_l-95la4O6t9ro1lZ8KAtCTwqKY1p!3sUS) · [Cached repeat](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_mnohf73_GS5wf1FzdqOUGbNhkvZr!3sUS)

**Safety:** Google Cloud IAM Policy Troubleshooter evaluated the currently serving dev identity; `bigquery.tables.getData` granted on both dev schedule and scores, `bigquery.jobs.create` granted in the project, and `bigquery.tables.updateData` not granted on either production `Analytics.game_model_outcomes` or `Analytics.game_model_trust_details`. This is current IAM evidence, not a production write attempt or a blanket guarantee for arbitrary future revisions. No IAM changes, API calls, deployment, or persistent data writes occurred. Do not open the five deferred destination pages yet.

**Remaining gate:** the owner-run SQL results establish query correctness on the selected controls and preliminary query cost/latency; job duration is not end-to-end application latency. Confirm an authenticated baseline and candidate with identical read sources, the same verified dev serving identity, and no production traffic. A separately approved no-traffic tagged dev candidate or equivalent verified write-protected runtime is needed; recheck identity/runtime configuration before use. Measure full route cold/warm latency, verify field present/null and auth behavior, confirm failure fallback and adjust the provisional timeout if needed. Checkpoint 2 remains open; do not start Checkpoint 3 or deploy to production.

#### December 29, 2026 ET — isolated candidate deployment

Owner approved a tagged dev-only candidate for the remaining Checkpoint 2 integration gate. Built the exact reviewed commit `ca5e73a8530dbe6cc1df9065495cf7cd72fc4daa` using a dedicated manual-only trigger pinned to that SHA. Build `c5f316c7-e259-4b83-8a41-d18b2b25a2df` verified the SHA, built and pushed the image; Cloud Run showed the new revision and its tagged API responded. [Build receipt](https://console.cloud.google.com/cloud-build/builds;region=global/c5f316c7-e259-4b83-8a41-d18b2b25a2df?project=nfl-stream-406420).

| Verified control | Result |
| --- | --- |
| Candidate revision | `nfl-games-app-dev-lm-cp2-ca5e73a`, 0% default traffic |
| Tagged endpoint | https://last-meeting-cp2---nfl-games-app-dev-ids7lwjjta-uc.a.run.app |
| Existing default dev | `nfl-games-app-dev-00160-gkt`, 100% traffic |
| Existing tagged revision | `nfl-games-app-dev-00162-nec`, 0% traffic, existing tag unchanged |
| Image digest | `sha256:c21d95efa67b90b3be5a6d6f4023dfc37c62f69899c332f477127966d82223a4` |
| Serving identity | `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com` |
| Runtime settings | dev; controlled_replay; 2025; 2025-09-18; League_dev, Scores_dev, Analytics_dev; nfl-stream-406420-gamelens-dev-raw |
| Unauthenticated candidate smoke test | `GET /game/20251207_NO@TB` returned `{"error":"unauthorized","message":"Missing Authorization Bearer token"}` |

The Cloud Run revision list and selected revision configuration confirmed the traffic, identity, and nine environment variables. The prior IAM verification applies to this same identity; no IAM permissions were added or modified. The one-off manual Cloud Build trigger `last-meeting-cp2-isolated` (ID `6a6bd6dc-8b5b-47ec-abdd-19f563c345d6`) used the existing build service account, guarded the SHA, and passed `--no-traffic`. It was disabled after the candidate was created; existing dev and main triggers remain enabled and unchanged. No production deployment or historical enrichment rerun, no authenticated game request, and no intended production writes. The candidate is not a separate service or a production release.

**Remaining Checkpoint 2 gate:** run approved Firebase-authenticated baseline and candidate controls with identical read sources, verify positive and null behavior, compare existing fields and cold/warm full-route latency, and review failure fallback and logs. Dev 2026 coverage is incomplete. The unauthenticated smoke test does not prove authenticated integration or end-to-end data safety. Do not start Checkpoint 3 or open its five pending destinations until Checkpoint 2 is reviewed and closed.


#### December 30, 2026 ET — fresh preflight safety receipt (Checkpoint 2 remains open)

The December 29 handoff is the starting point; no historical enrichment was reopened. On December 30 the live Cloud Console was inspected read-only because the local gcloud credential database was inaccessible in the current execution environment. The GitHub branch was confirmed identical to handoff SHA `cc1313cca26debe88a2600ea8a2f3d7e15f19e1b` before recording this receipt.

| Control | Fresh result |
| --- | --- |
| Candidate revision/tag | `nfl-games-app-dev-lm-cp2-ca5e73a` / `last-meeting-cp2`, 0% default traffic; image digest matches December 29 receipt |
| Baseline | `nfl-games-app-dev-00160-gkt`, 100% default traffic; other existing tag unchanged at 0% |
| Both revision identities | Same `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com` |
| Both runtime configurations | Same nine environment values: dev, controlled_replay, 2025, replay date 2025-09-18, project nfl-stream-406420, League_dev, Scores_dev, Analytics_dev, nfl-stream-406420-gamelens-dev-raw |
| Dedicated build trigger | Disabled (console offers Enable); manual invocation, branch last-meeting |
| `bigquery.tables.getData` on League_dev.schedule and Scores_dev.scores | Both granted by IAM Policy Troubleshooter |
| `bigquery.jobs.create` on project | Granted |
| `bigquery.tables.updateData` on Analytics.game_model_outcomes and Analytics.game_model_trust_details | Both **Cannot access**; no IAM allow policy grants access |

[Revision evidence](https://console.cloud.google.com/run/detail/us-central1/nfl-games-app-dev/revisions?project=nfl-stream-406420) · [Disabled trigger](https://console.cloud.google.com/cloud-build/triggers;region=global/edit/6a6bd6dc-8b5b-47ec-abdd-19f563c345d6?project=nfl-stream-406420) · [IAM write evaluations](https://console.cloud.google.com/iam-admin/troubleshooter;principal=gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com;resources=%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FAnalytics%2Ftables%2Fgame_model_outcomes,%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FAnalytics%2Ftables%2Fgame_model_trust_details;permissions=bigquery.tables.updateData,bigquery.tables.updateData/result?project=nfl-stream-406420) · [IAM read evaluations](https://console.cloud.google.com/iam-admin/troubleshooter;principal=gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com;resources=%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FLeague_dev%2Ftables%2Fschedule,%2F%2Fbigquery.googleapis.com%2Fprojects%2Fnfl-stream-406420%2Fdatasets%2FScores_dev%2Ftables%2Fscores;permissions=bigquery.tables.getData,bigquery.tables.getData/result?project=nfl-stream-406420).

These checks verify the two known legacy production write targets, not blanket proof for every possible permission or later revision. No IAM change, traffic change, deployment, authenticated game request, or production-data operation was performed. The earlier 37 tests, frozen fixture hash, unauthenticated smoke result and BigQuery controls are carried forward, not rerun.

**Remaining integration procedure:** Use a current Firebase ID token for the owner's active allowlisted GameLens account (not a Google Cloud access/identity token). Keep it in the owner's local session; never paste it into chat, a repository, logs, or a URL. Compare only these two fixed dev endpoints:

- Baseline: `https://nfl-games-app-dev-362530996210.us-central1.run.app`
- Candidate: `https://last-meeting-cp2---nfl-games-app-dev-ids7lwjjta-uc.a.run.app`

Run the positive control `GET /game/20251207_NO@TB` first: expected candidate prior ID `20251026_TB@NO`, date 2025-10-26, away TB 23, home NO 3; baseline has no previous_meeting field. Compare top-level keys and existing field values, investigating any differences (baseline is an older deployed build, not an otherwise identical source commit). Then test `GET /game/20261224_HOU@PHI`; expected explicit null if a valid header is returned. Dev 2026 scores are sparse: if the current matchup itself cannot be assembled, do not count that as a valid null-history pass; use a verified eligible dev target with no earlier meeting instead. Do not open any of the five deferred destination IDs.

For each valid target, record HTTP status, field presence/value, added/removed fields, differing existing field names and full route wall time, with first observed request and at least three warm repetitions per endpoint. Alternate baseline/candidate order across repeats. Only classify an initial request as a true cold start if Cloud Run instance/startup logs corroborate it; otherwise call it first observed. Review candidate structured lookup result, duration, bytes billed/processed, errors and timeout/fallback evidence. Compare against the provisional 2-second lookup budget separately from full route time. Do not simulate a dependency failure via IAM edits or production data changes; existing mocked fallback tests remain offline evidence if no real failure is safely observed. Review the results with the owner before closing Checkpoint 2.

**Disposition:** Fresh infrastructure/IAM preflight passed. Authenticated accuracy, response regression, route performance and correlated request/lookup logs remain pending; no Firebase-authenticated test result was available in this execution session. Checkpoint 2 is **open**; Checkpoint 3 and production are out of scope.


#### December 30, 2026 ET — first authenticated baseline request blocked

Owner ran the approved paired request script using a locally entered, hidden Firebase token. The first request was to the existing default dev revision, `nfl-games-app-dev-00160-gkt`, for `20251207_NO@TB`. It returned HTTP 500; the loop stopped before the candidate was called. Logs Explorer shows request at 15:08:05.362 ET, server latency 21.895 s, startup/autoscaling at 15:08:05.410 ET and successful TCP startup probe at 15:08:21.337 ET. The application traceback at 15:08:27.514 ET confirms Firebase wrapper passed control to the route; `get_game_details` called `save_model_results`, which attempted its existing production-table SELECT and got BigQuery 403 Access Denied on `Analytics.game_model_outcomes` (job `366b9a80-4c0e-4cb6-9294-c8c5e84131f2`, US). This is pre-existing baseline behavior, not evidence of a Last Meeting regression. The 21.895 s is a failed cold request, not a successful latency baseline. [Log window](https://console.cloud.google.com/logs/query;cursorTimestamp=2026-12-30T20:08:27.496177Z;duration=PT5M?project=nfl-stream-406420).

Do not grant production permissions or retry completed-game requests blindly. Candidate source also invokes the shared legacy final-game persistence path before the new lookup. First select verified non-final dev targets via read-only schedule/score checks (one valid prior final, one no history); validate the normal authenticated route without triggering that legacy persistence path. If comparable completed-game coverage requires code changes, bring a dev-only isolation proposal for owner review. No candidate call or production deploy was performed; the failed legacy read did not reach its insert. Checkpoint 2 remains open.


#### December 30, 2026 ET — alternate fixture search and dependency blocker

Read-only BigQuery search selected non-final regular/postseason targets with unique schedule identities, matched unordered stable team IDs, used the latest qualifying prior date, and checked distinct nonnegative integral away/home scores. Ten controls returned (five positive, five null); all returned targets were season 2026. Examples: `20260910_SF@LAR` Scheduled -> `20251109_LAR@SF` (LAR 42–26 SF); `20260913_TB@CIN` Scheduled -> no prior final. Neither was called through the API. [Fixture query](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_mMotDzS2-tQ9VzAeMwuREZlSQEc8!3sUS).

A separate schedule status inventory confirmed that all stored 2023–2025 games are Final/Final/OT, including 2025 preseason; no non-final 2025 replay target exists. [Status inventory](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_F2vtZCNqlDTHEQ-XbW41geKWxUgK!3sUS). Analytics_dev INFORMATION_SCHEMA inventory (job `job_97dSC__uQxsGLi_aMTWBY4DJv4u7`) returned only `team_metrics_windowed_2025` and `team_metric_rankings_2025`; corresponding 2026 tables are absent. [Metric inventory, exact job](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_97dSC__uQxsGLi_aMTWBY4DJv4u7!3sUS).

The candidate's existing `get_team_metrics` resolves the table from the requested game's season (not active replay season) and does not catch a missing table. Thus a non-final 2026 fixture can avoid the legacy write path but cannot be considered a valid full-route integration control in this dev environment. Do not create/copy production data or grant production permissions merely to make the test pass.

**Recommendation pending owner approval:** use two zero-default-traffic tagged dev replay revisions built from a common source, with legacy persistence explicitly suppressed only in controlled dev replay; isolate the Last Meeting lookup on/off comparison with otherwise identical code and 2025 datasets. Keep production behavior and existing dev traffic unchanged. Run both positive and null 2025 completed-game fixtures after read-only verification, then review logs and response/latency parity. The old default revision is not a functioning completed-game comparator under its restricted identity. This is a proposed test isolation change, not an approved or deployed change. CP2 remains open; no authenticated retry, IAM changes, data writes, or production deployment.


#### December 30, 2026 ET — owner-approved isolated replay pair, code receipt

Owner approved using 2025 development data and proceeding with the isolated matched pair. Added explicit `GAMELENS_LAST_MEETING_CP2_MODE=baseline|candidate`, accepted only in validated dev controlled_replay; absent mode retains normal current behavior. Invalid mode, production, and dev daily mode fail configuration validation before cloud access. Both modes suppress the completed-game legacy persistence call before any query/write to the hardcoded outcome tables and emit `last_meeting_cp2_legacy_persistence_suppressed` with game ID and test mode. Baseline returns the original payload with no optional lookup or field; candidate adds the existing nullable lookup. Neither changes the frozen capture path. No production default, table, or existing dev settings changed.

Local focused suite: **40/40 passed** (previous 37 plus three new tests for validated runtime opt-in, paired final-route payload parity and persistence suppression, and unchanged normal final-route persistence). The same frozen fixture was compared across production-default, isolated baseline and isolated candidate configurations; complete identity/payload equality and the previously recorded SHA-256 `c4a5307a2366a5fee895a3ba085a24970283d221f1419ad35b3d1dfdfabcc851` all match. This is offline evidence, not a live integration pass. Python 3.14 bundled Cloud SDK interpreter was used because the local Windows Store Python venv launcher was unavailable.

Manual build recipe `ops/last_meeting/cloudbuild-cp2-pair.yaml` is pinned by expected commit SHA; it runs the focused suite, builds one image, and deploys two zero-default-traffic revisions with identical dev replay environment and serving identity. The only mode difference is baseline/candidate. It checks that the existing default revision still has 100% traffic before and after each deploy and does not modify IAM, production or the original candidate tag. The recipe is not an automatic trigger. Deployment and authenticated checks remain pending until runtime verification. Use positive `20251207_NO@TB` (prior TB 23–3 NO), select a verified no-history 2025 final separately, then measure paired requests and inspect logs. Checkpoint 2 remains open.

#### December 30, 2026 ET — pinned build submission

Created dedicated manual-only global trigger `last-meeting-cp2-pair` (`0fc56add-ed8b-4406-b8b8-4a9440971e2d`), using the existing build identity `362530996210-compute@developer.gserviceaccount.com` and the repository recipe. Submitted exact commit `ce2bba2dbc6b05823642f68ad6edb1cee5a68abc`, with matching `_EXPECTED_SHA`. Build [`a154f14b-0ee0-4ce8-aff0-169730febb4f`](https://console.cloud.google.com/cloud-build/builds;region=global/a154f14b-0ee0-4ce8-aff0-169730febb4f?project=nfl-stream-406420) started at 15:24:26 ET, passed the pinned-source gate and reached the container-image build after the test stage. Immediately disabled the manual trigger and verified both dedicated CP2 triggers are Disabled; ordinary dev/main trigger settings remain unchanged. Build completion, both tagged revision identities/traffic, unauthenticated controls, and authenticated tests are still to be verified. No Firebase token needed until those checks pass.

#### December 30, 2026 ET — build failed safely before deployment

Build `a154f14b-0ee0-4ce8-aff0-169730febb4f` completed in 4m23s with pinned-source gate, Python 3.12 tests, Docker build and image push all successful. Deployment step failed at 15:28:37 ET in the initial traffic check (`environment: line 3: python3: command not found` in the Cloud SDK container), before either deploy command was reached. Cloud Run revision history independently confirmed `nfl-games-app-dev-00160-gkt` still serves 100% default traffic, original `last-meeting-cp2` remains 0%, and the preexisting claim health tag remains 0%; no new revisions were present. Both manual CP2 triggers were already disabled. No runtime or production changes occurred.

The tested image is available at `us-central1-docker.pkg.dev/nfl-stream-406420/meow-main/dev@sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6`. To avoid rebuilding and repeating the failed SDK-container guard, use the owner-run Windows PowerShell recovery script `ops/last_meeting/deploy-cp2-pair.ps1`. It checks existing traffic and both existing tags before and after each deployment, uses the exact immutable digest and original replay identity/settings, deploys only zero-traffic tagged revisions, verifies image, environment, identity and Ready status, and returns sanitized URLs/evidence, with no Firebase token. Script syntax verified locally; live execution pending. Do not rerun the original Cloud Build recipe as-is. For subsequent BigQuery integration, provide read-only SQL for the owner to run and share exported results; no agent-run BigQuery queries unless specifically requested. CP2 remains open.

#### December 30, 2026 ET — owner-run zero-traffic deployment passed

Owner executed the pinned recovery script from commit `fdf32489ee737173e02637743081eab552c9291c` and returned the PowerShell output. Both deployments completed successfully, Ready=True; the script verified the replay service account, all declared replay environment settings, mode, source image digest and both existing tagged destinations before/after deployment. Default traffic remained 100% on the original dev revision; each new revision serves 0%. Both revisions use image `sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6` and `gamelens-dev-replay@nfl-stream-406420.iam.gserviceaccount.com`.

- Baseline: `nfl-games-app-dev-lm-cp2-base-ce2bba2` — [tagged URL](https://last-meeting-cp2-baseline---nfl-games-app-dev-ids7lwjjta-uc.a.run.app).
- Candidate: `nfl-games-app-dev-lm-cp2-cand-ce2bba2` — [tagged URL](https://last-meeting-cp2-candidate---nfl-games-app-dev-ids7lwjjta-uc.a.run.app).

Next: owner runs read-only `ops/last_meeting/cp2-select-fixtures.sql` to verify a positive control and find up to five no-prior-game 2025 finals with current scores in the controlled replay datasets. The query is a fixture selector, not a replacement for backend validation. Recheck unauthenticated rejection and relevant IAM controls before authenticated requests. No authenticated test or CP3 action has occurred.

#### December 30, 2026 ET — owner-run fixture query passed

Owner ran `ops/last_meeting/cp2-select-fixtures.sql` against the dev datasets and supplied JSON: six rows, one positive and five null controls. The positive target `20251207_NO@TB` (2025-12-07) has exactly one latest qualifying prior row, `20251026_TB@NO` (2025-10-26), TB away 23, NO home 3, with one distinct score per side. Null targets `20251005_DEN@PHI`, `20251005_DET@CIN`, `20251005_MIN@CLE`, `20251005_TB@SEA`, and `20251005_TEN@ARI` each returned no prior ID/date/teams/scores. Select `20251005_DEN@PHI` as the primary null test; other rows remain alternatives. Null means no qualifying earlier game in the configured dataset, not proof the franchises have never met. This is independent BigQuery fixture evidence, not authenticated API proof. Next: preflight unauthenticated rejection at both new tagged routes and confirm the same restricted identity's relevant IAM permissions before signed-in requests. CP2 remains open.
 
#### December 30, 2026 ET — authenticated-test preflight passed

Owner ran unauthenticated requests to both new tagged routes for `20251207_NO@TB`; baseline HTTP 401, candidate HTTP 401. Attempted read-only CLI Policy Troubleshooter check returned SERVICE_DISABLED for both production targets (owner declined enabling the API). This was a diagnostic-tool limitation, not an IAM decision. The existing Console Policy Troubleshooter was rerun for the runtime principal: both `Analytics.game_model_outcomes` and `Analytics.game_model_trust_details` have no IAM allow grant for `bigquery.tables.updateData`; both `League_dev.schedule` and `Scores_dev.scores` have an IAM allow grant for `bigquery.tables.getData`. No IAM changes, API enablement, production data writes or production deployments. Previous project jobs.create grant carried forward for same identity; the validated CP2 runtime also suppresses the shared legacy persistence call.

Authenticated local test harness `ops/last_meeting/test-cp2-pair.ps1` accepts one hidden Firebase token locally, strips optional Bearer prefix, prints sanitized evidence only, alternates request order for four paired rounds per fixture, and stops on any non-200 or contract mismatch. It records UTC correlation times, full-route client latency, UTF-8 response body bytes (not compressed network transfer), nullable payload, field additions/removals and serialized existing-field value differences. Array order is intentionally preserved; object-key ordering differences, if seen, require review. PowerShell syntax checked; live execution has not occurred. Since the earlier unauthenticated probes may have initialized instances, first observed requests cannot be called true cold starts without confirming startup logs. Review the logs and safety evidence before CP2 sign-off.
 
#### December 30, 2026 ET — authenticated paired replay passed; log review pending

Owner ran the pinned local harness, supplied sanitized results for all 8 pairs (16 HTTP 200 responses), between 15:54:13 and 15:55:24 ET. Both controls passed 4/4 rounds: positive `20251207_NO@TB` returned exactly prior `20251026_TB@NO`, date 2025-10-26, TB 23 away, NO 3 home; null `20251005_DEN@PHI` returned explicit `previous_meeting: null`. Baseline omitted the field every time. Candidate added only `previous_meeting`; no fields removed or differing existing serialized top-level values in any pair. No full API payload or Firebase credential persisted. Sanitized per-pair results: [cp2-client-results-2026-12-30.json](../../ops/last_meeting/cp2-client-results-2026-12-30.json).

| Client wall-clock group | Pairs | Baseline avg ms | Candidate avg ms | Added avg ms | Relative |
|---|---:|---:|---:|---:|---:|
| All | 8 | 3760.5 | 5077.25 | 1316.75 | +35.0% |
| First round (not proven cold) | 2 | 4583 | 6522.5 | 1939.5 | +42.3% |
| Rounds 2–4 (repeat; warm pending instance evidence) | 6 | 3486.3 | 4595.5 | 1109.2 | +31.8% |
| Positive repeats | 3 | 3748 | 4513.3 | 765.3 | +20.4% |
| Null repeats | 3 | 3224.7 | 4677.7 | 1453 | +45.1% |

First observed authenticated request per revision was the positive fixture (4579 baseline / 6939 candidate ms, +2360 ms); round one also includes the subsequent null fixture, so is not a cold-start measurement. Previous 401 probes may have warmed instances. Paired overhead range +237 to +2360 ms, median +1565 ms overall. Client wall time includes more than the optional lookup and is not a direct measurement of BigQuery or the 2s lookup budget. All positive response bodies grew by 138 UTF-8 bytes (54444 to 54582); null bodies grew by 24 bytes (55892 to 55916). No wire compression claim. Small sample, alternating order, not a statistically robust global latency benchmark. Recommend investigating the roughly 1.1s repeat overhead and reviewing lookup outcomes/duration/billing and persistence-suppression logs before approval; verify instance startup correlation separately. CP2 remains open; production and CP3 untouched.

#### December 30, 2026 ET — Cloud Run log correlation and performance disposition

Owner supplied 46 log entries filtered to both isolated revisions from 15:30–15:56 ET. All 16 authenticated request logs matched client time windows, game IDs, revision and 200 status. Both earlier unauthenticated probes returned 401. There were 16 persistence suppression events (8 baseline, 8 candidate), 8 candidate-only lookup events (4 available, 4 no_prior_game), all with null error_type, no observed timeout/fallback, and no other error entries in the requested filter/window. No baseline lookup events. Logs substantiate bypass of the known production persistence call, not a comprehensive audit of every possible write. [Sanitized Cloud Run evidence](../../ops/last_meeting/cp2-cloud-log-results-2026-12-30.json) contains instance aliases in place of long IDs; all original logs were correlated to exactly one instance per revision.

| Measurement | Result |
|---|---:|
| Cloud Run server latency, all 8 pairs | Baseline 3422.0 ms / candidate 4781.2 ms (+1359.2 ms) |
| Cloud Run server latency, rounds 2–4 | Baseline 3155.3 ms / candidate 4312.6 ms (+1157.2 ms) |
| Candidate lookup avg, all 8 | 848.6 ms |
| Candidate lookup avg, first per fixture | 1609.1 ms |
| Candidate lookup avg, repeats (6) | 595.1 ms |
| Candidate lookup min/max | 385.6 / 1829.5 ms |
| 2s lookup budget | 8/8 under budget; max has 170.5 ms headroom |
| BigQuery bytes processed / billed | 305244 / 41943040 bytes (40 MiB billed total) |
| Repeat query billing | 6/6 reported zero processed/billed bytes; consistent with result cache, not definitive cache-hit metadata |

Deployment startup probes: baseline instance started 15:38:43.371 ET, Ready TCP probe 15:38:51.869 ET (~8.498s); candidate started 15:39:09.463 ET, probe 15:39:18.712 ET (~9.249s). These are single deployment-startup observations, not cold HTTP route benchmarks. Both 401 probes at 15:43 and all authenticated tests at 15:54–15:55 used those same already-started instances. Thus **all authenticated comparisons were instance-warm**; first lookup for each distinct game incurred billing and was slower than repeats. There is no verified cold authenticated end-to-end pair. The full-route added time cannot be attributed wholly to the optional lookup, especially with independent server variance and a small sample.

**Review recommendation:** functional accuracy, null handling, existing response parity and explicit legacy persistence suppression pass; lookup met its provisional 2-second budget in this sample. Warm-route overhead is material (~1.11s client average); preserve measurement for future optimization, especially first lookup close to timeout. Complete one true cold authenticated pair on the existing zero-traffic endpoints after confirming idle scale-down and verify new-instance startup logs, or obtain explicit owner approval to accept the startup-only evidence and defer the cold HTTP comparison. Do not alter traffic, IAM or production to force a cold test. CP2 is ready for review of the remaining cold measurement decision, not approved/closed; CP3 stays blocked.

#### December 30, 2026 ET — targeted cold attempt blocked by authentication

Owner attempted a targeted positive-control cold comparison. Initial secure entry contained only one masked character and the attempt was canceled. The second run stopped on the first (baseline) request with application response `unauthorized: Invalid or expired Firebase token`; candidate was not reached, no successful authenticated cold route latency captured. No token was disclosed. The rejected baseline request may itself have started/warmed the baseline instance, so immediate retry is not a valid way to guarantee an equivalent cold pair. This does not invalidate the prior 16 successful authenticated calls or 8 lookup results. No evidence of a Last Meeting failure from this attempt.

Recommendation for owner review: accept the measured warm-route latency, lookup budget compliance and deployment-startup probe evidence for CP2, explicitly defer the unmeasured authenticated cold HTTP comparison as a performance follow-up, and proceed to CP3 planning only after owner approval. Alternatively, obtain fresh Firebase token after both isolated instances idle and repeat, confirming startup logs. No changes to IAM, traffic, or production; CP2 remains open pending owner review.

#### December 30, 2026 ET — Checkpoint 2 owner approval and closure

Owner explicitly approved Checkpoint 2 and accepted the exception to defer a true authenticated cold-start HTTP comparison as a non-blocking performance follow-up. This is a waiver of that remaining measurement, not a pass or a claimed cold end-to-end result. The attempted comparison stopped at expired/invalid Firebase authentication. Deployment startup probes are available separately; all successful authenticated requests used already-started instances.

**Exit disposition: APPROVED AND CLOSED.** 40/40 focused automated tests, unchanged frozen pregame contract, verified positive/null BigQuery fixtures, matched 0%-traffic dev replay revisions, 2/2 unauthenticated HTTP 401 controls, 16/16 authenticated HTTP 200 calls across 8 paired comparisons, no removed or differing existing response fields, and 16/16 persistence-suppression events. All eight candidate lookups returned expected outcomes within the provisional 2s budget; no errors/timeouts. Actual dependency-failure fallback remains established by automated tests, not artificially induced in live testing. Warm repeat average client latency 3.49s baseline / 4.60s candidate (+1.11s); keep this overhead and true cold comparison in performance follow-up scope. No production deployment, production data mutation, or frozen-payload changes; existing dev traffic remains 100% on its existing default revision. See [client evidence](../../ops/last_meeting/cp2-client-results-2026-12-30.json) and [log evidence](../../ops/last_meeting/cp2-cloud-log-results-2026-12-30.json).

The next checkpoint is frontend planning, not a production cutover. Five deferred destination validations still belong to Checkpoint 3 in a verified write-protected environment. Do not reopen Checkpoint 1 or the completed historical enrichment. Checkpoint 4 is the optional verified original-pregame outcome line. No changes to prediction logic or production are authorized by this closure.

### Checkpoint 3 — Render and verify the score and link

**Status: OWNER APPROVED AND CLOSED — released December 30, 2026 ET.** Earlier dated receipts below retain their as-of states; the production release receipt supersedes prior pending gates. Start by reviewing the existing frontend component and agreeing on the row design and dev validation plan; keep production and default dev traffic unchanged.

- Release gate carried forward from Checkpoint 1: validate all five pending destination IDs listed above in a verified write-protected environment. Record actual signed-in score, historical team order, intended ID, and displayed grade separately from original-pick evidence. Do not open them on production while the legacy write path is unguarded.
- Render the row in Lovable’s Matchup Details component. Use the existing link route and verify placement on an upcoming page and a completed page.
- Check keyboard navigation, mobile wrapping, the score display, and access through the normal sign-in gate. Verify the missing-history case has neither a row nor an empty slot.
- **Exit.** Clicking **View game** from the rendered Last Meeting row opens the intended signed-in Matchup Details page and shows the same final score in the same team order. Use the Checkpoint 1 samples, including the December 7, 2025 Saints–Buccaneers 24–20 final. The December 24, 2026 Texans–Eagles case shows no row. This is the first release-ready checkpoint. [Historical page](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) · [Missing-history proof](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_7PzM3HB9oWBHTH8wujwGWB8stp4d!3sUS)

#### December 30, 2026 ET — Checkpoint 3 owner-approved Option D design

Read-only source review at Lovable published commit `ba907e9343cf39ab5b02ce5a25a7f33d4dc66383`: `src/pages/Matchup.tsx` supports the proposed placements, and `src/lib/nfl-api.ts` currently hardcodes the production API URL. Independent product marketing and UX reviews agreed on compact, factual, subordinate historical context; no new prediction signal. Owner selected Option D (combining strip, scoreboard and disclosure) and approved professional, restrained GameLens color. 

- **Collapsed by default for all game statuses**: history icon, “Last Meeting —”, historical away/score/home summary (e.g. TB 23–3 NO), chevron. Keep score always visible and neutral with tabular numbers, use existing cool accent sparingly; no rainbow or winner-colored prediction cues.
- Expanded: historical date, compact scoreboard with historical away/home labels, team logos if available from existing safe assets, and internal View game link with prior ID and date. No historical pick or result line before Checkpoint 4.
- Respect original placements; hide entire component and spacing on missing/null/invalid data. Valid zero/tied final scores must render. Keep keyboard disclosure and link accessible, mobile score together, and reset disclosure on changing game ID.
- Implementation authorized **in an isolated Lovable draft only**: [Last Meeting — Checkpoint 3 draft](https://lovable.dev/projects/a37ecb52-9bbe-4bac-a777-e82669f80951?thread=thr_tdf5ffabo9bl), draft ID `drft_01mb4de1rhf4w9t6ssmf61ymqb`. Draft created from published frontend commit above. Request accepted by Lovable; implementation and automated test results not yet verified at this receipt. No merge, publish, production API configuration change, real authenticated request, BigQuery change or traffic change authorized. Mock all data/network dependencies when testing this draft; do not sign into the draft to open historical destinations while production API remains hardcoded. The five deferred destination checks remain pending until verified write-protected runtime/backend coverage (including 2026 metrics) and safe frontend routing are established. CP2 remains closed; CP4 remains out of scope.

#### December 30, 2026 ET — isolated frontend draft implementation receipt

Lovable reports draft commit `e1a586c1369a3a3b77ca7710c9d044f78a2de0d9` completed. Connector diff independently confirms exactly three changed frontend files: `src/lib/nfl-api.ts` (+10), `src/pages/Matchup.tsx` (+133/-9), and new `src/test/last-meeting.test.tsx` (+259). Source diff confirms collapsed summary, historical order, semantic disclosure, existing primary accent tint/border, registry-only logos, expanded two-row scoreboard, route/date link, and null/invalid guard. Actual placement is above the “Understand the matchup” caption when current final score is absent, and directly below Final Score when present. Published and main frontend remain at `ba907e9343cf39ab5b02ce5a25a7f33d4dc66383` (connector verified). 

Lovable-reported evidence: 15/15 new mocked tests; 80/80 focused regression tests (includes new suite); recorded build OK; full suite 324 pass / 9 fail, all in the Matchup Lab continuity suite with jsdom AbortSignal errors. Lovable reports those are known pre-existing failures; baseline rerun has not independently established this in this review. Do not call full suite green. Mobile wrap checked structurally only, not a signed-in or device visual pass. No real authenticated requests, destination openings or production changes reported. The draft remains unmerged and unpublished. The existing hardcoded production API is unchanged: do not sign into the draft or exercise historical routes until a verified write-protected routing method is approved. Next: review design/fixture rendering safely; resolve or independently confirm the continuity baseline if necessary, then plan the five pending live destination checks in a safe environment. No Checkpoint 3 closure/release authorization or Checkpoint 4 changes.

#### December 30, 2026 ET — draft routing, historical cascade and five deferred destination checks

Owner requested that subsequent Lovable work use copy/paste prompts and a plan-review approval cycle, not direct connector calls. Lovable reported draft-only exact-host API routing for `id-preview-2--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app` to the existing CP2 candidate, including /me and distinct persisted cache version; other hosts retain production, separate season Claim Health origin unchanged (Admin outside scope). Reported mocked routing tests 17/17, full suite 351 pass/9 known continuity failures, build OK. No acceptance or publication authorized. Owner successfully signed in and used the isolated draft. Positive API response for `20251207_NO@TB` contained exactly previous `20251026_TB@NO`, 2025-10-26, TB 23–3 NO. Owner screenshots verified collapsed and expanded layout and historical team orientation; clicked View game and reached the October 26 final, which offered `20250105_NO@TB` NO 19–27 TB. This is a recursive use of the existing game endpoint, not a separate API.

Initial January 5 destination failed with HTTP 500 on the exact candidate tag; Cloud Run request timestamp 2026-12-31T00:10:21.812579Z, latency 2.0036s, revision `nfl-games-app-dev-lm-cp2-cand-ce2bba2`. Application traceback at 00:10:23.817361Z: `get_team_metrics` raised BigQuery NotFound for `Analytics_dev.team_metrics_windowed_2024`, job `9e39de8f-72d1-4af4-9c0b-ff0d47c056e8`. Failure occurred before optional prior-meeting lookup; Jan 5, 2025 belongs to NFL season 2024. October 26 candidate logs showed legacy persistence suppressed and successful lookup. Owner-run metadata query confirmed production metrics/rankings for seasons 2023–2026, dev only 2025. Read-only schedule/score comparison found matching verified finals for four 2023/2024-season destinations; 2026 JAX/TEN and ATL/CLE were Scheduled in dev with no score rows.

Owner approved narrowly scoped development data preparation rather than relaxing fail-closed runtime targets or creating a new service. Six missing `Analytics_dev` tables copied using CREATE TABLE COPY, no overwrite; all seven statements (including absence assertion) succeeded. Metadata row-count parity: rankings 2023 431600, 2024 439708, 2026 438493; windowed metrics 2023 132986, 2024 132986, 2026 147314. Total 1,723,087 rows and 937.60 MiB source metadata sizing. Existing 2025 tables untouched. Owner retry screenshot showed January 5 destination loaded NO 19–27 TB, available Game Profile, and another Last Meeting (TB 51–27 NO). No rebuild needed. Owner then ran guarded transaction updating only two `League_dev.schedule` statuses to Final and inserting four score rows from production into `Scores_dev.scores`; assertions passed and transaction committed. Read-only verification: JAX 40–23 TEN and ATL 13–27 CLE, each Final with two score rows. No production data modifications, default dev traffic change, deployments, permission expansion or historical enrichment rerun performed by this work. Dev copies are point-in-time, not full 2026 coverage; document retention/cleanup at release review.

**Deferred destination checks — owner-supplied signed-in screenshots from the isolated draft:**

| ID | Displayed final (away–home) | Analysis | Displayed Model Trust | Original-pick evidence from prior report | Disposition |
| --- | --- | --- | --- | --- | --- |
| 20230924_IND@BAL | IND 22–19 BAL | Available | No Pick | Reconstructed No Pick | PASS |
| 20240113_MIA@KC | MIA 7–26 KC | Available | Incorrect | Reconstructed MIA/Incorrect | PASS |
| 20241201_TEN@WSH | TEN 19–42 WSH | Available | Correct | Reconstructed WSH/Correct | PASS |
| 20261115_JAX@TEN | JAX 40–23 TEN | Available | Correct | Reconstructed JAX/Correct | PASS |
| 20261213_ATL@CLE | ATL 13–27 CLE | Available | Correct | Observed CLE/Correct control | PASS |

All five intended destination screenshots showed matching final totals/team order, analysis and grade consistent with prior report evidence. These are live destination display checks, not independent per-request log captures for each screenshot or new proof of canonical pregame lineage; the four reconstructed grades are not original observed picks. CP4 evidence rules unchanged. The earlier three passed destinations plus these five satisfy the deferred CP1 sample destination gate in the isolated replay environment. No production opening of the five destinations undertaken. CP3 remains open: owner wants a less vertically bulky expanded strip, retain the collapsed score summary and use a compact date/logo/score/link layout. Review Lovable plan before implementing; complete live null control and safe upcoming/mobile visual checks (mock upcoming if replay schedule coverage limits live verification), review full-suite continuity failures, plan safe release and cleanup separately. Do not accept or publish draft or begin CP4 without owner approval.

#### December 30, 2026 ET — null control and approved visual refinement

Owner signed-in screenshot of `20251005_DEN@PHI` in isolated draft showed DEN 21–17 PHI with analysis and no Last Meeting row or empty space; live null control PASS. No further BigQuery changes needed for frontend work. Owner approved Option D refinement following independent web designer review: preserve collapsed Last Meeting score, replace duplicated expanded scoreboard with historical date and internal link only, recessed theme-aware surface, restrained teal accent, no new tokens. Lovable plan was reviewed and approved via owner-submitted prompt. Lovable-reported draft checkpoint `84c04be`: changed `src/pages/Matchup.tsx`, `src/test/last-meeting.test.tsx`, `roadmap.md`; existing routing, auth, validation, placement and cascade unchanged. 89/89 focused tests passed; full suite 342 passed / 9 failed, with the same 9 continuity failures established by fresh pre-change baseline; no new failures. Type/build checks and production build reported successful. Blocked-network actual-component fixture screenshots at desktop/375px/320px in light and dark themes showed no overflow, 44px link target, readable contrast, keyboard disclosure/focus and reduced-motion behavior. Mocked fixtures do not establish live upcoming or real-device visual coverage. Owner then supplied signed-in actual final `20251207_NO@TB` screenshots: current NO 24–20 TB, collapsed TB 23–3 NO, expanded date Oct 26, 2025 and View game only, correct placement beneath current Final Score. This is live visual confirmation; link behavior was previously verified and retained by mocked regression after refinement. Owner expressed satisfaction; visual design complete subject to release review. No acceptance/merge/publication/deployment or CP4 work authorized. Next: release review/checkpoint closure decision, with upfront treatment of remaining live upcoming/mobile coverage (mocked), prior baseline continuity failures, temporary exact-host dev routing removal, backend production readiness, production-safe rollout and cleanup. Do not treat approval of visual design as production deployment approval.
 with `cloudbuild.yaml`; both dedicated CP2 triggers disabled. Owner fast-forward merged/pushed main to `859a017`; unrelated local modifications and untracked documents were not committed or pushed. Do not discard them. Build `c4f3c7ec-67dc-4da6-bf5a-e8eebd7164f6` succeeded, image tag exact commit and digest `sha256:edc7380d7601cbb22a2be8468b80b007d8a4c42e43923d3c0789b5205b30ff51`. [Cloud Build receipt](https://console.cloud.google.com/cloud-build/builds;region=global/c4f3c7ec-67dc-4da6-bf5a-e8eebd7164f6?project=nfl-stream-406420). New revision `nfl-games-app-main-00166-kuw` deployed with zero default traffic and repointed `packet4-candidate` tag. Post-build read-only traffic inspection confirmed old public revision `00162-qov` remained 100% and `pregame-calendar` stayed on `00165-med`.
- Pre-promotion: owner-run production read-only schedule query confirmed `20261231_BAL@CIN` Scheduled (Dec 31 2026). Authenticated candidate request returned HTTP 200 and exact `previous_meeting` object: `20261025_CIN@BAL`, date 2026-10-25, away CIN 35, home BAL 13. This was a nonfinal current game, avoiding the known completed-game persistence branch. The candidate smoke test was not a separate independent score-source reconciliation or performance benchmark; prior CP1/CP2/CP3 verification remains the functional evidence.
- Owner explicitly approved traffic promotion. Executed `gcloud run services update-traffic nfl-games-app-main --project=nfl-stream-406420 --region=us-central1 --to-revisions=nfl-games-app-main-00166-kuw=100`. Both command receipt and subsequent describe output confirmed public 100% `00166-kuw` (also packet4-candidate tag), pregame-calendar `00165-med` at 0% default unchanged. No scheduler/trigger/IAM changes or production-data writes requested for this release. Backend public URL remains unchanged. Last Meeting uses one existing authenticated game API request with a nullable additive field. Owner confirmed desired frontend live result on gamelens.io after publication; the public smoke test was not independently logged or screenshotted in this final turn.

| Release control | Result |
| --- | --- |
| Backend main | `859a017335d79c607ba54e01d389d3b11799a060` |
| Production public revision | `nfl-games-app-main-00166-kuw`, 100% |
| Pregame calendar tag | `nfl-games-app-main-00165-med`, unchanged |
| Rollback target | `nfl-games-app-main-00162-qov` (prior public revision; verify Ready/retained before rollback or cleanup) |
| Rollback mechanism if required | Set default traffic back to previous public revision using update-traffic; preserve pregame-calendar tag and recheck traffic. Frontend hides absent field. |
| CP3 destination validation | 5/5 deferred live write-protected checks passed; verified positive/null controls |
| Production candidate | Upcoming BAL at CIN, HTTP 200, prior CIN 35–13 BAL |
| Frontend production | Owner confirmed desired refresh on actual domain; publish SHA not independently verified |

**Remaining work — not release blocking, explicitly deferred until tomorrow:**
1. Merge documentation-only release receipts from last-meeting into main (backend code already fast-forward merged and deployed tonight). First check enabled main trigger behavior; do not unknowingly rebuild or move production traffic for docs-only updates. Keep local unrelated uncommitted changes intact.
2. Verify post-release logs, default production and pregame-calendar tags, normal 8am refresh and scheduled grading/capture health; review Last Meeting lookup duration/errors/bytes, and actual public API response on an upcoming game. No need to reopen completed CP1–3 functional tests.
3. Remove draft-only hostname branch and dev-specific saved-data version from accepted frontend source via Lovable owner-submitted plan/prompt review; confirm production API and existing cache settings, then publish cleanup only after explicit approval. Review whether temporary Firebase authorized preview domain was added; remove only if no longer needed/owned. Do not alter Firebase authentication or production allowlist.
4. Inventory isolated CP2 Cloud Run revisions/tags, disabled manual triggers and images before deletion. Preserve rollback `00162-qov`, live `00166-kuw`, pregame-calendar `00165-med`, evidence, and existing default dev revision. Bring exact deletion candidates for owner approval. Retain useful six new dev analytical tables and two 2026 fixtures unless owner explicitly decides otherwise; document these point-in-time additions and limitations, not a full 2026 mirror. No automatic cleanup or production-data deletion.
5. Checkpoint 4 optional verified original pregame outcome remains separate and may begin only with owner approval. Historical reconstructed outcomes are not observed original predictions.

Checkpoint 3 is **done** for the requested score/link MVP. Stop tonight; no additional implementation, rollout, branch cleanup or production modifications.

#### December 31, 2026 ET — production verification and closeout

**Scope:** CP1–3 remain approved and closed. The production score/link MVP is released; historical enrichment (855 records, 807 reconstructed/graded games, 48 unavailable Week 1 games, 24,274 claims) remains closed. No CP4 implementation, production data change, or prediction-logic change was authorized.

**A — Read-only production health review (morning observation):**

| Check | Observed evidence and disposition |
| --- | --- |
| Default API traffic | `nfl-games-app-main-00166-kuw`, 100%; `pregame-calendar` tag unchanged on `00165-med`. Previous public revision `00162-qov` retained as rollback candidate; Ready/retention not independently verified. |
| Logs and compatibility | 236 reviewed post-deployment service log entries had no error severity. Observed successful `/me`, `/games` and `/game/20261231_BAL@CIN` requests (HTTP 200). Scope is the sampled logs, not a guarantee of error-free operation. |
| Lookup | Five observed available lookups: 533.6, 596.3, 627.2, 505.1, 559.4 ms; mean 564.32 ms, max 627.2 ms; zero processed/billed bytes reported for each. Small, potentially cached sample; not a true cold benchmark. |
| 8 a.m. refresh | HTTP 200 on tagged `00165-med`, 34.239 seconds; three schedule inserts (one Dec 31, two Jan 2), no failed dates or score backlog, no stats to process. |
| Pregame queue | Calendar dispatcher queued both 19:30 and 20:00 ET capture slots for `20261231_BAL@CIN`, zero failures/uncovered games. Actual evening captures were not yet due; completion unverified at review time. |
| Grading | `gamelens-postgame-grader-lp67g` succeeded at 8:30 a.m.; 16/16 verified, no pending final inputs or writes. |
| Scheduling | 8 a.m. and 8:30 schedules enabled; `gamelens-pregame-window` already paused consistent with Dec 26 cutover. No scheduler or traffic changes made during review. |

Evidence reviewed through Cloud Console traffic, logs and execution receipts; no direct BigQuery queries or writes for this review. CP2 authenticated true cold comparison remains deferred, not passed.

**B — Documentation-only consolidation:** Prior to merge, `last-meeting` at `66508a062ce1d9756e716b9be5d005cb8b3e95f9` was three commits ahead of `main` at `859a017335d79c607ba54e01d389d3b11799a060`; only the three Last Meeting Markdown files differed. The enabled main GitHub push trigger `git-commit-nfl-games-app-us-central1-csells10-meow` (global, `0a4277ca-ca97-4184-9fe4-d3cfed83500d`, `^main$`, `cloudbuild.yaml`) supports Cloud Build's one-commit `[skip ci]` mechanism. The explicit two-parent merge `14cba990426c2ef384d496ef7884b96e808898fd` used it; comparison confirmed exactly three docs, zero feature commits ahead. In the ensuing Cloud Console review the latest build remained `c4f3c7ec-67dc-4da6-bf5a-e8eebd7164f6` and public revision/traffic and tagged pregame route were unchanged. No trigger modifications or local working-tree changes. The final closeout documentation uses the same skip mechanism; verify actual build history separately after the new commit.

**C — Temporary frontend routing removed (owner-operated Lovable):** In isolated draft `10b6cc8`, the host-specific candidate routing and `dev-last-meeting-cp3` cache buster were removed. All hosts now use the existing production origin `https://nfl-games-app-main-362530996210.us-central1.run.app` and fixed `v2-calibration` buster. `gamelens.query-cache`, lifetimes, persistence filter, request/auth policies and Last Meeting presentation were preserved. Runtime files changed: `src/lib/api-origin.ts`, `src/lib/nfl-api.ts`, `src/App.tsx`; tests: `src/test/api-origin.test.ts`, renamed `src/test/api-origin-draft-host.test.tsx` to `src/test/api-origin-requests.test.tsx`, new `src/test/query-cache-persistence.test.tsx`; plus `AGENTS.md` and `roadmap.md`. `Matchup.tsx` and independent Admin Claim Health configuration were not edited.

Lovable's returned draft receipt: 151/151 focused tests across seven files passed, including unchanged 16 Last Meeting tests. Full-suite before 342 passed/9 failed/24 unhandled errors; after 345 passed/9 failed/24 unhandled errors. Same nine failing test names and error source in `matchup-lens-continuity.test.tsx`; no additional failure. `oj typecheck -b --noEmit` and production build succeeded (existing chunk-size warning); platform build OK. All automated network calls mocked. Real App startup test rejected dev-version contents before display and subsequently persisted production response; provider tests retained fresh valid production cache and stale background refresh; auth gating, 401/403 and no-fallback behavior verified. Most persistence tests copy the filter; the real App startup test exercises actual wiring. No draft visual or real signed-in checks were run because the preview targets production. Old open tabs require reload; no cross-tab eviction or detection of manually mislabeled dev cache.

Owner published the cleanup Dec 31 and confirmed on the actual domain: current `20261231_BAL@CIN` shows prior Oct 25, 2026 `20261025_CIN@BAL`, CIN 35–13 BAL (Baltimore); View game opens the matching final score. This is owner-observed live verification, not an independently repeated historical production request or an independently inspected Lovable publication SHA. No Lovable connector used for the cleanup review.

**D — Approved temporary infrastructure cleanup:** Owner ran the Cloud CLI and supplied receipts. Seven of eight approved removals succeeded.

| Resource | Disposition |
| --- | --- |
| Dev tags `last-meeting-cp2-baseline`, `last-meeting-cp2`, `last-meeting-cp2-candidate` | Removed; final traffic describe no longer lists them. |
| `nfl-games-app-dev-lm-cp2-base-ce2bba2`, `nfl-games-app-dev-lm-cp2-ca5e73a` | Deleted; CLI success receipts. |
| `nfl-games-app-dev-lm-cp2-cand-ce2bba2` | Defer. Direct deletion returned FAILED_PRECONDITION because it is latest-created; final describe confirms this, no tag and no default traffic. Do not deploy solely to delete it. |
| Disabled triggers `last-meeting-cp2-pair` (`0fc56add-ed8b-4406-b8b8-4a9440971e2d`), `last-meeting-cp2-isolated` (`6a6bd6dc-8b5b-47ec-abdd-19f563c345d6`) | Deleted; CLI success receipts (global). |
| Dev default and existing Claim Health tag | Retain; final describe shows 100% `nfl-games-app-dev-00160-gkt`, `claim-health-2026-3f4f` on `nfl-games-app-dev-00162-nec`. |
| Artifact Registry dev digest `sha256:296dc0c9f24769a1bdf95dd334bb024e32e9520c84e95666834a983434d8c3b6` (tag `ce2bba2dbc6b05823642f68ad6edb1cee5a68abc`) | Retain while lone candidate references it. |
| Artifact Registry dev digest `sha256:c21d95efa67b90b3be5a6d6f4023dfc37c62f69899c332f477127966d82223a4` (tag `last-meeting-ca5e73a`) | Defer. Initial regional revision scan associated it only with the removed CP2 revision; Cloud Run jobs/other dependencies have not been checked. |
| Firebase authorized temporary preview domain | Defer; presence and continued need unverified. No Firebase change made. |
| Six Analytics_dev copies, two 2026 schedule fixes and four scores, existing 2025 tables | Retain with explicit owner approval for offseason testing and improvement; point-in-time copies, not synchronized replicas. |

Image repository: `us-central1-docker.pkg.dev/nfl-stream-406420/meow-main/dev`. No image deletions, production changes, additional deployments, data deletions or Firebase adjustments performed. Recheck image references (including jobs) after the next normal dev deployment and seek approval before any removal. Preserve rollback and existing production/pre-game and development traffic, historical receipts and frozen captures.

**E — Closeout:** Documentation consolidated on main; final closeout records the observed production health and owner-confirmed browser validation plus the above deferred work. Branch retirement requires separate owner approval and a fresh ancestry comparison. The prior merge demonstrated no unmerged feature commits; no branch deletion performed in this closeout. Keep normal production monitoring, especially tonight's actual pregame captures and following grader. CP4 not authorized; it is separate from this released historical context.

### Checkpoint 4 — Add the verified pregame outcome

- Read a small projection from the prior game’s verified report and canonical capture. Use the same evidence checks as Claim Health and compare its graded final score to the score shown in the card.
- Use fixtures for correct, missed, No Pick, tie, reconstructed, missing, conflicting, and score-correction cases. Smoke-test the real October 1, 2026 Steelers–Browns No Pick case and use the documented December 13 Falcons–Browns result as a positive pick example.
- **Exit.** The optional line reports only a verified original outcome. When lookup, authorization, or evidence verification fails, the score and link still render. Compare latency and bytes again before release. [Capture verification](../../services/admin_claim_health_season.py#L35-L67) · [Positive pick proof](https://github.com/csells10/meow/blob/b5c6428351f006c2fb59df9bf8697c5df4b6dfeb/documentation/learning_lite/Learning-Lite-Claim-Health-Handoff-2026-12-14.md#L81-L85)

A later analytical project can evaluate whether a prior meeting adds predictive value beyond current season metrics. That experiment would use pregame-available inputs and out-of-sample comparisons.
