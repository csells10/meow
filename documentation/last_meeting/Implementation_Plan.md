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
| Other pending 2026 destination | PENDING — recover exact ID, date, order and score from refreshed sample before opening |
| Destination failures | None observed; pending is not pass |
| Safety | Recheck an existing legacy outcome immediately before opening each production destination, or use a verified read-only environment; Claim Health backfill is not a substitute |

[Refreshed eight-game sample, Dec. 29](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_LOxNaLM81AbFFuNQ3P_mOtzWpm8O!3sUS!23sWS_URL_PARAM). The previous read-only spot-check found no legacy outcomes for the five pending destinations, so they cannot be assumed safe to open on production. The final row's exact identity must be recovered from that sample; do not invent it. Record actual grade shown separately from verified observation, and record an explicit blocker if a read-only destination cannot be established.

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

**Checkpoint 1 remains open:** complete or explicitly disposition the five destination checks with owner approval, review fixture expectations and reconcile the dated score coverage. Only then begin the Last Meeting API implementation. Week 1 modeling and historical accuracy analysis remain deferred.

### Checkpoint 2 — Wire the score into the existing API

- Add one parameterized schedule-and-score lookup using the header’s team IDs and date. Resolve dataset names through the existing runtime configuration.
- Attach the optional result at the live `get_game_details()` boundary, after the existing response is built. The shared builder also feeds frozen pregame capture, so the live wrapper is the entry point for this display field.
- Verify the configured dev runtime can read the source tables. Compare cold and warm game-detail latency and BigQuery bytes with the dev baseline. Set an optional-read time budget from that measurement. Record lookup timing and failure outcomes so a missing result or timeout can return a null field while the page still loads.
- **Exit.** The standard route serves the expected field for a verified case and a null field for unavailable data or lookup failure. Existing game fields and frozen pregame output pass comparison checks. [Live route](../../routes/game_routes.py#L19-L30) · [Live and pregame service paths](../../services/game_service.py#L2444-L2485) · [Runtime configuration](../../runtime_config.py)

### Checkpoint 3 — Render and verify the score and link

- Render the row in Lovable’s Matchup Details component. Use the existing link route and verify placement on an upcoming page and a completed page.
- Check keyboard navigation, mobile wrapping, the score display, and access through the normal sign-in gate. Verify the missing-history case has neither a row nor an empty slot.
- **Exit.** Clicking **View game** from the rendered Last Meeting row opens the intended signed-in Matchup Details page and shows the same final score in the same team order. Use the Checkpoint 1 samples, including the December 7, 2025 Saints–Buccaneers 24–20 final. The December 24, 2026 Texans–Eagles case shows no row. This is the first release-ready checkpoint. [Historical page](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) · [Missing-history proof](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_7PzM3HB9oWBHTH8wujwGWB8stp4d!3sUS)

### Checkpoint 4 — Add the verified pregame outcome

- Read a small projection from the prior game’s verified report and canonical capture. Use the same evidence checks as Claim Health and compare its graded final score to the score shown in the card.
- Use fixtures for correct, missed, No Pick, tie, reconstructed, missing, conflicting, and score-correction cases. Smoke-test the real October 1, 2026 Steelers–Browns No Pick case and use the documented December 13 Falcons–Browns result as a positive pick example.
- **Exit.** The optional line reports only a verified original outcome. When lookup, authorization, or evidence verification fails, the score and link still render. Compare latency and bytes again before release. [Capture verification](../../services/admin_claim_health_season.py#L35-L67) · [Positive pick proof](https://github.com/csells10/meow/blob/b5c6428351f006c2fb59df9bf8697c5df4b6dfeb/documentation/learning_lite/Learning-Lite-Claim-Health-Handoff-2026-12-14.md#L81-L85)

A later analytical project can evaluate whether a prior meeting adds predictive value beyond current season metrics. That experiment would use pregame-available inputs and out-of-sample comparisons.
