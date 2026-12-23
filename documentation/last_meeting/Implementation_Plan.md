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

Use the existing `/matchup/:id` route for **View game** and supply the prior game ID and date using the existing navigation convention. The link opens the original GameLens page, where the amount of analysis available depends on that game’s data. [Verified prior matchup](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07)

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
- **Exit.** Expected results are recorded for each fixture, and the read-only comparison can reproduce the historical coverage or explain differences from the dated baseline. [Evidence rules](./Data_Governance.md#select-and-verify-the-prior-final)

### Checkpoint 2 — Wire the score into the existing API

- Add one parameterized schedule-and-score lookup using the header’s team IDs and date. Resolve dataset names through the existing runtime configuration.
- Attach the optional result at the live `get_game_details()` boundary, after the existing response is built. The shared builder also feeds frozen pregame capture, so the live wrapper is the entry point for this display field.
- Verify the configured dev runtime can read the source tables. Compare cold and warm game-detail latency and BigQuery bytes with the dev baseline. Set an optional-read time budget from that measurement. Record lookup timing and failure outcomes so a missing result or timeout can return a null field while the page still loads.
- **Exit.** The standard route serves the expected field for a verified case and a null field for unavailable data or lookup failure. Existing game fields and frozen pregame output pass comparison checks. [Live route](../../routes/game_routes.py#L19-L30) · [Live and pregame service paths](../../services/game_service.py#L2444-L2485) · [Runtime configuration](../../runtime_config.py)

### Checkpoint 3 — Render and verify the score and link

- Render the row in Lovable’s Matchup Details component. Use the existing link route and verify placement on an upcoming page and a completed page.
- Check keyboard navigation, mobile wrapping, the score display, and access through the normal sign-in gate. Verify the missing-history case has neither a row nor an empty slot.
- **Exit.** The December 7, 2025 Saints–Buccaneers example opens the prior details page and shows the 24–20 final. The December 24, 2026 Texans–Eagles case shows no row. This is the first release-ready checkpoint. [Historical page](https://gamelens.io/matchup/20251207_NO@TB?date=2025-12-07) · [Missing-history proof](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_7PzM3HB9oWBHTH8wujwGWB8stp4d!3sUS)

### Checkpoint 4 — Add the verified pregame outcome

- Read a small projection from the prior game’s verified report and canonical capture. Use the same evidence checks as Claim Health and compare its graded final score to the score shown in the card.
- Use fixtures for correct, missed, No Pick, tie, reconstructed, missing, conflicting, and score-correction cases. Smoke-test the real October 1, 2026 Steelers–Browns No Pick case and use the documented December 13 Falcons–Browns result as a positive pick example.
- **Exit.** The optional line reports only a verified original outcome. When lookup, authorization, or evidence verification fails, the score and link still render. Compare latency and bytes again before release. [Capture verification](../../services/admin_claim_health_season.py#L35-L67) · [Positive pick proof](https://github.com/csells10/meow/blob/b5c6428351f006c2fb59df9bf8697c5df4b6dfeb/documentation/learning_lite/Learning-Lite-Claim-Health-Handoff-2026-12-14.md#L81-L85)

A later analytical project can evaluate whether a prior meeting adds predictive value beyond current season metrics. That experiment would use pregame-available inputs and out-of-sample comparisons.
