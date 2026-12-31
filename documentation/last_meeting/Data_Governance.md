# Last Meeting data governance

[Project README](./README.md) · [Implementation plan](./Implementation_Plan.md)

## Sources and ownership

| Source | Role |
| --- | --- |
| `League.schedule` | Game ID, both stable team IDs, date, phase, and final status. |
| `Scores.scores` | Historical away and home final points. |
| `GameLens.claim_health_games` | The prior game’s evidence type, stored pick and result, graded scores, and capture lineage. Used for the optional pick line. |
| `GameLens.pregame_snapshots` | The canonical capture ID, payload hash, and timestamps that prove the recorded pick existed before kickoff. Used for the optional pick line. |

Read schedule and score tables through the existing runtime configuration. Use the environment-specific Learning Lite tables for pick verification and verify the serving identity has the required read access before enabling that line. The existing game route keeps its Firebase and active-user access checks. Return only the compact display fields to the client. Keep capture lineage and payload hashes in the server-side evidence check. [Dataset resolution](../../runtime_config.py) · [Game route](../../routes/game_routes.py#L19-L30) · [Production evidence stores](../learning_lite/README.md#what-shipped)

## Select and verify the prior final

1. Resolve the requested game’s team IDs and date from its schedule header. Match the same pair in either home/away orientation across seasons.
2. Consider only regular-season and postseason games with status `Final` or `Final/OT`. Use a strictly earlier schedule date for the first implementation. Exclude preseason and current or future games. Resolve duplicate schedule records by verified agreement. If equally recent distinct IDs cannot be ordered by a reliable kickoff or the identity conflicts, omit the row.
3. Select the latest eligible game before joining scores by its exact game ID. Verify one distinct nonnegative integer total per team from the matching away and home rows. Zero and equal scores are valid. Duplicate score records that agree can collapse.
4. If the selected game has missing or conflicting scores, omit the row. An older valid score cannot stand in for the most recent meeting. Keep the selected historical game’s own date and team order in the response.

The grader demonstrates how to verify separate home and away totals and distinguish a true tie. The historical Last Meeting SQL sketch is useful background. The implementation should use the current schema and the rules above. [Score verification pattern](../../ops/claim_health/report.py#L81-L105) · [Historical query sketch](../learning_lite/GameLens_Matchup_Lens_Product_Data_and_Implementation_Spec.md#245-previous-meeting-query)

## Verify an original pregame outcome

Use one authoritative report for the selected prior game. It must have `evidence = 'observed'` and a terminal winner result. Match it to exactly one canonical capture with the same game ID, lineage capture ID and payload hash, capture status `captured`, and `captured_at < scheduled_kickoff`. Check the reported final totals against the current verified score. Validate the team and outcome together against the historical matchup and actual result.

An observed report can support a winner result independently of whether individual claims can be graded. Use the winner outcome fields and capture integrity checks for this display. The existing season report shows the capture and provenance join. [Observed outcome logic](../../ops/claim_health/report.py#L109-L145) · [Admin capture join](../../services/admin_claim_health_season.py#L35-L67)

When the original observed result is unavailable, show the verified final and link alone. Keep reconstructed outcomes labeled in Claim Health, where their provenance is already visible. Legacy `Analytics.game_model_outcomes` records can be inserted when someone opens a finished game. Their presence establishes a stored outcome but cannot establish that the pick was saved before kickoff. [Legacy outcome write path](../../services/game_service.py#L2003-L2034) · [Final-game write trigger](../../services/game_service.py#L2413-L2421)

## Baseline and reconciliation

The read-only production check used completed regular-season and playoff games through December 23, 2026. Counts describe games present in the schedule and the result of the joins. The score baseline covered 285 of 285 finals in each of 2023, 2024, and 2025, and 224 of 224 for the 2026 cohort to date. [Schedule and score scan](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m5!1m4!1m3!1snfl-stream-406420!2sjob_fF0FR5V_QN7cRKY-pik2ULEzwxhu!3sUS)

| Measure | Count | Denominator |
| --- | ---: | ---: |
| Last Meeting score available | 181 | 224 completed 2026 games |
| No earlier qualifying game in stored history | 43 | 224 completed 2026 games |
| Original pregame outcome verified | 1 | 181 prior meetings with scores |
| Reconstructed outcome | 17 | 181 prior meetings with scores |
| Other meetings without a verified outcome | 163 | 181 prior meetings with scores |

These counts refer to target matchups. A prior game can be referenced more than once. The sole verified outcome in the prior-meeting cohort was the October 1, 2026 Pittsburgh–Cleveland **No Pick**. The coverage query matched observed report rows to a pre-kickoff snapshot by game ID, capture ID and payload hash, and checked the report totals against the score. During implementation, also apply the explicit capture status and duplicate checks above. Reconcile any changed counts against the same dated cohort and keep score availability separate from verified prediction availability. [Coverage and observed example](https://console.cloud.google.com/bigquery?project=nfl-stream-406420&ws=!1m6!1m5!1m3!1snfl-stream-406420!2sjob_MMI9B1B4_V7lHP8iGgfARUxEaM3R!3sUS!23sWELCOME_PAGE)

### December 29 enrichment reconciliation

The separate [historical enrichment closeout](../historical_enrichment/README.md#december-29-execution-and-production-closeout) confirms 807 reconstructed reports and 48 unavailable historical reports persisted; all 855 historical finals have verified scores and none gained an observed capture. This does not alter the original-pregame eligibility rule, populate missing earlier meetings, or prove a destination renders its score. The dated 181/224 baseline and older prediction distribution remain historical evidence, not fresh post-backfill counts. No legacy outcome table was targeted by the historical write command. A Claim Health report is not a legacy outcome row and does not suppress the completed-game write path. Owner approval (December 29, 2026 ET): Checkpoint 1 closed with five live destination checks explicitly pending as Checkpoint 3 release gates. Verify write protection before opening any of those five destinations; a dev URL alone is not sufficient. Historical enrichment is closed and must not be rerun for Last Meeting.

## Reliability and freshness

Keep lookups read-only. Log lookup duration and distinguish no prior game, score unavailable or conflicting, optional pick evidence unavailable, and dependency failure or timeout. Record BigQuery bytes where the existing runtime supports it. If optional data is slow or unavailable, continue serving the current matchup. If the score changes, prefer the current verified final and suppress the pick line until the stored report agrees. Establish the dev latency and access checks before wiring the analyzed outcome into the user-facing response.


### Checkpoint 2 implementation guardrails

**Checkpoint 2 approved and closed by owner on December 30, 2026 ET.** The observed runtime evidence confirms valid positive/null results, unchanged existing API fields, and suppression of the known legacy production persistence path in both explicitly configured controlled-replay modes. The shared service account has no IAM allow grant for the two legacy production outcome write targets; this is not blanket proof of all possible permissions or a production write attempt. Normal production behavior and frozen pregame captures are unchanged. Warm comparison and lookup budget evidence are accepted; the true authenticated cold HTTP measurement is explicitly deferred, not passed. See the [owner closure and evidence](./Implementation_Plan.md#december-30-2026-et--checkpoint-2-owner-approval-and-closure). Keep the five pending destination validations as Checkpoint 3 release gates in a verified write-protected environment. Preserve the original observed-pick rule for Checkpoint 4.

The live-only lookup projects score/link fields; it does not read Claim Health or canonical capture stores or change existing outcome writes. It checks the latest candidate even if its score is missing, declines ambiguous same-date candidates, and fails closed for conflicting schedule identity or invalid final points. Null optional data does not block the existing game response. Offline relational fixtures and mocked dependency checks are not evidence of live BigQuery access. Before deployment, confirm the actual dev identity, execution and bytes, cold/warm latency and timeout against a safe baseline. The provisional 2-second budget is not a measured service-level guarantee.

### December 30 — Checkpoint 3 production release and data disposition

Owner-approved CP3 dev-only remediation resolved a confirmed historical-route failure: 2024 metrics absent from Analytics_dev; the same production tables already existed. Six exact 2023/2024/2026 metrics/rankings tables were created by COPY (no overwrite), with all six metadata row counts matching production: 1,723,087 rows, ~937.60 MiB source metadata. Existing 2025 tables were untouched. Guarded transaction changed only `20261115_JAX@TEN` and `20261213_ATL@CLE` schedule statuses to Final in `League_dev.schedule` and inserted four exact source score rows in `Scores_dev.scores`; owner-run SELECT verified both scores and side counts. No production source table data was changed. These are point-in-time development copies, not a full 2026 data mirror; retain or clean up only with owner approval. Runtime dev-target protections remain intact.

All five deferred live historical destination checks passed via isolated CP2 candidate route with known legacy persistence suppression and prior IAM read/write restrictions; screenshot evidence confirmed intended finals, team order, analysis and visible model grade. Four grades correspond to reconstruction, not observed original picks. ATL–CLE remains prior observed CLE/Correct control, with original-pick provenance rules unchanged. Live null control also passed. Refer to [CP3 validation receipt](./Implementation_Plan.md#december-30-2026-et--draft-routing-historical-cascade-and-five-deferred-destination-checks).

Production release owner-approved Dec 30 ET: code `859a017` merged to main, candidate `00166-kuw` built with zero traffic, authenticated scheduled-game smoke test passed (HTTP 200, prior CIN 35–13 BAL), owner promoted public traffic to 100%; pregame-calendar `00165-med` unchanged. Owner confirmed frontend on actual domain. No production data mutation, scheduled job changes, new permanent API/service, or prediction logic changes were part of this rollout. CP3 closed. Observe normal production health and lookup overhead after release; CP2 true cold comparison remains explicitly deferred. CP4 original-pick verification remains separate. Temporary preview routing, domain authorization (if added), replay-tag/trigger/image cleanup, and retention of dev test data need owner review tomorrow; do not delete rollback or production evidence. [Release receipt](./Implementation_Plan.md#december-30-2026-et--production-release-and-checkpoint-3-closeout).

### December 31 — closeout and retention decisions

- **Retain production and evidence.** The released historical score/link lookup is unchanged. Production public traffic, existing pregame-calendar tag, refresh, grader and capture workflow were verified as described in the [closeout](./Implementation_Plan.md#december-31-2026-et--production-verification-and-closeout). Both evening tasks were queued, not yet executed at the time of review. No direct BigQuery queries or writes were made during the closeout review; no frozen capture was changed. The previous public revision remains a rollback candidate subject to Ready/retention verification.
- **Retain development testing data — explicit owner decision.** Keep the six 2023/2024/2026 Analytics_dev metrics/rankings copies (1,723,087 matching rows, ~937.60 MiB source metadata), existing 2025 data, and approved two schedule status changes and four corresponding score rows. They support future offseason testing and improvement. These are point-in-time copies, not a synchronized production replica; reconcile freshness and coverage before future testing. Do not automatically delete or overwrite these tables or fixtures. Historical enrichment remains closed.
- **Remove temporary frontend environment selection only.** Lovable reported all hosts use the unchanged production origin, cache key `gamelens.query-cache` and buster `v2-calibration`. The old development-version envelope is rejected before hydration on a new startup; valid production caches and unrelated session/preferences remain intact. Owner verified published score/link on gamelens.io. Old open tabs need reload; manually mislabeled development data is not detected. Testing used mocks and avoided historical production endpoints because of the legacy persistence path; no change to that path or authorization policy.
- **Temporary infrastructure:** Three CP2 tags, two revisions and two disabled triggers removed with owner approval and CLI receipts. Latest-created candidate deletion blocked by Cloud Run; defer until next normal development deployment. Keep its image; defer second image pending fresh revision/job/dependency review and explicit approval. Temporary Firebase preview-domain authorization presence/need is unverified; retain pending separate review. Production rollback, default dev traffic and Claim Health tag preserved. See the [resource ledger](./Implementation_Plan.md#december-31-2026-et--production-verification-and-closeout).
- **Provenance:** Observed original pregame predictions and reconstructed historical outcomes remain distinct. CP4 is not approved; no new prediction field or predictive signal is introduced. The true authenticated cold comparison remains deferred. Keep all documented test evidence even when temporary execution resources are retired.
