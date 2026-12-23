# Learning Lite Claim Health handoff | December 12, 2026

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. This document preserves its original checkpoint.

Recorded December 13 before the Sunday early slate. Times are Eastern. Start with the [Learning Lite index](./README.md) for current status and the [Sprint](./GameLens_Learning_Lite_Sprint.md#5-checkpoint-sequence) for the full gate definitions.

## December 12 release evidence

| Area | Verified state |
|---|---|
| GitHub | [PR #12](https://github.com/csells10/meow/pull/12) put the scheduled snapshot code, historical coverage and manual grader, and the 2026 season Admin API on `learning-lite` at `dd47521`. It retained the PIT–CLE proof and recovery tooling. Christian fast-forwarded his local checkout to the same commit. |
| Backend checks | 62 capture, configuration, recovery and window tests and six Admin API tests passed. The API checks mocked auth verification and report reads and stubbed the Firestore client import. All 15 changed Python files compiled. The merged Git tree matched the tested tree. |
| Pregame capture | `gamelens-pregame-window` dispatches `gamelens-pregame-capture` in `us-central1`. The deployed trigger checks every 30 minutes, 8:00 a.m.–10:30 p.m. Eastern, for games kicking off within 60 minutes. December 12’s 7:30 p.m. dispatch showed success. The production snapshot destination is `nfl-stream-406420.GameLens.pregame_snapshots`. |
| Postgame grading | The existing grader uses verified snapshots, final scores and Facts. The manual production path writes `nfl-stream-406420.GameLens.claim_health_games` with one report row per game and nested claim grades. The grader is currently manual. |
| Dev API | Cloud Run revision `nfl-games-app-dev-00162-nec`, tagged `claim-health-2026-3f4f`, serves the Admin API on its tagged URL. At deployment the earlier dev revision retained all regular traffic. |
| Lovable Admin | The 2026 report has separate **Overview** and **Claim Trends** views in the draft. Overview leads with the season scoreboard and week list, with evidence coverage and a linked **Trend to watch**. Claim Trends shows a plain-language comparison, labeled and color-coded grade bars, and weekly history. Signed-in checks used the real dev API, including the Overview link to the selected trend area. The verified draft commit is `c427b1e6179d1580d8d170abbfae86756cf0042e`. |

[Cloud Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Lovable draft](https://lovable.dev/projects/a37ecb52-9bbe-4bac-a777-e82669f80951?thread=thr_94w8fldrh9wu) · [Signed-in Admin dev preview](https://id-preview-1--a37ecb52-9bbe-4bac-a777-e82669f80951.lovable.app/admin/claim-health?report=2026)

### Known report read-back through December 10

| Game | Week | Evidence | Winner pick | Validated | Missed | Neutral or mixed |
|---|---|---|---|---:|---:|---:|
| `20261001_PIT@CLE` | 4 | Authentic development snapshot and bounded grading proof | No Pick | 11 | 6 | 8 |
| `20261207_DAL@SEA` | 13 | Reconstructed | Incorrect | 6 | 23 | 3 |
| `20261210_MIN@NE` | 14 | Saved pregame, captured December 10 at 7:31:36 p.m. ET | No Pick | 4 | 19 | 9 |

The signed-in preview through December 10 showed **194 finals, 178 graded, 16 with unavailable pregame inputs and 5,373 claims**. Of the graded games, **176 were reconstructed and two were saved pregame**. Winner-pick accuracy was **76 of 123 decided picks (61.8%)**, all reconstructed as of this check. Keep reconstruction distinct when using this data for later learning.

The recent Claim Trends comparison (Weeks 6–9 and 10–13) showed Scoring Efficiency validation falling from 56.2% to 54.2%, with misses rising from 28.0% to 30.3%. The Overview watch item linked to Disruption and Turnovers, whose validation fell 5.5 percentage points. These are descriptive views of the graded evidence.

## Learning Lite checkpoint evidence

**Checked** means the stated proof or deliverable exists at the recorded scope. Full checkpoint acceptance still follows the Sprint. This table preserves the December 12 checkpoint. The December 14 handoff records subsequent evidence.

| Checkpoint | Evidence checked off | Remaining proof |
|---|---|---|
| LL-0 and LL-1 | Direction, baseline and archived work preserved. | Accepted. |
| LL-2 | Controlled pregame-safe, side-effect-free payload contract. | Accepted. |
| LL-3 | PIT–CLE immutable development snapshot, verified hash, read-back, no-op retry, conflict rejection and guarded recovery. Later live MIN–NE snapshot verified before kickoff. | Bounded development gate met. Slate operation belongs to LL-5–7. |
| LL-4 | PIT–CLE’s frozen snapshot yielded 25 distinct development claims, with zero new inserts on identical read-back. | Broader source-path, zero-claim and failure-case acceptance remains scoped to the Sprint. |
| LL-5 | Single-game paths and focused scheduled-window tests support rehearsal. | Named slate, each game's disposition, same-evidence parity and runtime/cost evidence. Record which environment was exercised. |
| LL-6 | Separate scheduled invocation, production destinations and the documented operator controls are in use. | Record upstream-readiness evidence and a scoped pause/rollback rehearsal that leaves normal serving and ingestion operating. |
| LL-7 | One prospective production game, MIN–NE, verified pre-kickoff and linked to the report. | Account for the named Sunday cohort and distinguish scheduled capture, extraction and grading outcomes. |
| LL-8 | PIT–CLE graded 25 claims in development, then changed zero rows on repeat. MIN–NE manually wrote one verified production report row and displayed in Admin. | Check Sunday’s source timing, repeat the manual cycle and track the separate pregame-only Feature Enrichment proof. |
| LL-9 | Optional League Discovery track retained. | Independent of Claim Health release. |
| LL-10 | Advisory calibration and any later algorithm remain a separate milestone. | Gather a meaningful compatible sample of verified pregame claims and postgame labels. Review pregame feature lineage, baseline and held-out evaluation before considering runtime use. |

[Original PIT–CLE proof](./Learning-Lite-PIT-CLE-Handoff.md) · [Learning Lite architecture](./GameLens_Learning_Lite_Architecture.md#8-algorithm-runway-without-premature-modeling) · [Open snap-total finding](./GameLens_Learning_Lite_Findings_Log.md#ll-find-001-status-at-the-claim-health-checkpoint--2026-12-13)

## Sunday verification | December 13

> **Outcome recorded December 14.** The [December 14 Claim Health handoff](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md) contains the 13-game capture receipt, Tank01 evidence, Monday BigQuery readiness and the current test plan. The checklist below preserves the original proof sequence.

**Morning observation.** Cloud Scheduler showed an enabled pregame trigger and a successful dispatch at **9:30:16 a.m. ET** on December 13. The 1 p.m. slate’s BigQuery capture proof was still ahead. A successful dispatch means Scheduler called Cloud Run successfully. A stored row with a pre-kickoff timestamp is the capture proof.

- [x] **Verify the early slate in BigQuery.** The evening check verified all nine 1 p.m. games and all four later games. The December 14 handoff contains the per-game capture times, IDs and canonical hashes.
- [x] **After final**, check the captured ATL–CLE game. Tank01 had both final responses Sunday evening. Monday's 8:47:56 a.m. ET BigQuery read confirmed both scored sides and 47 accepted Facts per team. The exact first-ready timestamps remain open.
- [ ] **Preview grading read-only**, confirm the intended production destination and expected result, then use the existing manual write path within the approved game/date scope. Read back the grade totals, pick result or No Pick, and snapshot lineage. An identical repeat should propose zero writes. A covered final with missing inputs should remain pending until those inputs arrive.
- [x] **Check pregame evidence in the signed-in 2026 Admin dev preview.** All 13 Sunday games displayed **Saved pregame** and **Pending final**. ATL–CLE showed the capture time and the Cleveland pick.
- [ ] **Check stored grades in the dev preview** after a scoped, approved write and read-back.

From the existing `meow` checkout in Git Bash, set `AWAY` and `HOME` from the selected scheduled game. The first command checks a single matchup and the second previews the Sunday date range.

```bash
PREGAME_ENVIRONMENT=production bash ops/claim_health/control.sh check "$AWAY" "$HOME" 2026-12-13
python future_claim_health.py --environment production --from-date 2026-12-13 --through 2026-12-13
```

The second command omits `--write`, so it reports proposed changes for matching Sunday finals without writing a report row. See the [pregame operator checks](../../ops/claim_health/README.md) and [grading entry point](../../future_claim_health.py) for current options.

## Release boundary

Sunday pregame capture and Admin display are verified. The [Monday test plan](./Learning-Lite-Claim-Health-Handoff-2026-12-14.md#monday-test-plan) takes ATL–CLE through the grader preview, approved write, replay and Admin grade read-back before selecting a cadence. Keep algorithm exploration for a later playoffs or offseason milestone, with pregame-only features and reviewed, versioned postgame labels.
