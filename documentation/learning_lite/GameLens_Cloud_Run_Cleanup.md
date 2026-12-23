# GameLens Learning Lite GitHub and Google Cloud cleanup

> **Project closeout:** See the [Learning Lite closeout](./closeout/README.md) for delivered scope, lessons, remaining work, and ideas. Use this document for ongoing operations.

**Inventory refreshed December 22, 2026 · `csells10/meow` · `nfl-stream-406420` · `us-central1`.** Use the [production handoff](./GameLens_Production_Rollout_Handoff_2026-12-22.md) for release evidence and Thursday's checkpoint.

## Cleanup order

1. **GitHub branch retirement — completed December 22.** The docs sync, exact approved ref deletions, and post-deletion checks are recorded below.
2. **Finish the live calendar proof.** Keep the half-hour trigger as backup for the December 24 check. Save the morning dispatch, delivery, execution, and BigQuery receipts. Bring any fallback pause back for separate approval.
3. **Review unused Cloud Run jobs and rehearsal resources.** Check live references and preserve reproducible configuration. Delete only approved resources in small batches and verify production plus the remaining dev test path after each batch.
4. **Review image retention last.** Map digests to workloads, tags, and rollback owners. Measure costs and preview the effect of any retention change before approval.

## GitHub branches

### December 22, 2026 ET — retirement receipt

Christian approved deletion of the three remote refs below. Before deletion, the live tips matched the reviewed SHAs. GitHub reported zero open PRs, no active branch rules or classic protection, and no checked-in GitHub Actions workflows on the five inspected heads. The Cloud Build triggers were checked against the candidate refs.

| Deleted remote ref | Verified final tip | Evidence |
| --- | --- | --- |
| `refs/heads/learning-lite` | `8d433f3bd649ff1515b2bef3d21141e707f2b712` | The full Git tree matched `main` at `d4ba6dde1d1ac3ebade61074e6bc6e15aafac7eb` (tree `589130215289062127289b4c678ee0b81b2b04be`). The one branch-only commit carried the same six Markdown patches as the docs sync on `main`. |
| `refs/heads/fix/pregame-snapshot-json-round-trip` | `e98ffe2f56375b1460d0aa2ba04c693d43152ed2` | The tip is an ancestor of `main`. [PR #17](https://github.com/csells10/meow/pull/17) landed through [PR #16](https://github.com/csells10/meow/pull/16). |
| `refs/heads/fix/nyj-ari-reconstruction-replay` | `5b878af509c80a680247ff2f8f829815938d6b9c` | The tip is an ancestor of `main`. [PR #18](https://github.com/csells10/meow/pull/18) landed through [PR #19](https://github.com/csells10/meow/pull/19). |

The release and grader merge receipts are [`97ae57e`](https://github.com/csells10/meow/commit/97ae57ead9ce4d5886df5d01f0298e7231e2c9e3) and [`a79158c`](https://github.com/csells10/meow/commit/a79158cd090729b2bc3a2a64393a22ef06d301f2). The six-file docs sync [`d4ba6dd`](https://github.com/csells10/meow/commit/d4ba6dde1d1ac3ebade61074e6bc6e15aafac7eb) completed with `[skip ci]` and no corresponding Cloud Build entry. For recovery of the exact content at retirement, use the tree on that `main` commit.

The GitHub branch list and API confirmed two surviving remote refs immediately after deletion. Open PRs remained at zero.

| Surviving remote ref | Head after deletion, before this receipt | Cloud Build |
| --- | --- | --- |
| `refs/heads/main` | `d4ba6dde1d1ac3ebade61074e6bc6e15aafac7eb` | Enabled global trigger `0a4277ca-ca97-4184-9fe4-d3cfed83500d` for `^main$`, using `cloudbuild.yaml`. |
| `refs/heads/dev` | `26287205f420f569d81ccfcb28a8e8e0656fc24b` | Enabled `us-central1` trigger `96a3ef0b-ff8b-4f8b-b80a-fbea1d0baede` for `^dev$`, using `cloudbuild-dev.yaml`. |

The two legacy triggers were still disabled. Their branch patterns were `^dev$` and `^feature/matchup-lens-api$`. This checkpoint used read-only Cloud Build checks. Cloud Run, Scheduler, Cloud Tasks, IAM, Artifact Registry, and BigQuery changes are outside this approval.

[GitHub branches](https://github.com/csells10/meow/branches) · [Open PRs](https://github.com/csells10/meow/pulls) · [Cloud Build triggers](https://console.cloud.google.com/cloud-build/triggers?project=nfl-stream-406420)

### Desktop checkout verification

The desktop checkout fast-forwarded to `main` at `d4ba6dd` before deletion. The second worktree stayed detached. Git for Windows reported two directory-removal prompts during the branch switch. Answering `n` let checkout and fast-forward complete. Both untracked notes stayed in place and matched their pre-switch SHA-256 checksums after remote deletion.

- `GameLens-Context-Enhancement-Backlog.md`
- `documentation/learning_lite/GameLens_Week15_Grading_Handoff_2026-12-17.md`

The local `learning-lite` branch and any cached tracking refs can remain as local history. If Windows or OneDrive interferes with pruning, use `git ls-remote --heads origin` to confirm actual remote heads.

### Post-retirement smoke check — December 22, 2026 ET

- The signed-in production Matchups page and Patriots–Chiefs game detail loaded with a 23–20 final. The 2026 Claim Health report loaded with 208 of 224 finals graded. Week 15 showed NE–KC as **Saved pregame** and NYJ–ARI as **Reconstructed**. [Game detail](https://gamelens.io/matchup/20261221_NE%40KC?date=2026-12-21) · [Week 15 report](https://gamelens.io/admin/claim-health?report=2026&week=15)
- The 7 p.m. production fallback ran after branch retirement. Execution `gamelens-pregame-capture-blhg6` was created at 7:00:22 p.m., finished at 7:01:50 p.m., and completed one task with zero retries. The log reported an empty `due_games` list, as expected on this slot. The 8:30 a.m. grader execution `gamelens-postgame-grader-dkrj8` succeeded earlier that day. The production calendar queue was Running with no pending tasks at spot check. [Capture receipt](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-pregame-capture-blhg6?project=nfl-stream-406420) · [Grader receipt](https://console.cloud.google.com/run/jobs/executions/details/us-central1/gamelens-postgame-grader-dkrj8?project=nfl-stream-406420)
- The dev service returned `{"status":"ok"}` at `/health`. The normal dev capture job still uses `sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467`. Keep the PR #17 one-off job and its proof until the normal dev capture path reproduces the fix. [Dev health](https://nfl-games-app-dev-362530996210.us-central1.run.app/health) · [Dev capture job](https://console.cloud.google.com/run/jobs/details/us-central1/gamelens-pregame-capture-dev/executions?project=nfl-stream-406420)
- On the desktop release tree at `d4ba6dd`, 69 focused tests passed for the planner, dispatch, capture window, snapshot queries and storage, capture and recovery runners, payload contract, runtime configuration, and Claim Health season API. The retirement receipt `b93d82c` changes only Markdown on that tree. This smoke check used existing executions and read-only app and console views. The signed Thursday calendar enqueue, delivery, and snapshot write remain the upcoming rehearsal.

<a id="expected-cloud-run-inventory"></a>
<a id="archive-and-remove-two-jobs"></a>

## Cloud Run and scheduler inventory

| Resource | Disposition and what to verify |
| --- | --- |
| `nfl-games-app-main`, public `00162-qov` | Keep. It was serving 100% of public requests. Preserve a known working app image and verify the Lovable frontend continues to use the canonical host. |
| `nfl-games-app-main`, tag `pregame-calendar` on `00165-med` | Keep. The enabled `Get-NFL-Schedule` job points directly at this revision. Its 0% service traffic excludes tag-specific requests from Scheduler. Preserve the dispatch environment on any future replacement and recheck the target, audience, and authenticated caller. |
| `nfl-games-app-main`, tag `packet4-candidate` on `00164-hiw` | Review after the gate. Check preview links, request logs, automation, and rollback value before dropping a tag or revision. Also retain the prior known-good `00159-hog` for rollback review. |
| `nfl-games-app-dev` | Keep as the general dev app. `Get-NFL-Dev` and `Get-NFL-Dev-Specific-Date` were paused. Review each schedule with the dev owner before retiring it. |
| `gamelens-pregame-capture` and `gamelens-postgame-grader` | Keep. They are the production workers. `gamelens-pregame-window` and `gamelens-postgame-daily` were enabled. Consider pausing the half-hour trigger only after verified calendar delivery and separate cutover approval. Retain its configuration for rollback. |
| `gamelens-pregame-dispatch` | Keep. The running production queue had zero tasks during the Tuesday inventory. Preserve its job invoker and queue-level permissions. |
| `gamelens-pregame-capture-dev` and `gamelens-postgame-grader-dev-preview` | Keep as the normal dev operator path. The ordinary dev capture job was still on the old digest `8d752dfc8b65`. Confirm the fixed image, runtime options and isolation before standardizing dev capture. |
| `gamelens-pregame-ingest-dev`, `gamelens-pregame-ingest-rehearsal-dev` and `gamelens-pregame-dispatch-dev` | Keep through production proof and decide whether to retain as a rehearsal suite. The rehearsal Scheduler was paused and the running dev queue was empty on December 22. Check paused schedules, queued tasks and operator docs before retiring any members. |
| `gamelens-pregame-capture-dev-pr17` | One-off test worker and new retirement candidate. Preserve Monday's result, job/image and service-account metadata. Verify the ordinary dev capture path can reproduce the fixed behavior before removing the test job or evaluating its image. |
| `gamelens-pregame-production-preview` | Original retirement candidate. Verify no scheduled, queued, or manual workflow needs it. Its image `8d752dfc8b65` is shared with ordinary dev capture and protected as rollback evidence, so deleting the job is separate from deleting the image. |
| `gamelens-r6-rankings-recovery` | Original retirement candidate. The prior audit found its old tag and last successful execution digest missing from the registry. Save the last successful receipt and determine how to rebuild or replace it if that recovery is still needed. |

[Cloud Run Jobs](https://console.cloud.google.com/run/jobs?project=nfl-stream-406420) · [Scheduler](https://console.cloud.google.com/cloudscheduler?project=nfl-stream-406420) · [Cloud Tasks](https://console.cloud.google.com/cloudtasks?project=nfl-stream-406420)

### Before approving a cloud removal

- Check all enabled and paused Scheduler targets, both relevant queues, current executions, service revision URLs and tags, build triggers, scripts and manual runbooks. A zero-traffic tag or an empty queue is insufficient to establish that a resource is unused.
- Save a redacted receipt with region, current resource config, last success, digest or build SHA, identity and dependencies. If an image is unavailable, establish the replacement path before deleting the last config copy.
- Review IAM cleanup only after the resource dependency is retired. Retain shared service accounts until every other grant and workload reference is understood. Never publish credential files, request tokens or raw service configuration with secrets.
- After an approved deletion, confirm morning dispatch, pregame fallback state, grader state, public service split, and the expected dev surface. Save the before-and-after inventory. For BigQuery and Cloud Storage, preserve real captures, final Facts, reconstructed grade provenance and rollout receipts. Inventory test-only exports, short-lived tables and scheduled query configs by exact name, owner and retention before proposing a deletion.

<a id="artifact-registry-inventory"></a>

## Artifact Registry retention and cost

The December 19 baseline measured `meow-main` at 2,777.538 MB, `meow-dev` at 448.333 MB, and `cloud-run-source-deploy` at 705.934 MB. The December 22 `meow-main` check reported approximately 3,281 MB. The December billing review saw **$0.14 storage and $0.00 egress month to date** at that point. Recheck current reports before treating this as recurring spend. Source upload size, stored image bytes, and billed storage are different measurements.

The live `meow-main` policy index showed the newest-three-versions keep rule, seven-day and untagged delete rules, and the explicit `keep-gamelens-release-20261220` policy. Its tag prefixes protect prior app serving `00159-hog`, prior tagged candidate `00161-kuj`, pregame rollback `8d752dfc8b65`, and prior grader `2a9fe09ae351`. Recheck the exact protected version set immediately before policy changes.

| Image digest prefix | Workload or reason to retain |
| --- | --- |
| `620163f47027` | Public `00162-qov`, calendar dispatcher `00165-med`, and production capture worker share this image. |
| `6ccdffa1e466` | Tagged `packet4-candidate` revision `00164-hiw`. |
| `1442afb5eb37` | Current production grader. |
| `8d752dfc8b65` | Production capture rollback, ordinary dev capture, and old production preview. |
| `b3ac127ba0a8` | One-off PR #17 dev capture job. Review retention after archiving the proof and reviewing the worker. |
| `c470b6b3cd36` | Dev grading preview. |

Before the next retention change, inventory all packages, including dev-serving and rehearsal images. Check that the current production and rollback digests are covered even as recent versions roll out. Review a cleanup-policy dry run and measure reclaimed bytes by layer. Review billed storage, transfer, and scanning by SKU, and Cloud Build and Cloud Run separately. Label future jobs consistently by environment, initiative and workload so costs remain attributable.

[Billing Reports](https://console.cloud.google.com/billing/reports) · [Registry](https://console.cloud.google.com/artifacts/docker/nfl-stream-406420/us-central1/meow-main?project=nfl-stream-406420) · [Artifact Registry cleanup policies](https://docs.cloud.google.com/artifact-registry/docs/repositories/cleanup-policy)

## Follow-up improvements

- Write down which build and tag are authoritative for Scheduler independently of the public app release. Add a lightweight after-deploy check for Scheduler target, tag mapping, and future image retention.
- Decide how to handle same-day kickoff moves after the morning plan and how to notice a missing enqueue, failed delivery, failed job, or missing pregame row before kickoff. Start with existing Cloud Logging and SQL checks.
- Keep the separate Feature Enrichment proof and `LL-FIND-001` (ambiguous or missing team snap totals) in the [findings log](./GameLens_Learning_Lite_Findings_Log.md). They are follow-up work outside the scheduler rollout and cleanup.
- Use the [December 19 development rehearsal](./GameLens_Week15_Closure_Handoff_2026-12-19.md#december-19-dev-receipts) for the preserved two-game receipts. Keep reconstruction and original pregame evidence separately labeled as reports evolve.
