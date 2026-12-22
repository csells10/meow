# GameLens Learning Lite GitHub and Google Cloud cleanup

**Inventory refreshed December 22, 2026 · `csells10/meow` · `nfl-stream-406420` · `us-central1`.** Use the [production handoff](./GameLens_Production_Rollout_Handoff_2026-12-22.md) for release evidence and Thursday's checkpoint.

## Cleanup order

1. **Finish the live calendar proof.** Keep the half-hour trigger as backup for the December 24 check. Save the morning dispatch, delivery, execution, and BigQuery receipts. A future decision to pause the fallback is reversible and separate from deleting any resource.
2. **Carry the documentation into `main`.** Review a docs-only sync PR. The `main` branch has an enabled Cloud Build trigger, so check the resulting build and the public traffic split after merging. Verify the handoff is reachable from the production branch.
3. **Review the two merged fix refs.** Confirm the current head SHAs are still contained in `main`, search for open PRs and build triggers, and get approval for the exact remote branches. Archive the PR and commit links in the cleanup receipt. Retire `learning-lite` as a separate decision after current work, docs, and local scratch notes are accounted for.
4. **Review unused Cloud Run jobs and rehearsal resources.** Check live references and preserve reproducible configuration. Delete only approved resources in small batches and verify production plus the remaining dev test path after each batch.
5. **Review image retention last.** Map digests to workloads, tags, and rollback owners. Measure costs and preview the effect of any retention change before approval.

## GitHub branches

This is the complete remote branch inventory returned by `git ls-remote --heads origin` before the docs update. GitHub showed no open PRs. The `main` and `learning-lite` trees then had identical contents, with `main` two merge commits ahead in ancestry. This docs update belongs to `learning-lite` until synced.

| Branch | Dec. 22 head | Disposition |
| --- | --- | --- |
| `main` | `a79158c` | Keep as production authority. It contains the released Claim Health and Jobs code. An enabled global Cloud Build trigger watches `^main$`. |
| `dev` | `2628720` | Keep. The enabled `us-central1` trigger `DEV-git-commit-nfl-games-app-us-central1-csells10-meow` watches `^dev$`. The branch is 133 ahead and 130 behind `main` at this checkpoint. Review useful prototype work through the [Salvage Matrix](./GameLens_Learning_Lite_Salvage_Matrix.md) before any reconciliation. |
| `learning-lite` | `eca1e5f` before docs | Keep as the handoff branch for now. Once the docs and any follow-ups are in `main` and the release is verified, review switching ongoing work to short-lived branches off `main`. Confirm the local worktree can move safely before retiring the remote ref. |
| `fix/pregame-snapshot-json-round-trip` | `e98ffe2` | Candidate for retirement after approval. The tip is contained in `main` and [#17](https://github.com/csells10/meow/pull/17) is merged. Retiring the branch has no effect on its commit history or the currently running Cloud Run job. |
| `fix/nyj-ari-reconstruction-replay` | `5b878af` | Candidate for retirement after approval. The tip is contained in `main` via [#18](https://github.com/csells10/meow/pull/18) and [#19](https://github.com/csells10/meow/pull/19). |

[GitHub branches](https://github.com/csells10/meow/branches) · [Open PRs](https://github.com/csells10/meow/pulls) · [Cloud Build triggers](https://console.cloud.google.com/cloud-build/triggers?project=nfl-stream-406420)

### Local notes and read-only Git checks

The desktop checkout was on `learning-lite` and showed these untracked files. Keep them in place and decide separately whether either belongs in GitHub. Back up the files before changing checkout layout. Avoid broad staging, hard resets, or untracked-file cleanup.

- `GameLens-Context-Enhancement-Backlog.md`
- `documentation/learning_lite/GameLens_Week15_Grading_Handoff_2026-12-17.md`

```bash
git status --short --branch
git worktree list
git ls-remote --heads origin
git fetch origin
git log --oneline origin/main..origin/learning-lite
git merge-base --is-ancestor origin/fix/pregame-snapshot-json-round-trip origin/main
git merge-base --is-ancestor origin/fix/nyj-ari-reconstruction-replay origin/main
```

A zero exit status from an ancestry check means the fix tip is contained in `main`. If a branch changed since the baseline, inspect its new commits before making a decision. When a remote branch is retired, prune local remote-tracking refs separately. If Windows or OneDrive reports an error pruning nested refs, keep the checkout intact and use `git ls-remote --heads origin` as the remote truth while the local issue is diagnosed.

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
