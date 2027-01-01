# MM-3.3 — Direct query versus optional logical-view evaluation

**January 1, 2027 ET — exact season/week/game equivalence verified; owner approved dev-only view creation for independent research. DDL succeeded; actual-view validation passed. Partial cost/latency evidence.** Read-only, US, project nfl-stream-406420, three dev tables only. No database objects created. Candidate `GameLens_dev.v_metric_mosaic_evidence_v1` must not be created without explicit owner approval. No production counterpart. The A–D direct graded evidence projection is the baseline, not the complete pending/unavailable API contract.

## E — First paired comparison (2026 regular-season graded scope)

1. [E1 direct parameterized projection rendered for Studio](MM3_M33_E1_Direct_Season.sql).
2. [E2 logical-view candidate simulated inline, external scope filtering](MM3_M33_E2_Inline_Season.sql).

Run separately with BigQuery query cache disabled (Query settings / Use cached results) if feasible; capture JSON and processed/billed bytes, duration, job ID if convenient. Do not compare a cached execution against uncached. Both should return 225 rows/games, 6,797 claims, zero evidence/unknown errors, 99 correct, 54 incorrect, 70 No Pick and two No Decision (combined-evidence counts are only checksums, not a contemporaneous performance estimate). The SHA256 digest includes all selected per-game summary metadata, exact versions/source IDs and ordered nested grade groups. Canonical sorting removes nondeterministic grouping-array order; both summary consumers explicitly exclude claim text and raw lineage. Same digest + byte count + aggregate counts demonstrate exact serialized summary evidence equivalence at that scope, contingent on stable inputs during the comparison. `canonical_evidence_json_bytes` is internal serialized row projection size, not eventual API response size.

[Candidate body, evaluation only](MM3_M33_ViewCandidate.sql) is a derived SELECT definition (no CREATE VIEW), all graded seasons, no request parameters. It includes underlying game-level identity and detail columns so a game-scoped consumer can request them; season/week consumer must not select raw detail/lineage. Candidate therefore is not a public or authorized-access view, and no IAM expansion is permitted. Do not run the unscoped candidate body as the benchmark. Scope moves to consumer, with same strict observed capture matching and identity flags. Any future runtime consumer must validate uniqueness, lineage and grade values and reject conflicting records; differences in phase-scoped duplicate detection between filter-inside and filter-outside require fail-closed testing. The source fragment remains authoritative; if a view is retained, derive its body from that source or enforce equivalence in tests rather than maintain divergent independent logic.

Subsequent paired week and individual-game scope comparisons are required; repeated runs for p50/p95 and actual API response size remain outstanding. A logical view provides a reusable named SQL interface, not cached results, storage savings or immutable history. A direct query has fewer cloud objects/dependencies and simpler rollout; a view may have meaningful analytical reuse value if equivalent and affordable. Final recommendation after measured comparisons; if view justified, ask owner before any creation. No physical tables, deployment, scheduled jobs or production writes.

### Owner-run E1/E2 season receipt — January 1, 2027

Owner returned both expected JSON rows from SQL pinned at `c2fb4317cef8e0b374074c07941f8e3e6be44a09`. **Exact equality of every returned field**, including canonical evidence digest:

| Field | E1 direct | E2 inline |
| --- | ---: | ---: |
| Report rows / distinct games | 225 / 225 | 225 / 225 |
| Graded claims | 6,797 | 6,797 |
| Evidence errors / unknown results | 0 / 0 | 0 / 0 |
| Correct / incorrect | 99 / 54 | 99 / 54 |
| No Pick / No Decision | 70 / 2 | 70 / 2 |
| Canonical internal JSON bytes | 1,378,295 | 1,378,295 |
| SHA256 evidence digest | `8bb7fb676ed4244288e2a24b80bb75588eb8839b62f3fe24c475a67a8dc41d24` | same |

The checksum covers canonicalized ordered nested grade groups and per-game summary metadata, source identities and version fields. Summary projection equality is stronger than only matching totals. No actual view created. Processed/billed bytes, duration, cache status and job IDs not provided for either query; **cannot compare cost/latency yet**. The 1,378,295 bytes is internal JSON before summarizing into the API payload, not an API response size; exceeding the provisional API payload budget at this raw projection grain does not establish a failed response budget.

## E3–E6 — Remaining representative scopes (correctness passed)

Run each separately with cache disabled if feasible; compare only within each same-scope pair. Return one JSON row plus duration and processed/billed bytes per query, and ideally job ID/cache status.

| Scope | Direct | Inline candidate | Expected checks |
| --- | --- | --- | --- |
| 2026 Week 14 | [E3](MM3_M33_E3_Direct_Week.sql) | [E4](MM3_M33_E4_Inline_Week.sql) | 15 rows/distinct games, zero evidence and unknown-result errors, identical digest and JSON bytes, no selected detail/raw lineage |
| 2026 CHI@MIA | [E5](MM3_M33_E5_Direct_Game.sql) | [E6](MM3_M33_E6_Inline_Game.sql) | 1 row/game, 32 claims/32 details, zero missing detail lineage/evidence/unknown errors, correct outcome, identical digest and bytes |

Game pair retains raw lineage and full sorted claim detail in canonical digest (unlike season/week summary), including exact stored key, text, grade, association and direction fields. Query result itself is a compact aggregate, not the raw claim texts. These are representative correctness/diagnostic cost comparisons, not a live view or end-to-end API benchmark. Repeat timing if materially different; single-run execution times do not prove p50/p95. Pending/unavailable scope still needs implementation/regression; no new DDL or production changes.

Provisional judgment: start with the simpler direct-query runtime unless measured results or a concrete independent analytical use justify creating the optional view; the view is not a performance cache. Final recommendation remains pending paired costs and remaining scope results.

### E3–E6 partial owner receipt — January 1, 2027

Owner returned one Week 14 JSON row and one CHI@MIA game JSON row. Query variants not identified; do not infer direct/inline equality or cost/timing. Week 14: 15 report rows and distinct games, 457 total claims, zero evidence/unknown-result errors, eight correct, two incorrect, five No Pick, zero No Decision, 93,649 canonical internal JSON bytes, SHA256 `c4f4d03766bcf040c02e34552d27fd1428f82022ff32b345be172a64f4df6e00`. CHI@MIA: one game/report row, 32 claims/details, zero missing detail lineage/evidence/unknown-result errors, correct outcome, 25,927 canonical internal JSON bytes, SHA256 `b32ad600ceb9a5cef8a8c900c7905167f5e533f04f384212b56ac5c78fbe2096`. Counts are consistent with D's representative scopes. Owner confirmation of which query variants ran, matching counterpart digests and processed/billed bytes/durations requested; pending.

### Sequential rerun and final paired correctness receipts — January 1, 2027

To eliminate ambiguity in the initial partial receipt, Christian reran E1, E2, E3, E4, E5 and E6 **one at a time** with named query links, returned each JSON result individually and supplied E4/E5/E6 job-information screenshots. E6 also included the exact submitted SQL, matching the versioned inline game query. This supersedes the earlier unidentified-variant receipt for correctness.

| Scope | E1/E2, E3/E4, E5/E6 complete output equality | Games | Claims | Detail rows | Canonical internal JSON bytes | Errors |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2026 regular season | Exact digest match `8bb7fb676ed4244288e2a24b80bb75588eb8839b62f3fe24c475a67a8dc41d24` | 225 | 6,797 | Not selected | 1,378,295 | 0 |
| Week 14 | Exact digest match `c4f4d03766bcf040c02e34552d27fd1428f82022ff32b345be172a64f4df6e00` | 15 | 457 | Not selected | 93,649 | 0 |
| CHI@MIA | Exact digest match `b32ad600ceb9a5cef8a8c900c7905167f5e533f04f384212b56ac5c78fbe2096` | 1 | 32 | 32 | 25,927 | 0 |

All counts including picks, No Pick, No Decision, and unknown outcomes equal within each pair; source/version/lineage and exact nested grade groups are included in each checksum. Game pair additionally includes the raw detail lineage and complete sorted claim text, identity and association fields; zero missing detail lineage. These are internal serialized evidence bytes, not externally served payload bytes. Tests cover current graded evidence and the representative scopes, not pending/unavailable, duplicate conflict fixtures or the end-to-end API.

| Test | Job screenshot start ET | Duration | Processed | Billed | Slot-ms | Bytes shuffled |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| E1 direct season | Not supplied | — | — | — | — | — |
| E2 inline season | Not supplied | — | — | — | — | — |
| E3 direct Week 14 | Not supplied | — | — | — | — | — |
| E4 inline Week 14 | 15:08:02 | 1.047 s | 56.61 MB | 57 MB | 8,752 | 12.55 MB |
| E5 direct CHI@MIA | 15:12:20 | 0.841 s | 52.37 MB | 53 MB | 3,883 | 75.18 KB |
| E6 inline CHI@MIA | 15:13:54 | 0.931 s | 52.37 MB | 53 MB | 3,923 | Not supplied |

Screenshots show interactive GoogleSQL temporary-result jobs with nonzero bytes billed. Cache-setting flags not explicitly supplied. E5 and E6 game scope have identical processed and billed data volumes; E6 single-run duration is 90 ms longer but there is insufficient repetition to infer a statistically meaningful latency difference. No measured cost savings from the inline simulation at the game scope. E4 alone is not a direct-vs-inline performance comparison. E1–E3 execution metadata remains unavailable in the receipts; therefore **do not assert equal scan costs or runtime at season/week scopes or p50/p95**. No creation of an actual view has been performed.

### Recommendation — defer optional view; direct query for V1 (owner decision pending)

All three paired **correctness** comparisons pass. The named view's potential independent SQL/research reuse is real, but no current distinct consumer or demonstrated performance benefit justifies adding and managing another database object for this small hobby project. Recommend serving the additive API directly from the canonical version-controlled query, retaining the candidate definition and exact equivalence tests in Git for possible future approval. No view creation, permission changes or production equivalent; no need to rerun the same correctness tests simply to pursue a speculative optimization. If the owner needs stronger comparative performance evidence before deciding, retrieve prior E1–E3 job metadata or rerun uncached only with approval. Do not present partial data as a full performance acceptance.

The raw E4 and E5/E6 diagnostic scan sizes exceed the provisional 50 MB processed incremental threshold (billed amounts within 60 MB), **not an incremental runtime measurement**. Prior B grouped diagnostic was 2.83 MB processed / 30 MB billed. Wide payload/lineage projection and checksum/detail selection may inflate scans; test narrower summary projections and actual per-request delta against legacy baseline in MM-3.4 without dropping exact stored metadata or provenance. The actual serving JSON size, warm p95, bounded reads, failure behavior, pending/unavailable and opt-in/no-opt-in/auth regression remain outstanding. No full MM-3 approval or deployment. Next after owner agreement: implement additive runtime binding, aggregation, filters, detail, version identity and fixtures, then measure and stop at MM-3 review before MM-4.

### Owner decision — approved dev-only view creation (January 1, 2027 ET)

Christian clarified the intended next use: a named independent BigQuery analytical entry point for future algorithm investigation, not merely serving the Admin interface. He explicitly approved creating `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1` and requested to execute BigQuery SQL himself while the assistant handles Git. This supersedes the earlier recommendation to defer the view entirely; the application runtime continues to favor the direct, version-controlled query for V1 rather than depend on the view. This is a research convenience decision, not a performance or storage claim.

[Owner-approved CREATE VIEW statement](MM3_M33_Create_Dev_View.sql) uses the exact candidate SELECT body tested in E2/E4/E6 and only the three existing dev sources. Plain CREATE VIEW (not OR REPLACE or IF NOT EXISTS), fails if object already exists; stop and inspect if so. No physical table, new IAM, production object, raw dataset copy, scheduled job or deployment. The definition includes nested claim details/raw lineage to enable game-level investigation under existing access; consumers should project those only when necessary, never publish raw season text. Explicit `identity_count` and `lineage_ok` flags remain visible; reject invalid identity/lineage before treating evidence as accepted, keep reconstruction separate from observed picks, exclude No Pick/No Decision from decided accuracy. This view is graded evidence only, not full schedule coverage or a frozen snapshot.

**Execution status: owner-run DDL succeeded; read-only verification passed.** After success, owner-run read-only verification against the actual development view should check object type and definition/source isolation, 2023–26 counts and exact lineage, and tested representative scope digest(s) with actual view query cost/time. No production equivalent. Continue MM-3.4 only after actual view verification and review. E1–E3 performance gaps and end-to-end API budgets remain known limitations; no broader data changes approved.

### Owner-run create receipt — January 1, 2027 ET

Christian executed the prepared statement from commit `464932d338a8adb8c39cf0b6b5f9a96239521374`. BigQuery's green success result explicitly says “This statement created a new view named v_metric_mosaic_evidence_v1”; job destination `nfl-stream-406420.GameLens_dev.v_metric_mosaic_evidence_v1`, US, start 3:24:42 PM EST, end 3:24:43 PM EST, **126 ms / 0 bytes processed / 0 bytes billed / 0 slot-ms**, INTERACTIVE GoogleSQL. Screenshots include view schema showing nested grade_groups and claim_details with expected game/version/lineage and claim fields. Only approved dev view created, no physical table or production equivalent. These zero bytes apply to the CREATE operation, not later queries. No query against the newly created object yet.

### F — Actual view verification (passed)

[Owner-run read-only validation SQL](MM3_M33_F_Actual_View_Verification.sql): one diagnostic SELECT returning metadata, five season/evidence inventory records, season and week checksums and one detailed game checksum. Expected object type VIEW and references exclusively `nfl-stream-406420.GameLens_dev.claim_health_games`, `nfl-stream-406420.GameLens_dev.pregame_snapshots`, `nfl-stream-406420.League_dev.schedule`; stored definition hash retained. Inventory: 1,032 graded reports (269 reconstructed for each 2023/2024/2025, 177 reconstructed and 48 observed in 2026), 31,071 graded claims (8,078 / 8,129 / 8,067 / 5,346 reconstructed + 1,451 observed). Zero evidence/identity/nonfinal, invalid-grade or unknown-result errors expected on verified cohorts, and exact digest/bytes match to E1–E6 for season 2026 regular, Week 14, CHI@MIA detail. The metadata and multiple scopes are combined to reduce manual owner steps; query statistics will be diagnostic aggregate cost, not a serving-query or per-scope benchmark. Summary projection excludes raw lineage/claim text. Game digest includes raw lineage and all 32 details without exporting text. No new DDL or IAM changes. Pending actual-view results; stop before runtime integration until verified.

### Owner-run F receipt — January 1, 2027 ET

Christian returned the complete expected JSON row from [the validation SELECT](MM3_M33_F_Actual_View_Verification.sql), pinned at `910d28ec6495a91a26dac2f4b695c80881167c20`. Job ID, duration and scan/billing statistics were not supplied for F; no performance inference. Metadata exactly confirms project `nfl-stream-406420`, dataset `GameLens_dev`, object `v_metric_mosaic_evidence_v1`, table_type **VIEW**, and the three explicitly permitted dev references only:
- `nfl-stream-406420.GameLens_dev.claim_health_games`
- `nfl-stream-406420.GameLens_dev.pregame_snapshots`
- `nfl-stream-406420.League_dev.schedule`

Stored view definition SHA256: `46ba11ad63b12fb89a476a109cd4d6b0c1056a12459b8bd04c7492a8ccc4111e`.

| Season | Evidence | Graded reports / distinct games | Graded claims | Correct | Incorrect | No Pick | No Decision |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 | Reconstructed | 269 / 269 | 8,078 | 109 | 72 | 88 | 0 |
| 2024 | Reconstructed | 269 / 269 | 8,129 | 127 | 68 | 74 | 0 |
| 2025 | Reconstructed | 269 / 269 | 8,067 | 102 | 70 | 96 | 1 |
| 2026 | Observed | 48 / 48 | 1,451 | 22 | 7 | 18 | 1 |
| 2026 | Reconstructed | 177 / 177 | 5,346 | 77 | 47 | 52 | 1 |
| Total | Separate evidence cohorts | 1,032 / 1,032 | 31,071 | — | — | — | — |

All seven summary/inventory rows: zero invalid grades, evidence errors (including identity count, strict observed lineage and graded-final checks) and unknown results; row and distinct-game counts agree. Actual-view season/week pick counts, claims, canonical byte counts and digest exactly match their direct/inline pairs:

| Scope | Games | Claims | Canonical evidence bytes | SHA256 |
| --- | ---: | ---: | ---: | --- |
| 2026 regular | 225 | 6,797 | 1,378,295 | `8bb7fb676ed4244288e2a24b80bb75588eb8839b62f3fe24c475a67a8dc41d24` |
| Week 14 | 15 | 457 | 93,649 | `c4f4d03766bcf040c02e34552d27fd1428f82022ff32b345be172a64f4df6e00` |
| CHI@MIA | 1 | 32 | 25,927 | `b32ad600ceb9a5cef8a8c900c7905167f5e533f04f384212b56ac5c78fbe2096` |

Game check includes 32 individual details, zero missing lineage, zero evidence/unknown errors and correct result; canonical full detail digest matches E5/E6. This verifies source isolation and the actual persisted view's representative graded-evidence semantics, not a frozen snapshot or production-ready API. The view remains available for independent dev research and does not drive the V1 runtime.

**MM-3.3 view creation/correctness checkpoint passed.** Retain the single approved dev-only view. No more view DDL, no production equivalent. MM-3.4 next: implement additive backend API using the version-controlled direct projection, bind runtime environment fail closed, handle scheduled pending/unavailable/nonfinal and exact profile/read filters, preserve legacy no-opt-in/auth/calibration and existing production workflows, test group/count/version/source identity and detail field placement; measure actual request bytes, cost and latency against baseline. Missing E1–E3/F performance metrics and p50/p95 remain explicitly unmeasured; do not claim API cost/response acceptance. Stop at MM-3 review before MM-4 or deployment.
