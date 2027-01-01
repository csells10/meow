# MM-3.3 — Direct query versus optional logical-view evaluation

**January 1, 2027 ET — season correctness verified; performance and additional scopes pending.** Read-only, US, project nfl-stream-406420, three dev tables only. No database objects created. Candidate `GameLens_dev.v_metric_mosaic_evidence_v1` must not be created without explicit owner approval. No production counterpart. The A–D direct graded evidence projection is the baseline, not the complete pending/unavailable API contract.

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

## E3–E6 — Remaining representative scopes (pending)

Run each separately with cache disabled if feasible; compare only within each same-scope pair. Return one JSON row plus duration and processed/billed bytes per query, and ideally job ID/cache status.

| Scope | Direct | Inline candidate | Expected checks |
| --- | --- | --- | --- |
| 2026 Week 14 | [E3](MM3_M33_E3_Direct_Week.sql) | [E4](MM3_M33_E4_Inline_Week.sql) | 15 rows/distinct games, zero evidence and unknown-result errors, identical digest and JSON bytes, no selected detail/raw lineage |
| 2026 CHI@MIA | [E5](MM3_M33_E5_Direct_Game.sql) | [E6](MM3_M33_E6_Inline_Game.sql) | 1 row/game, 32 claims/32 details, zero missing detail lineage/evidence/unknown errors, correct outcome, identical digest and bytes |

Game pair retains raw lineage and full sorted claim detail in canonical digest (unlike season/week summary), including exact stored key, text, grade, association and direction fields. Query result itself is a compact aggregate, not the raw claim texts. These are representative correctness/diagnostic cost comparisons, not a live view or end-to-end API benchmark. Repeat timing if materially different; single-run execution times do not prove p50/p95. Pending/unavailable scope still needs implementation/regression; no new DDL or production changes.

Provisional judgment: start with the simpler direct-query runtime unless measured results or a concrete independent analytical use justify creating the optional view; the view is not a performance cache. Final recommendation remains pending paired costs and remaining scope results.

### E3–E6 partial owner receipt — January 1, 2027

Owner returned one Week 14 JSON row and one CHI@MIA game JSON row. Query variants not identified; do not infer direct/inline equality or cost/timing. Week 14: 15 report rows and distinct games, 457 total claims, zero evidence/unknown-result errors, eight correct, two incorrect, five No Pick, zero No Decision, 93,649 canonical internal JSON bytes, SHA256 `c4f4d03766bcf040c02e34552d27fd1428f82022ff32b345be172a64f4df6e00`. CHI@MIA: one game/report row, 32 claims/details, zero missing detail lineage/evidence/unknown-result errors, correct outcome, 25,927 canonical internal JSON bytes, SHA256 `b32ad600ceb9a5cef8a8c900c7905167f5e533f04f384212b56ac5c78fbe2096`. Counts are consistent with D's representative scopes. Owner confirmation of which query variants ran, matching counterpart digests and processed/billed bytes/durations requested; pending.
