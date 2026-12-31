# MM-1 — Data discovery review (December 31, 2026 ET)

**State:** discovery evidence collected; **Christian approved MM-1 with simplified scope December 31, 2026 ET; not MM-2 authorization**. Pinned source commit `2972406f9c8da8487a96d8b85da2b0f83a4f90a0`. All live checks were GoogleSQL SELECTs in US, project `nfl-stream-406420`, between 6:25 and 6:29 PM ET. CLI metadata access failed because the local Cloud SDK could not create its credentials DB; used the existing signed-in BigQuery Studio instead. No permanent destination; no application, source, table/view, grading, schedule, deployment or Lovable changes. [Query receipts and SQL](MM1_Query_Receipts.md).

## 1. Coverage and scope (fresh warehouse evidence, Q1/Q5)

| Season | Scheduled scope | Finals | Observed graded | Reconstructed graded | Unavailable | Claims |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2023 regular | 272 | 272 | 0 | 256 | 16 | 7,695 |
| 2023 postseason | 13 | 13 | 0 | 13 | 0 | 383 |
| 2024 regular | 272 | 272 | 0 | 256 | 16 | 7,738 |
| 2024 postseason | 13 | 13 | 0 | 13 | 0 | 391 |
| 2025 regular | 272 | 272 | 0 | 256 | 16 | 7,674 |
| 2025 postseason | 13 | 13 | 0 | 13 | 0 | 393 |
| 2026 regular | 274 | 240 | 47 | 177 | 16 | 6,767 |
| 2026 postseason | no schedule rows | — | — | — | — | — |

Total stored reports 1,095 unique season/game identities: 1,031 graded, 64 unavailable with zero claims; 31,041 claims, 29,620 reconstructed and 1,421 original observed. Historical 2023–25 807/855 = 94.4% graded; counts exactly match prior enrichment 8,078 / 8,129 / 8,067. 2026 224/240 finals graded, 16 unavailable, 34 scheduled nonfinal with no report or qualifying capture in Q5. Schedule joined rows equal distinct games within season/phase; no final without report, orphan reports or pending-final qualifying captures. 274 is observed schedule inventory, not an expected league-size assertion; investigate remaining scheduled rows separately if needed, not part of this feature.

## 2. Reconciliation (Q2/Q6)

Existing service's graded report area/grade denominator (validated + not_validated + actual_neutral_or_mixed) is preserved. All scope counts below are historical/descriptive, **not same-model performance estimates**; zero unavailable or invalid grade in these four periods. Format held/eligible; distinct game counts obtained separately because games in categories overlap.

| Area | W7–10 | W11–14 | W8–11 | W12–15 |
| --- | ---: | ---: | ---: | ---: |
| Defensive Control | 167/246 | 151/254 | 161/251 | 151/272 |
| Disruption and Turnovers | 148/355 | 159/359 | 131/342 | 176/376 |
| Offensive Output | 275/459 | 251/457 | 304/457 | 233/475 |
| Scoring Efficiency | 384/671 | 375/700 | 416/669 | 368/730 |

December 20 exact counts reproduced: 3,501 claims W7–14, Defensive Control earlier 167/246 vs later 151/254; named points_allowed_per_play 130/192 vs 122/201 (51/55 distinct games), unassigned metric 37/54 vs 29/53 (51/51 games); reconstructed/observed 246/0 vs 193/61. Category W7–10 64/93 Scoring Suppression + 103/153 unassigned; W11–14 60/97 + 91/157. Metric rows sum to each category, including no category. Screenshot Offensive Output matches exactly. W8–11 all 457 reconstructed; W12–15 240 reconstructed +235 observed, so do not attribute decline to a live predictor change.

### Offensive Output: screenshot drilldown

| Stored category / attributed metric | W8–11 held/eligible (games) | W12–15 held/eligible (games) | Delta pp |
| --- | ---: | ---: | ---: |
| **Area** | 304/457 (56) | 233/475 (61) | -17.5 |
| **Offensive Rhythm** | 112/151 (56) | 68/154 (61) | -30.0 |
| ↳ First Down Rate | 57/79 (52) | 31/83 (55) | -34.8 |
| ↳ Yards Per Play | 55/72 (50) | 37/71 (49) | -24.3 |
| Passing Game / Yards Per Pass | 70/103 (55) | 57/103 (56) | -12.6 |
| Rushing Game / Yards Per Rush | 58/91 (53) | 45/100 (55) | -18.7 |
| **No assigned category** | 64/112 (56) | 63/118 (59) | -3.8 |

No assigned category itself includes named First Down Rate 13/22 → 7/17, Yards Per Pass 9/13 → 8/14, Yards Per Play 5/8 → 4/7, Yards Per Rush 4/13 → 10/21, plus no metric 33/56 → 34/59. Area grades W8–11: 304 held,134 missed,19 mixed; W12–15 233 held,200 missed,42 mixed. Category totals 112+70+58+64=304 and 151+103+91+112=457; later 68+57+45+63=233 and 154+103+100+118=475. No Team Discipline category represented; do not fabricate it. Offensive Rhythm is a diagnostic candidate (not proof of root cause/weight change).

### Scoring Efficiency (same screenshot periods)

| Stored category | W8–11 | W12–15 |
| --- | ---: | ---: |
| Drive Conversion / Third Down % | 58/103 | 51/105 |
| Red Zone Finish / Red Zone Efficiency | 60/94 | 50/103 |
| Scoring Efficiency profile / no metric | 38/53 | 31/57 |
| Scoring Production | 89/149 | 79/167 |
| ↳ Points Per Play | 52/77 | 57/90 |
| ↳ TD Rate | 37/72 | 22/77 |
| No assigned category | 171/270 | 157/298 |
| Area | 416/669 | 368/730 |

Q6 provides all nested grade totals and distinct game counts in the receipt; categories and metrics roll up exactly from these same stored claims. Q2 matches the dated UI screenshot and prior study, not a new authenticated API/UI regression run. Do not call historical game routes merely to verify this.

## 3. Stored taxonomy (Q3/Q7/Q8)

Same ten named metric keys and eleven named categories across each season/evidence inventory. Counts are coverage, not a recommendation to pool versions.

| Area | Named categories and actual assigned metric keys (current registry display label) |
| --- | --- |
| Defensive Control | Scoring Suppression → points_allowed_per_play (Points Allowed Per Play) |
| Disruption and Turnovers | Pressure → no metric; Turnover Risk → no metric; Turnovers → turnover_margin_per_game (Turnover Margin Per Game) |
| Offensive Output | Offensive Rhythm → 1st_down_rate (First Down Rate), yards_per_play (Yards Per Play); Passing Game → yards_per_pass (Yards Per Pass); Rushing Game → yards_per_rush (Yards Per Rush) |
| Scoring Efficiency | Drive Conversion → third_down_pct (Third Down %); Red Zone Finish → red_zone_efficiency (Red Zone Efficiency); Scoring Efficiency profile → no metric; Scoring Production → points_per_play (Points Per Play), td_rate (TD Rate) |

All areas also have the unassigned category bucket, including named metrics and broader rows. All ten keys resolve in the pinned current registry; `metric_label` is emitted by the extractor but not persisted in nested reports. Current labels are presentation only (e.g. payload labels can differ). No named metric seen under two different **named** categories; all named keys also appear within unassigned category for their respective area. No category remapping permitted.

| Season/evidence | Claims | No category | No metric | Named summary proxy |
| --- | ---: | ---: | ---: | ---: |
| 2023 reconstructed | 8,078 | 3,234 | 1,756 | 2,940 |
| 2024 reconstructed | 8,129 | 3,243 | 1,761 | 2,964 |
| 2025 reconstructed | 8,067 | 3,232 | 1,760 | 2,934 |
| 2026 observed | 1,421 | 568 | 309 | 518 |
| 2026 reconstructed | 5,346 | 2,152 | 1,170 | 1,949 |

Unassigned category ~40% in each cohort; named summary proxies ~36%. Do not discard or fabricate category membership. Q3 per-area groups supply complete nested inventory with validated, missed, mixed, unavailable and distinct games; zero invalid grades or duplicate claim keys. Observed 2026 area claims/games: Defensive Control 207/46, Disruption 295/47, Offense 367/47, Scoring 552/47. Reconstructed 2026 area claims/games: 783/174, 1081/177, 1401/177, 2081/177 respectively.

| 2026 claim type | Observed | Reconstructed | Stored area source | Normalized path | Attribution |
| --- | ---: | ---: | --- | --- | --- |
| category_summary | 350 | 1305 | registry | matchup_breakdown.category_summaries[#] | primary-driver proxy, category assigned |
| core_area_comparison | 173 | 665 | payload | core_area_comparison[#] | no metric/category |
| core_area_summary | 173 | 665 | payload | matchup_breakdown.core_area_summaries[#] | 168 / 644 named proxies, category null |
| game_profile | 131 | 484 | profile_map | game_profile[#] | category only |
| metric_highlight | 372 | 1405 | payload | matchup_breakdown.metric_highlights[#] | direct, category assigned |
| team_comparison_metric | 222 | 822 | registry | team_comparison[#] | direct, category null |

Source code confirms summary proxy is assigned after key generation. Direct association count 594 observed, 2227 reconstructed; proxy count 518/1949. Correlated claims are not independent predictions. Q8 independently finds zero duplicate season/game report groups, duplicate season/game/claim groups, blank categories or metrics, missing claim keys/paths, non-null source-core-area conflicts, duplicate capture IDs, multiple qualifying pre-kickoff captures per game, or stored report-payload SHA256 mismatches (raw report payload string; not recomputing canonical snapshot JSON separately).

## 4. Source identity, version and trace (Q1/Q4/Q9)

Observed 47/47 have non-null model, ruleset, capture, learning run and hash; exact match to one snapshot by game + capture + payload hash + status captured + pre-kickoff, including matching model/ruleset/learning_run. 46 use captured_v1, one historical_v1: grade version is independent of evidence origin. All 984 reconstructed rows have payload hash, builder source hash and historical_v1; original model/ruleset/capture/learning run absent. Unavailable 64 also historical_v1 and builder hash, no payload hash. Builder SHA256 `95464f59d6321ba7f0f6b39bca72dd075daed19acca511843764ba58ffcd28bf` is normalized game_service.py source hash, not an entire dependency/feature bundle nor original historical algorithm ID.

| Exact observed model version | Grading | Reports | Claims |
| --- | --- | ---: | ---: |
| sha256:620163f4702711251a85e8a21a20713b7806e9213529d392c2764ca9cd064764 | captured_v1 | 16 | 485 |
| sha256:8d342afa40633efcacb366474b9c10fbe534a4ef3d1dd1d4a57e1b13bfa8365d | captured_v1 | 1 | 32 |
| sha256:8d752dfc8b65904aee581daa1ebef354db496faf884fbb83d9b0f19078f53467 | captured_v1 | 29 | 879 |
| game_service_a048842c | historical_v1 | 1 | 25 |

All ruleset learning_lite_ll3_v1; first three learning_run gamelens_2026_observed, fourth gamelens_2026_regular_season_learning_lite_ll3_v1. Distinct identifier does not by itself prove a substantive algorithm behavior difference; preserve separation regardless. Unknown original version != current model. Historical 2023–25 are development data, not independent holdout; replay at later time not observed.

Two live claims, same category and proxy:
- `20230924_IND@BAL` reconstructed: `20230924_ind@bal|category_summary|supporting|drive_conversion|missing|bal|1|f3d2ce920d`; Scoring Efficiency / Drive Conversion / third_down_pct, source matchup_breakdown.category_summaries[0], registry, mixed, gap .011. Lineage metric_max_date 2023-09-17, ranking_as_of 2023-09-21, regular_season_to_date, selection dated inputs before game day read at replay time. SHA256 fa8d1a99b6e1cf68c30b7b149efb42beee3082c6b69219f18f8d0d1034ef3fd8. No capture or original model.
- `20261213_CHI@MIA` observed: `20261213_chi@mia|category_summary|supporting|drive_conversion|missing|chi|1|e5882d29ff`; same category, metric, path, registry; validated, gap .106. Capture capture_ee4063f6f15a142c81f6dbc0 at 17:02:01.412986 UTC vs kickoff 18:00 UTC; hash 54f1f6c6a1e47b53f897b975fd9e94f29e8ccd74a91e602709e050159dff72b0 matches report and snapshot; model 8d752… as above, captured_v1. Both keys have 'missing' metric segment despite associated metric; don't parse key for attribution.

## 5. Recommended direction (not approved implementation)

Product agent: expandable category rows within existing Claim Trends, metric detail in expansion; prominent Unassigned category plus No assigned metric, provenance, exact count, signed delta, distinct games, direct/proxy split. Breadcrumb alternative to be considered MM-2. Preserve calibration and navigation. No new dashboard.

Governance agent: **hybrid**. Start with versioned logical query/view over canonical evidence (fresh inexpensive read, no duplicate ledger); immutable research runs and results when experiment audit is justified. Not every UI refresh needs a physical research row. View logic alone cannot replay results after source changes.

| Future entity | Key / relationship |
| --- | --- |
| Report/evidence revision | environment + season + game_id + immutable report revision fingerprint; payload hash alone insufficient (grade/lineage changes), original capture ID when available |
| Claim input | report revision identity + stored claim_key; key is not model-specific or stable semantic equivalent across versions |
| Research run | opaque research_run_id; 1:N results, immutable membership/manifest; purpose, cohort, query/contract, feature/registry/mapping version, input digest and timestamp |
| Research variant | run ID + variant ID; explicitly identify model/ruleset/feature, grade/evaluator, evidence kind and reconstruction builder; no unknown-as-current |
| Research result | run ID + variant ID + dimension/group/cohort key or stable result ID; unique, foreign key to run/variant; counts, game count, uncertainty, comparison/review |
| Optional membership | run/variant + report revision + claim_key, input hash incl grades and lineage or immutable analytical source snapshot; not just payload hash; retained for exact replay |

Candidate identities must be validated before MM-3; BigQuery PK/FK declarations unenforced. Define immutable retries, orphan/version checks, explicit cross-version comparisons, chronological held-out testing, within-game correlation, separate claim vs winner outcomes. Version the analysis query and registry/feature/mapping references. Dev first; no new tables or views today. Query receipts show small scans for discovery; view serving latency/bytes and access still require MM-3 measurement. Denormalized persistent aggregates only if performance need is demonstrated.

## Review and outstanding questions

- Evidence supports meaningful incremental product without inventing taxonomy. Approve the next planning checkpoint only if satisfied.
- Do we default descriptive mixed-evidence comparison with prominently displayed composition, or observed-only as an optional research filter? Never silently mix algorithm versions for evaluation.
- Do we want the first immutable experiment to focus on Offensive Rhythm/First Down Rate, or simply build reusable view/query first? No algorithm change implied.
- Do not infer causality from the large drop: compare claim mix, source basis, model versions and later held-out sample; 47 observed games across four versions is still sparse.
- Verify full dependency/feature identity and retrospective source construction (historical builder hash is not full version proof); establish version definitions and grade/membership digest for future reuse.
- No fresh UI API regression run, per-version effect study, full retrospective leakage audit, exact snapshot canonicalization rehash or performance benchmarking of proposed view. These are limitations, not failed data-integrity checks. Scope reconciliation used schedule and report fields, and dated screenshot, not a new UI request.

Owner review subsequently completed; MM-1 approved with revised scope below. No MM-2 work initiated.


## Owner decision — MM-1 approved (December 31, 2026 ET)

Christian approved MM-1 and the revised, deliberately smaller product direction: **Group → Identify → Investigate.** The purpose is a personal football-claim diagnostic inside existing Admin Claim Health, not a research platform, issue/service board or another application to maintain.

- Group existing claims by Core Area, stored Category and stored Metric, including honest unassigned buckets.
- Identify changes using comparison counts/rates and signed percentage-point deltas; preserve distinct games and evidence composition.
- Investigate concrete contributing/missed claims and game links; distinguish direct metric claims, summary proxies and broader claims when meaningful. A decline is a descriptive signal, not proof of a model defect.
- Reuse the current Claim Trends experience, existing navigation and canonical data. Start with reusable read-only SQL; no physical research tables, run/result infrastructure, new service, scheduled anomaly detection, tracker, automatic algorithm adjustment or separate dashboard in the initial scope. Retain provenance and version identity, including the distinction between technical build identifier and meaningful algorithm revision; equivalence of recorded identifiers remains unverified.
- Christian explicitly does **not** want to manually maintain a findings file or journal. If an investigation yields a useful conclusion during collaborative work, the assistant can capture it in the existing documentation as part of that work. Lightweight automatic evidence/finding capture may be considered later if real use demonstrates value, but no manual owner-maintained Findings.md, service board, new persistence or automation is an acceptance requirement or authorized now.
- The illustrative interface shown during review was not selected/approved. MM-2 must explore the compact grouped diagnostic within the existing page and obtain owner's approval before implementation. No MM-2 design work or implementation initiated by this approval record.

This decision supersedes the earlier broad research-platform proposal for initial scope; historical query receipts and versioned research possibilities remain documented for later reference. Preserve Learning Lite, Last Meeting and existing calibration views. No cloud/database, code, Lovable or deployment changes authorized.
