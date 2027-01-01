# MM-2 — Product, design and read-only contract review

**Date:** December 31, 2026 ET  
**Status:** MM-2 approved/closed January 1, 2027 ET, conditional on documentation completion now satisfied. MM-3 is next; implementation not begun. Earlier sections retain historical proposals and outstanding questions as they existed at each review; the final decision below supersedes them.  
**Baseline:** `metric-mosaic@8c13115f6777b1870220ccdedcb3e9ccfae5248b` (verified branch head at start).  
**Scope:** product/design/contract documentation and four focused owner-run SELECTs only. No application/source changes, database objects, data mutations, Lovable contact, deployment, or production workflow changes.

## Decision summary

The product and data governance agents independently reviewed the six pinned Metric Mosaic documents, the existing Matrix spec, and relevant season API/source contracts. Our recommendation is **A — Grouped comparison table**, an incremental replacement of the redundant selected-area Grade Breakdown. The owner has not chosen a design. The previous MM-1 illustration is explicitly not approved.

Keep the mission **Group → Identify → Investigate**. Use a reusable, versioned SELECT/query module (not a database view or table) on canonical stored reports, with an opt-in additive contract on the existing admin endpoint. Drill through the existing timeline to a contributing week and then game. Defer all physical research infrastructure, findings journal, automatic capture and algorithm changes. This proposal supersedes older broader research architecture for V1, not the historical evidence.

## 1. Existing experience and protected seams

The [original Matrix spec](../learning_lite/GameLens_Admin_Metric_Matrix_Spec.md) documented the current Grade Breakdown repeating the existing area comparison and weekly trend, identifying a decline without showing its football composition. MM-1 Q2/Q6 reproduced its dated screenshot counts exactly. The original December 20 WEBP screenshots were requested from Library but pixels/text were unavailable; the December 31 illustrative designs are proposals, not the live UI. Review is grounded in the documented UX and pinned API, not a fresh authenticated visual/API regression. No Lovable access.

- Retain season totals, regular/postseason and comparison selectors, four Core Area comparison rows as selection, current weekly timeline and week/game navigation, calibration matrices, and existing admin access.
- Replace the selected-area Grade Breakdown, not the whole page; maintain grade counts in detail. No separate dashboard or navigation entry.
- Existing GET `/admin/gamelens/claim-health/season` uses `require_admin_auth`; defaults to 2026, currently rejects seasons earlier than 2026; phase + week together or game_id, not both. Season returns summaries and weeks; week returns summaries and games; game returns claims. Legacy run_id-based route untouched. Warehouse coverage back to 2023 does not authorize widening this route or UI.
- No public matchup endpoint for investigation; use existing Admin game detail and its established game navigation, especially avoiding legacy read routes with potential writes.

## 2. Verified design dataset

2026 regular season; compare Weeks 8–11 vs 12–15. Source [MM-1 discovery §2](MM1_Discovery.md), Q2/Q6 [receipts](MM1_Query_Receipts.md). Rates from exact counts, rounded one decimal; delta calculated from unrounded rates. Claims are not independent picks.

| Stored path | Earlier held / eligible (games) | Later held / eligible (games) | Earlier → later | Delta pp |
| --- | ---: | ---: | ---: | ---: |
| Offensive Output | 304/457 (56) | 233/475 (61) | 66.5% → 49.1% | -17.5 |
| Offensive Rhythm | 112/151 (56) | 68/154 (61) | 74.2% → 44.2% | -30.0 |
| ↳ First Down Rate | 57/79 (52) | 31/83 (55) | 72.2% → 37.3% | -34.8 |
| ↳ Yards Per Play | 55/72 (50) | 37/71 (49) | 76.4% → 52.1% | -24.3 |
| Rushing Game / Yards Per Rush | 58/91 (53) | 45/100 (55) | 63.7% → 45.0% | -18.7 |
| Passing Game / Yards Per Pass | 70/103 (55) | 57/103 (56) | 68.0% → 55.3% | -12.6 |
| No assigned category | 64/112 (56) | 63/118 (59) | 57.1% → 53.4% | -3.8 |

Area grade totals: earlier 304 held, 134 missed, 19 mixed, 0 unavailable; later 233 held, 200 missed, 42 mixed, 0 unavailable. Evidence: earlier 457 reconstructed/0 saved pregame; later 240 reconstructed/235 saved pregame. This is a descriptive mixed-evidence comparison, not proof of a predictor or algorithm regression. Exact parent totals reconcile; distinct games are non-additive across siblings. Neither Team Discipline nor arbitrary registry metrics can be fabricated. Approximately 40% of all stored claims lack category; that bucket can contain named direct/proxy metrics and no-metric claims, and must remain expandable. The Q6 receipt supplies nested groups; no invented weekly time series, game rows, or Offensive Rhythm direct/proxy counts.

## 3. Three compact concepts (unapproved wireframes)

All concepts keep the same page shell, period selection, area comparison and one timeline. They use the same verified dataset; differences are presentation and navigation only.

### A — Grouped comparison table (recommended)

Replace Grade Breakdown with one compact table. Default category rows collapsed, named categories ordered by signed worsening change, null category last. Expand one category inline; reveal exact child metrics; select metric to focus details and existing timeline (with return to area). Example expanded state:

| Category / Metric | W8–11 | W12–15 | Change |
| --- | ---: | ---: | ---: |
| ▾ Offensive Rhythm | 74.2% · 112/151 | 44.2% · 68/154 | -30.0 pp |
|    First Down Rate | 72.2% · 57/79 | 37.3% · 31/83 | -34.8 pp |
|    Yards Per Play | 76.4% · 55/72 | 52.1% · 37/71 | -24.3 pp |
| ▸ Rushing Game | 63.7% · 58/91 | 45.0% · 45/100 | -18.7 pp |
| ▸ Passing Game | 68.0% · 70/103 | 55.3% · 57/103 | -12.6 pp |
| ▸ No assigned category | 57.1% · 64/112 | 53.4% · 63/118 | -3.8 pp |

Best at preserving context and comparing siblings. Least new UI; compact initial state. Highlight with restrained red/green and explicit signed text, never color only. Selected child detail contains grade counts, distinct games, evidence and attribution; no duplicated chart or cards. Sort by delta, not causal contribution; unknown delta goes last among named rows.

### B — Breadcrumb explorer

`Offensive Output › Offensive Rhythm › First Down Rate` with a visible Back/area control. At area level, show four paired earlier/later horizontal bars labeled with rates **and held/eligible**. Clicking Offensive Rhythm replaces the panel with only First Down Rate (72.2→37.3%, 57/79→31/83) and Yards Per Play (76.4→52.1%, 55/72→37/71); retained timeline follows selection. Clean narrow-screen focus, but earlier sibling context requires a back action.

### C — Side-by-side focus

Left: category list with compact divergent delta bars on a common scale (Offensive Rhythm -30.0; Rushing -18.7; Passing -12.6; No assigned category -3.8 pp). Explicit selected category. Right: rate/count table for selected category's First Down Rate and Yards Per Play. One shared detail region below; timeline remains current. Fast desktop scanning but takes more horizontal space; stack on narrow screens. Adds layout complexity compared with A.

## 4. Investigation behavior (same across concepts)

1. Select period and area using existing controls. Category and metric selection are scoped stored keys, not guessed categories. Show comparisons with counts. The UI should preserve the selected range while drilling back/up.
2. Selected group shows grade totals and distinct games for each period; compact evidence mix (Saved pregame, Reconstructed, Unavailable/Unknown if appropriate); direct metric / summary association / broader claims / unknown surface as appropriate. Detail can expose exact version mix without technical noise in primary rows.
3. Existing weekly timeline temporarily focuses chosen path using verified weekly subgroup counts, with explicit label and Back to area; no second timeline. Pick a week to see existing game rows filtered to contributing games for that path; prioritize missed counts, then date/game ID deterministically. Display matching eligible/held/missed/mixed/unavailable counts and evidence marker. Optional local Missed-only toggle, not a new backend filter. V1 requires choosing a week, not a season-wide game search or text export.
4. Open existing Admin game detail with exact selected path and optional missed-only filter. Show claim text, stored grade, type/attribution and actual direction/gap **if available**, not fabricated absolute postgame metric values. An expandable Evidence details area exposes exact stored lineage and source identifiers. Provide a return link preserving scope and scroll. A category/metric absent after season/phase/range changes resets to a valid parent with clear state.

**Real claim trace example, separate from Offensive Rhythm:** Scoring Efficiency / Drive Conversion / Third Down %: 58/103 vs 51/105 (56.3% → 48.6%, -7.7 pp) in the same periods. MM-1 Q9 verified `20261213_CHI@MIA`: category_summary, validated, Saved pregame, source `matchup_breakdown.category_summaries[0]`, capture `capture_ee4063f6f15a142c81f6dbc0` at 17:02:01.412986 UTC before 18:00 UTC kickoff, captured_v1, matching source hash and exact model/ruleset. It is a named summary association, not direct. Separate retrospective control `20230924_IND@BAL` same category/metric, mixed, reconstructed, no original model/capture, historical_v1; outside current comparison and 2026+ Admin scope. The stored claim keys have a 'missing' metric token despite attributed metric, so never parse a key for category/metric. The actual chosen game list and exact subgroup evidence/attribution figures will come from MM-3 contract verification, not these examples.

Accessibility: keyboard-operable rows and disclosure controls; explicit expand/collapse and selection, signed arrow/text plus color, no hover-only meaning. On mobile stack rate/count groups and preserve hierarchy. No invented rate when one period has no eligible evidence: use dash, not 0%. True zero is positive eligible and zero validated. No rank/significance assertions on sparse cohorts; display sample sizes. Legacy payload without mosaic leaves current Grade Breakdown intact; isolated loading/error states cannot break calibration or navigation.

## 5. Minimal API proposal (not implemented)

Use existing season/week/game GET with opt-in `include=mosaic` (proposed). Without the flag retain current fields, behavior and response semantics. Same admin authorization, season/phase/week/game validation and scope; no new service, route, view, table or scheduler. One reusable read-only SQL projection, versioned alongside service logic, unnests stored graded claims, groups by stored hierarchy and relevant surface/evidence/version, then derives parent counts without multiplication. Use current schedule/status logic and existing report/snapshot contract; enforce exact lineage join before describing observed as Saved pregame, no write. Existing code hardcodes production datasets; new opt-in path must explicitly bind matching runtime datasets and schedule and fail closed rather than silently read production through dev. Confirm dev parity before testing; no broadened data sources without owner approval. Legacy behavior unchanged outside gated opt-in.

**Proposed placement and fields:**

- Season response: top-level `mosaic.contract_version = "metric_mosaic_v1"`, version dictionary (if needed for compactness), and new `weeks[].mosaic.areas[]` hierarchy keyed to each existing week. Each area contains categories, each category metrics, including explicit null buckets. Period aggregates calculated from exact integer counts across disjoint selected weeks; no extra custom-range endpoint.
- Week response: top-level `mosaic` contract metadata, `mosaic.areas[]` hierarchy for that week; each existing `games[].mosaic.areas[]` compact nested per-game grade counts/association where needed to filter and sort contributors. Return only one selected week, no one-request-per-game fan-out.
- Game response: `game.mosaic.evidence_identity` for report/source versions and lineage; extend existing `game.claims[]` with nullable stored `category_key`, `metric_key`, `metric_label`, `claim_type`, `association_kind`, `source_field_path`, `source_core_area`, `area_source`, and available claimed_team/side, actual_team/side, actual_gap, actual_gap_bucket. Preserve existing claim_id, core_area, claim_text, grade; details on demand only.
- A hierarchy node has `area` (stored core_area) or `category_key` / `metric_key` (null or exact stored string), `label`, `counts`, independently counted `distinct_games`, `evidence_counts`, `association_counts`, and compact `version_counts` keyed by exact lineage tuple/ref. Counts everywhere are JSON integers, not formatted strings. `counts = {validated, not_validated, neutral_mixed, unavailable, total, eligible, validation_rate}`; rates decimal 0–1 or null. Breakdown counts are claim counts (not game/pick counts); preserve grade splits per evidence/association where needed for investigation. Each version entry reports claim count, exact record IDs/tuple (directly or dictionary reference), and distinct games if provided; never add games across overlapping versions/siblings.
- Stored null category → No assigned category; stored null metric → No assigned metric; unknown stored strings remain exact keys with raw-label fallback. Distinguish explicit null bucket from absent/wildcard selection, and missing row in one comparison period from true 0%. Registry label is display only, not historical reclassification.
- Association: `direct_metric` if named metric and metric_highlight/team_comparison_metric; `summary_proxy` if named metric and category_summary/core_area_summary; `broader_claim` for known group/profile/no-metric surfaces; unexpected named/type combination `unknown` (visible, not silently recoded). A named team_comparison_metric remains under null category if stored that way. Count each claim once per path, no duplicated proxy facts.
- Lineage tuple: evidence, original model_version, ruleset_version, grading_version, reconstruction builder_source_sha256, and source learning_run_id where present. Exact values or null; distinguish recorded technical identifiers from algorithm revision, unknown != current. Detail identity: environment and season/game_id plus stored claim_key (existing claim_id), payload_sha256, source path, evidence, exact grading and version lineage, capture_id/time/kickoff if verified. Original observed capture strict match game+capture+payload hash, captured status, pre-kickoff, consistent original model/ruleset/learning run. Reconstructed has no original capture/model; builder hash is not full feature/dependency identity. An observed source can be historical_v1. Current unique report key (environment, season, game_id) identifies the accepted report, not an immutable version across regrading; payload hash alone is NOT grade revision identity. For future exact replay, separately approve immutable report/grade/lineage fingerprint and membership. No research run/result schema in V1.
- **Denominator:** eligible = validated + not_validated + neutral_mixed; total = eligible + unavailable. Invalid grade is error. Graded reports only as current area contract; preserve pending/unavailable game coverage separately. Sum integers before computing ratios/delta pp; no mean of percentages. Each group counts distinct games independently; only sum counts for the same path across disjoint weeks after schedule uniqueness. Claim validation is not winning-pick accuracy. Default all-evidence as today with conspicuous composition; no causal inference or same-version model evaluation.

## 6. MM-3 acceptance planning (not executed or authorized)

- Reuse existing row query and aggregate projection where feasible: one bounded query per requested scope, no N+1 or full season text. Existing season route must remain compatible; legacy pilot unchanged. Test auth before reads, invalid scope & 2026+ guard, schedule/phase identity, existing area/calibration/navigation fields and old-client fallback.
- Fixtures: exact MM1 Q2/Q6 Offensive Output and Defensive Control, 11 categories/10 metrics inventory context, absent/unknown nulls, one-window-only metric, zero eligible vs true zero, invalid grades, duplicate game/claim/snapshot linkage, no category named direct metrics, proxy with 'missing' claim key token, mixed evidence/version, observed historical_v1 vs captured_v1, unknown original version, pending/unavailable, nonadditive distinct games; verify children independently sum to parent grade totals.
- Dev parity and fully qualified table binding must be confirmed first; don't modify canonical reports, frozen snapshots, grading, schedule, pregame or Last Meeting. No changes to normal production route without approved release.
- Proposed practical budget (not measured): aim for one read query per opted-in scope, never more than two bounded SELECTs, no N+1 or season claim text. Incremental JSON <= 512 KiB season / 128 KiB week / 32 KiB game, incremental query bytes <= 50 MB processed and <= 60 MB displayed billed; compare actual bytes/cost and warm p50/p95 latency to paired unchanged endpoint; seek review if warm p95 adds >2 seconds. Q6 processed 1.86 MB, displayed 20 MB billed, 1s; Q4 443.58 KB/20 MB/204 ms. Measure actual with 5–10 representative warm dev season/week/game requests and record cold separately; adjust only with evidence and owner consent. No materialization until a demonstrated need.
- MM-1 did not run fresh authenticated API regressions, exact snapshot canonicalization rehash, complete feature/dependency version or leakage audit. These remain limitations; no claims of new tests passing in MM-2.

## 7. Owner review — STOP

Requested decisions:
1. **Visual direction:** A (recommended; expandable table), B (breadcrumb), C (split focus) or revision. No design has been approved.
2. **Investigation:** Keep selected subgroup → existing weekly timeline → week → contributing games → claims? This is the smallest useful drilldown; no custom range game list in V1.
3. **Default evidence:** all evidence (as current) with visible mix and version details, no default observed-only filtering. No extra filter requested for V1.
4. Confirm minimal opt-in GET/query contract and proposed performance guardrail. Exact contract field names proposed above; no changes until approval.

Defer broad research experiments, physical objects, automatic findings or new features. If the owner prefers different visual details (spacing, accents, selection, ordering), revise this checkpoint rather than start MM-3. The approval and authorization to begin MM-3 must be explicit.

**Agents:** Product design recommended A to preserve parent context and simplify mobile; governance recommended opt-in additive query-only contract and scope-based drilldown, exact identity and independent denominators. Both reviews are advisory; no source, data, Lovable, operational or implementation actions performed.


## 8. Owner-directed hybrid refinement — January 1, 2027 ET (review only)

Christian prefers the expandable hierarchy from A and compact paired comparison bars from B, with responsive investigation placement: **desktop: persistent right-side detail pane adjacent to the selected category/metric; mobile: inline detail immediately below the table**. The desktop pane must show the selected Core Area → Category → Metric breadcrumb, retain comparison periods and selection when expanding/collapsing, and avoid forcing the owner to scroll away from the comparison (working-context loss). Keep the existing weekly timeline and navigation; do not invent week-by-week values. This is a refinement for visual review, not approval to implement MM-3 or a final breakpoint decision.

- Show actual held/eligible counts beside rates for both equal-duration comparison periods; use the same existing eligible definition, same season/phase/path and comparable four-week windows in this example. Never equalize by throwing away or manufacturing claims; display sample-size differences. If the owner means matched game/evidence/claim-surface samples rather than similar window lengths and denominators, clarify before deciding on a separate research comparison; do not assume that is requested. Keep distinct games as independent contextual counts, not the denominator of claim validation.
- For the signed percentage-point change column, use a theme-compatible sequential red intensity for declines, normalized within visible siblings at each hierarchy level (area siblings, category siblings within one area, metrics within one category), with strongest negative delta darkest. Positive deltas use an analogous green ramp; zero/missing are neutral/distinct. Retain signed pp values and no color-only meaning; color intensity is a relative visual scan cue, not statistical significance, causal attribution or absolute comparability between levels. With sparse samples, display denominators and avoid labeling a subgroup a confirmed issue. Actual theme colors/accessibility/breakpoint need verification during later frontend planning. In the verified example Offensive Rhythm (-30.0 pp) is darkest among named Offensive Output categories; First Down Rate (-34.8 pp) is darkest within Offensive Rhythm, then Yards Per Play (-24.3 pp).
- Omit the standalone Area evidence composition strip from this design walkthrough. Retain all evidence source, version and attribution counts in the contract and individual investigation details. Decide later whether a compact on-demand cue is necessary to prevent misinterpretation; no mixed-evidence comparison as same-model performance. The owner may request a visible summary later if needed.
- Explain/rename “No assigned category”: it is the stored null category bucket, **not a football fundamental and not a missing metric**. Source surfaces such as team_comparison_metric may store area + metric without category; core_area_summary may have a named proxy without category, and broader group claims can have neither. Recommend a separated row labeled “Uncategorized claims” with short explanation, still expandable to stored named metrics and “No assigned metric”. Do not move the uncategorized First Down Rate rows into Offensive Rhythm or double count them. Verified W8–11→W12–15 group is 64/112→63/118, with First Down Rate 13/22→7/17, Yards Per Pass 9/13→8/14, Yards Per Play 5/8→4/7, Yards Per Rush 4/13→10/21, and no metric 33/56→34/59. This is expected stored attribution, not evidence of corrupt data; preserve exact rollup.

**Review still open:** visual hybrid refined, denominator intent and final evidentiary cue are discussion items. No code, data objects, Lovable contact, deployment or MM-3 authorization. The prior concept alternatives remain historical planning evidence.


## 9. Metric map and matchup-profile refinement — January 1, 2027 ET (review only)

Christian wants a visible metric map across available stored associations, not a hidden uncategorized message, and wants to count uncategorized metric-associated claims. Preserve category/metric drilldown and introduce a compact **By category | By metric** toggle within the same selected-area diagnostic; no new dashboard. The metric map groups by area + exact stored metric across all category buckets including null, with a final explicit No assigned metric row. Selecting a metric shows its contributing category/uncategorized associations (plus direct vs summary attribution on demand) and the same week → game → claim path. Distinguish this from a full registry inventory: absence of a stored claim is not zero performance; an unrepresented registry metric may be shown as no eligible claim only after an explicit coverage design decision. No category remapping or duplication; category and metric views are alternative projections of the same canonical claims, not additive totals across views.

### Reconciled illustrative metric map from MM-1 Q6

2026 regular season, Offensive Output, W8–11 vs W12–15. Combined named-category and uncategorized stored associations; all counts are summed from verified disjoint category buckets. Rates and pp changes calculated from raw counts; no newly executed warehouse queries.

| Stored metric | Earlier held/eligible | Later held/eligible | Change pp |
| --- | ---: | ---: | ---: |
| First Down Rate | 70/101 (69.3%) | 38/100 (38.0%) | -31.3 |
| Yards Per Play | 60/80 (75.0%) | 41/78 (52.6%) | -22.4 |
| Yards Per Rush | 62/104 (59.6%) | 55/121 (45.5%) | -14.2 |
| Yards Per Pass | 79/116 (68.1%) | 65/117 (55.6%) | -12.5 |
| No assigned metric | 33/56 (58.9%) | 34/59 (57.6%) | -1.3 |
| **Area total** | **304/457 (66.5%)** | **233/475 (49.1%)** | **-17.5** |

First Down Rate drilldown: Offensive Rhythm association 57/79 (72.2%) → 31/83 (37.3%), -34.8 pp; uncategorized association 13/22 (59.1%) → 7/17 (41.2%), -17.9 pp. Owner correctly noticed the uncategorized association had a higher later rate and a smaller decline; it had a lower earlier rate and materially fewer claims. This is descriptive, with differing surfaces, sample sizes and evidence mix; not proof that uncategorized claims are intrinsically or statistically better. Count all stored associations and investigate differences, not infer category membership from the metric name. Distinct games across category buckets overlap; they cannot be derived by summing the existing distinct-game counts. Proposed contract refinement: for the metric-first view derive exact area+metric integer counts (can roll up the disjoint category counts) and independently deduplicated distinct game counts at that grain from the same per-game canonical projection; retain evidence, attribution and exact version counts. No extra service, materialization or duplicate ledger.

### Matchup profile analysis — explicit open product decision

Christian specifically wants Strong Profile and other matchup profile contexts not forgotten. Preserve it as a named next analytical dimension: **By category / By metric × selected matchup profile cohort**. Stored report profile_type/profile_strength fields exist; exact label semantics, coverage, reconstructed/observed comparability and minimum sample sizes must be verified before promising profile filters. Recommend all profiles default, and an optional profile-strength cohort selector (e.g., Strong Profile only if verified) as the next bounded extension after the core diagnostic; apply the same cohort to both periods and all hierarchy/metric/game summaries, show counts/null bucket, and avoid recomputing winner-pick accuracy from claim rates. No combinatorial filter builder. Owner may choose to include this explicitly in the V1 scope after a focused feasibility review; do not silently omit it or expand MM-3 without approval. No additional infrastructure is proposed. No sample profile rates or labels invented.

MM-2 remains open; no implementation or release authorization. The new map proposal and profile cohort decision are recorded for owner review.


## 10. Profile and Matchup Read as explicit analytical dimensions — January 1, 2027 ET (owner-requested refinement)

Christian uses matchup profile frequently and wants it explicitly represented in Metric Mosaic, including the exact Matchup Read (e.g., Clear Lean / Medium Outcome Confidence) for future model tuning. Do not conflate the category/metric hierarchy with matchup-level context. **Profile and Matchup Read are first-class analytical requirements in the design; final initial-release UI/filter breadth remains an owner decision at MM-2, not an implicit deferral or implementation approval.** Preserve the underlying fields in the read-only contract and validate availability before exposing filters. Default All profiles/All confidence; one or two bounded cohort selectors, not a research platform or filter builder. Keep the current Core Area/Category/Metric and metric map, with each comparison, timeline and contributing game scoped consistently to the selected matchup cohort.

### Existing source contract verified by pinned source inspection (no new live warehouse checks)

| Dimension | Existing source / persisted fields | Purpose |
| --- | --- | --- |
| Structural profile type | `claim_health_games.profile_type`; payload `matchup_lean.profile_type` | Underlying matchup shape: confirmed_edge, coin_flip_profile, split_profile, conflicting_profile, mixed_profile, no_clear_edge in current code. Preserve raw key, do not reclassify history. |
| User-facing profile strength | `claim_health_games.profile_strength`; payload `matchup_lean.profile_strength.{code,label,summary}` | How clean/strong the matchup shape looks, independent of outcome confidence. |
| Outcome confidence | `claim_health_games.outcome_confidence`; payload `matchup_lean.outcome_confidence.{code,label,summary}` | How much to trust the lean as a winner/outcome read. The current code may calibrate/downgrade this relative to raw signal confidence. |
| Matchup Read / combined label | `payload_json` contains `matchup_lean.matchup_label` when emitted; extractor emits `matchup_label` but report schema does not persist it as a standalone column | Current builder formats e.g. Clear Lean / Medium Outcome Confidence. Prefer original stored payload exact label and separate components; if unavailable use explicitly labeled derived display from verified stored components, not today's regenerated model. Preserve null/unknown. No new table/field necessary solely to concatenate labels. |
| Raw signal / guardrails | Payload `matchup_lean.raw_signal_confidence`, legacy `confidence`, confidence context/calibration/guardrails/cautions where present; report stores `core_gap` and `signal_gap` | Retain source provenance for future calibration studies. Never substitute raw signal confidence for calibrated/user-facing confidence without flagging fallback. |
| Outcome | `predicted_team`, `model_result`, final scores/actual winner, evidence and grade lineage | Analyze decided-game accuracy separately from claim validation; No Pick/tie/pending/unavailable excluded from decided-pick denominator, count separately. |

References: [report.py](../../ops/claim_health/report.py) constructs report and schema; [extractor](../../agg/gamelens_training/build_claim_training_examples.py) extract_payload_context emits raw profile and outcome codes/labels and matchup_label; [game_service.py](../../services/game_service.py) build_profile_strength_labels explicitly separates strength from confidence and formats display_label; [existing season API](../../services/admin_claim_health_season.py) already exposes profile_type, profile_strength_label, outcome_confidence_label at game level. The season API has a legacy fallback to raw confidence when newer fields are absent; preserve fallback provenance, do not assume semantic equivalence. Source inspection proves intended fields, not completeness/label coverage across historical reports or models. MM-1 did not inventory these cohorts. No new live SELECTs or schema changes made here.

Current builder's profile-strength labels (not a claim that all appear in historical data):
- **Strong Profile** — clean support across multiple matchup layers.
- **Clear Lean** — identifiable edge without an overwhelming profile.
- **Thin Edge** — lean exists but overall matchup is close.
- **Mixed Profile** — support exists; area signals split or conflict.
- **Lean With Context** — lean exists, supporting context not fully settled.
- **No Clear Edge** — no clean matchup lean.

Outcome confidence: **High, Medium, Low** in the current normal taxonomy, with explicit unknown/legacy fallback where necessary. High/Medium/Low are labels, not calibrated win probabilities. A Strong Profile can still have Medium Outcome Confidence; the product must retain both axes. Example cohort: Clear Lean × Medium Outcome Confidence. Exact case-sensitive source keys/labels, code availability, completeness, historical taxonomy differences, counts, distinct games, evidence and version stratification need focused read-only verification before MM-3 implementation decisions. Keep historical reconstructed outcomes separate from verified saved-pregame for model evaluation. Match same cohort definition in both periods; no silently pooled versions or deduplicating correlated claims to fabricate independent observations.

Future tuning examples: compare First Down Rate claim validation for Strong Profile vs Clear Lean holding confidence/cohort fixed; compare actual decided-pick accuracy for Clear Lean / Medium vs Strong Profile / Medium; investigate guardrail/calibration effects across versions. These are hypotheses, not automatic changes. Use chronological later observed held-out games, pre-kickoff features only, versioned sources, coverage and game-clustered uncertainty; avoid leakage, causal claims from descriptive changes, and using claim validation as winner accuracy. No automatic model adjustment, persistence objects, new service, scheduler or write; existing raw report evidence is sufficient to begin assessing availability.

**MM-2 review still open.** Explicit next decision: confirm profile/read cohort coverage and label semantics as a bounded planning/verification task, then decide whether the profile-strength and confidence selectors ship with the initial Metric Mosaic or in an immediately following increment. No implementation authorization implied.


## 11. Weekly Matchup Read outcome performance — January 1, 2027 ET (owner priority)

Christian clarified the use case: he frequently reviews matchups that share the same paired Matchup Read (e.g., Clear Lean / Medium Outcome Confidence) and wants to see how that exact cohort performed on actual completed games in a selected prior week, e.g., Week 15, as well as longer-term trends. This is a **model outcome/calibration diagnostic**, not a claim-grading percentage or a betting return/prediction guarantee. Treat this as a prioritized initial-product requirement for review, rather than an unspecified future research idea. No wagering functionality, strategy recommendations, odds feed, new service or persistence is proposed.

- Keep exact stored profile strength + calibrated outcome confidence as separate cohort keys, original combined display label when available, exact source profile type, raw vs calibrated confidence distinction, model/ruleset/grade version and evidence. Unknown components get an explicit unknown bucket; do not regenerate historical Matchup Reads using current labels. Split original saved pregame vs reconstructed evidence for evaluation; make the basis available in details and default to verified original pregame for contemporaneous performance claims when available.
- Use one game = one observation, keyed by environment/season/game_id. For a selected season/phase/week, show Matchup Read, number of matching games, completed decided picks, correct, incorrect, No Pick, tie/no decision, pending/unavailable, and correct / (correct + incorrect) with numerator and denominator; null if no decided picks. Never average weekly percentages across weeks: sum correct and decided then divide. Show sample size and scope explicitly. A final-but-ungraded/pending game must not be silently counted incorrect or included in decided denominator until source is verified; preserve existing coverage semantics. No Pick/tie aren't misses. Winner accuracy and claim-validation rates remain independent; one game can contribute many claims but only one pick outcome.
- Proposed presentation: use the existing calibration and week controls rather than duplicate calibration. Within existing Claim Health, provide a compact Matchup Read performance table or equivalent extension of an existing calibration view (first inspect actual current report/layout at the next review). Select a row such as Clear Lean / Medium, observe weekly outcome counts and trend, inspect contributing game list and optionally apply that cohort to Metric Mosaic's category/metric map. All profiles/confidences default for claim diagnostic unless user selects a cohort. No additional dashboard or per-game fan-out; use existing report fields and read-only projection/aggregate. Existing calibration reports must remain intact. Preserve desktop right panel and mobile inline detail if the selected Matchup Read is explored through Metric Mosaic.
- Illustrative display only: if five decided games share Clear Lean / Medium and four are correct, show 4 correct / 5 decided = 80%, 1 incorrect. This is not actual Week 15 evidence, not an estimate of future success or the probability of a multi-game outcome. Small cohorts and outcome/evidence mix must be conspicuous; no invented actual performance values.
- Next bounded read-only evidence check prior to closing MM-2: quantify actual 2026 regular-season Week 15 paired-label combinations and match counts, correct/incorrect/no-pick/tie/pending/unavailable; then verify completeness/coverage across stored 2023–26 cohorts by season/phase/week, evidence source and exact version, including original payload label vs component/fallback consistency, uniqueness and consistency with current calibration totals. Compare original saved-pregame only versus reconstructed separately. Record receipts only if real reads succeed; do not repeat unrelated MM-1 discovery. Legacy field availability, actual taxonomy and dev/production environment guard remain unverified until inspection. No data schema or implementation changes authorized.

MM-2 remains open; Christian's example clarifies display and analytical requirements but does not authorize MM-3. Confirm final placement, contract and release scope with owner after focused evidence check. Preserve existing production workflows.


## 12. Focused Matchup Read evidence — January 1, 2027 ET

[MM2_Matchup_Read_Verification.md](MM2_Matchup_Read_Verification.md) records all four owner-run SELECTs and actual results: 1,032 graded reports, zero null queried profile/read fields, zero label mismatches, 48 observed graded games with zero Q4 capture/model-match errors, 2026 Week 15 and season-to-date outcome counts with separate evidence cohorts. The design is feasible from existing stored fields. Recommend including profile/Matchup Read and weekly game-outcome performance with the initial metric map/categories, using existing calibration/navigation and a query-only additive contract. No new database column or objects necessary; retain version/provenance. Full historical per-week/version calibration regression and final placement/contract testing are later approved work. Explicit owner approval to close MM-2 and authorize MM-3 remains outstanding.


## 13. Final owner approval — January 1, 2027 ET

Christian stated he is comfortable moving forward provided the documentation includes needed tables, updated architecture and future uses. These conditions are satisfied by the final [Architecture](Architecture.md) (three existing production/dev tables, identity, query/data contract, budget and scope), [Data Governance](Data_Governance.md), [Future Uses & Research Wishlist](Future_Uses.md), [verified Matchup Read evidence](MM2_Matchup_Read_Verification.md), and updated Sprint/README. **MM-2 approved and closed.** Adopt responsive A+B hybrid with desktop right-side detail/mobile inline, category hierarchy and metric map, relative sibling-level red/green change intensity and exact counts, explicit uncategorized bucket, profile strength and outcome confidence cohorts and weekly/season-to-date Matchup Read winner-outcome performance. Existing comparisons, timeline, navigation and calibration intact. Claim validation and game-level outcomes independent; exact version/provenance kept, evidence strip omitted from primary layout but available when needed; original saved-pregame outcome cohorts separate from reconstructed. No new table, view, schema column, service, automation, scheduler or persistence in initial release. Future automated analysis/model research and optional result tables are wishlist items with separate approval, not sprint gates. MM-3 is the next bounded backend checkpoint; no implementation, dev deployment, frontend, Lovable, data writes or production actions in this documentation closeout. Recheck source and environment, validate contract/tests and stop for review before frontend/deployment.


## 14. Owner-approved architecture refinement — January 1, 2027 ET

Christian accepted evaluating a single versioned logical view as a future-algorithm-friendly analytical interface over existing data, while retaining direct queries as baseline/fallback. See [Architecture](Architecture.md#owner-approved-refinement--optional-versioned-logical-view-january-1-2027-et). This narrowly modifies no-view evaluation wording, not the approved product or no-new-physical-tables boundary. MM-3 starts with direct inline projection and equivalence/cost tests; seek narrow approval before dev-only DDL if justified, separate production approval. No view or other object created, no code, DB writes, Lovable or deployment in this turn. MM-2 remains closed.
