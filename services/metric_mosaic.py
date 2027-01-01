"""Opt-in Metric Mosaic aggregation over the versioned, read-only evidence SQL.

The Admin season endpoint keeps its existing response and authorization. The
research view is deliberately not a dependency of this serving path.
"""
from collections import Counter, defaultdict
from pathlib import Path

from google.cloud import bigquery

from analytics.metric_registry import get_metric_config
from runtime_config import DEFAULT_PROJECT_ID, gamelens_table


CONTRACT_VERSION = "metric_mosaic_v1"
UNKNOWN_COHORT = "__unknown__"
QUERY_PATH = Path(__file__).resolve().parents[1] / "queries" / "metric_mosaic_evidence_v1.sql"
GRADES = {
    "validated": "validated", "not_validated": "not_validated",
    "actual_neutral_or_mixed": "neutral_mixed", "unavailable": "unavailable",
}
ASSOCIATIONS = {
    "direct_metric": "direct_metric", "summary_proxy": "summary_proxy",
    "no_metric": "broader_claim", "other_metric_association": "unknown",
}
OUTCOMES = ("correct", "incorrect", "no_pick", "no_decision", "pending", "unavailable", "unknown")
VERSION_FIELDS = ("evidence", "model_version", "ruleset_version", "grading_version",
                  "builder_source_sha256", "learning_run_id")


def approved_tables(runtime):
    """Only the approved project/environment pair may supply table identifiers."""
    if runtime.project_id != DEFAULT_PROJECT_ID or runtime.environment not in {"dev", "production"}:
        raise ValueError("Unapproved Metric Mosaic runtime")
    expected_league = "League_dev" if runtime.environment == "dev" else "League"
    if runtime.league_dataset != expected_league:
        raise ValueError("Unapproved Metric Mosaic schedule dataset")
    return {
        "REPORTS": gamelens_table(runtime.project_id, runtime.environment, "claim_health_games"),
        "SNAPSHOTS": gamelens_table(runtime.project_id, runtime.environment, "pregame_snapshots"),
        "SCHEDULE": runtime.league_table("schedule"),
    }


def read_mosaic_rows(season, phase, week, game_id, runtime):
    query = QUERY_PATH.read_text(encoding="utf-8")
    for key, table in approved_tables(runtime).items():
        query = query.replace("{{" + key + "}}", table)
    projection = "*" if game_id is not None else "* EXCEPT(detail_lineage_json,claim_details)"
    query += f"\nSELECT {projection} FROM mosaic_evidence ORDER BY game_date, game_id"
    params = [bigquery.ScalarQueryParameter(name, "STRING", value) for name, value in (
        ("season", season), ("phase", phase), ("week", week), ("game_id", game_id),
    )]
    client = bigquery.Client(project=runtime.project_id, location="US")
    config = bigquery.QueryJobConfig(query_parameters=params)
    rows = [dict(row) for row in client.query(query, job_config=config).result()]
    if game_id is None:
        for row in rows:
            row.update(claim_details=[], detail_lineage_json=None)
    return rows


def _rate(n, d):
    return n / d if d else None


def _counts(counts):
    result = {key: counts.get(key, 0) for key in GRADES.values()}
    total = sum(result.values())
    eligible = total - result["unavailable"]
    return dict(result, total=total, eligible=eligible,
                validation_rate=_rate(result["validated"], eligible))


def _metric_label(key):
    if key is None:
        return "No assigned metric"
    try:
        return get_metric_config(key)["label"]
    except KeyError:
        return key


def _key_sort(value):
    return value is None, value or ""


def _grade_totals(groups):
    totals = Counter()
    for group in groups:
        n = group["claim_count"]
        if group["validation_result"] not in GRADES or not isinstance(n, int) or isinstance(n, bool) or n <= 0:
            raise ValueError("Invalid stored claim grade/count")
        totals[(group["core_area"], group["validation_result"])] += n
    return totals


def _stored_key(value):
    return value if (value or '').strip() else None


def _bucket_totals(groups):
    totals = Counter()
    for group in groups:
        key = tuple(group[k] for k in ('core_area', 'category_key', 'metric_key', 'association', 'validation_result'))
        totals[key] += group['claim_count']
    return totals


def _validated_rows(legacy_rows, mosaic_rows, *, game_id, season):
    legacy = {r["game_id"]: r for r in legacy_rows if r["stored_status"] == "graded"}
    accepted = {}
    for row in mosaic_rows:
        key = row["game_id"]
        if key in accepted or row["identity_count"] != 1 or row["lineage_ok"] is not True:
            raise ValueError("Conflicting Metric Mosaic game identity or lineage")
        if (row["season"] != season or (game_id is not None and key != game_id)
                or row["stored_status"] != "graded" or row["evidence"] not in {"observed", "reconstructed"}
                or row["game_status"] not in {"final", "final/ot"} or key not in legacy):
            raise ValueError("Metric Mosaic evidence outside accepted report scope")
        old = legacy[key]
        if any(row[field] != old[field] for field in ("evidence", "season_phase", "week_label", "game_status")):
            raise ValueError("Metric Mosaic report context does not match legacy scope")
        if (row["model_result"] != ((old["model_result"] or "").strip().lower() or None)
                or row["predicted_team"] != old["picked_team"]
                or row["actual_winner"] != old["actual_winner"]
                or row["final_away_total"] != old["away_score"]
                or row["final_home_total"] != old["home_score"]):
            raise ValueError("Metric Mosaic outcome context changed during reads")
        if row["evidence"] == "observed" and not all(row[key] for key in (
                "capture_id", "payload_sha256", "model_version", "ruleset_version", "learning_run_id",
                "captured_at", "scheduled_kickoff")):
            raise ValueError("Missing verified observed source identity")
        for stored, legacy_label in (("profile_strength", "profile_strength_label"),
                                     ("outcome_confidence", "outcome_confidence_label")):
            if row[stored] is not None and row[stored] != old[legacy_label]:
                raise ValueError("Metric Mosaic profile context changed during reads")
        groups = row["grade_groups"]
        if _grade_totals(groups) != _grade_totals(old["grade_groups"]):
            raise ValueError("Metric Mosaic and legacy grade counts differ")
        if any(g["association"] not in ASSOCIATIONS for g in groups):
            raise ValueError("Unknown Metric Mosaic association code")
        if game_id is not None:
            details = row["claim_details"]
            keys = [d["claim_key"] for d in details]
            old_claims = {d["claim_id"]: d for d in old["claim_details"]}
            if (not all(keys) or len(keys) != len(set(keys))
                    or len(old_claims) != len(old["claim_details"]) or set(keys) != set(old_claims)
                    or _bucket_totals([dict(core_area=d["core_area"],
                                            category_key=_stored_key(d["category"]),
                                            metric_key=_stored_key(d["metric"]), association=d["association"],
                                            validation_result=d["validation_result"], claim_count=1)
                                       for d in details]) != _bucket_totals(groups)
                    or any(any(d[field] != old_claims[d["claim_key"]][field]
                               for field in ("core_area", "claim_text", "validation_result")) for d in details)
                    or any(not d["source_field_path"] or d["association"] not in ASSOCIATIONS for d in details)):
                raise ValueError("Metric Mosaic claim detail identity or grade mismatch")
        elif row["claim_details"] or row["detail_lineage_json"] is not None:
            raise ValueError("Metric Mosaic detail leaked outside game scope")
        accepted[key] = row
    if set(accepted) != set(legacy):
        raise ValueError("Metric Mosaic graded report coverage differs from legacy")
    return accepted


def _outcome(row):
    # Do not infer an original result from picked_team or from a snapshot fallback.
    return {"correct": "correct", "incorrect": "incorrect", "no pick": "no_pick",
            "no decision": "no_decision"}.get(row["model_result"], "unknown")


def _version_tuple(row):
    return tuple(row[key] for key in VERSION_FIELDS)


def _contexts(legacy_rows, accepted):
    tuples = sorted({_version_tuple(r) for r in accepted.values()},
                    key=lambda t: tuple(_key_sort(v) for v in t))
    refs = {t: "v" + str(i + 1) for i, t in enumerate(tuples)}
    versions = {ref: dict(zip(VERSION_FIELDS, t)) for t, ref in refs.items()}
    contexts = []
    for legacy in legacy_rows:
        row = accepted.get(legacy["game_id"])
        if row is not None:
            contexts.append(dict(
                game_id=row["game_id"], phase=row["season_phase"], week=row["week_label"],
                evidence=row["evidence"], profile=row["profile_strength"],
                confidence=row["outcome_confidence"], label=row["matchup_label"],
                outcome=_outcome(row), version_ref=refs[_version_tuple(row)],
                groups=row["grade_groups"],
            ))
        else:
            # Pending/unavailable coverage remains visible, but legacy fallback
            # confidence is not an exact persisted graded cohort.
            unavailable = (legacy["game_status"] in {"final", "final/ot"}
                           and legacy["evidence"] == "unavailable")
            contexts.append(dict(
                game_id=legacy["game_id"], phase=legacy["season_phase"], week=legacy["week_label"],
                evidence="unavailable" if unavailable else "unknown",
                profile=None, confidence=None, label=None,
                outcome="unavailable" if unavailable else "pending", version_ref=None, groups=[],
            ))
    return contexts, versions


def _matches(ctx, profile, confidence):
    def matches(value, selected):
        return selected is None or (value is None if selected == UNKNOWN_COHORT else value == selected)
    return matches(ctx["profile"], profile) and matches(ctx["confidence"], confidence)


def _node():
    return {"grades": Counter(), "games": set(), "evidence": Counter(),
            "association": Counter(), "versions": Counter()}


def _add(node, ctx, group):
    n = group["claim_count"]
    node["grades"][GRADES[group["validation_result"]]] += n
    node["games"].add(ctx["game_id"])
    node["evidence"][ctx["evidence"]] += n
    node["association"][ASSOCIATIONS[group["association"]]] += n
    if ctx["version_ref"] is not None:
        node["versions"][ctx["version_ref"]] += n


def _render(node):
    return dict(counts=_counts(node["grades"]), distinct_games=len(node["games"]),
                association_counts=dict(node["association"]),
                evidence_counts=dict(node["evidence"]), version_counts=dict(node["versions"]))


def _hierarchies(contexts):
    areas, categories, leaves, maps = {}, {}, {}, {}
    for ctx in contexts:
        for group in ctx["groups"]:
            area, category, metric = (group[key] for key in ("core_area", "category_key", "metric_key"))
            for bucket, key in ((areas, area), (categories, (area, category)),
                                (leaves, (area, category, metric)), (maps, (area, metric))):
                node = bucket.setdefault(key, _node())
                _add(node, ctx, group)

    def metric_node(key, node):
        kind = dict(metric_key=key, label=_metric_label(key))
        return dict(kind, **_render(node))

    output, metric_map = [], []
    for area in sorted(areas, key=_key_sort):
        category_nodes = []
        for _, cat in sorted((k for k in categories if k[0] == area), key=lambda k: _key_sort(k[1])):
            metrics = [metric_node(k[2], leaves[k]) for k in sorted(
                (k for k in leaves if k[:2] == (area, cat)), key=lambda k: _key_sort(k[2]))]
            category_nodes.append(dict(category_key=cat, label=cat or "No assigned category",
                                       metrics=metrics, **_render(categories[area, cat])))
        output.append(dict(area=area, label=area, categories=category_nodes,
                           **_render(areas[area])))
        metric_map.append(dict(area=area, label=area, metrics=[
            metric_node(k[1], maps[k]) for k in sorted(
                (k for k in maps if k[0] == area), key=lambda k: _key_sort(k[1]))],
            **_render(areas[area])))
    return dict(areas=output, metric_map=metric_map)


def _game_contributions(ctx):
    """One sparse grade/association leaf per stored path, only for a single game.

    Area/category totals and the alternative map are exact sums of these leaves.
    Omit redundant labels, ratios, distinct game counts and repeated parent/map
    facts; the week hierarchy supplies display labels, and game identity/evidence
    and version are at the enclosing game node. Missing grade keys mean zero.
    """
    areas = defaultdict(lambda: defaultdict(lambda: defaultdict(
        lambda: {"counts": Counter(), "association_counts": Counter()})))
    for group in ctx["groups"]:
        leaf = areas[group["core_area"]][group["category_key"]][group["metric_key"]]
        n = group["claim_count"]
        leaf["counts"][GRADES[group["validation_result"]]] += n
        leaf["association_counts"][ASSOCIATIONS[group["association"]]] += n
    return [
        {"area": area, "categories": [
            {"category_key": category, "metrics": [
                {"metric_key": metric, "counts": dict(leaf["counts"]),
                 "association_counts": dict(leaf["association_counts"])}
                for metric, leaf in sorted(metrics.items(), key=lambda item: _key_sort(item[0]))
            ]}
            for category, metrics in sorted(categories.items(), key=lambda item: _key_sort(item[0]))
        ]}
        for area, categories in sorted(areas.items(), key=lambda item: _key_sort(item[0]))
    ]


def _pick_counts(counts):
    result = {key: counts.get(key, 0) for key in OUTCOMES}
    decided = result["correct"] + result["incorrect"]
    return dict(result, games=sum(result.values()), decided=decided,
                accuracy=_rate(result["correct"], decided))


def _matchup_reads(contexts):
    groups = defaultdict(Counter)
    versions = defaultdict(lambda: defaultdict(Counter))
    for ctx in contexts:
        key = (ctx["evidence"], ctx["profile"], ctx["confidence"], ctx["label"])
        groups[key][ctx["outcome"]] += 1
        if ctx["version_ref"] is not None:
            versions[key][ctx["version_ref"]][ctx["outcome"]] += 1
    return [
        dict(evidence=key[0], profile_strength=key[1], outcome_confidence=key[2],
             matchup_label=key[3], **_pick_counts(groups[key]),
             version_counts={ref: _pick_counts(counts) for ref, counts in sorted(versions[key].items())})
        for key in sorted(groups, key=lambda k: tuple(_key_sort(v) for v in k))
    ]


def _available_cohorts(contexts):
    groups = defaultdict(Counter)
    for ctx in contexts:
        groups[ctx["profile"], ctx["confidence"], ctx["label"]][ctx["evidence"]] += 1
    return [dict(profile_strength=k[0], outcome_confidence=k[1], matchup_label=k[2],
                 profile_filter_value=k[0] if k[0] is not None else UNKNOWN_COHORT,
                 confidence_filter_value=k[1] if k[1] is not None else UNKNOWN_COHORT,
                 games=sum(groups[k].values()), evidence_counts=dict(groups[k]))
            for k in sorted(groups, key=lambda k: tuple(_key_sort(v) for v in k))]


def _scope(contexts):
    return dict(_hierarchies(contexts), matchup_reads=_matchup_reads(contexts))


def _detail_identity(row, runtime):
    if row is None:
        return None
    result = {key: row[key] for key in (*VERSION_FIELDS, "season", "game_id", "payload_sha256",
                                       "capture_id", "profile_type", "profile_strength",
                                       "outcome_confidence", "raw_confidence", "matchup_label")}
    for key in ("captured_at", "scheduled_kickoff"):
        result[key] = row[key].isoformat() if row[key] is not None else None
    return dict(result, environment=runtime.environment, lineage_ok=row["lineage_ok"],
                lineage_json=row["detail_lineage_json"])


def _augment_details(game, row):
    if row is None:
        return
    indexed = {claim["claim_key"]: claim for claim in row["claim_details"]}
    for claim in game["claims"]:
        detail = indexed[claim["claim_id"]]
        claim.update({
            "category_key": detail["category"] if (detail["category"] or "").strip() else None,
            "metric_key": detail["metric"] if (detail["metric"] or "").strip() else None,
            "metric_label": _metric_label(detail["metric"]) if (detail["metric"] or "").strip() else None,
            "association_kind": ASSOCIATIONS[detail["association"]],
            **{key: detail[key] for key in ("claim_type", "source_field_path", "source_core_area",
                                          "area_source", "claimed_team", "claimed_side",
                                          "actual_team", "actual_side", "actual_gap", "actual_gap_bucket")},
        })


def attach_mosaic(report, legacy_rows, mosaic_rows, runtime, *, profile=None, confidence=None,
                  game_id=None):
    """Attach only opt-in fields; legacy summaries and scope membership stay intact."""
    accepted = _validated_rows(legacy_rows, mosaic_rows, game_id=game_id, season=str(report["season"]))
    contexts, versions = _contexts(legacy_rows, accepted)
    selected = [ctx for ctx in contexts if _matches(ctx, profile, confidence)]
    selected_ids = {ctx["game_id"] for ctx in selected}
    index = {ctx["game_id"]: ctx for ctx in contexts}
    metadata = dict(contract_version=CONTRACT_VERSION, environment=runtime.environment,
                    filters=dict(profile_strength=profile, outcome_confidence=confidence),
                    available_cohorts=_available_cohorts(contexts), versions=versions,
                    default_matchup_read_evidence="observed")
    report["mosaic"] = metadata
    if report["view"] == "season":
        metadata["matchup_reads"] = _matchup_reads(selected)
        by_week = defaultdict(list)
        for ctx in selected:
            by_week[ctx["phase"], ctx["week"]].append(ctx)
        for week in report["weeks"]:
            week["mosaic"] = _scope(by_week[week["season_phase"], week["week_label"]])
    elif report["view"] == "week":
        metadata.update(_scope(selected))
        for game in report["games"]:
            key = game["game_id"]
            ctx = index[key]
            matches = key in selected_ids
            game["mosaic"] = dict(matches_filters=matches, evidence=ctx["evidence"],
                                  version_ref=ctx["version_ref"],
                                  areas=_game_contributions(ctx) if matches else [])
    else:
        game = report["game"]
        row = accepted.get(game["game_id"])
        game["mosaic"] = dict(matches_filters=game["game_id"] in selected_ids,
                              evidence_identity=_detail_identity(row, runtime),
                              version_ref=index[game["game_id"]]["version_ref"])
        _augment_details(game, row)
    return report
