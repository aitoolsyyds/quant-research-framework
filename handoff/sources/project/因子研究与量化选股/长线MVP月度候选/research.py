"""Compare three ranks and open the chronological holdout only with a frozen rule."""

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime
import json
import math
from pathlib import Path
from statistics import mean

from scipy.stats import rankdata, spearmanr

from history import HERE, PLAN, sha, write_csv

OUT = HERE / "产物"
POLICY_FILE = HERE / "比较口径.json"
POLICY = json.loads(POLICY_FILE.read_text())
RULE_FILE = OUT / "冻结规则.json"


def read_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def write_json(path, data, *, mode="w"):
    with path.open(mode, encoding="utf-8") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")


def best_available(versions, cutoff, trial):
    available = []
    for version in versions:
        if version.get("gp_at_archive") in (None, ""):
            continue
        timestamp = version.get("gp_actual_available_utc")
        if timestamp is None or timestamp == "":
            timestamp = version.get("gp_archive_assumed_utc") if trial else None
        if timestamp and datetime.fromisoformat(timestamp) <= cutoff:
            available.append((datetime.fromisoformat(timestamp), version))
    if not available:
        return None
    instant = max(timestamp for timestamp, _ in available)
    final = [version for timestamp, version in available if timestamp == instant]
    sources = {(r["gp_at_archive"], r.get("gp_report_periods"), r.get("gp_version")) for r in final}
    if len(sources) != 1:
        raise ValueError("Conflicting fiscal versions at the cutoff")
    return final[0]


def numeric(row, key):
    value = row.get(key)
    if value is None or value == "":
        return None
    value = float(value)
    if not math.isfinite(value):
        raise ValueError(f"Invalid number in {key}")
    return value


def ranks(rows, variant, *, trial=True, fiscal_versions=None):
    """Return ranked scoreable IDs. All three variants use the identical pool."""
    fiscal_versions = fiscal_versions or {}
    ids, momentum, margins = [], [], []
    seen = set()
    for row in rows:
        sid = row["security_id"]
        if sid in seen:
            raise ValueError("Duplicate input security")
        seen.add(sid)
        if row["eligible"] != "True":
            continue
        now = datetime.fromisoformat(row["cutoff_utc"])
        if row.get("momentum_input_archive_utc") and datetime.fromisoformat(row["momentum_input_archive_utc"]) > now:
            continue
        m = numeric(row, "momentum")
        chosen = best_available([row, *fiscal_versions.get(sid, [])], now, trial)
        if m is None or chosen is None:
            continue
        ids.append(sid)
        momentum.append(m)
        margins.append(numeric(chosen, "gp_at_archive"))
    n = len(ids)
    if not n:
        return []
    # Rank midpoint maps an all-tie column to 0.5 and is invariant to input ordering.
    m_values = 2 * rankdata(momentum, method="average") - 1
    g_values = 2 * rankdata(margins, method="average") - 1
    numerator = {"momentum": 2 * m_values, "gross": 2 * g_values, "blend": m_values + g_values}[variant]
    sorted_scores = sorted(zip(ids, numerator), key=lambda p: (-p[1], p[0]))
    return [(sid, float(value / (4 * n))) for sid, value in sorted_scores]


def top_ids(ranked):
    return {sid for sid, score in ranked[:len(ranked) // 3] if score >= 2 / 3}


def stat(group, source):
    values = [numeric(source[sid], "gross_return") for sid in group]
    observed = [v for v in values if v is not None]
    return (mean(observed) if observed else None, len(observed), len(values))


def industry(row):
    sic = row["historical_sic"]
    return str(sic)[:2] if sic else "UNKNOWN"


def compare(rows, variants):
    months = defaultdict(list)
    for row in rows:
        months[row["month"]].append(row)
    results, all_groups = [], []
    previous = {}
    for month, batch in sorted(months.items()):
        source = {row["security_id"]: row for row in batch}
        for variant in variants:
            ranked = ranks(batch, variant)
            n = len(ranked)
            ids = [sid for sid, _ in ranked]
            selected = top_ids(ranked)
            limit = n // 3
            groups = {"top": ids[:limit], "middle": ids[limit:n-limit], "bottom": ids[n-limit:],
                      "rule": sorted(selected), "common": ids, "full": list(source)}
            metrics = {name: stat(group, source) for name, group in groups.items()}
            eligible_data = (n / len(batch) >= POLICY["minimum_scoreable_fraction"] and all(
                metrics[g][2] and metrics[g][1] / metrics[g][2] >= POLICY["minimum_observed_fraction_group_and_baseline"]
                for g in ("top", "middle", "bottom", "rule", "common")
            ))
            by_industry = Counter(industry(source[sid]) for sid in selected)
            largest_ind = sorted(by_industry, key=lambda key: (-by_industry[key], key))[0] if by_industry else ""
            no_ind_top, _, _ = stat([sid for sid in selected if industry(source[sid]) != largest_ind], source)
            no_ind_base, _, _ = stat([sid for sid in ids if industry(source[sid]) != largest_ind], source)
            as_map = dict(ranked)
            paired = [(as_map[i], numeric(source[i], "gross_return")) for i in ids
                      if numeric(source[i], "gross_return") is not None]
            ic = None
            if len(paired) >= 3:
                score, return_ = zip(*paired, strict=True)
                if len(set(score)) > 1 and len(set(return_)) > 1:
                    ic = float(spearmanr(score, return_).statistic)
            row = {"month": month, "variant": variant, "cutoff_utc": batch[0]["cutoff_utc"],
                   "entry_utc": batch[0]["entry_utc"], "exit_utc": batch[0]["exit_utc"],
                   "can_compare": eligible_data, "outside_common_count": len(batch) - n, "rank_ic": ic,
                   "largest_selected_sic2": largest_ind, "largest_selected_sic2_count": by_industry[largest_ind],
                   "rule_excess_without_largest_sic2": no_ind_top - no_ind_base if None not in (no_ind_top, no_ind_base) else None,
                   "replacement_fraction": 1 - len(previous[variant] & selected) / len(selected)
                   if selected and variant in previous else None}
            if selected:
                previous[variant] = selected
            for name, (avg, observed, total) in metrics.items():
                row.update({f"{name}_return": avg, f"{name}_observed": observed, f"{name}_count": total})
            baseline = metrics["common"][0]
            for group in ("top", "rule"):
                row[f"{group}_excess"] = metrics[group][0] - baseline if eligible_data else None
            for group in ("middle", "bottom"):
                row[f"{group}_excess"] = metrics[group][0] - baseline if eligible_data else None
            results.append(row)
            for i, (sid, score) in enumerate(ranked, 1):
                data = source[sid]
                all_groups.append({"month": month, "variant": variant, "security_id": sid,
                                   "ticker": data["historical_ticker"], "rank": i, "score": score,
                                   "third": "top" if i <= limit else "bottom" if i > n-limit else "middle",
                                   "candidate": sid in selected, "historical_sic2": industry(data),
                                   "return": data["gross_return"], "outcome_reason": data["outcome_reason"]})
    return results, all_groups


def summary(results, variant, common_months):
    valid = [row for row in results if row["variant"] == variant and row["month"] in common_months]
    scores = [r["rule_excess"] for r in valid]
    yearly = defaultdict(list)
    for row in valid:
        yearly[row["month"][:4]].append(row["rule_excess"])
    half = len(valid) // 2
    removals = [r["rule_excess_without_largest_sic2"] for r in valid
                if r["rule_excess_without_largest_sic2"] is not None]
    overlap = sum(a["exit_utc"] > b["entry_utc"] for a, b in zip(valid, valid[1:]))
    return {
        "months": len(scores), "mean_rule_excess": mean(scores) if scores else None,
        "mean_top_excess": mean([r["top_excess"] for r in valid]) if valid else None,
        "mean_middle_excess": mean([r["middle_excess"] for r in valid]) if valid else None,
        "mean_bottom_excess": mean([r["bottom_excess"] for r in valid]) if valid else None,
        "positive_fraction": sum(x > 0 for x in scores) / len(scores) if scores else None,
        "worst_rule_excess": min(scores) if scores else None, "candidate_count_min": min((r["rule_count"] for r in valid), default=0),
        "candidate_count_max": max((r["rule_count"] for r in valid), default=0),
        "yearly": {year: {"months": len(values), "mean_excess": mean(values)} for year, values in yearly.items()},
        "first_half_mean": mean(scores[:half]) if half else None,
        "second_half_mean": mean(scores[half:]) if scores else None,
        "mean_excluding_largest_sic2": mean(removals) if removals else None,
        "mean_rank_ic": mean([r["rank_ic"] for r in valid if r["rank_ic"] is not None]) if
        any(r["rank_ic"] is not None for r in valid) else None,
        "overlapping_adjacent_labels": overlap,
    }


def load_rule(*, require_frozen=False):
    rule = json.loads(RULE_FILE.read_text())
    if (rule["policy_sha256"] != sha(POLICY_FILE) or rule["sample_plan_sha256"] != sha(HERE / "样本划分.json")
            or rule["research_sha256"] != sha(Path(__file__)) or rule["history_sha256"] != sha(HERE / "history.py")
            or rule["variant"] not in POLICY["variants"]):
        raise ValueError("Frozen rule sources differ")
    if require_frozen and rule["frozen_before_holdout"] is not True:
        raise ValueError("Missing pre-holdout rule freeze")
    return rule


def load_history(mode):
    path = OUT / f"{mode}.csv"
    mark = json.loads((OUT / f"{mode}.json").read_text())
    if mark["history_csv_sha256"] != sha(path) or mark["sample_plan_sha256"] != sha(HERE / "样本划分.json"):
        raise ValueError("Historical panel does not match its receipt")
    panel = read_rows(path)
    expected = mark["rows"]
    if len(panel) != expected or len({(r["month"], r["security_id"]) for r in panel}) != expected:
        raise ValueError("Historical panel has missing or duplicate keys")
    return panel


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("development", "freeze", "holdout"))
    args = parser.parse_args()
    mode = args.mode
    if mode == "freeze":
        if (OUT / "holdout.csv").exists():
            raise ValueError("Holdout results exist, rule selection cannot begin again")
        report = json.loads((OUT / "development-汇总.json").read_text())
        if report["policy_sha256"] != sha(POLICY_FILE) or report["research_sha256"] != sha(Path(__file__)):
            raise ValueError("Development study versions differ")
        variants = POLICY["variants"]
        candidates = [v for v in variants if report["variants"][v]["months"]]
        chosen = max(candidates, key=lambda v: (
            sum(y["mean_excess"] > 0 for y in report["variants"][v]["yearly"].values()),
            report["variants"][v]["mean_rule_excess"], report["variants"][v]["positive_fraction"]))
        write_json(RULE_FILE, {"version": "long-mvp-trial-rule-v1", "variant": chosen,
                               "eligible_scope": PLAN["cohort"], "selection": POLICY["chosen_rule"],
                               "tie_break": POLICY["tie_break"], "holdout_thresholds": POLICY["holdout"],
                               "frozen_before_holdout": True, "sample_plan_sha256": sha(HERE / "样本划分.json"),
                               "data_use": "ARCHIVE_DIAGNOSTIC",
                               "policy_sha256": sha(POLICY_FILE), "research_sha256": sha(Path(__file__)),
                               "history_sha256": sha(HERE / "history.py"),
                               "development_summary_sha256": sha(OUT / "development-汇总.json")}, mode="x")
        print(json.dumps({"frozen": chosen, "rule_sha256": sha(RULE_FILE)}))
        return

    rule = load_rule(require_frozen=True) if mode == "holdout" else None
    panel = load_history(mode)
    if mode == "development":
        if any(r["month"] >= PLAN["holdout_start"] or datetime.fromisoformat(r["exit_utc"]) >=
               datetime.fromisoformat(PLAN["development_label_latest_exclusive"]) for r in panel):
            raise ValueError("Development history touched holdout window")
    elif any(not PLAN["holdout_start"] <= r["month"] <= PLAN["holdout_end"] for r in panel):
        raise ValueError("Holdout history outside the freeze")
    variants = [rule["variant"]] if rule else POLICY["variants"]
    results, groups = compare(panel, variants)
    write_csv(OUT / f"{mode}-榜单对照.csv", results)
    write_csv(OUT / f"{mode}-逐股排名.csv", groups)
    usable = Counter(r["month"] for r in results if r["can_compare"])
    common_months = {month for month, count in usable.items() if count == len(variants)}
    report = {"policy_sha256": sha(POLICY_FILE), "research_sha256": sha(Path(__file__)),
              "common_months": sorted(common_months), "months_excluded_from_joint_summary":
              sorted({r["month"] for r in results} - common_months),
              "variants": {v: summary(results, v, common_months) for v in variants},
              "historical_input_timing": "ARCHIVE_PROXY_UNVERIFIED",
              "source_panel_sha256": sha(OUT / f"{mode}.csv")}
    if rule:
        s = report["variants"][rule["variant"]]
        h = rule["holdout_thresholds"]
        statistical_screen = bool(s["months"] >= h["minimum_months"] and
                                  s["mean_rule_excess"] >= h["minimum_mean_excess"] and
                                  s["positive_fraction"] > h["minimum_positive_month_fraction_exclusive"] and
                                  s["first_half_mean"] > 0 and s["second_half_mean"] > 0)
        exact_gp = all(r["gp_clock_status"] == "VERIFIED_ARCHIVE" for r in panel if r["gp_at_archive"])
        report.update(rule_sha256=sha(RULE_FILE), diagnostic_screen_met=statistical_screen,
                      archive_fiscal_clock_passed=exact_gp,
                      business_method_status="INSUFFICIENT_HISTORICAL_INPUT_TIMING")
    write_json(OUT / f"{mode}-汇总.json", report)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
