"""Recheck the frozen single-factor diagnostic, isolated from target generation."""
from argparse import ArgumentParser
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

import numpy as np
import pandas as pd
from pandas.testing import assert_frame_equal
from scipy.stats import spearmanr

from selection import (
    C, CONTRACT, CONTRACT_SHA, D, HERE, OWNER, POLICY, checked_bytes, dump, file_sha,
    instant, read_json, require,
)

REPORT = D / "statistical_report_v2/runs/first_pair_statistics_v2"
REPORT_MANIFEST_SHA = "cf5435b5f16ca866cc65005fe90b51329fe0a81f1e0fd5b06977871d751edb97"
ACCEPTANCE_SHA = "dfccef5209658781bad9c145ed5453492e032d7c53b8e6cfde9453af6f0d6e04"


def compare_frame(actual, reference, key):
    ordered = lambda frame: frame.sort_values(key).reset_index(drop=True)
    assert_frame_equal(ordered(actual), ordered(reference[actual.columns]),
                       check_dtype=False, check_exact=False, rtol=1e-12, atol=1e-12)


def verify_kernel_fixture(arithmetic):
    ids = [f"example:{i}" for i in range(4)]
    keys = pd.DataFrame({"period_id": ["202105"] * 4, "security_id": ids})
    scores = keys.assign(factor_id="fixture", score=[0.25, 0.50, 0.75, 1.0])
    signal = "2021-05-28 20:00:01+00:00"
    entry = "2021-06-01 13:30:00+00:00"
    exit_at = "2021-07-01 13:30:00+00:00"
    labels = keys.assign(
        horizon_id="1m", forward_return=[0.01, 0.02, 0.03, 0.04],
        label_status="valid", return_unit="decimal", signal_available_at=signal,
        entry_at=entry, exit_at=exit_at, expected_entry_at=entry, expected_exit_at=exit_at,
        label_as_of=exit_at,
    )
    rules = dict(horizon_ids=["1m"], group_count=2, tie_policy="block_spread",
                 min_scores=4, min_pairs=4, min_group_labels=2, min_coverage=0.8)
    schedule = pd.DataFrame({"period_id": ["202105"], "factor_id": ["fixture"]})
    pairs = {
        "ordered": (scores, labels),
        "constant_score": (scores.assign(score=1.0), labels),
        "constant_return": (scores, labels.assign(forward_return=0.01)),
        "insufficient_pairs": (scores, labels.iloc[:3]),
    }
    evidence = {}
    for name, (signal_frame, label_frame) in pairs.items():
        metrics, _ = arithmetic.evaluate_arithmetic(
            signal_frame, label_frame, keys, rules, CONTRACT, schedule)
        metric = metrics.iloc[0]
        evidence[name] = {"rank_ic_status": metric.ic_status, "spread_status": metric.spread_status}
        if name == "ordered":
            require(np.isclose(metric.rank_ic, 1) and np.isclose(metric.gross_spread, 0.02),
                    "FIXTURE_EXPECTED_NUMBERS")
            evidence[name].update(rank_ic=float(metric.rank_ic), spread=float(metric.gross_spread))
        else:
            require(pd.isna(metric.rank_ic), "FIXTURE_EXPECTED_UNDEFINED_IC")
            reason = "insufficient_coverage" if name == "insufficient_pairs" else "constant_input"
            require(metric.ic_status == reason, "FIXTURE_EXPECTED_IC_STATUS")
    return evidence


def diagnose(candidates, out):
    require(file_sha(CONTRACT) == CONTRACT_SHA, "FROZEN_CONTRACT_MISMATCH")
    require(file_sha(REPORT / "source_manifest.json") == REPORT_MANIFEST_SHA,
            "REPORT_MANIFEST_MISMATCH")
    accept_path = OWNER / "首批研究结论中控验收.json"
    require(file_sha(accept_path) == ACCEPTANCE_SHA, "CONTROLLER_REPORT_ACCEPTANCE_MISMATCH")
    acceptance = read_json(accept_path)
    require(acceptance["status"] == "PASS_REPRODUCIBLE_REPORT_SCOPE_WITH_INCOMPLETE_INFERENCE",
            "UNEXPECTED_CONTROLLER_CONCLUSION")
    contract = read_json(CONTRACT)
    source = read_json(REPORT / "source_manifest.json")
    require(source["plan"]["contract"]["sha256"] == CONTRACT_SHA, "REPORT_CONTRACT_MISMATCH")
    checked_bytes(contract["inputs"]["scores"])
    checked_bytes(contract["inputs"]["eligibility"])
    state = json.loads(checked_bytes(source["C_state"]))
    require(state["status"] == "COMPLETED_FROZEN_RESEARCH" and state["contract_sha256"] == CONTRACT_SHA,
            "C_RUN_MISMATCH")
    run = Path(source["plan"]["C_expected_run"])
    history_refs = {ref["path"]: ref for ref in source["C_consumed_outputs"]}
    kernel_path = C / "kernels.py"
    kernel_sha = source["plan"]["C_code"]["kernels.py"]
    require(file_sha(kernel_path) == kernel_sha, "FROZEN_KERNEL_MISMATCH")
    module = spec_from_file_location("frozen_diagnostic_kernels", kernel_path)
    arithmetic = module_from_spec(module)
    module.loader.exec_module(arithmetic)

    periods = read_json(POLICY)["periods"]
    warmup = (pd.Period(periods[0], "M") - 1).strftime("%Y%m")
    all_periods = [warmup, *periods]
    schedule = pd.DataFrame(contract["schedule"])
    clock = schedule.set_index(["period_id", "factor_id"]).signal_available_at
    scope = schedule.loc[schedule.period_id.isin(all_periods), ["period_id", "factor_id"]]
    scores = pd.read_parquet(contract["inputs"]["scores"]["path"],
                             filters=[("period_id", "in", all_periods)])
    keys = pd.read_parquet(contract["inputs"]["eligibility"]["path"],
                           columns=["score_month", "security_id"],
                           filters=[("score_month", "in", [int(p) for p in all_periods]),
                                    ("eligible", "==", True)])
    keys = keys.rename(columns={"score_month": "period_id"})
    keys["period_id"] = keys.period_id.astype(str)
    from io import BytesIO
    provenance = {}
    frames = {}
    for month in all_periods:
        frames[month] = {}
        for name in ("labels.csv", "per_period.csv", "groups_gross.csv"):
            path = run / month / name
            ref = history_refs[str(path)]
            frames[month][name] = pd.read_csv(BytesIO(checked_bytes(ref)), dtype={"period_id": str})
            provenance[f"{month}/{name}"] = ref["sha256"]
    labels = pd.concat([files["labels.csv"] for files in frames.values()], ignore_index=True)
    for row in read_json(candidates / "receipts.json"):
        period, factor = row["period_id"], row["factor_id"]
        require(clock.loc[(period, factor)] == row["decision_at"], "CANDIDATE_CLOCK_MISMATCH")
        month_labels = frames[period]["labels.csv"]
        require(month_labels.expected_entry_at.map(instant).eq(
            instant(row["earliest_execution_at"])).all(), "LABEL_ENTRY_DIFFERS_FROM_CANDIDATE_SESSION")
    rules = contract["rules"]
    table = scores[arithmetic.SCORE_COLUMNS]
    metrics, groups = arithmetic.evaluate_arithmetic(table, labels, keys, rules, CONTRACT, scope)
    metrics = metrics.loc[metrics.period_id.isin(periods)]
    groups = groups.loc[groups.period_id.isin(periods)]
    metric_keys = ["period_id", "factor_id", "horizon_id"]
    reference = pd.concat([frames[p]["per_period.csv"] for p in periods], ignore_index=True)
    compare_frame(metrics, reference, metric_keys)
    reference_groups = pd.concat([frames[p]["groups_gross.csv"] for p in periods], ignore_index=True)
    compare_frame(groups, reference_groups, metric_keys + ["group"])

    independent = 0
    for row in metrics.itertuples():
        subset = table.loc[table.period_id.eq(row.period_id) & table.factor_id.eq(row.factor_id)]
        valid = labels.loc[labels.period_id.eq(row.period_id) & labels.horizon_id.eq(row.horizon_id)
                           & labels.label_status.eq("valid")]
        pair = subset.merge(valid, on=["period_id", "security_id"], validate="one_to_one")
        require(len(pair) == row.n_paired, "PAIR_COUNT_READBACK_MISMATCH")
        if row.ic_status == "computed":
            ic = spearmanr(pair.score, pair.forward_return).statistic
            require(np.isclose(ic, row.rank_ic, atol=1e-12, rtol=0), "INDEPENDENT_RANK_IC_MISMATCH")
            independent += 1

    formed = arithmetic.form_groups(table.loc[table.period_id.isin(periods)],
                                    rules["group_count"], rules["tie_policy"])
    fixture = verify_kernel_fixture(arithmetic)
    metrics.to_csv(out / "diagnostic_metrics.csv", index=False)
    groups.to_csv(out / "diagnostic_groups.csv", index=False)
    formed[["period_id", "factor_id", "security_id", "group"]].to_csv(
        out / "diagnostic_group_members.csv", index=False)
    dump(out / "diagnostics_receipt.json", {
        "status": "PASS_FROZEN_HISTORICAL_DIAGNOSTIC_RECHECK",
        "trial_id": contract["trial_id"], "periods": periods,
        "warmup_for_q5_membership_change": warmup, "historical_window": "validation",
        "rechecked_metric_rows": len(metrics), "rechecked_group_rows": len(groups),
        "independent_rank_ic": independent, "group_formation_rows": len(formed),
        "synthetic_mechanism_checks": fixture, "rules": rules,
        "frozen_kernel_sha256": kernel_sha, "source_refs_sha256": provenance,
        "accepted_report_manifest_sha256": REPORT_MANIFEST_SHA,
        "historical_controller_acceptance_sha256": ACCEPTANCE_SHA,
        "historical_conclusions": acceptance["scientific_decisions"],
        "historical_inference_status": acceptance["primary_and_secondary_family_status"],
        "limits": ["gross_quote_wealth", "no_new_inference_or_tuning", "no_net_portfolio_return",
                   "Q5_membership_change_is_not_trade_turnover", "PIT_sector_and_size_unverified"],
    })


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--candidates", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    require(args.output.resolve().parent == HERE, "OUTPUT_MUST_BE_A_SELECTION_SUBDIRECTORY")
    args.output.mkdir(exist_ok=False)
    diagnose(args.candidates, args.output)
