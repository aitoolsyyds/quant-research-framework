"""Rebalance the bound 02 selection on frozen open-to-open economic labels."""
from argparse import ArgumentParser
from io import BytesIO
import json
from math import isclose, isfinite
from pathlib import Path
import sys

import pandas as pd
import pyarrow.parquet as pq


HERE = Path(__file__).resolve().parent
SELECTION = HERE.parent / "V1.2并行分派" / "selection"
CANDIDATES = SELECTION / "moderator_score_reproduction"
sys.path.insert(0, str(SELECTION))

from selection import (CONTRACT, CONTRACT_SHA, POLICY, body_sha, checked_bytes,
                       file_sha, instant, read_json, require)
from diagnostics import REPORT, REPORT_MANIFEST_SHA

sys.path.insert(0, str(HERE.parents[2] / ".agents/skills/claude-quant/templates"))
from costs import commission_return


def rebalance(positions, cash, weights, rate):
    """Find post-fee capital so target dollars plus fees exhaust pre-fee capital."""
    capital = sum(positions.values()) + cash
    names = sorted(positions.keys() | weights.keys())
    lo, hi = 0.0, capital
    for _ in range(64):
        value = (lo + hi) / 2
        traded = sum(abs(weights.get(name, 0) * value - positions.get(name, 0)) for name in names)
        if value + rate * traded <= capital:
            lo = value
        else:
            hi = value
    after = {name: lo * weight for name, weight in weights.items()}
    legs = {name: after.get(name, 0) - positions.get(name, 0) for name in names}
    traded = sum(abs(value) for value in legs.values())
    fees = rate * traded
    cash_after = cash - sum(legs.values()) - fees
    require(isclose(lo, sum(after.values()) + cash_after, abs_tol=1e-10) and cash_after >= -1e-10,
            "REBALANCE_CASH_DOES_NOT_RECONCILE")
    return after, cash_after, legs, fees


def replay(periods, bps):
    positions, cash = {}, 1000.0
    rate = float(commission_return(bps))
    ledger = []
    for period in periods:
        weights = period["weights"]
        start = cash + sum(positions.values())
        invested, cash, legs, fees = rebalance(positions, cash, weights, rate)
        positions = {name: value * period["marks"][name] for name, value in invested.items()}
        distributions = sum(value * period["cash_yields"][name] for name, value in invested.items())
        cash += distributions
        ledger.append(dict(period=period["period"], target_id=period["target_id"],
                           entry=period["entry"], exit=period["exit"], pretrade_nav=start,
                           trades=legs, trading_cost=fees, cash_distributions=distributions,
                           exit_positions=positions, exit_cash=cash,
                           open_to_open_end_nav=cash + sum(positions.values())))
    liquidation_cost = rate * sum(positions.values())
    ending = cash + sum(positions.values()) - liquidation_cost
    return dict(cost_bps_one_way=bps, periods=ledger, terminal_liquidation_cost=liquidation_cost,
                fees=sum(row["trading_cost"] for row in ledger) + liquidation_cost,
                terminal_nav=ending, net_return=ending / 1000 - 1)


def read_targets(policy):
    targets = {}
    for factor in policy["factors"]:
        targets[factor] = []
        for period in policy["periods"]:
            path = CANDIDATES / f"{factor}-{period}.json"
            require(path.read_bytes() == (SELECTION / "candidates" / path.name).read_bytes(),
                    "REPRODUCED_TARGET_DIFFERS")
            message = read_json(path)
            target = message["target"]
            require(message["status"] == "TARGET" and message["target_id"] == body_sha(target)
                    and (target["factor_id"], target["period_id"]) == (factor, period)
                    and instant(target["decision_at"]) < instant(target["earliest_execution_at"])
                    and target["currency"] == "USD", "INVALID_BOUND_TARGET")
            weights = {row["security_id"]: float(row["target_weight"]) for row in target["positions"]}
            require(len(weights) == len(target["positions"]) == policy["top_k"]
                    and all(weight > 0 for weight in weights.values())
                    and isclose(sum(weights.values()) + float(target["cash_weight"]), 1),
                    "INVALID_TARGET_WEIGHTS")
            targets[factor].append(dict(period=period, entry=target["earliest_execution_at"],
                                        decision=target["decision_at"], weights=weights,
                                        target_id=message["target_id"], target_file_sha256=file_sha(path)))
    return targets


def build_report():
    require(file_sha(CONTRACT) == CONTRACT_SHA, "FROZEN_CONTRACT_MISMATCH")
    manifest = REPORT / "source_manifest.json"
    require(file_sha(manifest) == REPORT_MANIFEST_SHA, "FROZEN_LABEL_MANIFEST_MISMATCH")
    refs = {ref["path"]: ref for ref in read_json(manifest)["C_consumed_outputs"]}
    contract, policy = read_json(CONTRACT), read_json(POLICY)
    targets = read_targets(policy)
    eligible_ref, quote_ref = (contract["inputs"][name] for name in ("eligibility", "quotes"))
    eligible = pq.read_table(BytesIO(checked_bytes(eligible_ref)), columns=["score_month", "security_id"],
                             filters=[("score_month", "in", list(map(int, policy["periods"]))),
                                      ("eligible", "==", True)]).to_pandas()
    label_refs, labels, bench = {}, {}, {}
    window_days, target_ids = set(), set()
    for period in policy["periods"]:
        ref, = [ref for path, ref in refs.items() if path.endswith(f"/{period}/labels.csv")]
        label_refs[period] = ref
        frame = pd.read_csv(BytesIO(checked_bytes(ref)), dtype={"period_id": str})
        frame = frame[frame.horizon_id == "1m"].set_index("security_id")
        membership = eligible.loc[eligible.score_month == int(period), "security_id"]
        require(membership.is_unique and frame.index.is_unique and set(membership) == set(frame.index)
                and frame.period_id.eq(period).all() and frame.return_unit.eq("decimal").all(),
                "LABEL_UNIVERSE_MISMATCH")
        valid = frame[frame.label_status == "valid"]
        require(valid.forward_return.map(isfinite).all(), "INVALID_BENCHMARK_LABEL")
        bench[period] = dict(eligible=len(frame), valid=len(valid),
                             available_label_mean=float(valid.forward_return.mean()),
                             missing=frame[frame.label_status != "valid"].label_status.value_counts().to_dict(),
                             full_eligible_equal_weight_return=None if len(valid) != len(frame)
                             else float(valid.forward_return.mean()))
        labels[period] = frame
        for periods in targets.values():
            for batch in periods:
                if batch["period"] == period:
                    require(set(batch["weights"]) <= set(membership), "TARGET_OUTSIDE_PIT_UNIVERSE")
                    target_ids.update(int(name.split(":")[1]) for name in batch["weights"])
        for col in ("expected_entry_at", "expected_exit_at"):
            require(frame[col].nunique() == 1, "INCONSISTENT_LABEL_WINDOW")
            window_days.add(instant(frame[col].iloc[0]).date())
    quotes = pq.read_table(BytesIO(checked_bytes(quote_ref)), columns=["permaticker", "date", "open", "zero_volume"],
                            filters=[("permaticker", "in", sorted(target_ids)),
                                     ("date", "in", sorted(window_days))]).to_pandas()
    quotes["date"] = pd.to_datetime(quotes.date).dt.strftime("%Y-%m-%d")
    quotes = quotes.set_index(["permaticker", "date"])
    require(quotes.index.is_unique, "DUPLICATE_NORMALIZED_OPEN_QUOTE")

    results = {}
    for factor, periods in targets.items():
        issues = []
        previous_exit = None
        for batch in periods:
            period = batch["period"]
            target_rows = labels[period].loc[list(batch["weights"])]
            end = instant(target_rows.expected_exit_at.iloc[0])
            start = instant(batch["entry"])
            require(previous_exit in (None, start) and start < end, "NONCONTIGUOUS_HOLDING_WINDOWS")
            batch.update(exit=end.isoformat(), marks={}, cash_yields={})
            previous_exit = end
            for name, label in target_rows.iterrows():
                require(instant(label.signal_available_at) == instant(batch["decision"])
                        and instant(label.expected_entry_at) == start, "LABEL_AND_TARGET_CLOCK_MISMATCH")
                if label.label_status != "valid":
                    issues.append(dict(period=period, security_id=name, reason=label.label_status))
                    continue
                require(instant(label.entry_at) == start and instant(label.exit_at) == end,
                        "ACTUAL_LABEL_CLOCK_MISMATCH")
                sid = int(name.split(":")[1])
                entry = quotes.loc[(sid, start.date().isoformat())]
                exit_quote = quotes.loc[(sid, end.date().isoformat())]
                require(all(isfinite(s.open) and s.open > 0 and not s.zero_volume for s in (entry, exit_quote)),
                        "INVALID_NORMALIZED_OPEN_QUOTE")
                mark = exit_quote.open / entry.open
                residual = 1 + label.forward_return - mark
                require(isfinite(residual) and residual >= -1e-10, "LABEL_MARK_CASH_DECOMPOSITION")
                batch["marks"][name] = float(mark)
                batch["cash_yields"][name] = 0.0 if abs(residual) < 1e-10 else float(residual)
        if issues:
            results[factor] = dict(status="INCOMPLETE_ECONOMIC_LABELS", issues=issues)
        else:
            results[factor] = dict(status="COMPLETED_RESEARCH_COST_SCENARIOS",
                                   scenarios=[replay(periods, bps) for bps in (0, 5, 10, 20, 50)])
    return dict(scope="frozen_validation_period_research_only", initial_usd=1000,
                policy_sha256=file_sha(POLICY), contract_sha256=CONTRACT_SHA,
                label_refs=label_refs, quote_ref=quote_ref, eligibility_ref=eligible_ref,
                inputs=targets, results=results, same_pool_benchmark=bench,
                market_benchmark_status="NO_BOUND_MATCHING_MARKET_SERIES",
                assumptions=["split-normalized fractional units", "open-to-open marks",
                             "economic label residual credited at period end as cash",
                             "sensitivity rates on actual model-dollar turnover including liquidation",
                             "no calibrated spread, impact, or executable capacity estimate",
                             "no 03 execution or adoption evidence"])


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = build_report()
    with args.output.open("x", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2, allow_nan=False)
        handle.write("\n")
