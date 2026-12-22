"""Independently check frozen labels and solve the cost replay in Decimal."""
from argparse import ArgumentParser
import csv
from decimal import Decimal, localcontext
from fractions import Fraction
from hashlib import sha256
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
SECURITY = "SHARADAR:121393"
PERIOD = "202104"
TOLERANCE = Decimal("0.000000001")


def checked(ref):
    path = Path(ref["path"])
    data = path.read_bytes()
    assert len(data) == ref["bytes"] and sha256(data).hexdigest() == ref["sha256"], path
    return data


def read(path):
    return json.loads(path.read_bytes())


def numeric(value):
    return Decimal(str(value))


def close(actual, expected):
    assert abs(numeric(actual) - numeric(expected)) <= TOLERANCE, (actual, expected)


def target_capital(weights, holdings, cash, rate):
    """Solve the cost equation for each interval between trade sign changes."""
    nav = sum(holdings.values()) + cash
    names = weights.keys() | holdings.keys()
    pivots = {holdings[name] / weights[name] for name in (weights.keys() & holdings.keys())}
    breakpoints = [Decimal(0), *sorted(point for point in pivots if 0 < point < nav), nav]
    for left, right in zip(breakpoints, breakpoints[1:]):
        midpoint = (left + right) / 2
        slopes, intercepts = [], []
        for name in names:
            weight = weights.get(name, 0)
            prior = holdings.get(name, 0)
            sign = 1 if weight * midpoint >= prior else -1
            slopes.append(sign * weight)
            intercepts.append(-sign * prior)
        candidate = (nav - rate * sum(intercepts)) / (1 + rate * sum(slopes))
        if left <= candidate <= right:
            return candidate
    raise AssertionError("Missing capital solution")


def verify_replay(report, original, label):
    periods = report["inputs"]
    assert len(periods) == 3 and len(report["scenarios"]) == 5
    assert report["same_pool_base_status"] == "STILL_INCOMPLETE"
    assert all(item["full_eligible_equal_weight_return"] is None
               for item in original["same_pool_benchmark"].values())
    n_verified = 0
    for i, batch in enumerate(periods):
        old_batch = original["inputs"]["AssetGrowth"][i]
        assert batch["weights"] == old_batch["weights"] and batch["target_id"] == old_batch["target_id"]
        ref = original["label_refs"][batch["period"]]
        labels = {item["security_id"]: item for item in csv.DictReader(checked(ref).decode().splitlines())
                  if item["horizon_id"] == "1m"}
        for name in batch["weights"]:
            value = labels[name]
            assert (value["expected_entry_at"].replace(" ", "T"), value["expected_exit_at"].replace(" ", "T")) == (
                batch["entry"], batch["exit"])
            if (name, batch["period"]) == (SECURITY, PERIOD):
                assert name not in old_batch["marks"] and value["label_status"] == "action_unresolved"
                assert value["forward_return"] == "" and numeric(batch["cash_yields"][name]) == 0
                expected_return = label["forward_return"]
            else:
                assert batch["marks"][name] == old_batch["marks"][name]
                assert batch["cash_yields"][name] == old_batch["cash_yields"][name]
                assert value["label_status"] == "valid"
                expected_return = value["forward_return"]
            close(numeric(batch["marks"][name]) + numeric(batch["cash_yields"][name]) - 1,
                  expected_return)
            n_verified += 1

    fee_checks = 0
    with localcontext() as ctx:
        ctx.prec = 60
        for cost, scenario in zip((0, 5, 10, 20, 50), report["scenarios"], strict=True):
            assert scenario["cost_bps_one_way"] == cost
            rate = Decimal(cost) / 10000
            holdings, cash = {}, Decimal(1000)
            period_fees = []
            for i, (batch, evidence) in enumerate(zip(periods, scenario["periods"], strict=True)):
                weights = {name: numeric(w) for name, w in batch["weights"].items()}
                close(evidence["pretrade_nav"], sum(holdings.values()) + cash)
                value = target_capital(weights, holdings, cash, rate)
                entries = {name: value * weight for name, weight in weights.items()}
                trades = {name: entries.get(name, 0) - holdings.get(name, 0)
                          for name in (holdings.keys() | entries.keys())}
                assert set(trades) == set(evidence["trades"])
                for name, trade in trades.items():
                    close(evidence["trades"][name], trade)
                fees = rate * sum(map(abs, trades.values()))
                close(evidence["trading_cost"], fees)
                period_fees.append(fees)
                cash -= sum(trades.values()) + fees
                holdings = {name: entries[name] * numeric(batch["marks"][name]) for name in entries}
                distribution = sum(entries[name] * numeric(batch["cash_yields"][name]) for name in entries)
                close(evidence["cash_distributions"], distribution)
                cash += distribution
                close(evidence["exit_cash"], cash)
                close(evidence["open_to_open_end_nav"], sum(holdings.values()) + cash)
                assert set(holdings) == set(evidence["exit_positions"])
                for name, marked in holdings.items():
                    close(evidence["exit_positions"][name], marked)
                if i == 1:
                    assert trades[SECURITY] < 0 and SECURITY not in holdings
                fee_checks += 1
            end_fee = rate * sum(holdings.values())
            end_value = sum(holdings.values()) + cash - end_fee
            close(scenario["terminal_liquidation_cost"], end_fee)
            close(scenario["fees"], sum(period_fees) + end_fee)
            close(scenario["terminal_nav"], end_value)
            close(scenario["net_return"], end_value / 1000 - 1)
    return n_verified, fee_checks


def verify(output, reproduced):
    summary = {}
    for file in ("label_overlay.json", "asset_growth_replay.json"):
        raw = (output / file).read_bytes()
        assert raw == (reproduced / file).read_bytes()
        summary[file] = sha256(raw).hexdigest()
    label = read(output / "label_overlay.json")
    report = read(output / "asset_growth_replay.json")
    assert label["original_label_state"] == "action_unresolved"
    assert label["policy"]["cash_conversion_election"] == "DO_NOT_ELECT_OR_TENDER_BEFORE_OR_AFTER_SALE"
    assert label["issuer_historical_redemptions"]["valuation_if_elected_at_window_exit"] is None
    assert label["adjusted_share_qty_multiplier"] == "1"
    start, end = label["endpoints"]
    assert [start["exact_effective_ticker"], end["exact_effective_ticker"]] == ["BRPA", "NRXP"]
    assert [start["exact_effective_cusip"], end["exact_effective_cusip"]] == ["089482103", "629444100"]
    assert (Fraction(end["split_adjusted_open"]) / Fraction(start["split_adjusted_open"])
            == Fraction(end["inferred_2021_nominal_open"]) / Fraction(start["inferred_2021_nominal_open"]))
    assert Fraction(end["split_adjusted_open"]) / Fraction(start["split_adjusted_open"]) - 1 == Fraction(-349, 817)
    close(Fraction(-349, 817).numerator / Fraction(-349, 817).denominator, label["forward_return"])
    original = json.loads(checked(report["parent_inputs"]))
    for ref in label["sources"].values():
        checked(ref)
    for ref in report["target_refs"]:
        checked(ref)
    seats, checks = verify_replay(report, original, label)
    return {
        "status": "PASS_SEPARATE_SCENARIO_REPRODUCTION",
        "hashes": summary, "exact_rational_return": "-349/817",
        "frozen_or_explicit_scenario_slots_checked": seats, "scenario_fee_period_checks": checks,
        "scenarios_checked": len(report["scenarios"]), "verify_tolerance_decimal_or_usd": str(TOLERANCE),
        "official_reconciliation": "market symbol and CUSIP, common shares 1:1, no split-multiplier duplication",
        "cash_tender_policy": "cash tender remains unevaluated, no trade fill verified, original unresolved intact",
    }


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("reproduced", type=Path)
    parser.add_argument("receipt", type=Path)
    args = parser.parse_args()
    assert args.receipt.resolve().parent == HERE
    evidence = verify(args.output, args.reproduced)
    with args.receipt.open("x") as f:
        json.dump(evidence, f, ensure_ascii=False, indent=2)
        f.write("\n")
