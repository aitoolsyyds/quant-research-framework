"""Independent check of the 15 March broad-cash corrections."""

import argparse
import ast
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from datetime import timedelta
from fractions import Fraction
import json
from pathlib import Path
import subprocess

from audit_first_fiscal_reuse import ROOT, hash_file, independent_match, to_time
from calculation527.catalog import NATIVE, registry
from fiscal_independent_202503 import checked, install_annual_overlap
from quant_pilot.price265_workspace import load_module



def map_independent_cash(balance):
    filename = Path(balance.__file__)
    source = filename.read_text()
    node, = [n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "evaluate_branch"]
    code = ast.get_source_segment(source, node)
    old = "return value_for_role(cell_at(field,lag),field,role)"
    assert code.count(old) == 1
    code = code.replace(old, """base = cell_at(field,lag)
        if field != 'cashneq':
            return value_for_role(base,field,role)
        # Independently assemble CHE from the two direct reads of this report month.
        cash = value_for_role(base,field,role)
        investments = cell_at('investmentsc',lag)
        if investments.state == NULL:
            raise Missing('HELD','HELD_MISSING_BROAD_CASH_COMPONENT')
        return cash + value_for_role(investments,'investmentsc','raw')""")
    exec(compile(code, str(filename) + ":broad_cash_components", "exec"), vars(balance))


class ReportIssue(Exception):
    def __init__(self, state="HELD"):
        self.state = state


def annual_value(context, name):
    target, grid, cutoff = (context[k] for k in ("target", "grid", "score"))

    def required(field, lag=0):
        if target - lag not in grid:
            raise ReportIssue()
        cell = grid[target - lag][field]
        if any(not leaf.get("native_assumed_available_at")
               or to_time(leaf["native_assumed_available_at"]) > cutoff for leaf in cell.leaves):
            raise ReportIssue()
        if cell.state == "SOURCE_MISSING":
            return None
        if cell.state != "VALID":
            raise ReportIssue()
        return Fraction(cell.value)

    def bank(lag):
        cash, investments = required("cashneq", lag), required("investmentsc", lag)
        if cash is None or investments is None:
            raise ReportIssue()
        return cash + investments

    def ratio(n, d):
        if n is None or d is None:
            return None
        if d == 0:
            raise ReportIssue()
        return n / d

    def liquidity(lag):
        assets = required("assetsc", lag)
        if assets is None:
            balance = bank(lag)
            receivables, inventory = required("receivables", lag), required("inventory", lag)
            assets = balance + receivables + inventory if receivables is not None and inventory is not None else None
        liability = required("liabilitiesc", lag)
        if liability is None:
            liability = required("payables", lag)
        return ratio(assets, liability)

    try:
        if name == "salecash":
            cash = bank(0)
            if not cash:
                raise ReportIssue()
            value = ratio(required("revenue"), cash)
        elif name == "DelCOA":
            current, former = required("assetsc"), required("assetsc", 12)
            assets, old_assets = required("assets"), required("assets", 12)
            if None in (current, former, assets, old_assets):
                raise ReportIssue("SOURCE_NULL")
            denom = assets + old_assets
            if not denom:
                raise ReportIssue()
            value = 2 * (current - former - bank(0) + bank(12)) / denom
        elif name == "currat":
            value = liquidity(0)
        else:
            assert name == "pchcurrat"
            current, former = liquidity(0), liquidity(12)
            value = Fraction(0) if current is None or former is None else ratio(current - former, former)
        return ("SOURCE_NULL", None) if value is None else ("FINITE", str(value))
    except ReportIssue as issue:
        return issue.state, None


def annual_fiscal_conflict(balance, records, security, cutoff, reference):
    reports = defaultdict(set)
    for record in records:
        for _, row in balance.bind(record, {security}, reference):
            if not row.linked or not (row.clock <= cutoff if row.clock is not None
                                     else row.filing is None or row.filing <= cutoff.date()):
                continue
            for dim, report in row.plausible:
                if dim == "ARY":
                    reports[report.year, report.month].add(report)
    return any(len(periods) > 1 for periods in reports.values())


def run(period, repair=0):
    result = ROOT / "runs" / f"fiscal-revised-cohort-{period}"
    independent = ROOT / "runs" / f"fiscal-independent-cohort-{period}"
    producer_receipt = json.loads((result / "receipt.json").read_text())
    raw = result / "raw.jsonl"
    assert hash_file(raw) == producer_receipt["sha256"]
    launch = NATIVE.parent / "C_财报162逐年独立预期通用适配_v118/launch.py"
    manifest = json.loads(launch.with_name("delivery_manifest.json").read_text())
    assert checked(manifest["members"]["launch.py"]) == launch
    engine = load_module("_fiscal_revised_oracle_bootstrap", launch).base()
    hist = engine.load(engine.HIST, "_fiscal_revised_oracle_historical")
    _, _, all_cards, _, _, _, flows = hist.scope()
    mods = hist.modules()
    _, balance, _, _, mixed, _ = mods
    authority = install_annual_overlap(mixed)
    map_independent_cash(balance)
    frozen = {s: r for s, r in registry() if r["family"] == "FISCAL162" and r["route"] == "CURRENT_CORRECTION"}
    cards = {c["source_id"]: {**c, "additional_validated_preparation_fields": sorted(
        set(c["additional_validated_preparation_fields"]) | {"cashneq", "investmentsc"})}
        for c in all_cards if c["source_id"] in frozen}
    assert len(cards) == 15 and {c["group"] for c in cards.values()} == {hist.A, hist.C}
    oracle = hist.AtDate(mods, list(cards.values()), flows)
    carrier = engine.load(engine.CARRIER, "_fiscal_revised_oracle_carrier")
    by_native = {}
    with raw.open() as stream:
        for row in map(json.loads, stream):
            by_native.setdefault(row["security_id"], []).append(row)
    prior_verified = 0
    patch_hash = None
    if repair:
        prior = {1: "independent.json", 2: "independent-repair.json", 3: "independent-repair-v2.json"}[repair]
        last = json.loads((result / prior).read_text())
        assert last["source_values"] == producer_receipt["sha256"]
        prior_verified = last["covered"]
        kind = f"repair-v{repair}" if repair > 1 else "repair"
        repair_dir = ROOT / "runs" / f"fiscal-revised-{kind}-{period}"
        patch = json.loads((repair_dir / "receipt.json").read_text())
        patch_file = repair_dir / "raw.jsonl"
        patch_hash = hash_file(patch_file)
        assert patch_hash == patch["sha256"]
        with patch_file.open() as stream:
            replacements = {(r["security_id"], r["source_id"]): r for r in map(json.loads, stream)}
        pending = {(r["security_id"], r["source_id"]) for r in last["unresolved"]}
        assert replacements.keys() <= pending
        by_native = {n: [replacements.get((n, r["source_id"]), r) for r in rows
                         if (n, r["source_id"]) in pending] for n,rows in by_native.items()
                     if any((n, r["source_id"]) in pending for r in rows)}
    current_carrier = independent / "carrier/CARRIER_READY.json"
    standard = json.loads((launch.parent / f"runs/year_{period[:4]}_v1/READY.json").read_text())["inputs"]["carrier_ready"]
    tally = Counter()
    unresolved = []
    with ExitStack() as close:
        data = [close.enter_context(closing(carrier.Carrier(pin, "REAL")))
                for pin in (carrier.manifest_pin(current_carrier), standard)]
        for n, rows in sorted(by_native.items()):
            placed = next(d for d in data if n in d.doc["targets"])
            cutoff = to_time(rows[0]["signal_available_at"]) + timedelta(seconds=1)
            records = tuple(placed.records(n))
            reference = balance.Reference(placed.reference)
            context = oracle.context(n, period, cutoff, records, reference, mixed.O.Reference(placed.reference))
            annual_conflict = annual_fiscal_conflict(balance, records, n, cutoff, reference)
            for row in rows:
                sid = row["source_id"]
                assert row["project_version"] == frozen[sid]["current_version"]
                card = cards[sid]
                if card["group"] == hist.C:
                    expected = oracle.answer(context, card)
                    latest = to_time(expected.get("latest_input_available_at"))
                elif context["annual_issue"] or annual_conflict:
                    expected, latest = {"state": "HELD", "raw_exact": None}, None
                else:
                    state, value = annual_value(context, sid.rsplit(":", 1)[1])
                    expected, latest = {"state": state, "raw_exact": value}, None
                outcome = ("cutoff_difference" if latest is not None and latest > to_time(row["signal_available_at"])
                           else independent_match(row, expected))
                tally[outcome] += 1
                if outcome.endswith("difference"):
                    unresolved.append({"source_id": sid, "security_id": n, "period_id": period, "outcome": outcome,
                                       "observed_state": row["state"], "expected_state": expected["state"]})
            oracle.cross_views.clear()
    assert tally.total() + prior_verified == producer_receipt["counts"]["keys"]
    receipt = {"keys": tally.total() + prior_verified, "covered": tally.total() + prior_verified - len(unresolved),
               "retried": tally.total() if repair else 0, "previously_covered": prior_verified,
               "counts": dict(tally), "unresolved": unresolved, "source_values": producer_receipt["sha256"],
               "repair_values_sha256": patch_hash, "overlap_authority": authority, "independent_code_pins": mods[-1]}
    staged = result / ".independent.tmp"
    staged.write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
    filename = (f"independent-repair-v{repair}.json" if repair > 1 else
                "independent-repair.json" if repair else "independent.json")
    staged.replace(result / filename)
    print(json.dumps({k: v for k,v in receipt.items() if k not in ("unresolved", "independent_code_pins")}), flush=True)
    return int(bool(unresolved))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--period", default="202503")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--repair-missing", action="store_true")
    modes.add_argument("--repair-missing-v2", action="store_true")
    modes.add_argument("--repair-annual-context", action="store_true")
    args = parser.parse_args()
    if len(args.period) != 6 or not args.period.isdecimal() or not 1 <= int(args.period[4:]) <= 12:
        parser.error("--period must use YYYYMM format")
    if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
        raise SystemExit("Resume fiscal correction verification when memory pressure is normal")
    repair = 3 if args.repair_annual_context else 2 if args.repair_missing_v2 else int(args.repair_missing)
    raise SystemExit(run(args.period, repair))
