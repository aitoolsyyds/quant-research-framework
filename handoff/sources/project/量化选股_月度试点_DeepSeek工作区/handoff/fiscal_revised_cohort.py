"""Run the 15 current fiscal corrections on the bounded Nasdaq 400 cohort."""

import argparse
from collections import Counter
from fractions import Fraction
import json
from pathlib import Path
import resource
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyarrow as pa

from audit_first_fiscal_reuse import ROOT, hash_file, to_time
from calculation527.catalog import CORRECTIONS, NATIVE, registry
from calculation527.overrides import AnnualValues, KNOWN_NULL, jkp_correction, status
from fiscal_cohort_pilot import production_scope
from quant_pilot.price265_workspace import load_module


def native_context(runtime, view, security, signal, units):
    stack = runtime.stack
    base = stack.d51.base
    candidate = runtime.provider.d92.wrap_notice_validation(stack.native, view.unresolved)
    context_type = stack.bridge.context_class(candidate, stack.d51)
    context = context_type(security, signal, view.reports.get(security, {}), view.sessions, units,
                           "REAL", view.mapped.get(security, ()), ())
    diagnostics = view.diagnostics.get(security, ())
    currencies = {r["currency"] for r in diagnostics if r["state"] == stack.bridge.DIRECT and r["clock"] <= signal}
    issue = None
    if security in view.uncertain_report_axis:
        issue = "NATIVE_REPORT_AXIS_UNPROVED"
    elif context.context_issue:
        issue = context.context_issue
    elif not context.catalog:
        issue = "NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED"
    elif len(currencies) > 1:
        issue = "NATIVE_SNAPSHOT_CURRENCY_CONFLICT"
    return context, base, issue


def corrected_result(current, context, base, frozen, security, month, signal, issue=None):
    sid = frozen["source_id"]
    spec = base.B36.SPECS[sid]
    target = base.D31.target_month(month)
    values, reason, used = None, issue, []
    state = "HELD"
    if issue is None:
        fields = sorted(set(spec["source_entry"]["numeric_fields"]) | {"cashneq", "investmentsc"})
        assert all(context.units.get(f) == base.UNIT_FIELDS for f in fields)
        selected = context.select(fields)
        if sid in current.JKP_CASH_AFFECTED:
            values, state, reason, used, _ = jkp_correction(
                current, sid, context, spec, selected, security, target, signal, base.D31)
        else:
            supplied = AnnualValues(context, base.D31, target, selected, signal)
            try:
                corrected = current.calculate_corrected(sid, supplied)
                assert corrected["project_version"] == frozen["current_version"]
                values, state = corrected["raw"], status(corrected)
                reason = corrected.get("reason", "VALUE")
            except ValueError as exc:
                reason = str(exc)
                state = "SOURCE_NULL" if reason in KNOWN_NULL else "HELD"
            used = supplied.used
        if state == "SOURCE_NULL" and (not used or "NO_ACTIVE_DECLARED_REPORT" in reason):
            state, reason = "HELD", "NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED"
    clocks = [to_time(ref[k]) for ref in used
              for k in ("native_assumed_available_at", "model_anchor_next_session_close") if ref.get(k)]
    if any(clock > signal for clock in clocks):
        values, state, reason = None, "HELD", "REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL"
    assert (values is not None) == (state == "FINITE")
    if state == "FINITE":
        values = Fraction(values)
    inputs = Counter(ref["field"] for ref in used)
    if state == "FINITE" and ("cashneq" in inputs or "investmentsc" in inputs):
        assert inputs["cashneq"] == inputs["investmentsc"] != 0
    return {"source_id": sid, "component_id": "raw_exact", "security_id": security, "period_id": month,
            "source_version": base.UNITS[sid]["source_version"], "project_version": frozen["current_version"],
            "raw_exact": str(values) if values is not None else None, "state": state, "reason": reason,
            "signal_available_at": signal.isoformat(), "origin": "REAL", "actual_available_at": None,
            "actual_published_at": None, "latest_input_available_at": max(clocks).isoformat() if clocks else None,
            "used": used}


def run(period, full, repair):
    kind = f"repair-v{repair}" if repair > 1 else "repair" if repair else "cohort" if full else "sample"
    out = ROOT / "runs" / f"fiscal-revised-{kind}-{period}"
    if out.exists():
        receipt = json.loads((out / "receipt.json").read_text())
        assert hash_file(out / "raw.jsonl") == receipt["sha256"]
        print(json.dumps(receipt["counts"]))
        return
    if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
        raise SystemExit("Resume fiscal corrections when memory pressure is normal")
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    year, month = int(period[:4]), int(period[-2:])
    adjacent = f"{year}{month + 1 if month < 12 else 11:02d}"
    path = NATIVE.parent / "D_财报通用二月批次配置工厂_v117/factory.py"
    factory = load_module("_revised_fiscal_factory", path)
    batch, old, runtime, full_plans, _, _ = factory.controls(tuple(sorted((period, adjacent))))
    _, plans, rosters, _ = production_scope(runtime, full_plans, (period,), full or repair)
    frozen = {s: entry for s, entry in registry()
              if entry["family"] == "FISCAL162" and entry["route"] == "CURRENT_CORRECTION"}
    assert len(frozen) == 15 and all(entry["components"] == ["raw_exact"] for entry in frozen.values())
    previous = sys.path[:]
    sys.path.insert(0, str(CORRECTIONS))
    try:
        current = load_module("_fiscal_current_corrections", CORRECTIONS / "current.py")
    finally:
        sys.path[:] = previous
    plan = plans[period]
    assert {"cashneq", "investmentsc"}.issubset(plan["numeric_fields"])
    expected = {(security, src) for security in plan["targets"] for src in frozen}
    if repair:
        prior = ROOT / "runs" / f"fiscal-revised-cohort-{period}"
        ledger = {1: "independent.json", 2: "independent-repair.json", 3: "independent-repair-v2.json"}[repair]
        body = json.loads((prior / ledger).read_text())
        assert hash_file(prior / "raw.jsonl") == body["source_values"]
        unresolved = {(r["security_id"], r["source_id"]) for r in body["unresolved"]
                      if (r["source_id"].startswith("OSAP:") if repair == 3 else
                          r["source_id"].startswith("JKP") and r["observed_state"] == "SOURCE_NULL"
                          and r["expected_state"] == "HELD")}
        assert unresolved and unresolved <= expected
        expected = unresolved
        plan = {**plan, "targets": sorted({n for n, _ in expected})}
    checkpoint = ROOT / "runs" / f"fiscal-revised-sample-{period}"
    reused = []
    if full and not repair and (checkpoint / "receipt.json").exists():
        earlier = json.loads((checkpoint / "receipt.json").read_text())
        raw = checkpoint / "raw.jsonl"
        assert earlier["roster_sha256"] == rosters[period] and hash_file(raw) == earlier["sha256"]
        with raw.open() as stream:
            reused = [json.loads(line) for line in stream]
        for row in reused:
            assert (row["security_id"], row["source_id"]) in expected
            assert row["project_version"] == frozen[row["source_id"]]["current_version"]
            assert row["period_id"] == period and row["signal_available_at"] == plan["decision_at"]
        keep = {r["security_id"] for r in reused}
        assert len(reused) == len(keep) * len(frozen)
        plan = {**plan, "targets": [n for n in plan["targets"] if n not in keep]}
    d92 = runtime.provider.d92
    reader = d92.PreparedReader(runtime.pins, lambda event: None, old.CAPS["prepared_bytes"])
    shared = old.prepare(runtime, plan, reader, "REAL", old.CAPS["rss_bytes"])
    assert len(reader.seen) == len(runtime.pins) and reader.bytes == old.CAPS["prepared_bytes"]
    signal = to_time(plan["decision_at"])
    units = dict.fromkeys(plan["numeric_fields"], runtime.stack.d51.base.UNIT_FIELDS)
    states, rows = Counter(r["state"] for r in reused), list(reused)
    for security in plan["targets"]:
        view = batch.month_view(old, plan, shared, security)
        contexts = {}
        for entry in frozen.values():
            if (security, entry["source_id"]) not in expected:
                continue
            annual = entry["source_id"].startswith("OSAP:")
            if annual not in contexts:
                typed = old.annual_view(runtime.stack, view, security, signal) if annual else view
                contexts[annual] = native_context(runtime, typed, security, signal, units)
            context, base, issue = contexts[annual]
            row = corrected_result(current, context, base, entry, security, period, signal, issue)
            rows.append(row)
            states[row["state"]] += 1
    assert {(r["security_id"], r["source_id"]) for r in rows} == expected and len(rows) == len(expected)
    with TemporaryDirectory(dir=out.parent, prefix=".fiscal-revised-") as scratch:
        staged = Path(scratch) / "result"
        staged.mkdir()
        with (staged / "raw.jsonl").open("wb") as stream:
            for row in rows:
                stream.write(d92.jsonline(row))
        receipt = {"counts": {"keys": len(rows), "states": dict(states), "reused": len(reused)}, "period": period,
                   "sha256": hash_file(staged / "raw.jsonl"), "roster_sha256": rosters[period],
                   "peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                   "definition_sources": {s: r["authority_sha256"] for s, r in frozen.items()},
                   "independent_arithmetic_covered": 0,
                   "release": "research archive calculation; independent corrected arithmetic pending"}
        (staged / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        staged.rename(out)
    print(json.dumps(receipt["counts"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--period", default="202503")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--full", action="store_true")
    modes.add_argument("--repair-missing", action="store_true")
    modes.add_argument("--repair-missing-v2", action="store_true")
    modes.add_argument("--repair-annual-context", action="store_true")
    args = parser.parse_args()
    if len(args.period) != 6 or not args.period.isdigit() or not (
            2021 <= int(args.period[:4]) <= 2025 and 1 <= int(args.period[-2:]) <= 12):
        parser.error("choose a month from 202101 through 202512")
    repair = 3 if args.repair_annual_context else 2 if args.repair_missing_v2 else int(args.repair_missing)
    run(args.period, args.full, repair)
