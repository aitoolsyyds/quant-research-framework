"""Verify all 56 out-of-range positive endpoints against their original C vectors."""
import argparse
import ast
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime
from decimal import Decimal, localcontext
import gzip
from hashlib import sha256
import importlib.util
import json
from math import isfinite
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
NEG = HERE.parent / "recursive77_mcgd_negative57_rootcause_candidate/replay.py"
NEG_SHA = "b4382917dd04df880d7800e9cffd199260713f3dd83e495ca2fa967ffa60b503"
negative_bytes = NEG.read_bytes()
assert sha256(negative_bytes).hexdigest() == NEG_SHA
spec = importlib.util.spec_from_file_location("_sealed_negative_mcgd_replay", NEG)
R = importlib.util.module_from_spec(spec)
exec(compile(negative_bytes, str(NEG), "exec"), vars(R))
S, D, O = R.S, R.D, R.O


def traced_original():
    """Only add an observer before each original trace step is compared with C."""
    text = negative_bytes.decode()
    node, = (n for n in ast.parse(text).body if isinstance(n, ast.FunctionDef) and n.name == "trace")
    source = ast.get_source_segment(text, node)
    expected = {"def trace(seq, native_mod, length):": "def trace(seq, native_mod, length, observe):",
                "        if i >= begin:": "        observe(step)\n        if i >= begin:"}
    for old, new in expected.items():
        O.need(source.count(old) == 1, "EXACT_TRACE_OBSERVER_INSERTION")
        source = source.replace(old, new)
    scope = dict(vars(R))
    exec(compile(source, str(NEG) + ":with_read_only_step_observer", "exec"), scope)
    return scope["trace"]


def cases(top_only):
    path = R.SOURCE / "TRIAGE.json"
    triage, triage_ref = O.record(path, D.expect(path, R.TRIAGE_SHA))
    path = R.SOURCE / "scan-001/SUMMARY.json"
    summary, summary_ref = O.record(path, D.expect(path, R.SUMMARY_SHA))
    all_rows = O.refdoc(summary["all_securities"])
    saved = triage["triage"]["outside_interval_positive_only"]
    O.need(len(saved) == 56 and len({r["bucket"] for r in saved}) == 39
           and {(r["bucket"], r["native"]) for r in saved} == {(r["bucket"], r["native"]) for r in all_rows
               if r["original_status"] == "FINITE" and r["value"] > 0 and
               set(r["diagnostic_flags"]) & {"ABOVE_POSITIVE_CLOSE_RANGE", "BELOW_POSITIVE_CLOSE_RANGE"}},
           "EXACT_56_POSITIVE_ENDPOINTS_WITHOUT_OVERLAP")
    O.need(all(len(r["diagnostic_flags"]) == 1 and r["eligible_closes"] == 756 for r in saved),
           "ALL_POSITIVE_OUTLIERS_MUST_HAVE_FULL_FROZEN_PREFIX")
    saved = sorted(saved, key=lambda row: Decimal(row["diagnostic_exceedance_ratio"]), reverse=True)
    if top_only:
        saved = saved[:3]
    return saved, triage_ref, summary_ref


def side(value, low, high):
    if value < low:
        return "BELOW"
    if value > high:
        return "ABOVE"
    return "IN_RANGE"


def math_step(step, low, high):
    """Separate the exact formula from where its routed binary64 value lands."""
    with localcontext() as ctx:
        ctx.prec = 100
        previous, close = map(Decimal.from_float, (step["prior"], step["close"]))
        if not previous:
            return {"formula_gain": None, "gain_above_one": None, "decimal100_side_from_saved_pre_state": None}
        gain = Decimal(1) / (14 * (close / previous) ** 4)
        candidate = previous + gain * (close - previous)
        limit_lo, limit_hi = map(Decimal.from_float, (low, high))
        return {"formula_gain": str(gain), "gain_above_one": gain > 1,
                "decimal100_candidate_from_saved_pre_state": str(candidate),
                "decimal100_side_from_saved_pre_state": side(candidate, limit_lo, limit_hi)}


def first_events(seq, steps, low, high):
    """Keep retrospective full-window bounds separate from bounds through each step."""
    assert len(steps) == len(seq) - 1 == 755
    bounds = [seq[0]["close"], seq[0]["close"]]
    first = {}
    previous_fixed = "IN_RANGE"
    previous_rolling = "IN_RANGE"
    fixed_reentries, expanding_reentries = [], []
    had_negative = False
    side_counts = Counter()

    def record(key, step, range_, current, expanding):
        if key not in first:
            first[key] = {"step": step, "interval": range_.copy(), "side": current,
                          "emitted_by_original_c": step["offset"] >= 13,
                          "interval_kind": "THROUGH_THIS_SESSION" if expanding else "FULL_FROZEN_756_SESSIONS",
                          "step_math": math_step(step, *range_)}

    for step in steps:
        v, i = step["retained"], step["offset"]
        b = [low, high]
        bounds[0] = min(bounds[0], step["close"])
        bounds[1] = max(bounds[1], step["close"])
        fixed_s, rolling_s = side(v, *b), side(v, *bounds)
        side_counts[fixed_s] += i >= 13
        if v < 0:
            had_negative = True
            record("first_negative", step, b, fixed_s, False)
        if had_negative and v > 0:
            record("first_return_positive", step, b, fixed_s, False)
        for name, range_, state, rolling in (("closed", b, fixed_s, False), ("expanding", bounds, rolling_s, True)):
            if state != "IN_RANGE":
                record(f"{name}_first_outside_internal", step, range_, state, rolling)
                if v > 0:
                    record(f"{name}_first_positive_outside_internal", step, range_, state, rolling)
                if i >= 13:
                    record(f"{name}_first_outside_emitted", step, range_, state, rolling)
                    if v > 0:
                        record(f"{name}_first_positive_outside_emitted", step, range_, state, rolling)
        if previous_fixed != "IN_RANGE" and fixed_s == "IN_RANGE":
            fixed_reentries.append(i)
        if previous_rolling != "IN_RANGE" and rolling_s == "IN_RANGE":
            expanding_reentries.append(i)
        previous_fixed, previous_rolling = fixed_s, rolling_s
    O.need(bounds == [low, high], "SAME_EXACT_FROZEN_756_DAY_PRICE_RANGE")
    event = first["closed_first_outside_internal"]
    O.need(event["step"]["nonfinite_protection"] is None, "FIRST_CLOSED_INTERVAL_CROSSING_REQUIRES_ACCEPTED_UPDATE")
    return {"first": first, "closed_interval_reentries_at_offsets": fixed_reentries,
            "expanding_interval_reentries_at_offsets": expanding_reentries,
            "emitted_sides_against_closed_interval": dict(side_counts), "final_closed_side": previous_fixed}


def run(top_only):
    O.guard()
    chosen, triage, summary = cases(top_only)
    scope, scope_ref, owners, provenance = S.metadata()
    axis = scope["date_axis"]
    cutoff = datetime.fromisoformat(axis["signal_at"])
    config, = (r for r in scope["sources"] if r["source_id"] == D.MCGD)
    cal = axis["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(cal["path"]))
    raw, _ = O.bytes_pin(Path(cal["path"]), cal)
    days = [r["session_date"] for r in DictReader(gzip.decompress(raw).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    O.need(len(days) == 756 and days == sorted(set(days)), "EXACT_756_ORIGINAL_SESSIONS")
    previous, prior_ref = O.record(R.DIAGNOSTIC / "ACTUAL_DIAGNOSIS.json",
                                   D.expect(R.DIAGNOSTIC / "ACTUAL_DIAGNOSIS.json", R.DIAGNOSIS_SHA))
    binding = O.refdoc(previous["b28_original_bindings"])
    code = previous["b28_component"]
    raw, _ = O.bytes_pin(Path(code["path"]), code)
    mod = D.module_from_bytes(D.B28 / "component.py", raw, "_original_b28_positive56")
    rec = binding["records"][D.MCGD]
    c_source = rec["accepted_route"]["source_entry"]["source_C"]
    O.bytes_pin(Path(c_source["path"]), c_source)
    dlo = {ref["path"] for ref in binding["public_code_pins"] if ref["path"].endswith(".dylib")}

    def guard_algorithms(event, args):
        if event == "ctypes.dlopen" and args[0] is not None:
            path = Path(args[0]).resolve()
            if path.is_relative_to(O.ROOT):
                O.need(str(path) in dlo, "FROZEN_COMPILED_LIBRARY_ONLY")
    sys.addaudithook(guard_algorithms)
    groups = defaultdict(list)
    for choice in chosen:
        bucket, n = choice["bucket"], choice["native"]
        win, outputs, _ = owners[bucket]
        O.need(outputs[str(n)] == choice["output"], "EXACT_TRIAGE_SECURITY_OUTPUT_LINK")
        O.ALLOWED_BODIES.update((Path(win["path"]), Path(choice["output"]["path"])))
        groups[bucket].append(choice)
    trace = traced_original()
    results = {}
    with mod.isolated():
        rt = mod.Runtime(binding)
        op = binding["groups"][rec["accepted_route"]["group"]]["operator"]
        for bucket, group in groups.items():
            win, _, commit = owners[bucket]
            grouped = R.selected_windows(win, [r["native"] for r in group])
            for row in group:
                n, out = row["native"], row["output"]
                raw, _ = O.bytes_pin(Path(out["path"]), out)
                seq, original = D.original_rows(grouped[n], cutoff, days, n, D.MCGD,
                                                 list(map(json.loads, gzip.decompress(raw).splitlines())), config)
                native = rt.module("native", Path(op["path"]))
                steps = []
                c = trace(seq, native, config["parameters"]["optInTimePeriod"], steps.append)
                frozen = D.b28_route(mod, rt, seq, rec, cutoff)["outReal"]
                O.need(frozen.hex() == c["frozen_endpoint_float_hex"] == original["outReal"]["raw"].hex()
                       == row["value"].hex() and frozen > 0, "EXACT_SAVED_POSITIVE_B28_C_ENDPOINT")
                measurements = first_events(seq, steps, *row["positive_stored_close_interval"])
                O.need(measurements["final_closed_side"] == ("ABOVE" if "ABOVE_POSITIVE_CLOSE_RANGE" in row["diagnostic_flags"]
                       else "BELOW"), "ORIGINAL_POSITIVE_EXCURSION_SIDE")
                first = measurements["first"]
                neg = first.get("first_negative")
                positive = first.get("first_return_positive")
                if neg is not None:
                    O.need(positive is not None and neg["step"]["offset"] < positive["step"]["offset"],
                           "POSITIVE_ENDPOINT_REQUIRES_RETURN_POSITIVE_AFTER_NEGATIVE")
                holds = sum(c["candidate_hold_reasons"].values())
                regime = ("NEVER_HELD" if not holds else "HELD_AFTER_FIRST_PROTECTION_TO_ENDPOINT"
                          if not c["first_finite_update_after_a_hold"] else "RESUMED_AND_LATER_HELD_TO_ENDPOINT"
                          if c["terminal_consecutive_hold_sessions"] else "RESUMED_WITH_ACTIVE_ENDPOINT")
                results[bucket, n] = {"bucket": bucket, "native": n, "endpoint_value": frozen,
                    "declared_original_status": row["original_status"], "closed_price_range": row["positive_stored_close_interval"],
                    "frozen_window": win, "saved_commit": commit, "saved_output": out,
                    "held_sessions": holds, "terminal_consecutive_hold_sessions": c["terminal_consecutive_hold_sessions"],
                    "guard_regime": regime, "first_nonfinite_candidate_held": c["first_nonfinite_candidate_held"],
                    "first_finite_update_after_a_hold": c["first_finite_update_after_a_hold"],
                    "last_finite_update": c["last_finite_update"], "last_hold": c["last_hold"],
                    "original_negative_sign_transition_offsets": c["transitions"],
                    "exact_native_vector_rows_bit_matched": c["exact_native_vector_rows_bit_matched"],
                    **measurements}
    exact = [results[r["bucket"], r["native"]] for r in chosen]
    O.need(set(O.BODY_OPENS) == O.ALLOWED_BODIES and set(O.BODY_OPENS.values()) == {1}, "EXACT_AUTHORIZED_BODY_OPEN_SET")
    historical_signs = Counter("RETURNED_POSITIVE_AFTER_NEGATIVE" if "first_negative" in r["first"] else "NO_NEGATIVE_STATE"
                              for r in exact)
    terminal_sides = Counter(r["final_closed_side"] for r in exact)
    branches = Counter("GAIN_ABOVE_ONE" if r["first"]["closed_first_outside_internal"]["step_math"]["gain_above_one"]
                       else "GAIN_AT_MOST_ONE" for r in exact)
    transition_branches = Counter(("GAIN_ABOVE_ONE" if r["first"]["closed_first_positive_outside_internal"]["step_math"]["gain_above_one"]
                       else "GAIN_AT_MOST_ONE") for r in exact)
    return {"status": "FROZEN_B28_C_AND_INDEPENDENT_IEEE_POSITIVE_OUTSIDE_TRAJECTORIES_MATCHED",
            "cases": len(exact), "buckets": len(groups), "warm_c_rows_bit_matched":
            sum(r["exact_native_vector_rows_bit_matched"] for r in exact),
            "endpoint_sides": dict(terminal_sides), "prior_sign_history": dict(historical_signs),
            "first_full_range_exit_gain": dict(branches), "first_positive_full_range_exit_gain": dict(transition_branches),
            "guard_regimes": dict(Counter(r["guard_regime"] for r in exact)),
            "original_endpoint_replay_equal": len(exact), "observations": exact, "formal_scope": scope_ref,
            "prior_triage": triage, "prior_scan": summary, "scope_source_provenance": provenance,
            "algorithm_reference": prior_ref, "b28_component": code, "native_operator": op, "native_c_source": c_source,
            "exact_saved_files_opened": len(O.BODY_OPENS), "raw_vendor_or_D74_body_opens": 0,
            "historical_actual_receipts_proven": False, "production_lock_opened": False, "formal_credit": 0}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--top-three", action="store_true")
    print(json.dumps(run(p.parse_args().top_three), ensure_ascii=False, indent=2, allow_nan=False))
