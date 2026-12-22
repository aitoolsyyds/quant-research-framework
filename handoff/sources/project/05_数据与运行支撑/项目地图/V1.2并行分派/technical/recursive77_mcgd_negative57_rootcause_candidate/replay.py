"""Replay all frozen negative MCGD endpoints and selected in-range controls."""
import argparse
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime, timedelta
from decimal import Decimal
import gzip
from hashlib import sha256
import json
from math import isfinite, isinf
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "recursive77_mcgd_endpoint_scan_candidate"
DIAGNOSTIC = HERE.parent / "recursive77_mcgd_macdfix_diagnosis_candidate"
SCANNER = SOURCE / "scan.py"
assert sha256(SCANNER.read_bytes()).hexdigest() == "019258444bb471d55080919caa00f366442b39399fddce385f0796ebd380f014"
sys.path.insert(0, str(SOURCE))
import scan as S

D, O = S.prior, S.O
TRIAGE_SHA = "d0d9465e1d61468de52258de4687e89fc0f6748bba627cd1e0e9d3b0bbc38be1"
SUMMARY_SHA = "c1fde5a0ab43882f8197df2d9083538bc1713e80eab78f6ee55ae62100dcd5f6"
DIAGNOSIS_SHA = "1109a5711b7c5fcac02bcbb0e24eedbf44dfdb5568656135828f04baff483a76"
CONTROLS = (0, 2, 5, 28, 44, 48, 53)


def case_list(extremes_only):
    triage, triage_ref = O.record(SOURCE / "TRIAGE.json", D.expect(SOURCE / "TRIAGE.json", TRIAGE_SHA))
    summary_path = SOURCE / "scan-001/SUMMARY.json"
    summary, summary_ref = O.record(summary_path, D.expect(summary_path, SUMMARY_SHA))
    rows = O.refdoc(summary["all_securities"])
    negative = triage["triage"]["priority_nonpositive_or_finite_with_incomplete_prefix"]
    assert len(negative) == 57 and len({r["bucket"] for r in negative}) == 38
    assert all(r["value"] < 0 and r["eligible_closes"] == 756 for r in negative)
    assert {(r["bucket"], r["native"]) for r in negative} == {(r["bucket"], r["native"])
              for r in rows if r["original_status"] == "FINITE" and r["value"] < 0}
    ranked = sorted(negative, key=lambda row: Decimal(row["diagnostic_exceedance_ratio"]), reverse=True)
    assert [(r["bucket"], r["native"]) for r in ranked[:3]] == [(48, 123184), (2, 120578), (53, 157173)]
    controls = []
    for i, bucket in enumerate(CONTROLS):
        candidates = [r for r in rows if r["bucket"] == bucket and r["original_status"] == "FINITE"
                      and r["eligible_closes"] == 756 and r["value"] > 0 and not r["diagnostic_flags"]]
        assert candidates
        candidates.sort(key=lambda r: r["positive_stored_close_interval"][1] / r["positive_stored_close_interval"][0])
        controls.append(candidates[-1] if i % 2 == 0 else candidates[0])
    selected = ranked[:3] if extremes_only else ranked + controls
    return selected, {(r["bucket"], r["native"]): i + 1 for i, r in enumerate(ranked)}, triage_ref, summary_ref


def held_reason(candidate, ratio, squared_ratio, fourth_power, denominator):
    if isfinite(candidate):
        return None
    if denominator == 0.0:
        if ratio == 0.0:
            return "RATIO_UNDERFLOW_TO_ZERO"
        if squared_ratio == 0.0:
            return "RATIO_SQUARED_UNDERFLOW_TO_ZERO"
        if fourth_power == 0.0:
            return "RATIO_FOURTH_POWER_UNDERFLOW_TO_ZERO"
    if isfinite(denominator):
        return "NONFINITE_UPDATE_WITH_FINITE_NONZERO_DENOMINATOR"
    return "NONFINITE_CANDIDATE_WITH_NONFINITE_DENOMINATOR"


def brief(i, row, before, temp, after, ratio, squared_ratio, fourth_power, denominator, delta, reason):
    return {"offset": i, "observation_date": row["date"].isoformat(),
            "declared_available_at": row["assumed_available_at"].isoformat(), "close": row["close"],
            "prior": before, "ratio_hex": ratio.hex(), "ratio_squared_hex": squared_ratio.hex(),
            "ratio_fourth_power_hex": fourth_power.hex(), "denominator_hex": denominator.hex(),
            "delta_hex": delta.hex(), "candidate_hex": temp.hex(), "retained": after, "nonfinite_protection": reason}


def trace(seq, native_mod, length):
    closes = [r["close"] for r in seq]
    begin, native = native_mod.call(D.MCGD, closes)
    assert begin == length - 1 == 13 and len(native) == 743
    first_negative = first_hold = first_infinite = first_resume = last_accepted = warm = last_hold = None
    transitions, reasons = [], Counter()
    hold_streak, positive_emitted, negative_emitted, zero_emitted = 0, 0, 0, 0
    level = closes[0]
    for i, row in enumerate(seq[1:], 1):
        price, before = row["close"], level
        ratio = D.ieee_divide(price, before)
        squared = ratio * ratio
        fourth_power = squared * squared
        denominator = length * fourth_power
        delta = D.ieee_divide(price - before, denominator)
        temp = before + delta
        reason = held_reason(temp, ratio, squared, fourth_power, denominator)
        if reason is None:
            level = temp
        step = brief(i, row, before, temp, level, ratio, squared, fourth_power, denominator, delta, reason)
        if reason:
            reasons[reason] += 1
            hold_streak += 1
            first_hold = first_hold or step
            last_hold = step
            if isinf(temp):
                first_infinite = first_infinite or step
        else:
            if hold_streak:
                first_resume = first_resume or step
            hold_streak = 0
            last_accepted = step
        if before >= 0 > level:
            step["step_exceeds_prior_positive_value"] = isfinite(delta) and -delta > before
            first_negative = first_negative or step
            transitions.append((i, "BECAME_NEGATIVE"))
        elif before < 0 <= level:
            transitions.append((i, "LEFT_NEGATIVE_STATE"))
        if i >= begin:
            O.need(level.hex() == native[i - begin][0].hex(), "INDEPENDENT_IEEE_STEPS_MUST_MATCH_C_VECTOR_BITS")
            if i == begin:
                warm = step
            if level > 0:
                positive_emitted += 1
            elif level < 0:
                negative_emitted += 1
            else:
                zero_emitted += 1
    if level < 0 and hold_streak:
        mechanism = "NEGATIVE_THEN_GUARD_SATURATION_AT_FROZEN_ENDPOINT"
    elif level < 0:
        mechanism = "NEGATIVE_WITHOUT_GUARD_SATURATION_AT_FROZEN_ENDPOINT"
    elif not reasons and first_negative is None:
        mechanism = "POSITIVE_CONTROL_NO_NEGATIVE_TRANSITION_OR_PROTECTIVE_HOLD"
    else:
        mechanism = "POSITIVE_CONTROL_WITH_EARLIER_TRANSITION_OR_PROTECTIVE_HOLD"
    return {"mechanism": mechanism, "exact_native_vector_rows_bit_matched": len(native), "first_warm_output": warm,
            "first_negative_transition": first_negative, "first_nonfinite_candidate_held": first_hold,
            "first_infinite_candidate_held": first_infinite, "first_finite_update_after_a_hold": first_resume,
            "last_finite_update": last_accepted, "last_hold": last_hold, "candidate_hold_reasons": dict(reasons),
            "terminal_consecutive_hold_sessions": hold_streak, "positive_warm_outputs": positive_emitted,
            "negative_warm_outputs": negative_emitted, "zero_warm_outputs": zero_emitted, "transitions": transitions,
            "frozen_endpoint_value": level, "frozen_endpoint_float_hex": level.hex()}


def selected_windows(ref, natives):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    raw, _ = O.bytes_pin(Path(ref["path"]), ref)
    table = pq.read_table(pa.BufferReader(raw), columns=["native_security_id", "date", "close", "field_issue_mask",
                          "assumed_available_at", "original_row_group", "original_row_offset", "source_row_id"])
    table = table.filter(pc.is_in(table["native_security_id"], value_set=pa.array(natives, type=table["native_security_id"].type)))
    rows = defaultdict(list)
    for bar in table.to_pylist():
        if O.PREFIX <= bar["date"].isoformat() <= O.ENDPOINT:
            rows[bar["native_security_id"]].append(bar)
    return rows


def check_prefix_clock(mod, rt, rec, seq, step, final_delay):
    if step is None:
        return None
    prefix = seq[:step["offset"] + 1]
    if len(prefix) < rec["minimum_prefix_bars"]:
        return {"prefix_days": len(prefix), "status": "BEFORE_C_WARMUP"}
    ready = max(r["assumed_available_at"] for r in prefix)
    score = ready + final_delay
    value = D.b28_route(mod, rt, prefix, rec, score)["outReal"]
    O.need(value.hex() == step["retained"].hex(), "EXACT_PREVIOUS_B28_PREFIX_AT_DECLARED_SCORE_TIME")
    return {"prefix_days": len(prefix), "declared_ready_at": ready.isoformat(), "reconstructed_score_at": score.isoformat(),
            "replayed_value_hex": value.hex(), "actual_historical_receipt_proven": False}


def run(extremes_only=False):
    O.guard()
    selected, ranks, triage_ref, summary_ref = case_list(extremes_only)
    scope, scope_ref, owners, provenance = S.metadata()
    axis = scope["date_axis"]
    cutoff = datetime.fromisoformat(axis["signal_at"])
    delay = cutoff - datetime.fromisoformat(axis["quote_ready"])
    assert delay == timedelta(seconds=1)
    config, = [r for r in scope["sources"] if r["source_id"] == D.MCGD]
    cal_ref = axis["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(cal_ref["path"]))
    calendar, _ = O.bytes_pin(Path(cal_ref["path"]), cal_ref)
    days = [r["session_date"] for r in DictReader(gzip.decompress(calendar).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    assert len(days) == 756 and days == sorted(set(days))
    previous, _ = O.record(DIAGNOSTIC / "ACTUAL_DIAGNOSIS.json", D.expect(DIAGNOSTIC / "ACTUAL_DIAGNOSIS.json", DIAGNOSIS_SHA))
    binding = O.refdoc(previous["b28_original_bindings"])
    comp = previous["b28_component"]
    raw, _ = O.bytes_pin(Path(comp["path"]), comp)
    mod = D.module_from_bytes(D.B28 / "component.py", raw, "_original_b28_neg57")
    rec = binding["records"][D.MCGD]
    source_c = rec["accepted_route"]["source_entry"]["source_C"]
    O.bytes_pin(Path(source_c["path"]), source_c)
    allowed_libraries = {r["path"] for r in binding["public_code_pins"] if r["path"].endswith(".dylib")}

    def pinned_algorithm(event, args):
        if event == "ctypes.dlopen" and args[0] is not None:
            p = Path(args[0]).resolve()
            if p.is_relative_to(O.ROOT):
                O.need(str(p) in allowed_libraries, "ONLY_FROZEN_COMPILED_CODE_ALLOWED")
    sys.addaudithook(pinned_algorithm)
    for row in selected:
        b, n = row["bucket"], row["native"]
        window, outputs, _ = owners[b]
        O.need(outputs[str(n)] == row["output"], "TRIAGE_MUST_BIND_EXACT_ORIGINAL_OUTPUT")
        O.ALLOWED_BODIES.update((Path(window["path"]), Path(row["output"]["path"])))
    groups = defaultdict(list)
    for row in selected:
        groups[row["bucket"]].append(row)
    results = []
    with mod.isolated():
        rt = mod.Runtime(binding)
        op = binding["groups"][rec["accepted_route"]["group"]]["operator"]
        for bucket, group in groups.items():
            win, _, commit = owners[bucket]
            native_rows = selected_windows(win, [r["native"] for r in group])
            for row in group:
                n, out_ref = row["native"], row["output"]
                data, _ = O.bytes_pin(Path(out_ref["path"]), out_ref)
                outputs = list(map(json.loads, gzip.decompress(data).splitlines()))
                seq, actual = D.original_rows(native_rows[n], cutoff, days, n, D.MCGD, outputs, config)
                native = rt.module("native", Path(op["path"]))
                inspected = trace(seq, native, config["parameters"]["optInTimePeriod"])
                replayed = D.b28_route(mod, rt, seq, rec, cutoff)["outReal"]
                O.need(replayed.hex() == inspected["frozen_endpoint_float_hex"] == actual["outReal"]["raw"].hex()
                       == row["value"].hex(), "B28_C_TRACE_SAVED_ENDPOINT_AND_TRIAGE_MATCH")
                clock = check_prefix_clock(mod, rt, rec, seq, inspected["first_negative_transition"], delay)
                results.append({"bucket": bucket, "native": n, "exception_ratio_rank": ranks.get((bucket, n)),
                                "sample": "NEGATIVE_ENDPOINT" if row["value"] < 0 else "POSITIVE_IN_RANGE_CONTROL",
                                "frozen_close_range": row["positive_stored_close_interval"], "saved_window": win,
                                "saved_commit": commit, "saved_output": out_ref,
                                "first_negative_declared_clock": clock, "evidence": inspected})
    results.sort(key=lambda r: r["exception_ratio_rank"] or 100 + r["bucket"])
    assert set(O.BODY_OPENS) == O.ALLOWED_BODIES and set(O.BODY_OPENS.values()) == {1}
    negative = [r for r in results if r["sample"] == "NEGATIVE_ENDPOINT"]
    counts = Counter(r["evidence"]["mechanism"] for r in negative)
    first_hold_reasons = Counter((r["evidence"]["first_nonfinite_candidate_held"] or {}).get("nonfinite_protection", "NO_HOLD")
                                 for r in negative)
    assert len(negative) == (3 if extremes_only else 57) and len(results) == (3 if extremes_only else 64)
    return {"status": "FROZEN_B28_C_AND_INDEPENDENT_IEEE_TRAJECTORIES_MATCHED", "mode": "extremes" if extremes_only else "all57",
            "negative_cases": len(negative), "controls": len(results) - len(negative),
            "exact_c_warm_steps_matched": sum(r["evidence"]["exact_native_vector_rows_bit_matched"] for r in results),
            "negative_case_mechanisms": dict(counts), "negative_case_first_hold_reasons": dict(first_hold_reasons),
            "negative_cases_first_crossing_from_positive_with_step_larger_than_prior": sum(
                r["evidence"]["first_negative_transition"]["prior"] > 0
                and r["evidence"]["first_negative_transition"]["step_exceeds_prior_positive_value"] for r in negative),
            "negative_cases_ever_held": sum(r["evidence"]["first_nonfinite_candidate_held"] is not None for r in negative),
            "negative_cases_held_at_endpoint": sum(r["evidence"]["terminal_consecutive_hold_sessions"] > 0 for r in negative),
            "results": results, "closed_scope": scope_ref, "triage": triage_ref, "full_axis_summary": summary_ref,
            "closed_input_provenance": provenance, "b28_component": comp, "b28_binding": previous["b28_original_bindings"],
            "native_operator": op, "source_c": source_c, "saved_body_count": len(O.BODY_OPENS),
            "raw_or_D74_body_opens": 0, "production_lock_opened": False, "formal_credit": 0}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--extremes", action="store_true")
    result = run(p.parse_args().extremes)
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
