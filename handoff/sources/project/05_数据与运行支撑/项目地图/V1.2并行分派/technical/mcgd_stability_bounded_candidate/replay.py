"""Private, pinned replay of seven already-owned PRICE77 MCGD prefixes."""
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime, timedelta
from decimal import Decimal, localcontext
import gzip
from hashlib import sha256
import importlib.util
import json
from math import inf, isfinite, nextafter
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
TECH = HERE.parent
NEGATIVE = TECH / "recursive77_mcgd_negative57_rootcause_candidate/ACTUAL_FULL57.json"
POSITIVE = TECH / "recursive77_mcgd_positive56_rootcause_candidate/ACTUAL_FULL56.json"
OBSERVER = POSITIVE.with_name("replay_positive.py")
PINS = {
    NEGATIVE: "b2445f8bcb98c4df72a12556e46f42e5c3ba3a5b4efc0caf3b25cb38e51b65ac",
    POSITIVE: "380f17b87090c5f97f558aa67445c47048949d90f258bd10803f4381e75c3cb8",
    OBSERVER: "c520f5b6206f75394c8aaa7eb71f6ccd818ec39131064e68a09487db462afc76",
}
CASES = {
    (44, 124332): "NEGATIVE_538_HOLDS",
    (11, 165515): "NEGATIVE_INSIDE_WARMUP_NO_HOLD",
    (2, 195586): "POSITIVE_ABOVE_749_HOLDS_WITH_WARMUP_EVENT",
    (1, 157057): "POSITIVE_BELOW_WITHOUT_NEGATIVE_OR_HOLD",
    (1, 187585): "POSITIVE_BELOW_AFTER_NEGATIVE_REENTRY",
    (44, 196588): "ORIGINAL_POSITIVE_IN_RANGE_CONTROL_1",
    (2, 195842): "ORIGINAL_POSITIVE_IN_RANGE_CONTROL_2",
}
PERIOD = 14


def pinned(path):
    raw = path.read_bytes()
    if sha256(raw).hexdigest() != PINS[path]:
        raise ValueError("ORIGINAL_ROOT_CAUSE_PIN_CHANGED")
    return raw


spec = importlib.util.spec_from_file_location("_mcgd_original_observer", OBSERVER)
P = importlib.util.module_from_spec(spec)
exec(compile(pinned(OBSERVER), str(OBSERVER), "exec"), vars(P))
R, S, D, O = P.R, P.S, P.D, P.O


def convex_update(previous, close):
    """Candidate MCGD-CAP1. Preserve C operation order where denominator >= 1."""
    ratio = close / previous
    square = ratio * ratio
    denominator = PERIOD * (square * square)
    if denominator < 1.0:
        return close, True
    value = previous + (close - previous) / denominator
    low, high = sorted((previous, close))
    return max(low, min(high, value)), False


def capped_vector(closes):
    if not closes or any(not isinstance(x, (int, float)) or not isfinite(x) or x <= 0 for x in closes):
        raise ValueError("INVALID_OR_MISSING_CLOSE")
    values, caps = [closes[0]], []
    for offset, close in enumerate(closes[1:], 1):
        value, capped = convex_update(values[-1], close)
        O.need(isfinite(value) and min(values[-1], close) <= value <= max(values[-1], close),
               "CAP1_MUST_STAY_IN_UPDATE_SEGMENT")
        values.append(value)
        if capped:
            caps.append(offset)
    return values, caps


def value_state(step):
    before, price = step["prior"], step["close"]
    candidate = float.fromhex(step["candidate_hex"])
    denominator = float.fromhex(step["denominator_hex"])
    if not isfinite(before) or before <= 0:
        return "INVALID_PRIOR_STATE"
    if price != before and denominator < 1.0:
        return "ORIGINAL_GAIN_ABOVE_ONE"
    if not isfinite(candidate):
        return "NONFINITE_CANDIDATE"
    if not min(before, price) <= candidate <= max(before, price):
        return "CANDIDATE_OUTSIDE_UPDATE_SEGMENT"
    return None


def stamp(seq, offset):
    if offset is None:
        return None
    ready = max(row["assumed_available_at"] for row in seq[:offset + 1])
    return {
        "offset": offset,
        "observation_date": seq[offset]["date"].isoformat(),
        "assumed_prefix_ready_at": ready.isoformat(),
        "first_reconstructed_score_at": (ready + timedelta(seconds=1)).isoformat(),
        "before_warmup": offset < PERIOD - 1,
    }


def boundary_checks(seq, cutoff, days, native_id, outputs, config):
    rejected = {}
    inputs = [
        ("MISSING_EXPECTED_SESSION", seq[:-1], cutoff),
        ("BEFORE_DECLARED_FINAL_READY", seq, max(r["assumed_available_at"] for r in seq) - timedelta(microseconds=1)),
        ("INVALID_CLOSE", [seq[0] | {"close": float("nan")}, *seq[1:]], cutoff),
    ]
    for key, bars, gate in inputs:
        try:
            D.original_rows(bars, gate, days, native_id, D.MCGD, outputs, config)
        except ValueError as error:
            rejected[key] = str(error)
        else:
            raise ValueError("BOUNDARY_MUST_FAIL:" + key)
    return rejected


def synthetic_checks():
    extreme_cap = convex_update(1e200, 1e-200)
    extreme_up = convex_update(1e-200, 1e200)
    exact_equal = convex_update(10.0, 10.0)
    O.need(extreme_cap == (1e-200, True) and extreme_up == (1e-200, False)
           and exact_equal == (10.0, False), "BINARY64_EXTREME_AND_EQUAL_PRICE_BRANCHES")
    near = 14.0 ** (-0.25)
    around = []
    for price in (nextafter(near, 0.0), near, nextafter(near, inf)):
        level, capped = convex_update(1.0, price)
        around.append({"close_hex": price.hex(), "level_hex": level.hex(), "cap": capped})
    O.need(around[0]["cap"] and not around[-1]["cap"], "ALPHA_CAP_THRESHOLD_NEIGHBORS")
    for bad in (None, float("inf"), float("nan"), -1.0, 0.0):
        try:
            capped_vector([100.0, bad])
        except ValueError as error:
            O.need(str(error) == "INVALID_OR_MISSING_CLOSE", "INVALID_INPUT_STATUS")
        else:
            raise ValueError("INVALID_INPUT_ACCEPTED")
    short, _ = capped_vector([10.0] * (PERIOD - 1))
    O.need(not short[PERIOD - 1:], "NO_OUTPUT_BEFORE_WARMUP")
    return {"cap_threshold_adjacent_binary64": around, "positive_price_ratio_underflow_capped": True,
            "upward_ratio_overflow_preserves_frozen_arithmetic": True, "equal_price_preserved": True,
            "invalid_values_rejected": 5, "warmup_emissions_in_13_bars": 0}


def replay_case(seq, original, native, mod, rt, rec, cutoff):
    steps = []
    inspected = P.traced_original()(seq, native, PERIOD, steps.append)
    frozen = D.b28_route(mod, rt, seq, rec, cutoff)["outReal"]
    O.need(frozen.hex() == inspected["frozen_endpoint_float_hex"] == original.hex(),
           "EXACT_ORIGINAL_B28_C_VECTOR_AND_STORED_OUTPUT")
    close = [row["close"] for row in seq]
    proposed, caps = capped_vector(close)
    current_low = current_high = close[0]
    frozen_warm_drift = gated = outside_original = 0
    first_suspect = None
    for step, level in zip(steps, proposed[1:], strict=True):
        offset, price = step["offset"], step["close"]
        current_low, current_high = min(current_low, price), max(current_high, price)
        O.need(current_low <= level <= current_high, "CAP1_MUST_STAY_IN_OBSERVED_RANGE")
        old_level = step["retained"]
        outside_original += not current_low <= old_level <= current_high
        reason = value_state(step)
        if reason and first_suspect is None:
            first_suspect = stamp(seq, offset) | {"reason": reason}
            if reason == "ORIGINAL_GAIN_ABOVE_ONE":
                with localcontext() as context:
                    context.prec = 100
                    ratio = Decimal.from_float(price) / Decimal.from_float(step["prior"])
                    gain = 1 / (PERIOD * ratio ** 4)
                O.need(gain > 1, "SELECTED_FIRST_EVENT_MUST_BE_OVERSHOOT_AT_DECIMAL100")
                first_suspect["original_gain_decimal100_from_saved_binary64"] = str(gain)
        if offset >= PERIOD - 1:
            gated += first_suspect is not None
            frozen_warm_drift += level.hex() != old_level.hex()
    first_cap = caps[0] if caps else None
    endpoint = len(seq) - 1
    checkpoints = {PERIOD - 2, PERIOD - 1, endpoint}
    if first_cap is not None:
        checkpoints.update((first_cap - 1, first_cap))
    for offset in checkpoints:
        prefix_values, prefix_caps = capped_vector(close[:offset + 1])
        O.need(prefix_values == proposed[:offset + 1] and prefix_caps == [step for step in caps if step <= offset],
               "CAPPED_PREFIX_CHANGED_AFTER_APPENDING_LATER_INPUTS")
    O.need((first_suspect["offset"] if first_suspect else None) == first_cap,
           "THIS_SAMPLE_FIRST_GATE_AND_CAP_MUST_AGREE_BEFORE_PATHS_DIVERGE")
    return {
        "original_b28_saved_and_c_bits_equal": True,
        "original_vector_rows_bit_matched": inspected["exact_native_vector_rows_bit_matched"],
        "original_endpoint": frozen, "original_endpoint_hex": frozen.hex(),
        "original_first_negative_offset": (inspected["first_negative_transition"] or {}).get("offset"),
        "original_first_held_offset": (inspected["first_nonfinite_candidate_held"] or {}).get("offset"),
        "original_terminal_hold_sessions": inspected["terminal_consecutive_hold_sessions"],
        "original_states_outside_observed_close_range": outside_original,
        "availability_only_diagnostic": {
            "first_suspect": first_suspect, "warm_outputs_quarantined": gated,
            "endpoint_consumption": "SUSPECT_RECURSION" if first_suspect else "NOT_FLAGGED_BY_THIS_DIAGNOSTIC",
        },
        "candidate_cap1": {
            "first_cap": stamp(seq, first_cap), "cap_count": len(caps),
            "endpoint": proposed[-1], "endpoint_hex": proposed[-1].hex(),
            "warm_outputs_different_bits_from_frozen": frozen_warm_drift,
            "states_inside_observed_range": len(proposed),
            "prefix_consistency_checkpoints": sorted(checkpoints),
        },
        "observed_close_range_at_endpoint": [min(close), max(close)],
    }


def run():
    O.guard()
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    neg, pos = json.loads(pinned(NEGATIVE)), json.loads(pinned(POSITIVE))
    O.need(neg["negative_cases"] == 57 and neg["controls"] == 7 and pos["cases"] == 56,
           "BOTH_ORIGINAL_ROOT_CAUSE_RECEIPTS_REQUIRED")
    selected = {}
    for receipt_rows, window_key in ((neg["results"], "saved_window"), (pos["observations"], "frozen_window")):
        for row in receipt_rows:
            key = (row["bucket"], row["native"])
            if key in CASES:
                O.need(key not in selected, "AMBIGUOUS_ROOT_CAUSE_SAMPLE")
                selected[key] = row | {"window": row[window_key]}
    O.need(set(selected) == set(CASES), "EXACT_FIXED_SAMPLE_SET")

    scope, scope_ref, owners, provenance = S.metadata()
    axis = scope["date_axis"]
    cutoff = datetime.fromisoformat(axis["signal_at"])
    config, = (r for r in scope["sources"] if r["source_id"] == D.MCGD)
    O.need(config["parameters"]["optInTimePeriod"] == PERIOD, "FROZEN_PERIOD_CHANGED")
    calendar = axis["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(calendar["path"]))
    raw, _ = O.bytes_pin(Path(calendar["path"]), calendar)
    days = [r["session_date"] for r in DictReader(gzip.decompress(raw).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    O.need(len(days) == 756 and days == sorted(set(days)), "EXACT_FROZEN_756_SESSIONS")
    binding = O.refdoc(neg["b28_binding"])
    code = neg["b28_component"]
    raw, _ = O.bytes_pin(Path(code["path"]), code)
    mod = D.module_from_bytes(D.B28 / "component.py", raw, "_original_b28_bounded_mcgd")
    rec = binding["records"][D.MCGD]
    c_source = rec["accepted_route"]["source_entry"]["source_C"]
    O.need(c_source == neg["source_c"] == pos["native_c_source"], "EXACT_FROZEN_SOURCE_LINK")
    O.bytes_pin(Path(c_source["path"]), c_source)
    dylibs = {p["path"] for p in binding["public_code_pins"] if p["path"].endswith(".dylib")}

    def native_only(event, args):
        if event == "ctypes.dlopen" and args[0] is not None:
            path = Path(args[0]).resolve()
            if path.is_relative_to(O.ROOT):
                O.need(str(path) in dylibs, "ONLY_FROZEN_C_LIBRARY")

    sys.addaudithook(native_only)
    groups = defaultdict(list)
    for (bucket, native_id), case in selected.items():
        window, outputs, commit = owners[bucket]
        O.need((window, outputs[str(native_id)], commit) == (case["window"], case["saved_output"], case["saved_commit"]),
               "EXACT_OWNED_WINDOW_OUTPUT_AND_COMMIT_LINK")
        O.ALLOWED_BODIES.update((Path(window["path"]), Path(case["saved_output"]["path"])))
        groups[bucket].append(native_id)

    results = {}
    actual_boundary_checks = {}
    with mod.isolated():
        rt = mod.Runtime(binding)
        operator = binding["groups"][rec["accepted_route"]["group"]]["operator"]
        native = rt.module("native", Path(operator["path"]))
        for bucket, natives in groups.items():
            histories = R.selected_windows(owners[bucket][0], natives)
            for native_id in natives:
                key = bucket, native_id
                prior = selected[key]
                output_ref = prior["saved_output"]
                raw, _ = O.bytes_pin(Path(output_ref["path"]), output_ref)
                saved = list(map(json.loads, gzip.decompress(raw).splitlines()))
                seq, rows = D.original_rows(histories[native_id], cutoff, days, native_id, D.MCGD, saved, config)
                old = rows["outReal"]["raw"]
                prior_value = prior["evidence"]["frozen_endpoint_value"] if "evidence" in prior else prior["endpoint_value"]
                O.need(old.hex() == prior_value.hex(), "ROOT_CAUSE_ENDPOINT_VALUE_CHANGED")
                if key == (44, 124332):
                    actual_boundary_checks = boundary_checks(histories[native_id], cutoff, days, native_id, saved, config)
                results[key] = {"bucket": bucket, "native": native_id, "case": CASES[key],
                                "window": prior["window"], "saved_output": output_ref,
                                **replay_case(seq, old, native, mod, rt, rec, cutoff)}

    O.need(set(O.BODY_OPENS) == O.ALLOWED_BODIES and set(O.BODY_OPENS.values()) == {1},
           "ACTUAL_BODY_OPEN_SET_MUST_BE_EXACT")
    O.need(all((results[key]["availability_only_diagnostic"]["first_suspect"] or {}).get("reason")
               == "ORIGINAL_GAIN_ABOVE_ONE" for key in list(CASES)[:5]),
           "REQUIRED_HISTORICAL_FAILURES_NOT_CAUGHT")
    counts = Counter(results[key]["availability_only_diagnostic"]["endpoint_consumption"] for key in CASES)
    converged = results[(44, 196588)]
    clean = results[(2, 195842)]
    O.need(counts == {"SUSPECT_RECURSION": 6, "NOT_FLAGGED_BY_THIS_DIAGNOSTIC": 1}
           and converged["candidate_cap1"]["endpoint_hex"] == converged["original_endpoint_hex"]
           and converged["candidate_cap1"]["warm_outputs_different_bits_from_frozen"] == 477
           and clean["candidate_cap1"]["warm_outputs_different_bits_from_frozen"] == 0
           and results[(44, 124332)]["original_terminal_hold_sessions"] == 538
           and results[(2, 195586)]["original_terminal_hold_sessions"] == 749,
           "EXACT_PINNED_FAILURE_AND_CONTROL_BEHAVIOUR")
    return {
        "status": "PRIVATE_BOUNDED_MCGD_COMPARISON_PASSED",
        "generated_at": datetime.now().astimezone().isoformat(),
        "root_cause_receipts": [str(NEGATIVE), str(POSITIVE)],
        "pinned_references_sha256": {str(p): pin for p, pin in PINS.items()},
        "frozen_scope": scope_ref, "provenance": provenance,
        "cases": [results[key] for key in CASES], "case_count": len(results),
        "original_output_rows_bit_matched": sum(r["original_vector_rows_bit_matched"] for r in results.values()),
        "fixed_prefix_days": len(days), "frozen_endpoint": O.ENDPOINT, "availability_gate_outcomes": dict(counts),
        "actual_replay_input_rejections": actual_boundary_checks, "synthetic_boundary_tests": synthetic_checks(),
        "opened_owned_window_bodies": len(groups), "opened_owned_output_bodies": len(results),
        "opened_calendar_bodies": 1, "raw_market_D74_body_opens": 0,
        "arrow_threads": {"cpu": pa.cpu_count(), "io": pa.io_thread_count()},
        "actual_historical_publication_and_receipt_established": False,
        "production_lock_opened": False, "formal_written": False, "strategy_evaluated": False,
    }


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2, allow_nan=False))
