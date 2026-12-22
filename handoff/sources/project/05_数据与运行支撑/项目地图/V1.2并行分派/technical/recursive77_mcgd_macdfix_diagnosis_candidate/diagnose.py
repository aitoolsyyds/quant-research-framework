"""Trace the saved MCGD C path and MACDFIX project path on the exact frozen closes."""
from collections import defaultdict
from copy import deepcopy
from csv import DictReader
from datetime import datetime, timedelta
from decimal import Decimal, localcontext
import gzip
from hashlib import sha256
import importlib.util
import json
from math import copysign, inf, isfinite, isnan
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
HELPERS = HERE.parent / "recursive77_legacy55_arithmetic_candidate/old_buckets.py"
CHECK = HERE.parent / "recursive77_additional_close_sources/check.py"
SUMMARY = CHECK.parent / "actual-jdhrsepe/SUMMARY.json"
SAVED = {
    HELPERS: "8c6c417df3d872e28a4c35bb546572afc39d705d8cd18bc82c61d5b1fd9e2a96",
    CHECK: "eae67dc294bab661c1b1e89fcdff43dce13a19747206616efeee97913dec8a0d",
    SUMMARY: "cef4707bdbeb7d4e5f0f4849c4723454ada386e95261d176f32e5ea7ff65bcc5",
}


def module_from_bytes(path, raw, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


helper_bytes = HELPERS.read_bytes()
assert sha256(helper_bytes).hexdigest() == SAVED[HELPERS]
O = module_from_bytes(HELPERS, helper_bytes, "_existing_saved_scope_guard")
B28 = O.STAGE / "B_递归77共享上下文_v28"
PINS = {"bindings.json": "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7"}
MCGD, MACDFIX = "TALIB::MCGD", "TALIB::MACDFIX"


def expect(path, sha):
    return {"path": str(path), "bytes": path.stat().st_size, "sha256": sha}


def frozen_data():
    ledger, receipt = O.record(SUMMARY, expect(SUMMARY, SAVED[SUMMARY]))
    O.need(ledger["comparisons"] == 2480 and ledger["differences"] == 9 and ledger["new_formal_credit"] == 0
           and len(ledger["reports"]) == 9 and sum(x["comparisons"] for x in ledger["reports"]) == 2480,
           "EXACT_SECOND_CHECKER_RUN")
    reports, disputed = {}, defaultdict(list)
    for item in ledger["reports"]:
        report = O.refdoc(item["report"])
        n = item["bucket"]
        O.need(report["bucket"] == n and report["comparisons"] == item["comparisons"]
               and item["differences"] == len(report["differences"]) and item["exit"] == (2 if item["differences"] else 0),
               "ACTUAL_REPORTED_BUCKET_EXIT_OR_SCOPE")
        reports[n] = report
        for row in report["differences"]:
            disputed[n, row["native"], row["source"]].append(row)
    O.need(set(disputed) == {(44, 124332, MCGD), (4, 196164, MACDFIX), (13, 185485, MACDFIX),
                             (13, 192141, MACDFIX), (37, 124133, MACDFIX)}
           and sum(map(len, disputed.values())) == 9, "EXACT_FAILED_BUCKET_AND_SOURCE_COORDINATES")
    return receipt, reports, disputed


def saved_bucket(report, scope, native_ids):
    import pyarrow as pa
    import pyarrow.parquet as pq
    book = O.refdoc(report["saved_bucket"])
    formal = O.refdoc(report["formal_endpoint"])
    bucket = report["bucket"]
    batch, = (b for b in formal["formal_event"]["evidence"]["batches"]
              if any(x["bucket"] == bucket for x in b["terminal"]["accepted"]))
    target, = (b for b in scope["buckets"] if b["bucket"] == bucket)
    O.need(formal["status"] == "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
           and formal["formal_written"] and book["status"] == "COMPLETE_MATCH"
           and set(native_ids) <= {r["native"] for r in target["targets"]}
           and (book["bucket"], book["keys"], book["authority"]) ==
           (bucket, target["expected_keys"], batch["terminal"]["order"]["sha256"]), "FROZEN_OWNER_AND_AUTHORITY")
    input_ref = report["saved_closes"]
    output = Path(book["output_dir"])
    O.need(input_ref == {"path": str(output / "window.parquet")} | book["members"]["window.parquet"],
           "EXACT_SAVED_WINDOW_PIN")
    O.ALLOWED_BODIES.add(Path(input_ref["path"]))
    raw, _ = O.bytes_pin(Path(input_ref["path"]), input_ref)
    t = pq.read_table(pa.BufferReader(raw), columns=["native_security_id", "date", "close", "field_issue_mask",
        "assumed_available_at", "original_row_group", "original_row_offset", "source_row_id"])
    grouped = defaultdict(list)
    for row in t.to_pylist():
        if row["native_security_id"] in native_ids and O.PREFIX <= row["date"].isoformat() <= O.ENDPOINT:
            grouped[row["native_security_id"]].append(row)
    saved = {}
    for n in native_ids:
        name = f"{n}.jsonl.gz"
        ref, = (r for r in report["saved_outputs"] if Path(r["path"]).name == name)
        O.need(ref == {"path": str(output / name)} | book["members"][name], "EXACT_SAVED_SECURITY_OUTPUT_PIN")
        O.ALLOWED_BODIES.add(Path(ref["path"]))
        body, _ = O.bytes_pin(Path(ref["path"]), ref)
        saved[n] = ref, list(map(json.loads, gzip.decompress(body).splitlines()))
    return grouped, saved


def original_rows(bars, cutoff, days, native, source, outputs, config):
    chosen = sorted(bars, key=lambda r: r["date"])
    O.need([r["date"].isoformat() for r in chosen] == days and len(chosen) == 756, "EXACT_XNAS_PREFIX")
    O.need(all(r["close"] > 0 and isfinite(r["close"]) and r["field_issue_mask"] & 776 == 0
               and r["assumed_available_at"] <= cutoff for r in chosen), "VALID_SAVED_CLOSE_AND_DECLARED_CLOCK")
    expected = ["B54_REAL:P:" + ":".join(str(r[k]) for k in ("original_row_group", "original_row_offset", "source_row_id"))
                + ":close" for r in chosen]
    rows = {r["component_id"]: r for r in outputs if r["source_id"] == source}
    O.need(set(rows) == set(config["components"]), "EXACT_OUTPUT_COMPONENTS")
    for row in rows.values():
        O.need(row["native_security_id"] == native and row["dependency_locators"] == expected
               and row["status"] == "FINITE" and row["actual_available_at"] is row["actual_published_at"] is None
               and row["period_id"] == O.ENDPOINT and row["signal_available_at"] == cutoff.isoformat()
               and row["seed_identity"]["seed_date"] == O.PREFIX and row["prefix_bars"] == 756
               and all(row[k] == config[k] for k in ("source_version", "project_version", "route_id", "parameters")),
               "EXACT_SAVED_ORDERED_CLOSE_DEPENDENCIES_AND_ROUTE")
    seq = [r | {"session_date": r["date"], "source_observation_present": True,
                "published_at": None, "available_at": None} for r in chosen]
    return seq, rows


def b28_route(mod, rt, seq, record, cutoff):
    route = deepcopy(record["accepted_route"])
    route["registered_seed_start"] = seq[0]["date"].isoformat()
    group = rt.b["groups"][route["group"]]
    config = {"fixed_IDs": [seq[0]["native_security_id"]], "score_at": cutoff.isoformat(),
              "expected_sessions": len(seq), "endpoint": seq[-1]["date"].isoformat()}

    def capture(route, config, native, value, state, reason, available, *, component, unit):
        return component, value, state

    answer = rt.adapter.calculate_prepared_rows(group, config, [route], seq, module=rt.module, row=capture,
                                                checked=mod.checked, NUM=B28.parent)
    O.need(all(state == "VALID" for _, _, state in answer), "EXACT_B28_ROUTE_MUST_RETURN_VALID_ARITHMETIC")
    return {name: value for name, value, _ in answer}


def ieee_divide(numerator, denominator):
    if denominator != 0.0:
        return numerator / denominator
    if numerator == 0.0 or isnan(numerator):
        return float("nan")
    sign = copysign(1.0, numerator) * copysign(1.0, denominator)
    return copysign(inf, sign)


def mcgd_trace(seq, native_mod, lookback, length, quote_ready_signal_delay):
    prices = [r["close"] for r in seq]
    begin, values = native_mod.call(MCGD, prices)
    O.need(begin == lookback == 13 and len(values) == 756 - begin, "EXACT_NATIVE_C_MCGD_WARMUP")
    level = prices[0]
    trace = [{"offset": 0, "day": seq[0]["date"].isoformat(), "retained": level, "seed": True}]
    for i, price in enumerate(prices[1:], 1):
        before = level
        ratio = ieee_divide(price, before)
        square = ratio * ratio
        denominator = length * (square * square)
        candidate = before + ieee_divide(price - before, denominator)
        hold = not isfinite(candidate)
        if not hold:
            level = candidate
        if i >= begin:
            O.need(level.hex() == values[i - begin][0].hex(), "C_AND_INDEPENDENT_IEEE_TRACE_DIFFER")
        trace.append({"offset": i, "day": seq[i]["date"].isoformat(), "close": price,
                      "assumed_close_ready_at": seq[i]["assumed_available_at"].isoformat(), "prior": before,
                      "ratio_hex": ratio.hex(), "squared_ratio_hex": square.hex(),
                      "denominator_hex": denominator.hex(), "candidate": candidate.hex(),
                      "hold_nonfinite_candidate": hold, "retained": level})
    holds = [r for r in trace[1:] if r["hold_nonfinite_candidate"]]
    first = holds[0]["offset"]
    last_updated = max(r["offset"] for r in trace[1:] if not r["hold_nonfinite_candidate"])
    O.need(all(r["hold_nonfinite_candidate"] for r in trace[first:])
           and last_updated == first - 1 and trace[-1]["retained"].hex() == values[-1][0].hex(),
           "EXPECTED_PERMANENT_SATURATION_AFTER_FIRST_HOLD")
    before_first = trace[first - 1]
    before_first["original_declared_prefix_ready_at"] = max(r["assumed_available_at"] for r in seq[:first]).isoformat()
    before_first["hypothetical_original_score_at_using_public_clock_rule"] = (
        datetime.fromisoformat(before_first["original_declared_prefix_ready_at"]) + quote_ready_signal_delay).isoformat()
    early = trace[begin]
    early["original_declared_prefix_ready_at"] = max(r["assumed_available_at"] for r in seq[:begin + 1]).isoformat()
    return {"c_lookback": begin, "c_emitted_steps_bit_matched": len(values), "first_warm_c_output": early,
            "first_nonfinite_candidate_held": trace[first], "last_finite_update_before_hold": before_first,
            "guard_held_sessions": len(holds), "last_hold": trace[-1],
            "around_first_hold": trace[max(1, first - 4):first + 2],
            "a_prior_finite_c_result_exists": first > begin, "actual_prior_research_or_account_receipt_proven": False}


def numeric_macdfix(seq, independent, meta, exact_rows, routed, differences):
    prices = [r["close"] for r in seq]
    with localcontext() as ctx:
        ctx.prec = 90
        values = list(map(Decimal.from_float, prices))
        exact_center = [x - values[0] for x in values]
        rounded_center = [Decimal.from_float(x - prices[0]) for x in prices]
        math = {MACDFIX: meta}
        full, shifted, rounded = (independent.expected(seq, math) for seq in (values, exact_center, rounded_center))
        result = []
        for d in differences:
            name = d["component"]
            coordinate = MACDFIX, name
            old = exact_rows[name]["raw"]
            O.need(routed[name].hex() == old.hex() == d["producer_value"].hex()
                   and float(full[coordinate]).hex() == float(shifted[coordinate]).hex()
                   and full[coordinate] == Decimal(d["independent_expected"]), "SAME_MACDFIX_REFERENCE_VALUE_AND_ORIGINAL_BITS")
            result.append({"component": name, "saved_and_replayed_value_hex": old.hex(),
                           "published_independent_decimal": str(full[coordinate]), "exact_center_is_invariant_at_float64": True,
                           "difference_from_binary64_anchor_subtraction": str(rounded[coordinate] - shifted[coordinate]),
                           "difference_from_remaining_binary64_coefficients_recurrence_and_subtractions":
                               str(Decimal.from_float(old) - rounded[coordinate]),
                           "difference_from_decimal_total": str(Decimal.from_float(old) - full[coordinate])})
    return {"first_close_anchor": prices[0], "last_close": prices[-1], "components": result}


def run():
    O.guard()
    run_ref, reports, disputed = frozen_data()
    scope, scope_ref = O.record(O.C96, reports[44]["frozen_scope"])
    source_meta = {r["source_id"]: r for r in scope["sources"] if r["source_id"] in {MCGD, MACDFIX}}
    binds, binding_ref = O.record(B28 / "bindings.json", expect(B28 / "bindings.json", PINS["bindings.json"]))
    b28_path = B28 / "component.py"
    source_bytes, source_pin = O.bytes_pin(b28_path)
    b28 = module_from_bytes(b28_path, source_bytes, "_exact_old_b28_runtime")
    provider_pins = {}
    for source, m in source_meta.items():
        r = binds["records"][source]["accepted_route"]
        provider = r["source_entry"]["source_C"]
        O.bytes_pin(Path(provider["path"]), provider)
        O.need(r["route_id"] == m["route_id"] and r["project_version"] == m["project_version"]
               and r["parameters"] == m["parameters"] and r["primary_lane"] == ("native_raw" if source == MCGD else "project_raw"),
               "EXACT_B28_LANE_AND_SOURCE_BINDING")
        provider_pins[source] = provider
    exact_binaries = {p["path"]: p for p in binds["public_code_pins"] if p["path"].endswith(".dylib")}

    def permit_pinned_lib_only(event, args):
        if event == "ctypes.dlopen" and args[0] is not None:
            path = Path(args[0]).resolve()
            if path.is_relative_to(O.ROOT):
                O.need(str(path) in exact_binaries, "UNPINNED_COMPILED_ALGORITHM")
    sys.addaudithook(permit_pinned_lib_only)
    cutoff = datetime.fromisoformat(scope["date_axis"]["signal_at"])
    score_delay = cutoff - datetime.fromisoformat(scope["date_axis"]["quote_ready"])
    O.need(score_delay == timedelta(seconds=1), "EXACT_DECLARED_AVAILABILITY_AND_SCORE_RULE")
    cal_ref = scope["date_axis"]["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(cal_ref["path"]))
    raw, _ = O.bytes_pin(Path(cal_ref["path"]), cal_ref)
    calendar = {r["session_date"]: r for r in DictReader(gzip.decompress(raw).decode().splitlines())}
    days = [d for d in calendar if O.PREFIX <= d <= O.ENDPOINT]
    O.need(days == sorted(set(days)) and len(days) == 756, "EXACT_C96_CALENDAR")
    independent_src, check_ref = O.bytes_pin(CHECK, expect(CHECK, SAVED[CHECK]))
    independent = module_from_bytes(CHECK, independent_src, "_unchanged_second_independent_checker")
    cases = []
    with b28.isolated():
        rt = b28.Runtime(binds)
        for bucket in sorted({key[0] for key in disputed}, key=lambda x: (x != 44, x)):
            ids = sorted({key[1] for key in disputed if key[0] == bucket})
            grouped, saved = saved_bucket(reports[bucket], scope, ids)
            for n in ids:
                ref, outputs = saved[n]
                source, = (k[2] for k in disputed if k[:2] == (bucket, n))
                seq, exact_rows = original_rows(grouped[n], cutoff, days, n, source, outputs, source_meta[source])
                rec = binds["records"][source]
                routed = b28_route(b28, rt, seq, rec, cutoff)
                diffs = disputed[bucket, n, source]
                if source == MCGD:
                    old = routed["outReal"]
                    prior, = diffs
                    O.need(old.hex() == exact_rows["outReal"]["raw"].hex() == prior["producer_value"].hex(),
                           "MUST_REPRODUCE_SAVED_MCGD_BINARY64")
                    ref_value = independent.expected([Decimal.from_float(r["close"]) for r in seq],
                                                     {MCGD: source_meta[MCGD]})[MCGD, "outReal"]
                    O.need(ref_value == Decimal(prior["independent_expected"]), "MUST_REPRODUCE_SAVED_MCGD_REFERENCE")
                    op = binds["groups"][rec["accepted_route"]["group"]]["operator"]
                    native = rt.module("native", Path(op["path"]))
                    analysis = mcgd_trace(seq, native, rec["minimum_prefix_bars"] - 1,
                                          source_meta[MCGD]["parameters"]["optInTimePeriod"], score_delay)
                    analysis |= {"saved_mcg_definitive_value": old, "saved_and_replayed_value_hex": old.hex(),
                                 "independent_decimal": str(ref_value), "exact_native_c_loader": op,
                                 "frozen_c_binaries": [p for p in exact_binaries.values()
                                                       if p["path"].endswith("A_复合时序与Hilbert组件_v5/source_reference.dylib")]}
                else:
                    analysis = numeric_macdfix(seq, independent, source_meta[source], exact_rows, routed, diffs)
                cases.append({"bucket": bucket, "native": n, "source": source, "saved_window": reports[bucket]["saved_closes"],
                              "saved_output": ref, "exact_ordered_756_close_dependencies": True, "analysis": analysis})
    O.need(len(O.BODY_OPENS) == 10 and set(O.BODY_OPENS.values()) == {1}, "OPEN_ONLY_4_SAVED_WINDOWS_5_OUTPUTS_AND_CALENDAR")
    return {"status": "EXACT_MCGD_C_AND_MACDFIX_B28_SAVED_REPLAY", "input_scope": scope_ref,
            "second_checker_summary": run_ref, "second_checker_algebra": check_ref,
            "b28_original_bindings": binding_ref, "b28_component": source_pin, "source_c_records": provider_pins,
            "cases": cases, "original_raw_or_D74_body_opens": 0, "historical_receipt_proven": False,
            "threshold_changed": False, "production_changed": False, "formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2, allow_nan=False))
