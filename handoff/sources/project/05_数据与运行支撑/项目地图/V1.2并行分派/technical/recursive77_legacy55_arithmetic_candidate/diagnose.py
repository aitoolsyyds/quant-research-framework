"""Diagnose the largest legacy absolute error and tolerance ratio on saved windows."""
from csv import DictReader
from decimal import Decimal, localcontext
import gzip
import importlib.util
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import old_buckets as O

DIFF_SHA = "450183c93fb05e972b98e0dae47e6d665683c11204dfd9187a8957593497cabd"
INDEX_SHA = "7897cce49f6eb5f078f5351b9a47e9a2318dab1d20acb10bdb37ef9ecd12ad64"
B28 = O.STAGE / "B_递归77共享上下文_v28/bindings.json"
B28_SHA = "f2df7e111d0988fae65ee2dd2d8170f41ae71c5dc38d4f8a3ce5239a59c3a7e7"


def sealed(path, digest):
    return O.record(path, {"bytes": path.stat().st_size, "sha256": digest})


def load_source(ref, name):
    path = Path(ref["path"])
    raw, _ = O.bytes_pin(path, ref)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    exec(compile(raw, str(path), "exec"), vars(module))
    return module


def details(source, points, meta, calc):
    with localcontext() as ctx:
        ctx.prec = 90
        f, s = (meta[k] for k in ("optInFastPeriod", "optInSlowPeriod"))
        offset = s - f if source == "TALIB::MACD" else 0
        slow = calc.ema(points, s)
        fast = calc.ema(points[offset:], f)
        spread = [x - y for x, y in zip(fast[s - offset - f:], slow, strict=True)]
        if source == "TALIB::APO":
            return {"outReal": spread[-1]}
        signal = calc.ema(spread, meta["optInSignalPeriod"])[-1]
        return {"outMACD": spread[-1], "outMACDSignal": signal, "outMACDHist": spread[-1] - signal}


def subtract(a, b):
    with localcontext() as ctx:
        ctx.prec = 90
        return a - b


def inspect_case(bucket, native, recorded, files, days, meta, producer, independent):
    import pyarrow as pa
    import pyarrow.parquet as pq
    window = files["window"]
    result = files["numeric_output_pins_stat_only"][str(native)]
    payload, _ = O.bytes_pin(Path(window["path"]), window)
    table = pq.read_table(pa.BufferReader(payload), columns=["native_security_id", "date", "close", "field_issue_mask",
        "original_row_group", "original_row_offset", "source_row_id"])
    selected = [r for r in table.to_pylist() if r["native_security_id"] == native
                and O.PREFIX <= r["date"].isoformat() <= O.ENDPOINT]
    window_dates = {r["date"].isoformat(): r for r in selected}
    O.need(len(window_dates) == len(selected) == 756 and sorted(window_dates) == days, "EXACT_FULL_OWNED_PREFIX_REQUIRED")
    prefix = [window_dates[d] for d in days]
    prices = [r["close"] for r in prefix]
    O.need(all(p > 0 and r["field_issue_mask"] & 776 == 0 for p, r in zip(prices, prefix, strict=True)), "VALID_PRICE_PREFIX")
    ordered_leaves = ["B54_REAL:P:" + ":".join(str(r[k]) for k in ("original_row_group", "original_row_offset", "source_row_id"))
                      + ":close" for r in prefix]
    payload, _ = O.bytes_pin(Path(result["path"]), result)
    raw_rows = {(r["source_id"], r["component_id"]): r for r in map(json.loads, gzip.decompress(payload).splitlines())
                if r["source_id"] in meta}
    exact = list(map(Decimal.from_float, prices))
    centered_exact = [subtract(p, exact[0]) for p in exact]
    centered_rounded = [Decimal.from_float(p - prices[0]) for p in prices]
    case = []
    for source, config in meta.items():
        declared = config["components"]
        expected = details(source, exact, config["parameters"], independent)
        exact_center = details(source, centered_exact, config["parameters"], independent)
        rounded_center = details(source, centered_rounded, config["parameters"], independent)
        same_producer = producer.endpoint(source.split("::")[1].lower(), prices, config["parameters"])
        for component, projected in zip(declared, same_producer, strict=True):
            row = raw_rows[source, component]
            original = row["raw"]
            O.need(row["dependency_locators"] == ordered_leaves and row["parameters"] == config["parameters"]
                   and row["route_id"] == config["route_id"] and row["project_version"] == config["project_version"]
                   and row["seed_identity"]["seed_date"] == O.PREFIX and row["prefix_bars"] == len(days),
                   "SAME_ORIGINAL_ORDERED_DEPENDENCIES_SEED_ROUTE_AND_PARAMS")
            prior = next((d for d in recorded if (d["source"], d["component"]) == (source, component)), None)
            if prior:
                O.need(prior["value"].hex() == original.hex()
                       and float(prior["expected"]).hex() == float(expected[component]).hex(), "INDEPENDENT_REFERENCE_DRIFT")
            O.need(projected.hex() == original.hex()
                   and float(exact_center[component]).hex() == float(expected[component]).hex(), "IMPLEMENTATION_REPRODUCTION_OR_ANCHOR_INVARIANCE")
            center_loss = subtract(rounded_center[component], exact_center[component])
            binary64_recurrence_loss = subtract(Decimal.from_float(projected), rounded_center[component])
            case.append({"source": source, "component": component, "previously_outside_threshold": prior is not None,
                         "original_float_hex": original.hex(), "frozen_producer_replay_float_hex": projected.hex(),
                         "independent_decimal": str(expected[component]), "anchor_invariant_decimal_at_output_precision": True,
                         "difference_from_binary64_anchor_subtraction": str(center_loss),
                         "difference_from_following_binary64_recurrence_and_subtractions": str(binary64_recurrence_loss),
                         "total_difference": str(subtract(Decimal.from_float(original), expected[component]))})
    return {"bucket": bucket, "native": native, "window": window, "original_security_output": result, "days": len(days),
            "first_anchor_close": prices[0], "last_close": prices[-1], "min_close": min(prices), "max_close": max(prices),
            "ordered_close_leaf_positions_match": True, "components": case}


def run():
    O.guard()
    diff, diff_ref = sealed(O.HERE / "DIFFERENCES.json", DIFF_SHA)
    index, index_ref = sealed(O.HERE / "ACTUAL_INVENTORY.json", INDEX_SHA)
    scopes = {r["bucket"]: r for r in index["buckets"]}
    wanted = {(d["bucket"], d["native"]) for d in (diff["largest_failed_absolute_error"], diff["largest_failed_threshold_ratio"])}
    assert wanted == {(22, 192598), (51, 187699)}
    fixed, scope_ref = O.record(O.C96, scopes[22]["original_scope"])
    meta = {r["source_id"]: r for r in fixed["sources"] if r["source_id"] in {"TALIB::MACD", "TALIB::APO"}}
    bindings, binding_ref = sealed(B28, B28_SHA)
    for source, m in meta.items():
        rt = bindings["records"][source]["accepted_route"]
        assert m["project_version"] == rt["project_version"] and m["route_id"] == rt["route_id"]
    source_pins = [r for r in bindings["public_code_pins"] if
                   r["path"].endswith(("A_复合时序与Hilbert组件_v5/stable_project.py", "A_复合时序与Hilbert组件_v5/stable_fosc.py"))]
    assert len(source_pins) == 2
    for ref in sorted(source_pins, key=lambda r: r["path"]):
        loaded = load_source(ref, Path(ref["path"]).stem)
    producer = sys.modules["stable_project"]
    independent = load_source({"path": str(O.ALGEBRA), "bytes": O.ALGEBRA.stat().st_size,
                               "sha256": O.ALGEBRA_SHA}, "_existing_decimal_kernel")
    cal = fixed["date_axis"]["calendar_pin"]
    O.ALLOWED_BODIES.add(Path(cal["path"]))
    raw, _ = O.bytes_pin(Path(cal["path"]), cal)
    days = [r["session_date"] for r in DictReader(gzip.decompress(raw).decode().splitlines())
            if O.PREFIX <= r["session_date"] <= O.ENDPOINT]
    reports = []
    for bucket, native in sorted(wanted):
        files = scopes[bucket]
        O.ALLOWED_BODIES.update(Path(ref["path"]) for ref in
                                (files["window"], files["numeric_output_pins_stat_only"][str(native)]))
        old = [d for d in diff["differences"] if (d["bucket"], d["native"]) == (bucket, native)]
        reports.append(inspect_case(bucket, native, old, files, days, meta, producer, independent))
    assert len(O.BODY_OPENS) == 5 and set(O.BODY_OPENS.values()) == {1}
    return {"status": "LARGEST_DIFFERENCES_REPRODUCED_IN_FROZEN_BINARY64_NUMERIC_PATH",
            "sealed_differences": diff_ref, "sealed_inventory": index_ref, "scope": scope_ref,
            "original_source_bindings": binding_ref, "actual_producer_source_pins": source_pins, "cases": reports,
            "opened_only_calendar_and_two_owned_window_output_pairs": True, "original_raw_and_D74_body_opens": 0,
            "original_result_and_tolerance_changed": False, "new_formal_credit": 0}


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2, allow_nan=False))
