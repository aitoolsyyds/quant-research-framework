"""Independent high-precision arithmetic on the nine newest accepted PRICE77 buckets."""
from argparse import ArgumentParser
from collections import Counter, defaultdict
from csv import DictReader
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import gzip
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path

import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
PRODUCTION = HERE.parent / "recursive77_remaining_nine_candidate"
FINAL = PRODUCTION / "adoption_candidate/FINAL_READBACK.json"
SOURCE_NAMES = {"TALIB::DEMA", "TALIB::TEMA", "TALIB::T3", "TALIB::TRIX",
                "TALIB::MACD", "TALIB::APO", "TALIB::PPO"}
PREFIX = "2018-01-02"


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def opened(path, expected=None):
    require(path.resolve() == path and path.is_file(), "CANONICAL_SCOPE_FILE_REQUIRED")
    payload = path.read_bytes()
    actual = {"path": str(path), "bytes": len(payload), "sha256": sha256(payload).hexdigest()}
    if expected is not None:
        require(actual == ({"path": str(path)} | expected), f"ORIGINAL_STABLE_SOURCE_CHANGED:{path}")
    return payload, actual


def doc(path, expected=None):
    data, pin = opened(path, expected)
    return json.loads(data), pin


def ema(values, length):
    weight = Decimal(2) / (length + 1)
    level = sum(values[:length], Decimal(0)) / length
    output = [level]
    for x in values[length:]:
        level = (1 - weight) * level + weight * x
        output.append(level)
    return output


def expected(prices, metadata):
    with localcontext() as ctx:
        ctx.prec = 90
        result = {}
        for source in sorted(SOURCE_NAMES):
            config = metadata[source]["parameters"]
            name = source.split("::")[1]
            if name in {"DEMA", "TEMA", "TRIX", "T3"}:
                length = config["optInTimePeriod"]
                layers = [prices]
                for _ in range({"DEMA": 2, "TEMA": 3, "TRIX": 3, "T3": 6}[name]):
                    layers.append(ema(layers[-1], length))
                end = [row[-1] for row in layers]
                if name == "DEMA":
                    value = 2 * end[1] - end[2]
                elif name == "TEMA":
                    value = 3 * (end[1] - end[2]) + end[3]
                elif name == "TRIX":
                    value = 100 * (end[3] / layers[3][-2] - 1)
                else:
                    factor = Decimal.from_float(config["optInVFactor"])
                    terms = [(1 + factor) ** 3, -3 * factor * (1 + factor) ** 2,
                             3 * factor ** 2 * (1 + factor), -factor ** 3]
                    value = sum(c * x for c, x in zip(terms, end[3:7], strict=True))
                result[source, "outReal"] = value
                continue
            fast, slow = config["optInFastPeriod"], config["optInSlowPeriod"]
            slower = ema(prices, slow)
            if name == "MACD":
                faster = ema(prices[slow - fast:], fast)
                spread = [x - y for x, y in zip(faster, slower, strict=True)]
                signal = ema(spread, config["optInSignalPeriod"])[-1]
                result[source, "outMACD"] = spread[-1]
                result[source, "outMACDSignal"] = signal
                result[source, "outMACDHist"] = spread[-1] - signal
            else:
                require(config["optInMAType"] == 1, "EXPECTED_REGISTERED_EMA_SPREAD")
                spread = ema(prices, fast)[-1] - slower[-1]
                result[source, "outReal"] = spread if name == "APO" else 100 * spread / slower[-1]
    return result


def run(bucket):
    seal, seal_ref = doc(FINAL)
    require(seal["status"] == "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK"
            and seal["formal_written"] is True and seal["accepted_buckets"] == 64, "ORIGINAL_FORMAL_BOOKING_REQUIRED")
    batch, = (x for x in seal["formal_event"]["evidence"]["batches"]
              if any(row["bucket"] == bucket for row in x["terminal"]["accepted"]))
    outcome, = (x for x in batch["terminal"]["accepted"] if x["bucket"] == bucket)
    bucket_dir = PRODUCTION / "attempts" / batch["batch"] / "buckets" / f"bucket_{bucket:02d}"
    owned = bucket_dir / "run1"
    original_check, original_ref = doc(Path(outcome["independent"]["path"]), outcome["independent"])
    require(original_check["actual_exit"] == 0, "ORIGINAL_INDEPENDENT_REVIEW_MISSING")
    stage_ref = batch["terminal"]["stage"]
    stage, _ = doc(Path(stage_ref["path"]), stage_ref)
    scope_ref = stage["input"]["approved_sources"]["c96_scope_and_readplan"]
    scope, _ = doc(Path(scope_ref["path"]), scope_ref)
    source = {s["source_id"]: s for s in scope["sources"] if s["source_id"] in SOURCE_NAMES}
    coordinates = {(name, component) for name, spec in source.items() for component in spec["components"]}
    require(len(source) == 7 and len(coordinates) == 9
            and all(row["prefix_seed_date"] == PREFIX and row["actual_dependency_fields"] == ["close"]
                    for row in source.values()), "ORIGINAL_SCOPE_DEFINITIONS_CHANGED")
    end = scope["date_axis"]["observation"]
    require(end == "2020-12-31", "EXACT_ORIGINAL_FIXED_ENDPOINT_REQUIRED")
    cal_ref = scope["date_axis"]["calendar_pin"]
    calendar_bytes, _ = opened(Path(cal_ref["path"]), cal_ref)
    days = [d["session_date"] for d in DictReader(gzip.decompress(calendar_bytes).decode().splitlines())
            if PREFIX <= d["session_date"] <= end]
    require(len(days) == len(set(days)) == 756, "FIXED_APPROVED_PREFIX_CHANGED")

    book, book_ref = doc(bucket_dir / "bucket_commit.json")
    require(book["status"] == "COMPLETE_MATCH" and book["bucket"] == bucket and book["keys"] == outcome["keys"]
            and book["authority"] == batch["terminal"]["order"]["sha256"], "ORIGINAL_BUCKET_COMMIT_CHANGED")
    payload, window_ref = opened(owned / "window.parquet", book["members"]["window.parquet"])
    import pyarrow as pa
    table = pq.read_table(pa.BufferReader(payload), columns=["native_security_id", "date", "close",
                                                             "field_issue_mask", "assumed_available_at"])
    rows = defaultdict(dict)
    for r in table.to_pylist():
        day = r["date"].isoformat()
        if PREFIX <= day <= end:
            by_day = rows[r["native_security_id"]]
            require(day not in by_day, "DUPLICATE_REAL_PREFIX_OBSERVATION")
            by_day[day] = r

    target, = (r for r in scope["buckets"] if r["bucket"] == bucket)
    ids = sorted(t["native"] for t in target["targets"])
    require(ids and len(ids) == len(set(ids)) and len(ids) * 107 == outcome["keys"]
            and all(native % 64 == bucket for native in ids), "EXACT_ORIGINAL_BUCKET_SECURITY_SCOPE")
    planned = {}
    for native in ids:
        bars = [rows[native].get(day) for day in days]
        valid = all(b and b["close"] is not None and isfinite(b["close"]) and b["close"] > 0
                    and b["field_issue_mask"] & 776 == 0 for b in bars)
        if valid:
            due = datetime.fromisoformat(scope["date_axis"]["signal_at"])
            require(all(b["assumed_available_at"] is not None and b["assumed_available_at"] <= due for b in bars),
                    "ORIGINAL_DECLARED_AVAILABILITY_CROSSES_SIGNAL")
            planned[native] = expected([Decimal.from_float(b["close"]) for b in bars], source)
            require(set(planned[native]) == coordinates, "SUPPLEMENTAL_FORMULA_OUTPUTS_INCOMPLETE")
        else:
            planned[native] = {}

    summary = {name: Counter() for name in sorted(SOURCE_NAMES)}
    issues, pins = [], []
    max_error = 0.0
    for native in ids:
        path = owned / f"{native}.jsonl.gz"
        raw, pin = opened(path, book["members"][path.name])
        pins.append(pin)
        count = set()
        for text in gzip.decompress(raw).splitlines():
            row = json.loads(text)
            source_id = row["source_id"]
            if source_id not in SOURCE_NAMES:
                continue
            key = source_id, row["component_id"]
            expected_value = planned[native].get(key)
            require(key in coordinates and key not in count and row["period_id"] == end
                    and row["native_security_id"] == native and row["origin"] == "REAL"
                    and row["parameters"] == source[source_id]["parameters"], "PRODUCER_OUTPUT_KEY_OR_SCOPE_CHANGED")
            count.add(key)
            if expected_value is None:
                passed = row["status"] == "SOURCE_NULL" and row["raw"] is None
                summary[source_id]["nonfinite"] += 1
            else:
                value = float(expected_value)
                actual = row["raw"]
                difference = abs(actual - value) if isinstance(actual, (int, float)) and isfinite(actual) else float("inf")
                passed = row["status"] == "FINITE" and difference <= 1e-12 + 1e-12 * abs(value)
                max_error = max(max_error, difference)
                summary[source_id]["finite"] += 1
            if not passed:
                issues.append({"native": native, "component": list(key), "producer_status": row["status"],
                               "producer_value": row["raw"], "independent_expected": str(expected_value)})
        require(count == coordinates, "MISSING_ONE_OF_NINE_ORIGINAL_COMPONENTS")
    result = {
        "status": "PRICE77_BUCKET_ADDITIONAL_ARITHMETIC_VERIFIED" if not issues else "SUPPLEMENTAL_DIFFERENCES_PRESERVED",
        "at": datetime.now(timezone.utc).isoformat(), "bucket": bucket, "endpoint": end, "frozen_prefix": PREFIX,
        "securities": len(ids), "components": len(coordinates), "sources": summary,
        "finite": sum(r["finite"] for r in summary.values()), "nonfinite": sum(r["nonfinite"] for r in summary.values()),
        "max_abs_error": max_error if isfinite(max_error) else None, "differences": issues,
        "original_formal": seal_ref, "original_independent_ema_rsi": original_ref, "committed_bucket": book_ref,
        "frozen_scope": scope_ref, "emitted_window": window_ref, "verified_output_files": pins,
        "new_formal_credit": 0, "all_77_independent": False, "actual_historical_receipt_proven": False,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 2 if issues else 0


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", type=int, choices=(4, 15, 44, 21, 13, 56, 34, 33, 37), default=37)
    raise SystemExit(run(parser.parse_args().bucket))
