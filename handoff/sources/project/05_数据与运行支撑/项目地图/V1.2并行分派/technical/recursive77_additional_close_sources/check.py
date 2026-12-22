"""Independently recompute six frozen PRICE77 sources on the nine newest buckets."""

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

import pyarrow as pa
import pyarrow.parquet as pq


BASE = Path(__file__).resolve().parent.parent / "recursive77_remaining_nine_candidate"
FINAL = BASE / "adoption_candidate/FINAL_READBACK.json"
BUCKETS = (4, 15, 44, 21, 13, 56, 34, 33, 37)
SOURCES = {f"TALIB::{name}" for name in ("CMO", "KAMA", "MACDFIX", "MCGD", "RMA", "ZLEMA")}
START = "2018-01-02"
END = "2020-12-31"
ZERO = Decimal(0)


def read(path, pinned=None):
    if path.resolve() != path or not path.is_file():
        raise ValueError(f"Expected saved canonical artifact: {path}")
    payload = path.read_bytes()
    reference = {"path": str(path), "bytes": len(payload), "sha256": sha256(payload).hexdigest()}
    if pinned is not None and reference != ({"path": str(path)} | pinned):
        raise ValueError(f"Changed saved artifact: {path}")
    return payload, reference


def load(path, pinned=None):
    data, reference = read(path, pinned)
    return json.loads(data), reference


def smooth(values, length, weight):
    level = sum(values[:length], ZERO) / length
    output = [level]
    for value in values[length:]:
        level += weight * (value - level)
        output.append(level)
    return output


def kama(prices, length):
    moves = [abs(b - a) for a, b in zip(prices, prices[1:])]
    slow = Decimal(2) / 31
    fast_delta = Decimal(2) / 3 - slow
    variation = sum(moves[:length], ZERO)
    level = prices[length - 1]
    for i in range(length, len(prices)):
        if i > length:
            variation += moves[i - 1] - moves[i - length - 1]
        displacement = abs(prices[i] - prices[i - length])
        efficiency = min(Decimal(1), displacement / variation) if variation else Decimal(1)
        level += (slow + fast_delta * efficiency) ** 2 * (prices[i] - level)
    return level


def mcginley(prices, length):
    level = prices[0]
    for price in prices[1:]:
        if not level or not price:
            continue
        ratio = price / level
        ratio_64 = float(ratio)
        square_64 = ratio_64 * ratio_64
        denominator_64 = length * (square_64 * square_64)
        if not denominator_64 or not isfinite(denominator_64):
            continue
        updated = level + (price - level) / (length * ratio ** 4)
        if isfinite(float(updated)):
            level = updated
    return level


def expected(prices, definitions):
    with localcontext() as context:
        context.prec = 90
        result = {}
        for source, spec in definitions.items():
            parameters = spec["parameters"]
            name = source.split("::")[1]
            if name == "MACDFIX":
                start_at = 26 - 12
                fast = smooth(prices[start_at:], 12, Decimal("0.15"))
                slow = smooth(prices, 26, Decimal("0.075"))
                forces = [a - b for a, b in zip(fast, slow, strict=True)]
                period = parameters["optInSignalPeriod"]
                signal = smooth(forces, period, Decimal(2) / (period + 1))[-1]
                result[source, "outMACD"] = forces[-1]
                result[source, "outMACDSignal"] = signal
                result[source, "outMACDHist"] = forces[-1] - signal
                continue
            length = parameters["optInTimePeriod"]
            if name == "CMO":
                changes = [b - a for a, b in zip(prices, prices[1:])]
                weight = Decimal(1) / length
                gain = smooth([max(ZERO, x) for x in changes], length, weight)[-1]
                loss = smooth([max(ZERO, -x) for x in changes], length, weight)[-1]
                value = 100 * (gain - loss) / (gain + loss) if gain + loss else ZERO
            elif name == "KAMA":
                value = kama(prices, length)
            elif name == "MCGD":
                value = mcginley(prices, length)
            elif name == "RMA":
                value = smooth(prices, length, Decimal(1) / length)[-1]
            else:
                lag = (length - 1) // 2
                adjusted = [2 * prices[i] - prices[i - lag] for i in range(lag, len(prices))]
                value = smooth(adjusted, length, Decimal(2) / (length + 1))[-1]
            result[source, "outReal"] = value
        return result


def run(bucket):
    formal, formal_ref = load(FINAL)
    if formal["status"] != "PRICE77_64_FIXED_ENDPOINT_BUCKETS_FORMALLY_READ_BACK" or not formal["formal_written"]:
        raise ValueError("The frozen endpoint must be formally checked first")
    batch, = (item for item in formal["formal_event"]["evidence"]["batches"]
              if any(r["bucket"] == bucket for r in item["terminal"]["accepted"]))
    terminal = batch["terminal"]
    stage_ref = terminal["stage"]
    stage, _ = load(Path(stage_ref["path"]), stage_ref)
    scope_ref = stage["input"]["approved_sources"]["c96_scope_and_readplan"]
    scope, _ = load(Path(scope_ref["path"]), scope_ref)
    axis = scope["date_axis"]
    definitions = {row["source_id"]: row for row in scope["sources"] if row["source_id"] in SOURCES}
    keys = {(source, component) for source, row in definitions.items() for component in row["components"]}
    if (set(definitions) != SOURCES or len(keys) != 8 or axis["observation"] != END
            or any((r["prefix_seed_date"], r["prefix_sessions"], r["actual_dependency_fields"])
                   != (START, 756, ["close"]) for r in definitions.values())):
        raise ValueError("Unexpected frozen formula or time scope")
    calendar_ref = axis["calendar_pin"]
    calendar, _ = read(Path(calendar_ref["path"]), calendar_ref)
    days = [r["session_date"] for r in DictReader(gzip.decompress(calendar).decode().splitlines())
            if START <= r["session_date"] <= END]
    if len(days) != 756 or days != sorted(set(days)) or (days[0], days[-1]) != (START, END):
        raise ValueError("Unexpected frozen trading dates")

    shard = BASE / "attempts" / batch["batch"] / "buckets" / f"bucket_{bucket:02}"
    owned = shard / "run1"
    book, book_ref = load(shard / "bucket_commit.json")
    (target,) = (r for r in scope["buckets"] if r["bucket"] == bucket)
    ids = sorted(r["native"] for r in target["targets"])
    if (book["status"] != "COMPLETE_MATCH" or book["bucket"] != bucket or book["keys"] != 107 * len(ids)
            or book["authority"] != terminal["order"]["sha256"] or len(set(ids)) != len(ids)
            or any(native % 64 != bucket for native in ids)):
        raise ValueError("Unexpected frozen shard identity")
    window, window_ref = read(owned / "window.parquet", book["members"]["window.parquet"])
    columns = ["native_security_id", "date", "close", "field_issue_mask", "assumed_available_at"]
    bars = defaultdict(dict)
    for row in pq.read_table(pa.BufferReader(window), columns=columns).to_pylist():
        date = row["date"].isoformat()
        if START <= date <= END:
            by_date = bars[row["native_security_id"]]
            if date in by_date:
                raise ValueError("Duplicate saved close observation")
            by_date[date] = row

    counts, differences, inputs = defaultdict(Counter), [], []
    due = datetime.fromisoformat(axis["signal_at"])
    for native in ids:
        prefix = [bars[native].get(day) for day in days]
        complete = all(r and r["close"] is not None and isfinite(r["close"]) and r["close"] > 0
                       and r["field_issue_mask"] & 776 == 0 for r in prefix)
        target = {}
        if complete:
            if any(r["assumed_available_at"] is None or r["assumed_available_at"] > due for r in prefix):
                raise ValueError("Saved input is later than the frozen decision")
            target = expected([Decimal.from_float(r["close"]) for r in prefix], definitions)
            if set(target) != keys:
                raise ValueError("Independent oracle did not emit every component")
        output_path = owned / f"{native}.jsonl.gz"
        output, output_ref = read(output_path, book["members"][output_path.name])
        inputs.append(output_ref)
        seen = set()
        for line in gzip.decompress(output).splitlines():
            row = json.loads(line)
            source = row["source_id"]
            if source not in definitions:
                continue
            key = source, row["component_id"]
            if (key not in keys or key in seen or row["native_security_id"] != native or row["period_id"] != END
                    or row["origin"] != "REAL" or row["signal_available_at"] != axis["signal_at"]
                    or row["actual_available_at"] is not None or row["actual_published_at"] is not None
                    or row["seed_identity"]["seed_date"] != START or row["prefix_bars"] != 756
                    or any(row[field] != definitions[source][field]
                           for field in ("source_version", "project_version", "route_id", "parameters"))):
                raise ValueError(f"Unexpected saved output coordinates for {native}, {key}")
            seen.add(key)
            calculated = target.get(key)
            actual = row["raw"]
            if calculated is None:
                passed = row["status"] == "SOURCE_NULL" and actual is None
                counts[source]["source_null"] += 1
            else:
                reference = float(calculated)
                passed = (row["status"] == "FINITE" and type(actual) in (int, float) and isfinite(actual)
                          and abs(actual - reference) <= 1e-12 + 1e-12 * abs(reference))
                counts[source]["finite"] += 1
            if not passed:
                differences.append({"native": native, "source": source, "component": key[1],
                                    "producer_status": row["status"], "producer_value": actual,
                                    "independent_expected": str(calculated)})
        if seen != keys:
            raise ValueError(f"Missing saved component for {native}")
    return {"status": "DIFFERENCES_PRESERVED" if differences else "INDEPENDENT_SCOPE_MATCH",
            "checked_at": datetime.now(timezone.utc).isoformat(), "bucket": bucket, "endpoint": END,
            "securities": len(ids), "sources": counts, "comparisons": len(ids) * len(keys),
            "differences": differences, "formal_endpoint": formal_ref, "saved_bucket": book_ref,
            "saved_closes": window_ref, "saved_outputs": inputs, "frozen_scope": scope_ref,
            "actual_historical_receipt_proven": False, "new_formal_credit": 0}


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True, choices=BUCKETS, type=int)
    report = run(parser.parse_args().bucket)
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    raise SystemExit(2 if report["differences"] else 0)
