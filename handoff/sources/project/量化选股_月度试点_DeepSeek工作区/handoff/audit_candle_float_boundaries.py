"""Adjudicate reviewed binary64 threshold ties without touching candle shards."""

from datetime import date
from fractions import Fraction
import gzip
from hashlib import sha256
import json
import math
from pathlib import Path

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import OHLC, ORACLE_PINS, SOURCE, pilot_inputs, price, typed_quotes
from candle_boundary_rules import BOUNDARY_RULES
from candle_full_dispatch import atomic_json


def comparison(sid, oracle, columns):
    op, prior, close = columns["open"][-2], columns["close"][-2], columns["close"][-1]
    if sid == "TALIB::CDLMORNINGSTAR":
        op, prior = columns["open"][-3], columns["close"][-3]
        penetration = BOUNDARY_RULES[sid][2]["optInPenetration"]
        double_threshold = prior + abs(prior - op) * penetration
        exact_threshold = Fraction(prior) + abs(Fraction(prior) - Fraction(op)) * Fraction(penetration)
        return close, double_threshold, Fraction(close) - exact_threshold
    if sid == "TALIB::CDLMATCHINGLOW":
        index = len(columns["close"]) - 2
        double_threshold = prior + oracle.Oracle(columns, rational=False).threshold("Equal", index)
        exact_threshold = Fraction(prior) + oracle.Oracle(columns).threshold("Equal", index)
        return close, double_threshold, Fraction(close) - exact_threshold
    if sid in {"TALIB::CDLHANGINGMAN", "TALIB::CDLHAMMER"}:
        x = min(columns["open"][-1], close)
        hanging = sid == "TALIB::CDLHANGINGMAN"
        prior_extreme = columns["high" if hanging else "low"][-2]
        direction = -1 if hanging else 1
        index = len(columns["close"]) - 2
        double_threshold = prior_extreme + direction * oracle.Oracle(columns, rational=False).threshold("Near", index)
        exact_threshold = Fraction(prior_extreme) + direction * oracle.Oracle(columns).threshold("Near", index)
        return x, double_threshold, direction * (Fraction(x) - exact_threshold)
    direction = -1 if sid == "TALIB::CDLDARKCLOUDCOVER" else 1
    double_threshold = prior + direction * abs(prior - op) * 0.5
    exact_threshold = Fraction(prior) + direction * abs(Fraction(prior) - Fraction(op)) / 2
    return close, double_threshold, direction * (Fraction(close) - exact_threshold)


def main():
    handoff = ROOT / "handoff"
    report = json.loads((handoff / "61项蜡烛图Section明细对账.json").read_bytes())
    evidence = report["exception_evidence"]
    details = ROOT / evidence["path"]
    assert hash_file(details) == evidence["sha256"]
    for name, digest in ORACLE_PINS.items():
        assert hash_file(SOURCE / name) == digest
    oracle = price.load_module("_audit_dark_cloud_predicate", SOURCE / "predicate_oracle.py")
    contracts = {sid: oracle.CFG["functions"][sid] for sid in BOUNDARY_RULES}
    for sid, contract in contracts.items():
        c_path = Path(contract["source_C"]["path"])
        assert hash_file(c_path) == contract["source_C"]["sha256"]
        assert contract["parameters"] == BOUNDARY_RULES[sid][2]
    native = price.load_module("_audit_dark_cloud_binary", SOURCE / "native.py")
    binary = SOURCE / "source_reference.dylib"
    compile_receipt = json.loads((SOURCE / "compile_receipt.json").read_bytes())
    assert compile_receipt["fixed_C_bodies_unchanged"] and compile_receipt["library"]["sha256"] == hash_file(binary)
    calendar = sorted(pilot_inputs.calendar())
    store = pilot_inputs.store_manifest()
    proved, still_pending = [], []

    with gzip.open(details, "rt", encoding="utf-8") as stream:
        for row in map(json.loads, stream):
            sid = row["source_id"]
            if sid not in BOUNDARY_RULES or row["status"] != "HELD_INDEPENDENT_DISAGREEMENT":
                continue
            contract = contracts[sid]
            native_value, rational_value, _, cause = BOUNDARY_RULES[sid]
            endpoint = date.fromisoformat(row["period_id"])
            native_id = int(row["security_id"].split(":")[1])
            i = calendar.index(endpoint)
            dates = calendar[i + 1 - contract["container_bars"]: i + 1]
            observations = typed_quotes([native_id], dates[0], dates[-1], store)
            assert all(not observations[native_id, day]["field_issue_mask"] & price.MASK[field]
                       for day in dates for field in OHLC)
            columns = {field: [observations[native_id, day][field] for day in dates] for field in OHLC}
            compared, boundary, exact_gap = comparison(sid, oracle, columns)
            native_start, values = native.call(sid, columns)
            exact = oracle.answer(sid, columns)
            double_precision = oracle.answer(sid, columns, rational=False)
            if not (compared == boundary and 0 < exact_gap <= Fraction(math.ulp(compared)) / 2
                    and native_start == contract["lookback"] and values == [native_value]
                    and double_precision == native_value and exact == rational_value
                    and row["native_result"] == ["FINITE", native_value]
                    and row["independent_result"] == ["FINITE", rational_value]):
                still_pending.append(row)
                continue
            receipt = ROOT / row["evidence"]
            receipt_digest = hash_file(receipt)
            recorded = json.loads(receipt.read_bytes())
            assert recorded["raw_sha256"] == hash_file(receipt.with_name("raw.jsonl.gz"))
            assert recorded["snapshot_id"] == store["snapshot_id"]
            proved.append({"security_id": row["security_id"], "period_id": row["period_id"], "source_id": sid,
                           "component_id": row["component_id"], "status": "FINITE", "raw": native_value,
                           "receipt": row["evidence"], "receipt_sha256": receipt_digest,
                           "input_sha256": sha256(json.dumps(columns, sort_keys=True).encode()).hexdigest(),
                           "frozen_source_sha256": contract["source_C"]["sha256"],
                           "exact_gap": str(exact_gap), "double_precision_predicate": double_precision,
                           "rational_predicate": exact,
                           "reason": cause})
    result = {"source_manifest_sha256": hash_file(SOURCE / "delivery_manifest.json"),
              "exception_input_sha256": evidence["sha256"],
              "proved": proved, "unresolved": still_pending}
    output = handoff / "蜡烛图浮点边界复核.json"
    atomic_json(output, result)
    assert json.loads(output.read_bytes()) == result
    print({"verified_binary64_ties": len(proved), "still_pending": len(still_pending)}, flush=True)


if __name__ == "__main__":
    main()
