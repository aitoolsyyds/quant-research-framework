"""Recompute only unsigned daily6 buckets with the frozen production and oracle."""

import argparse
from collections import Counter
from decimal import localcontext
from fractions import Fraction
import json
import math
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import numpy as np

from audit_first_fiscal_reuse import ROOT, hash_file
from calculation527.catalog import NATIVE, registry
from cross_reference_audit import month_roster, year_qa
from fiscal_independent_202503 import checked
from quant_pilot.price265_workspace import load_module


FIELDS = ("open", "high", "low", "close", "volume")
WINDOWS = {
    "006": {"open": range(10), "volume": range(10)},
    "023": {"high": range(20)},
    "026": {"high": range(11), "volume": range(11)},
    "035": {"close": range(33), "high": range(16), "low": range(16), "volume": range(32)},
    "053": {f: (0, 9) for f in ("high", "low", "close")},
    "054": {f: (0,) for f in ("open", "high", "low", "close")},
}
INPUT_STATES = ("NO_OBSERVATION", "VALID", "SOURCE_NULL", "G2_PURPOSE_QUALITY", "PRICE_ROLE_DOMAIN",
                "NEXT_SESSION_ASSUMPTION_UNPROVED", "INPUT_AFTER_OWN_ASOF", "UNKNOWN_ASSUMED_CLOCK")


def read_scope(year):
    _, qa = year_qa(year)
    capsule = json.loads(checked(qa["capsule"]).read_text())
    request = json.loads(checked(capsule["request"]).read_text())
    module = load_module("_workspace_daily6_runtime", checked(request["code"]["runtime"]))
    runtime = module.Runtime()
    members = {Path(p["path"]).stem: np.load(checked(p), mmap_mode="r", allow_pickle=False)
               for p in capsule["files"]}
    native_mask = capsule["model"]["output_mask"]
    with np.load(checked(native_mask), allow_pickle=False) as data:
        sorted_native = data["native"].tolist()
        output = {d: row.copy() for d, row in zip(data["observations"].tolist(), data["state"], strict=True)}
        qualification_at = dict(zip(data["observations"].tolist(), data["date"].tolist(), strict=True))
    positions = {int(n): i for i, n in enumerate(sorted_native)}
    column = {f"SHARADAR:{sorted_native[i]}": j for j, i in enumerate(capsule["native_columns"])}
    calendar = json.loads(checked(capsule["model"]["calendar"]).read_text())["calendar"]
    calendar_index = {d["period_id"]: i for i, d in enumerate(calendar)}
    frozen = {sid: r["current_version"] for sid, r in registry() if sid.rsplit(":", 1)[-1] in WINDOWS
              and sid.startswith("FORMULAIC101:")}
    assert len(frozen) == 6
    scope_path = ROOT.parent / "因子研究与量化选股/V1.2全量验收/remaining_scopes_current.json"
    unsigned = {r[0] for r in json.loads(scope_path.read_text())["axes"]["daily6"]["missing"].get(str(year), [])}
    return (qa["capsule"], capsule, module, runtime, members, output, qualification_at, positions, column,
            calendar, calendar_index, frozen, scope_path, unsigned)


def oracle_class(kind, leaf, count):
    stage = NATIVE.parent
    family = "C_Formulaic历史价格变化率八项_v6" if kind == "035" else "C_Formulaic五项时序计算_v3"
    directory = stage / family
    manifest = json.loads((directory / "delivery_manifest.json").read_text())
    pin = manifest["files"]["oracle.py"]
    oracle = load_module("_workspace_daily6_independent_" + kind, checked(pin)).SourceASTOracle

    class TypedOracle(oracle):
        def __init__(self):
            super().__init__({}, [], {})

        def get(self, native, at, field):
            if not 0 <= at < count:
                return None
            if field == "returns":
                close = self.get(native, at, "close")
                lag = self.get(native, at - 1, "close")
                return None if close is None or lag is None else (close - lag) / lag
            value, state, _, _ = leaf(native, at, field)
            return Fraction.from_float(value) if state == "VALID" else None

    return TypedOracle(), pin


def market_leaf(members, column, calendar):
    def read(native, at, field):
        i, k = column[native], FIELDS.index(field)
        state = int(members["states"][i, at, k])
        source = int(members["source_ordinals"][i, at])
        assert source >= 0 if state else source < 0
        return (float(members["values"][i, at, k]) if state == 1 else None,
                "SOURCE_NULL" if state == 0 else INPUT_STATES[state], calendar[at]["input_ready_at"],
                source if state else ["COVERED_NO_OBSERVATION", native, calendar[at]["period_id"], field])
    return read


def expects_hold(kind, leaf, native, period):
    return any(leaf(native, period - lag, field)[1] not in ("VALID", "SOURCE_NULL")
               for field, lags in WINDOWS[kind].items() for lag in lags if period >= lag)


def run_day(day, scope, rosters):
    (capsule_pin, capsule, module, runtime, members, output, qualification_at, positions, column, calendar,
     calendar_index, frozen, scope_path, unsigned) = scope
    folder = ROOT / "runs" / f"formulaic-daily6-missing-{day}"
    roster, roster_hash = rosters[day[:7].replace("-", "")]
    possible = [n for n in roster if n % 64 in unsigned]
    target = [f"SHARADAR:{n}" for n in possible if n in positions and int(output[day][positions[n]]) == 1]
    assert all(n in column for n in target)
    period = calendar_index[day]
    signal = calendar[period]["input_ready_at"]
    assert calendar[calendar_index[qualification_at[day]]]["close_at"] == signal
    if folder.exists():
        receipt = json.loads((folder / "receipt.json").read_text())
        assert receipt["raw_sha256"] == hash_file(folder / "raw.jsonl")
        assert receipt["roster_sha256"] == roster_hash and receipt["input_capsule"] == capsule_pin
        assert receipt["keys_verified"] == len(target) * len(frozen) and receipt["original_axis_sha256"] == hash_file(scope_path)
        return receipt

    leaf = market_leaf(members, column, calendar)

    schedule = {"period_id": day, "asof_index": period, "output_ids": target,
                "signal_available_at": signal, "eligibility_known_at": signal}
    # These six ASTs contain only time-series operators. Any accidental rank
    # access will encounter an unbound pool and fail the independent comparison.
    ctx = module.RealContext(target, calendar, [{"members": []}] * len(calendar), schedule, "daily")
    ctx.runtime = runtime
    ctx.leaf_provider = leaf
    rows, states, oracle_pins = [], Counter(), {}
    for sid, version in frozen.items():
        kind = sid.rsplit(":", 1)[1]
        oracle, pin = oracle_class(kind, leaf, len(calendar))
        oracle_pins[kind] = pin
        req = runtime.c.request(sid)
        assert req["project_version"] == version
        spec = runtime.c.SPECS[sid]
        formula = spec["exact_formula"]["expression_tree"]
        result = runtime.c.calculate(req, ctx)
        assert not any(d["nodes"] for d in result["diagnostics"])
        assert {r["security_id"] for r in result["rows"]} == set(target)
        with localcontext() as decimal:
            decimal.prec = 100
            for item in result["rows"]:
                native = item["security_id"]
                expected_held = expects_hold(kind, leaf, native, period)
                expected = None if expected_held else oracle.ev(formula, native, period)
                status = "HELD" if expected_held else "NULL" if expected is None else "VALID"
                got = item["raw"]
                assert item["status"] == status, (day, sid, item["status"], status)
                assert (got is None and expected is None) or (got is not None and expected is not None
                       and math.isclose(got, float(expected), rel_tol=1e-11, abs_tol=1e-12)), (day, sid)
                assert item["origin"] == "REAL" and item["signal_available_at"] == signal
                rows.append({**item, "component_id": "raw", "actual_available_at": None, "actual_published_at": None})
                states[status] += 1
    assert len(rows) == len(target) * len(frozen)
    with TemporaryDirectory(dir=folder.parent, prefix=".daily6-") as scratch:
        temp = Path(scratch) / "result"
        temp.mkdir()
        with (temp / "raw.jsonl").open("w") as stream:
            for item in rows:
                stream.write(json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n")
        receipt = {"day": day, "target_roster": 400, "unsigned_stock_seats": len(possible),
                   "unsigned_qualified_seats": len(target), "keys_verified": len(rows), "states": dict(states),
                   "roster_sha256": roster_hash, "archive_clock": signal, "input_capsule": capsule_pin,
                   "original_axis_sha256": hash_file(scope_path), "oracle_pins": oracle_pins,
                   "raw_sha256": hash_file(temp / "raw.jsonl"), "actual_historical_publication_verified": False}
        (temp / "receipt.json").write_text(json.dumps(receipt, ensure_ascii=False, indent=2) + "\n")
        temp.rename(folder)
    return receipt


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--year", type=int, choices=(2024, 2025), default=2025)
    parser.add_argument("--day")
    args = parser.parse_args()
    dataset = read_scope(args.year)
    all_days = sorted(dataset[5])
    rosters = {f"{args.year}{m:02d}": month_roster(f"{args.year}{m:02d}") for m in range(1, 13)}
    for day in [args.day] if args.day else all_days:
        if int(subprocess.check_output(["sysctl", "-n", "kern.memorystatus_vm_pressure_level"])) > 1:
            raise SystemExit(f"Resume daily6 when memory pressure falls ({day})")
        result = run_day(day, dataset, rosters)
        print({k: result[k] for k in ("day", "keys_verified", "states")}, flush=True)
