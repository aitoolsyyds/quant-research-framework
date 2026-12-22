"""Resolve proven binary64 branch differences in the registered Formulaic slopes."""

from datetime import date
from fractions import Fraction
import gzip
from hashlib import sha256
import json
import math

from audit_first_fiscal_reuse import ROOT, hash_file
from candle53_cohort import typed_quotes
from candle_full_dispatch import atomic_json
from price6_corrections_cohort import CLOSE, independent, typed_value
from quant_pilot import pilot_inputs


def floating_branch(sid, values):
    latest, lag1, lag10, lag20 = values[-1], values[-2], values[-11], values[0]
    first, second = lag20 - lag10, lag10 - latest
    left, right = first / 10, second / 10
    slope = left - right
    change = lag1 - latest
    if sid == "FORMULAIC101:046":
        result = -1.0 if slope > 0.25 else 1.0 if slope < 0.0 else change
        thresholds = (Fraction(1, 4), Fraction(0))
    else:
        selected = Fraction(-1, 10) if sid.endswith("049") else Fraction(-1, 20)
        result = 1.0 if slope < float(selected) else change
        thresholds = (selected,)
    exact = (Fraction(lag20) - 2 * Fraction(lag10) + Fraction(latest)) / 10
    bound = sum((Fraction(math.ulp(v)) for v in (first, second)), Fraction()) / 20
    bound += sum((Fraction(math.ulp(v)) for v in (left, right, slope)), Fraction()) / 2
    near = [t for t in thresholds if abs(exact - t) <= bound + abs(Fraction(float(t)) - t)]
    return result, exact, slope, near


def main():
    run = ROOT / "runs/price6-corrections-progress.json"
    progress = json.loads(run.read_bytes())
    calendar = pilot_inputs.calendar()
    days = sorted(calendar)
    offsets = {day: i for i, day in enumerate(days)}
    ready = pilot_inputs.delivery_index(days, calendar)
    snapshot = pilot_inputs.store_manifest()
    proved, pending = [], []
    for name, checksum in progress["completed"].items():
        folder = ROOT / "runs" / name
        receipt = folder / "receipt.json"
        assert hash_file(receipt) == checksum
        details = json.loads(receipt.read_bytes())
        if not details["states"].get("HELD_INDEPENDENT_DISAGREEMENT"):
            continue
        raw = folder / "raw.jsonl.gz"
        assert hash_file(raw) == details["raw_sha256"]
        observed = 0
        with gzip.open(raw, "rt", encoding="utf-8") as stream:
            for row in map(json.loads, stream):
                if row["state"] != "HELD_INDEPENDENT_DISAGREEMENT":
                    continue
                observed += 1
                evidence = {k: row[k] for k in ("source_id", "security_id", "period_id", "component_id",
                                                "observed", "independent")}
                evidence["receipt"] = str(receipt.relative_to(ROOT))
                evidence["receipt_sha256"] = checksum
                sid = row["source_id"]
                if sid not in CLOSE:
                    pending.append(evidence)
                    continue
                day = date.fromisoformat(row["period_id"])
                native = int(row["security_id"].split(":")[1])
                axis = days[offsets[day] - 20: offsets[day] + 1]
                quotes = typed_quotes([native], axis[0], day, snapshot, ("close",))
                assert row["signal_available_at"] == ready[day].isoformat()
                values = [typed_value(quotes.get((native, d)), "close", ready[day]) for d in axis]
                if None in values:
                    pending.append(evidence)
                    continue
                floating, exact_slope, binary_slope, near = floating_branch(sid, values)
                exact_state, exact = independent(sid, {"close": values})
                if (near and exact_state == "FINITE" and row["independent"] == ["FINITE", exact]
                    and row["observed"] == ["FINITE", floating] and not math.isclose(exact, floating, abs_tol=1e-12)):
                    proof = {**evidence, "state": "FINITE", "raw": floating,
                             "exact_slope": str(exact_slope), "binary64_slope": binary_slope,
                             "thresholds": [str(t) for t in near],
                             "input_sha256": sha256(json.dumps(values).encode()).hexdigest()}
                    proved.append(proof)
                else:
                    pending.append(evidence)
        assert observed == details["states"]["HELD_INDEPENDENT_DISAGREEMENT"]
    result = {"snapshot": snapshot["snapshot_id"], "inspected_shards": len(progress["completed"]),
              "proved_binary64_boundary": proved, "unresolved": pending}
    out = ROOT / "handoff/日频修订六项斜率边界复核.json"
    atomic_json(out, result)
    assert json.loads(out.read_bytes()) == result
    print({"shards": result["inspected_shards"], "proved": len(proved), "unresolved": len(pending)}, flush=True)


if __name__ == "__main__":
    main()
