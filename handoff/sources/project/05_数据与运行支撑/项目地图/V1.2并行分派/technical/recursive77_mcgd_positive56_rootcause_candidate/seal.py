"""Reread both actual executions and index every verified first event."""
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXPECTED = {"ACTUAL_TOP3.json": "ea87488176e98117add532141af484174c801c494cfbb69eff16bf0f8b142dde",
            "ACTUAL_FULL56.json": "380f17b87090c5f97f558aa67445c47048949d90f258bd10803f4381e75c3cb8"}


def read(name):
    path = HERE / name
    raw = path.read_bytes()
    digest = sha256(raw).hexdigest()
    assert digest == EXPECTED[name]
    return json.loads(raw), {"path": str(path), "bytes": len(raw), "sha256": digest}


def short(event):
    if event is None:
        return None
    step = event["step"]
    return {"date": step["observation_date"], "offset": step["offset"], "side": event["side"],
            "value": step["retained"], "emitted_by_original_c": event["emitted_by_original_c"],
            "declared_available_at": step["declared_available_at"],
            "gain": event["step_math"]["formula_gain"]}


def run():
    report, full = read("ACTUAL_FULL56.json")
    top, top_ref = read("ACTUAL_TOP3.json")
    assert top["observations"] == report["observations"][:3]
    assert report["warm_c_rows_bit_matched"] == 56 * 743 and report["original_endpoint_replay_equal"] == 56
    cross, earlier, result = Counter(), [], []
    for case in report["observations"]:
        first = case["first"]
        closed = first["closed_first_outside_internal"]
        expanding = first["expanding_first_outside_internal"]
        lo, hi = case["closed_price_range"]
        old, close = closed["step"]["prior"], closed["step"]["close"]
        assert lo <= old <= hi and 0 < close < old and closed["side"] == "BELOW"
        assert Decimal(closed["step_math"]["formula_gain"]) > 1
        assert Decimal(closed["step_math"]["decimal100_candidate_from_saved_pre_state"]) < Decimal.from_float(lo)
        assert expanding["step"]["offset"] <= closed["step"]["offset"]
        if expanding["step"]["offset"] < closed["step"]["offset"]:
            earlier.append({"bucket": case["bucket"], "native": case["native"], "closed": short(closed),
                            "expanding": short(expanding)})
        guard = case["first_nonfinite_candidate_held"]
        if case["final_closed_side"] == "ABOVE":
            assert first["first_negative"]["step"]["offset"] < first["first_return_positive"]["step"]["offset"] < guard["offset"]
            assert guard["candidate_hex"] == "-inf" and not case["first_finite_update_after_a_hold"]
            assert case["terminal_consecutive_hold_sessions"] > 0
        else:
            assert guard is None and case["terminal_consecutive_hold_sessions"] == 0 and case["held_sessions"] == 0
        cross[case["final_closed_side"], "NEGATIVE_THEN_POSITIVE" if "first_negative" in first else "NEVER_NEGATIVE",
              case["guard_regime"]] += 1
        result.append({"bucket": case["bucket"], "native": case["native"], "endpoint_value": case["endpoint_value"],
                       "fixed_window_first_excursion": short(closed),
                       "then_observed_prices_first_excursion": short(expanding),
                       "fixed_window_first_emitted_excursion": short(first["closed_first_outside_emitted"]),
                       "first_negative": short(first.get("first_negative")),
                       "first_positive_after_negative": short(first.get("first_return_positive")),
                       "first_positive_fixed_window_excursion": short(first["closed_first_positive_outside_internal"]),
                       "first_protective_hold": guard, "terminal_consecutive_hold_sessions": case["terminal_consecutive_hold_sessions"],
                       "returned_to_full_price_range_at_day_offsets": case["closed_interval_reentries_at_offsets"],
                       "original_window": case["frozen_window"], "original_output": case["saved_output"]})
    assert cross == {("ABOVE", "NEGATIVE_THEN_POSITIVE", "HELD_AFTER_FIRST_PROTECTION_TO_ENDPOINT"): 41,
                     ("BELOW", "NEGATIVE_THEN_POSITIVE", "NEVER_HELD"): 1,
                     ("BELOW", "NEVER_NEGATIVE", "NEVER_HELD"): 14}
    assert len(earlier) == 3
    observed = {"status": "READBACK_EXACT_56_POSITIVE_ENDPOINT_MECHANISMS", "source_full_replay": full,
                "source_top3_replay": top_ref, "cross_table": [{"endpoint_side": a, "sign_history": b, "guard": c,
                    "cases": value} for (a, b, c), value in cross.items()],
                "causal_range_detected_earlier": earlier, "cases": result, "new_production_rule": False,
                "formal_credit": 0}
    raw = (json.dumps(observed, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
    path = HERE / "EVENT_INDEX.json"
    if path.exists():
        assert path.read_bytes() == raw
    else:
        with path.open("xb") as out:
            out.write(raw)
    print(json.dumps({"verified_cases": len(result), "earlier_expanding_range": len(earlier),
                      "sha256": sha256(raw).hexdigest()}))


if __name__ == "__main__":
    run()
