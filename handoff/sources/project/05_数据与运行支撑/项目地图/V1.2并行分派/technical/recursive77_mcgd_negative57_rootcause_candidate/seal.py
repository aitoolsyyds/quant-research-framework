"""Reread the native replay receipts and test the exact first-crossing inequality."""
from collections import Counter
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
DIGESTS = {"ACTUAL_FULL57.json": "b2445f8bcb98c4df72a12556e46f42e5c3ba3a5b4efc0caf3b25cb38e51b65ac",
           "ACTUAL_EXTREMES.json": "bc00c6a80465d5cee5f236d4b1d268b7ad97828b1a068171cca571ecc369a494"}


def checked(name):
    path = HERE / name
    raw = path.read_bytes()
    digest = sha256(raw).hexdigest()
    assert digest == DIGESTS[name]
    return json.loads(raw), {"path": str(path), "bytes": len(raw), "sha256": digest}


def run():
    full, full_ref = checked("ACTUAL_FULL57.json")
    extremes, extremes_ref = checked("ACTUAL_EXTREMES.json")
    assert full["results"][:3] == extremes["results"]
    assert len(full["results"]) == 57 + 7 and full["exact_c_warm_steps_matched"] == 47552
    results = []
    for row in full["results"]:
        obs = row["evidence"]
        if row["sample"] == "POSITIVE_IN_RANGE_CONTROL":
            assert obs["first_negative_transition"] is obs["first_nonfinite_candidate_held"] is None
            continue
        cross = obs["first_negative_transition"]
        with localcontext() as ctx:
            ctx.prec = 90
            prior, close = map(Decimal.from_float, (cross["prior"], cross["close"]))
            alpha = Decimal(1) / (14 * (close / prior) ** 4)
            critical = prior / (prior - close)
            exact_next = prior + alpha * (close - prior)
        assert 0 < close < prior and alpha > critical > 1 and exact_next < 0
        protection = obs["first_nonfinite_candidate_held"]
        if protection:
            assert protection["offset"] > cross["offset"]
            assert protection["candidate_hex"] == "inf" and obs["first_finite_update_after_a_hold"] is None
            assert obs["terminal_consecutive_hold_sessions"] > 0
        else:
            assert obs["terminal_consecutive_hold_sessions"] == 0
        results.append({"bucket": row["bucket"], "native": row["native"], "first_negative_offset": cross["offset"],
                        "first_negative_observation": cross["observation_date"], "held_later_at_endpoint": bool(protection),
                        "exact_update_gain": str(alpha), "exact_zero_crossing_gain": str(critical),
                        "decimal90_next_from_original_pre_state": str(exact_next)})
    assert Counter(x["held_later_at_endpoint"] for x in results) == {True: 23, False: 34}
    report = {"status": "ALL_57_FIRST_SIGN_CHANGES_ALSO_NEGATIVE_IN_DECIMAL90_FROM_EXACT_SAVED_BINARY_INPUT_AND_PRE_STATE",
              "full_native_replay": full_ref, "ranked_extremes": extremes_ref, "checked_first_transitions": results,
              "scope": "single transition from each replayed original pre-state", "original_scope_unchanged": True,
              "formal_credit": 0}
    out = HERE / "SIGN_REPLAY_ACTUAL.json"
    encoded = (json.dumps(report, ensure_ascii=False, indent=2) + "\n").encode()
    if out.exists():
        assert out.read_bytes() == encoded
    else:
        with out.open("xb") as file:
            file.write(encoded)
    print(json.dumps({"verified_cases": len(results), "result": str(out), "sha256": sha256(encoded).hexdigest()}))


if __name__ == "__main__":
    run()
