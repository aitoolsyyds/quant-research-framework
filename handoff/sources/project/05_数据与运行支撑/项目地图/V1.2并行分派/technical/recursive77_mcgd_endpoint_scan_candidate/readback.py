"""Read all actual waits and independently reconcile the saved exception ledger."""
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUN = HERE / "scan-001"


def read(ref, expected):
    assert Path(ref["path"]) == expected
    data = expected.read_bytes()
    assert (len(data), sha256(data).hexdigest()) == (ref["bytes"], ref["sha256"])
    return json.loads(data)


def run():
    summary = json.loads((RUN / "SUMMARY.json").read_text())
    led = read(summary["all_securities"], RUN / "ALL_SECURITIES.json")
    retained = read(summary["flagged_rows"], RUN / "DIAGNOSTIC_FLAGS.json")
    bucket_rows = []
    for n, ref in enumerate(summary["actual_bucket_waits"]):
        base = RUN / f"bucket_{n:02}"
        result = read(ref, base / "WAIT.json")
        birth = json.loads((base / "LAUNCH.json").read_text())
        scan = read(result["stdout"], base / "stdout.json")
        err = (base / "stderr.log").read_bytes()
        assert result["stderr"]["sha256"] == sha256(err).hexdigest()
        assert birth["bucket"] == result["bucket"] == scan["bucket"] == n and birth["pid"] == result["pid"]
        assert result["source"] == "ACTUAL_PRIVATE_SUBPROCESS_WAIT" and result["native_exit"] == 0
        assert scan["original_and_D74_body_opens"] == 0 and scan["exact_owned_body_open_count"] == len(scan["rows"]) + 2
        bucket_rows.extend(scan["rows"])
    assert bucket_rows == led and len(led) == len({x["native"] for x in led}) == 2590
    triage = {"priority_nonpositive_or_finite_with_incomplete_prefix": [], "outside_interval_positive_only": [],
              "original_held_outputs": [], "no_eligible_prefix_close": []}
    for x in led:
        flags = x["diagnostic_flags"]
        if x["original_status"] == "FINITE":
            value = x["value"]
            range_ = x["positive_stored_close_interval"]
            if range_:
                a, b = range_
                assert ((value < a) == ("BELOW_POSITIVE_CLOSE_RANGE" in flags)
                        and (value > b) == ("ABOVE_POSITIVE_CLOSE_RANGE" in flags))
            assert (value <= 0) == ("NONPOSITIVE_FINITE" in flags)
            if value <= 0 or x["frozen_prefix"] != "COMPLETE_DECLARED_PREFIX":
                triage["priority_nonpositive_or_finite_with_incomplete_prefix"].append(x)
            elif range_ and not range_[0] <= value <= range_[1]:
                triage["outside_interval_positive_only"].append(x)
        if x["original_status"] == "HELD":
            triage["original_held_outputs"].append(x)
        if x["frozen_prefix"] == "NO_ELIGIBLE_CLOSE":
            triage["no_eligible_prefix_close"].append(x)
    assert [x for x in led if x["diagnostic_flags"]] == retained
    ranked = sorted((x for x in retained if x["diagnostic_exceedance_ratio"] is not None),
                    key=lambda x: Decimal(x["diagnostic_exceedance_ratio"]), reverse=True)
    counts = Counter(x["original_status"] for x in led)
    assert counts == summary["states"]
    report = {"status": "INDEPENDENT_READBACK_ALL_64_ACTUAL_WAITS_AND_2590_RESULTS", "folded_state_counts": counts,
              "flagged_rows_in_descending_diagnostic_exceedance": ranked, "triage": triage,
              "root_cause_verification": {
                  "nonpositive_or_incomplete_prefix": "Compare the fixed ordered price locators and the complete prefix, then replay the original B28 C at the first transition and inspect denominator/candidate/held value.",
                  "positive_outside_interval": "Confirm saved close range and classify first interval crossing with original recurrence, including whether the update gain exceeded unity. Retain the source status.",
                  "original_null_or_held": "Preserve source reasons and separate absent sessions, invalid price/quality, and frozen assumed-availability gaps."
              }, "formal_credit": 0, "new_production_rule": False}
    out = HERE / "TRIAGE.json"
    encoded = (json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
    if out.exists():
        assert out.read_bytes() == encoded
    else:
        with out.open("xb") as file:
            file.write(encoded)
    print(json.dumps({k: len(v) for k, v in triage.items()}, ensure_ascii=False))


if __name__ == "__main__":
    run()
