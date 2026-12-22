"""Independently reread all private waits and seal the exact differing keys."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUN = HERE / "all55-001"


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()}


def read(ref, exact=None):
    path = Path(ref["path"])
    assert exact is None or path == exact
    raw = path.read_bytes()
    assert {"path": str(path), "bytes": len(raw), "sha256": sha256(raw).hexdigest()} == ref, path
    return json.loads(raw)


def run():
    inv = read(pin(HERE / "ACTUAL_INVENTORY.json"))
    start = read(pin(RUN / "START.json"))
    assert start["formal_inventory"] == pin(HERE / "ACTUAL_INVENTORY.json")
    assert start["source"] == pin(HERE / "old_buckets.py")
    summary_ref = pin(RUN / "SUMMARY.json")
    summary = read(summary_ref)
    expected = {r["bucket"]: r for r in inv["buckets"]}
    assert list(expected) == start["bucket_ids"] and set(expected) == {r["bucket"] for r in summary["buckets"]}
    rows, outcome, state = [], Counter(), Counter()
    for bucket in summary["buckets"]:
        n = bucket["bucket"]
        home = RUN / f"bucket_{n:02}"
        wait = read(bucket["wait"], home / "WAIT.json")
        launch = read(wait["launch"], home / "LAUNCH.json")
        report = read(wait["stdout"], home / "stdout.json")
        inv_row = expected[n]
        count = report["finite"] + report["source_null"]
        pins = [inv_row["window"]["path"], *(r["path"] for r in inv_row["numeric_output_pins_stat_only"].values())]
        assert len(report["exact_authorized_files_opened"]) == report["securities"] + 2
        assert set(pins) < set(report["exact_authorized_files_opened"])
        assert report["D74_body_opens"] == report["original_raw_body_opens"] == report["new_formal_credit"] == 0
        assert wait["pid"] == launch["pid"] and wait["bucket"] == launch["bucket"] == report["bucket"] == n
        assert wait["source"] == "ACTUAL_OWN_SUBPROCESS_WAIT" and wait["stderr"] == pin(home / "stderr.log")
        assert launch["entry"] == start["source"] and wait["stdout"] == bucket["actual_report"]
        assert count == inv_row["seven_source_expected_cases"] and report["source_commit"] == inv_row["original_commit"]
        assert wait["native_exit"] == (2 if report["differences"] else 0)
        state.update({"finite": report["finite"], "source_null": report["source_null"]})
        outcome[wait["native_exit"]] += 1
        for diff in report["differences"]:
            exp, observed = float(diff["expected"]), diff["value"]
            err, threshold = abs(exp - observed), 1e-12 + 1e-12 * abs(exp)
            assert err > threshold
            rows.append(diff | {"bucket": n, "observed_float_hex": observed.hex(), "error": err,
                                "registered_threshold": threshold, "ratio_to_threshold": err / threshold,
                                "actual_wait": bucket["wait"], "exact_bucket_report": wait["stdout"]})
    assert len(rows) == summary["differences"] == 24 and outcome == {0: 46, 2: 9}
    assert sum(state.values()) == summary["expected_cases"] == 20520
    final = {"status": "READBACK_OF_ALL_55_WAITS_AND_24_EXACT_NUMERIC_DIFFERENCES", "summary": summary_ref,
             "inventory": start["formal_inventory"], "formal_old55": inv["formal55"], "formal_current64": inv["formal64"],
             "subprocess_native_exit_counts": outcome, "checked_states": state, "differences": rows,
             "largest_failed_absolute_error": max(rows, key=lambda r: r["error"]),
             "largest_failed_threshold_ratio": max(rows, key=lambda r: r["ratio_to_threshold"]),
             "no_formal_credit": True, "actual_historical_receipt_proven": False}
    path = HERE / "DIFFERENCES.json"
    encoded = (json.dumps(final, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode()
    if path.is_file():
        assert path.read_bytes() == encoded, "PRESERVE_EXISTING_DIFFERENCE_LIST"
    else:
        with path.open("xb") as stream:
            stream.write(encoded)
    print(json.dumps({"terminal_buckets": sum(outcome.values()), "checked_states": state,
                      "differences": len(rows), "difference_list": pin(HERE / "DIFFERENCES.json")}, ensure_ascii=False))


if __name__ == "__main__":
    run()
