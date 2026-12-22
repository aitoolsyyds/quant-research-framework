"""Run Wave19's same independent arithmetic only after this candidate's actual wait."""

import argparse
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path

import run


P = run.P


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("native", type=int)
    parser.add_argument("receipt", type=Path)
    parser.add_argument("sha256")
    args = parser.parse_args()
    if os.environ.get("CODEX_THREAD_ID") != run.COORDINATOR:
        raise ValueError("EXACT_COORDINATOR_CHAT_REQUIRED")
    path = args.receipt
    if (not path.is_absolute() or path.resolve() != path or path.parent.parent != run.ATTEMPTS
            or path.name != "NATIVE_RESULT.json" or P.pin(path)["sha256"] != args.sha256):
        raise ValueError("EXACT_PARALLEL_ORIGINAL_RESULT_REQUIRED")
    run.runtime()
    result = P.read(path)
    assert result["status"] == "PASS_TWO_ORIGINAL_NATIVE_LANES" and result["own_descriptor_closed"] is True
    assert result["formal_credit"] == 0
    assert [row["native"] for row in result["outcomes"]] == list(run.launch.CANDIDATES)
    row, = [row for row in result["outcomes"] if row["native"] == args.native]
    assert row["native_exit"] == 0 and row["source"] == "ACTUAL_PARENT_WAIT"
    home = path.parent / str(args.native)
    assert row["result"] == P.pin(home / "LANE_RESULT.json")
    assert {k: v for k, v in row.items() if k != "result"} == P.read(home / "WAIT.json")
    owner = run.launch.configure(args.native)
    assert P.read(home / "LANE_RESULT.json")["readback"] == P.pin(owner / "READBACK.json")
    spec = spec_from_file_location("_unchanged_wave19_supplement", run.WAVE19 / "supplement.py")
    original = module_from_spec(spec)
    spec.loader.exec_module(original)
    summary = owner / "independent_arithmetic/SUMMARY.json"
    if not summary.is_file():
        original.verify(args.native)
    report = P.read(summary)
    assert report["status"] == "PASS_INDEPENDENT_SUPPLEMENT" and report["native"] == args.native
    assert report["readback"] == P.pin(owner / "READBACK.json")
    assert report["target_comparisons"] == 5292 and not report["failures"] and report["formal_credit_delta"] == 0
    print(json.dumps(dict(original_wait=P.pin(home / "WAIT.json"), supplemental=P.pin(summary),
                          formal_credit=0), ensure_ascii=False))


if __name__ == "__main__":
    assert __debug__
    main()
