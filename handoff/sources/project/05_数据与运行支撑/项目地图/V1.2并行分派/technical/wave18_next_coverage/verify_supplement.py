"""Run the two pinned independent replays after a native-year is sealed."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

import prepare


def load(name, reference):
    prepare.check_pin(reference)
    spec = spec_from_file_location(name, reference["path"])
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def bind(native):
    plan = prepare.P.read(prepare.PLAN)
    staged = prepare.P.read(prepare.RESULT)
    assert staged["supplemental_plan"] == prepare.P.pin(prepare.PLAN)
    record, = (row for row in staged["candidates"] if row["native"] == native)
    prepare.check_pin(record["manifest"])
    path, manifest = prepare.candidate_manifest(native)
    assert manifest["calendar"] == plan["calendar"]
    target = plan["natives"][str(native)]
    assert manifest["target_days"] == target["target_dates"]
    assert 21 * len(manifest["target_days"]) == target["supplemental_independent_comparisons"]
    candle_ref, rolling_ref = plan["method_sources"]
    candle = load("replay_kbar", candle_ref)
    run = path.parent
    candle.NATIVE = str(native)
    candle.RUN = run
    candle.SOURCE = run / "runs" / str(native) / str(native)
    candle.OUTPUT = run / "independent_arithmetic"
    check_original = candle.checked

    def check_bound(reference):
        path = Path(reference["path"])
        assert path.is_relative_to(candle.SOURCE) or reference == manifest["calendar"], path
        return check_original(reference)

    candle.checked = check_bound
    rolling = load("replay_rolling", rolling_ref)
    assert {name: item[0] for name, item in candle.FORMULAS.items()} == plan["candle_formulas"]
    assert rolling.EXPECTED_FORMULAS == plan["rolling_and_lag_formulas"]
    return manifest, candle, rolling


def verify(native):
    manifest, candle, rolling = bind(native)
    readback_path = candle.RUN / "READBACK.json"
    if not readback_path.is_file():
        raise SystemExit("WAITING_FOR_ORIGINAL_NATIVE_READBACK")
    readback = prepare.P.read(readback_path)
    assert readback["record"]["native"] == native
    assert readback["record"]["keys"] == manifest["component_keys"]
    assert readback["record"]["samples"] == 0
    assert readback["source_frame"]["path"] == str(candle.SOURCE / "source_frame/window.parquet")
    prepare.check_pin(readback["record"]["ready"])
    candle.OUTPUT.mkdir()
    failures = []
    for name, replay in (("candle", candle), ("rolling", rolling)):
        try:
            replay.main()
        except (AssertionError, ArithmeticError, SystemExit, ValueError) as error:
            failures.append({"method": name, "error": repr(error)})
    days = len(manifest["target_days"])
    candle_result = candle.OUTPUT / "VERIFICATION.json"
    rolling_result = candle.OUTPUT / "ROLLING_VERIFICATION.json"
    results = [prepare.P.pin(p) for p in (candle_result, rolling_result) if p.is_file()]
    if not failures:
        assert prepare.P.read(candle_result)["checked_keys"] == 9 * days
        assert prepare.P.read(rolling_result)["count"] == 12 * days
    prepare.P.write(candle.OUTPUT / "SUMMARY.json", {
        "status": "ISSUES" if failures else "PASS_INDEPENDENT_SUPPLEMENT",
        "native": native, "target_comparisons": 21 * days, "failures": failures,
        "results": results, "readback": prepare.P.pin(readback_path),
        "formal_credit_delta": 0,
    })
    if failures:
        raise SystemExit(2)


if __name__ == "__main__":
    mode, numeral = sys.argv[1:]
    native = int(numeral)
    if mode == "preflight":
        bind(native)
        print(f"{native} supplemental methods and frozen scope verified")
    elif mode == "verify":
        verify(native)
    else:
        raise SystemExit("use preflight or verify")
