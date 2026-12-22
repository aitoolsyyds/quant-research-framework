"""Apply the frozen independent arithmetic to Wave19's actual native outputs."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

import prepare

HERE = Path(__file__).resolve().parent
ORIGINAL = HERE.with_name("wave18_next_coverage") / "verify_supplement.py"


def load_original():
    module = spec_from_file_location("_original_price265_supplement", ORIGINAL)
    original = module_from_spec(module)
    module.loader.exec_module(original)
    return original


def bind(native):
    original = load_original()
    frozen = prepare.P.read(prepare.PLAN)
    staging = prepare.P.read(prepare.RESULT)
    assert staging["supplemental"] == prepare.P.pin(prepare.PLAN)
    record, = (row for row in staging["candidates"] if row["native"] == native)
    assert prepare.candidate_manifest(native) == record
    owner = prepare.launch.configure(native)
    manifest = prepare.launch.check_manifest(native)
    assert manifest["calendar"] == frozen["calendar"]
    target = frozen["natives"][str(native)]
    assert manifest["target_days"] == target["target_dates"]
    assert 21 * len(manifest["target_days"]) == target["supplemental_independent_comparisons"]
    candle_ref, rolling_ref = frozen["method_sources"]
    candle = original.load("replay_kbar", candle_ref)
    candle.NATIVE = str(native)
    candle.RUN = owner
    candle.SOURCE = candle.RUN / "runs" / str(native) / str(native)
    candle.OUTPUT = candle.RUN / "independent_arithmetic"
    original_check = candle.checked

    def check_bound(reference):
        assert Path(reference["path"]).is_relative_to(candle.SOURCE) or reference == manifest["calendar"]
        return original_check(reference)

    candle.checked = check_bound
    rolling = original.load("replay_rolling", rolling_ref)
    assert {name: value[0] for name, value in candle.FORMULAS.items()} == frozen["candle_formulas"]
    assert rolling.EXPECTED_FORMULAS == frozen["rolling_and_lag_formulas"]
    return manifest, candle, rolling


def verify(native):
    original = load_original()
    original.bind = bind
    original.verify(native)


if __name__ == "__main__":
    assert __debug__ and len(sys.argv) == 3
    command, number = sys.argv[1:]
    if command == "preflight":
        mark, _, _ = bind(int(number))
        print(number, len(mark["target_days"]) * 21, "frozen supplemental comparisons")
    else:
        assert command == "verify"
        verify(int(number))
