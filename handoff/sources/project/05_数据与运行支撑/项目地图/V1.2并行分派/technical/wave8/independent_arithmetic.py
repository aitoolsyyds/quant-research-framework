"""Replay the same 21 independent formulas on the new sealed native-year."""
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

import prepare as p

METHOD = p.WAVE7 / "moderator_186819_supplement"
OUTPUT = p.WORK / "independent_arithmetic"
PLAN = p.WORK / "INDEPENDENT_ARITHMETIC_PLAN.json"


def load(name):
    spec = spec_from_file_location(name, METHOD / (name + ".py"))
    module = module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def set_up():
    candle = load("replay_kbar")
    candle.NATIVE = str(p.NATIVE)
    candle.RUN = p.RUN
    candle.SOURCE = p.RUN / "runs" / str(p.NATIVE) / str(p.NATIVE)
    candle.OUTPUT = OUTPUT
    previous_check = candle.checked
    calendar = p.prior.read(p.RUN/"PREFLIGHT.json")["calendar"]

    def checked(reference):
        path = Path(reference["path"])
        assert path.is_relative_to(candle.SOURCE) or reference == calendar, ("ARITHMETIC_INPUT_OUT_OF_SCOPE", path)
        return previous_check(reference)

    candle.checked = checked
    rolling = load("replay_rolling")
    return candle, rolling


def scope(candle, rolling):
    manifest = p.prior.read(p.RUN/"PREFLIGHT.json")
    return dict(native=p.NATIVE, months_scope=p.prior.SCOPE_ID, target_dates=manifest["target_days"],
                calendar=manifest["calendar"], frozen_expectation=manifest["expected"],
                candle_formulas={name:args[0] for name,args in candle.FORMULAS.items()},
                rolling_and_lag_formulas=rolling.EXPECTED_FORMULAS,
                method_sources=[p.prior.pin(METHOD/name) for name in ("replay_kbar.py","replay_rolling.py")],
                check_source=p.prior.pin(Path(__file__).resolve()),
                independent_of_producer_math=True, uses_only_sealed_single_native_source_frame_and_fixed_calendar=True,
                official_prespecified_samples=0)


def run(mode):
    candle, rolling = set_up()
    exact = scope(candle, rolling)
    assert len(exact["target_dates"]) == 252
    assert len(exact["candle_formulas"]) == 9 and len(exact["rolling_and_lag_formulas"]) == 12
    if mode == "plan":
        p.prior.write(PLAN, exact)
        print(json.dumps(dict(status="ARITHMETIC_PLAN_PINNED", plan=p.prior.pin(PLAN))))
        return
    assert mode == "verify" and p.prior.read(PLAN) == exact
    OUTPUT.mkdir()
    candle.main()
    rolling.main()


if __name__ == "__main__":
    mode, = sys.argv[1:]
    run(mode)
