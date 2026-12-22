"""Resume a previously interrupted frozen History2 wave in a fresh directory."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
ROLL = FACTORS / "本地自动流水线_2026-12-03/history2_rolling_batches_v1"
MONTHS = ("201903", "201904", "201905", "201906")


def phase(stage, out):
    sys.path.insert(0, str(ROLL))
    import rolling

    assert list(MONTHS) in rolling.WAVES
    if stage == "prepare":
        rolling.prepare_wave(MONTHS, out)
        return
    rolling.configure(MONTHS, out)
    rolling.w.OUT.mkdir(exist_ok=True)
    {"expected": rolling.w.expected, "compute": rolling.w.compute, "check": rolling.w.check}[stage]()
    rolling.limits(out)


def run(out):
    out.mkdir(exist_ok=False)
    stages = ("prepare", "expected", "compute", "check")
    for stage in stages:
        begin = time.monotonic()
        with (out / (stage + ".log")).open("x") as log:
            attempt = subprocess.run([sys.executable, "-B", str(Path(__file__).resolve()),
                                      stage, "--output", str(out)], stdout=log, stderr=subprocess.STDOUT)
        event = {"stage": stage, "exit": attempt.returncode, "seconds": round(time.monotonic()-begin, 3)}
        with (out / "native.jsonl").open("a") as ledger:
            ledger.write(json.dumps(event)+"\n")
        print(json.dumps(event), flush=True)
        attempt.check_returncode()
    comparison = json.loads((out / "calculation/COMPARISON_READY.json").read_text())
    if comparison["status"] != "CHECKED" or comparison["differences"] or set(comparison["report"]) != set(MONTHS):
        raise RuntimeError("HISTORY2_COMPARISON_FAILED")
    print(json.dumps({"status": "CHECKED", "months": MONTHS,
                      "report": comparison["report"], "effects": False}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "prepare", "expected", "compute", "check"))
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    output = args.output.resolve()
    if not output.is_relative_to(HERE) or output == HERE:
        parser.error("Output must be a new run directory under this recovery workspace")
    if args.action == "run":
        run(output)
    else:
        phase(args.action, output)
