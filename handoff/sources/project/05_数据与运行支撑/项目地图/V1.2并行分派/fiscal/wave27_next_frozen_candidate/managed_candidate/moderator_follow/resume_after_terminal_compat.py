"""Resume the exact controllers after the two preserved Wave27 wrapper failures."""
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
FISCAL = HERE.parents[1]
LANES = FISCAL.parents[1]
ADOPTION = FISCAL / "adoption_candidate"
RECOVERY = HERE / "actual_release_argument_recovery"
REVIEW = RECOVERY / "review_scope_key_compat"
PAIRED = LANES / "monthly/daily_month_next_after_wave27_managed_candidate"
TECH = (LANES / "technical/history_throughput_reuse/verified_prefix_replay_candidate"
        / "resumable_sidecar_v1_candidate/195372_2012_original_witness_candidate/after_cross016_024_candidate")


def load(path, name, expected):
    if sha256(path.read_bytes()).hexdigest() != expected:
        raise ValueError("controller source changed: " + str(path))
    spec = spec_from_file_location(name, path)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


fiscal = load(HERE / "controller_fiscal_to_cross.py", "_original_fiscal_to_cross_controller",
              "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e")
need, read, pin, seal, now = fiscal.require, fiscal.read, fiscal.pin, fiscal.seal, fiscal.now


def corrected_releases():
    historical = ADOPTION / "ADOPTION_CANDIDATE_RELEASE.json"
    old = pin(historical)
    need(old["sha256"] == "c2d8b20dcc7f7db58a5c3a40d75dee52ed082340c4eb3213d5a9d31e007f6ff9",
         "original historical adoption release changed")
    files = read(historical)["files"]
    for name, ref in files.items():
        if name == "adopt.py":
            backup = RECOVERY / "ADOPT_BEFORE_SCOPE_KEY_COMPAT.py"
            need(pin(backup)["sha256"] == ref["sha256"], "unmodified earlier adoption source unavailable")
        else:
            need(pin(ADOPTION / name) == ref, "another sealed adoption source changed")
    entry = pin(ADOPTION / "adopt.py")
    need(entry["sha256"] == "c480f1c8cebde796744327253b6f3605d8167f334518985f8910aa579d0fb3e9",
         "scope-field compatibility adaptation changed")
    gate = read(REVIEW / "gate.WAIT.json")
    need(gate["exit"] == 0 and json.loads(gate["stdout"])["scope"] == fiscal.FISCAL_SCOPE,
         "corrected adoption gate has no actual passing process")
    cross = fiscal.released(fiscal.CROSS, "RELEASE.json",
               "58220554f8ad61f249a9073e65e04bfbac09f36cb7ef06873c354a5943f58553", "paths")
    return [old, entry, pin(REVIEW / "gate.WAIT.json"), cross]


def resume(out, old, runner, released):
    failure = old / "FAILURE.json"
    need(failure.is_file() and not (old / "RESULT.json").exists(), "unresolved or already succeeded old controller")
    earlier = pin(failure)
    old_pid = read(old / "START.json")["pid"]
    need(not fiscal.watcher_identity(old_pid), "old controller identity still active")
    out.mkdir()
    runner.run(out, released)
    actual = out / "RESULT.json"
    value = read(actual)
    seal(old / "RESULT.json", value | {"actual_recovery_receipt": pin(actual), "earlier_failure_preserved": earlier})
    return pin(actual)


def main():
    need(os.environ.get("CODEX_THREAD_ID") == fiscal.CONTROLLER, "wrong coordinator chat")
    fiscal.REVIEW_WATCH = REVIEW
    fiscal.releases = corrected_releases
    evidence = RECOVERY / "continued_controllers"
    evidence.mkdir()
    seal(evidence / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "corrected_sources": corrected_releases()})
    try:
        crossed = resume(evidence / "fiscal_and_cross", HERE / "controller_fiscal_to_cross_attempt_001",
                         fiscal, corrected_releases())
        day = load(PAIRED / "controller_after_cross.py", "_original_day_month_controller",
                   sys.argv[1])
        paired = resume(evidence / "day_and_month", PAIRED / "controller_after_cross_run_001",
                        day, day.release_manifest())
        tech = load(TECH / "controller_after_day_month.py", "_original_technical_controller", sys.argv[2])
        restored = resume(evidence / "tech195372", TECH / "controller_after_day_month_run_001",
                          tech, tech.release())
        seal(evidence / "RESULT.json", {"status": "RECOVERED_FISCAL_CROSS_DAY_MONTH_TECHNICAL_CHAIN",
             "at": now().isoformat(), "fiscal_and_cross": crossed, "daily_monthly": paired, "technical": restored})
    except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
        seal(evidence / "FAILURE.json", {"status": "RECOVERY_STOPPED_PRESERVE_ACTUAL_PHASES",
             "at": now().isoformat(), "reason": str(error)})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
