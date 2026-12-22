"""Resume the exact actual daily/monthly pair from its repaired, sealed bundle."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.with_name("daily_month_next_after_wave27_managed_candidate")
SOURCE = PREVIOUS / "controller_after_cross.py"
SOURCE_SHA256 = "348a7037405034411c78811763c2b88802ada819e0466296f58a10e1569c6348"
if sha256(SOURCE.read_bytes()).hexdigest() != SOURCE_SHA256:
    raise ValueError("Original pair controller changed")
spec = spec_from_file_location("_original_after_cross_pair_controller", SOURCE)
original = module_from_spec(spec)
spec.loader.exec_module(original)
need, now, read, pin, seal = original.need, original.now, original.read, original.pin, original.seal
MANAGED = HERE / "managed_pair_candidate"
ADOPTION = HERE / "adoption_candidate"
FAILED_STAGE = PREVIOUS / "controller_after_cross_recovered_run_003/01-stage.WAIT.json"
CROSS_RECOVERY = original.FOLLOW / "actual_release_argument_recovery/formal_succeeded_cross_resume/RESULT.json"
OUT = HERE / "controller_after_cross_run_002"
PRESERVED = HERE / "controller_after_cross_run_001/01-stage.WAIT.json"
JOB = MANAGED / "controller_runs" / original.JOB_NAME
EARLIER_JOB = original.JOB


def manifests(releases):
    result = []
    for path, want in zip((HERE / "RELEASE.json", ADOPTION / "RELEASE.json"), releases, strict=True):
        current = pin(path)
        need(current["sha256"] == want, "Repaired source release changed: " + str(path))
        release = read(path)
        fields = [field for field in ("sources", "paths") if field in release]
        need(len(fields) == 1 and isinstance(release[fields[0]], dict), "No released source manifest")
        for entry in release[fields[0]].values():
            source = Path(entry["path"])
            need(source.is_relative_to(original.LANES) and source.resolve() == source and pin(source) == entry,
                 "Released input differs: " + str(source))
        result.append(current)
    return result


def verified_cross():
    failure = read(FAILED_STAGE)
    refused = json.loads(failure["stdout"])
    need(failure["exit"] == 2 and "No module named 'fiscal_gate'" in refused["reason"]
         and refused["production_started"] is refused["production_lock_opened"] is refused["formal_write"] is False
         and not EARLIER_JOB.exists(), "Earlier refusal did not occur before production")
    result = original_cross()
    require_actual = read(CROSS_RECOVERY)
    need(result["status"] == require_actual["status"] == "FISCAL_POSTED_AND_CROSS_SEGMENT_INDEPENDENTLY_READ_BACK"
         and result["cross_terminal"] == require_actual["cross_terminal"]
         and result["fiscal_formal"] == require_actual["fiscal_formal"]
         and result["cross_formal_bucket_credit"] == require_actual["cross_formal_bucket_credit"] == 0,
         "Actual repaired Cross and original projection disagree")
    return result


def invoke(out, name, entry, *args):
    argv = [sys.executable, "-I", "-B", str(entry), *args]
    with subprocess.Popen(argv, cwd=original.support.ROOT,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        launch = seal(out / (name + ".LAUNCH.json"), {"at": now().isoformat(), "pid": child.pid, "argv": argv})
        stdout, stderr = child.communicate()
    seal(out / (name + ".WAIT.json"), {"source": "ACTUAL_CHILD_WAIT", "at": now().isoformat(),
         "pid": child.pid, "launch": launch, "exit": child.returncode, "stdout": stdout, "stderr": stderr})
    need(child.returncode == 0, "Repaired bundle child failed: " + name)
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        need(name == "08-post-once", "Unexpected non-JSON success from " + name)
        records = [line for line in stdout.splitlines() if line.strip().startswith("{")]
        need(len(records) == 1 and records[0] == stdout.rstrip().splitlines()[-1],
             "Formal post has no unique final standalone object")
        return json.loads(records[0])


original_cross = original.wait_cross


def main():
    need(len(sys.argv) == 4 and sys.argv[1] in {"verify", "run"}, "Use verify/run with two released SHAs")
    releases = tuple(sys.argv[2:])
    sealed = manifests(releases)
    actual_cross = verified_cross()
    if sys.argv[1] == "verify":
        print(json.dumps({"releases": sealed, "prior_cross": actual_cross["cross_terminal"],
                         "prior_stage_refusal": pin(FAILED_STAGE), "new_job_exists": JOB.exists()}, ensure_ascii=False))
        return 0
    need(not JOB.exists(), "Repaired native job already started")
    refused = read(PRESERVED)
    refusal = json.loads(refused["stdout"])
    need(refused["exit"] == 2 and refusal["reason"] == "PRESERVE_EXISTING_DIFFERENT_RECEIPT:BOUND_QUEUE.json"
         and refusal["production_started"] is refusal["production_lock_opened"] is refusal["formal_write"] is False
         and not any((MANAGED / name).exists() for name in
                     ("QUEUE_SCAN.json", "BOUND_QUEUE.json", "PREDECESSORS.json", "PAIR_INPUTS.json")),
         "The failed stage files are not all preserved outside the fresh stage")
    original.BASE = HERE
    original.MANAGED = MANAGED
    original.ADOPTION = ADOPTION
    original.ADOPTER = ADOPTION / "adopt.py"
    original.CONTROLLER_ENTRY = MANAGED / "controller.py"
    original.JOB = JOB
    original.invoke = invoke
    original.release_manifest = lambda: manifests(releases)
    original.wait_cross = verified_cross
    OUT.mkdir()
    try:
        seal(OUT / "RECOVERY.json", {"original_refusal": pin(FAILED_STAGE), "original_controller": pin(SOURCE),
                                    "duplicate_stage_refusal": pin(PRESERVED),
                                    "actual_cross_recovery": pin(CROSS_RECOVERY), "releases": sealed})
        original.run(OUT, sealed)
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        seal(OUT / "FAILURE.json", {"status": "PRESERVE_REPAIRED_NATIVE_PAIR_ATTEMPT",
             "at": now().isoformat(), "reason": str(error), "job": original.JOB_NAME})
        print(str(error), file=sys.stderr)
        return 75
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
