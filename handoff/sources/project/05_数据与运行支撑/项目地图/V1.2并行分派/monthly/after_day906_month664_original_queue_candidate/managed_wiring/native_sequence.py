"""Use the original coordinator for one explicitly authorized native job and release."""
import argparse
import ast
from datetime import datetime, timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from contract import CODE, ISSUER, LANES, PAIR, ROOT, need, pin, read, read_pin

JOB_NAME = "day04-month43-after-cross048-056"
JOB = HERE / "controller_runs" / JOB_NAME
CONTROLLER_ENTRY = HERE / "controller.py"
DONOR = HERE.parents[1] / "daily_month_next_after_wave27_managed_candidate/controller_after_cross.py"
DONOR_SHA = "348a7037405034411c78811763c2b88802ada819e0466296f58a10e1569c6348"
SUPPORT = LANES / "fiscal/wave27_next_frozen_candidate/managed_candidate/moderator_follow/controller_fiscal_to_cross.py"
SUPPORT_SHA = "c73fa530847b6d49c703195371461597eb38a7bfe052d8549d9008a306cfeb6e"
RELEASE_NAME = "NATIVE_WIRING_RELEASE.json"


def source(path, digest):
    raw = path.read_bytes()
    need(path.resolve() == path and sha256(raw).hexdigest() == digest, "ORIGINAL_COORDINATOR_SOURCE_DRIFT:" + str(path))
    return raw


spec = spec_from_file_location("_original_pair_receipts", SUPPORT)
support = module_from_spec(spec)
exec(compile(source(SUPPORT, SUPPORT_SHA), str(SUPPORT), "exec"), vars(support))
now, seal, watcher_identity = support.now, support.seal, support.watcher_identity
need(ISSUER == support.CONTROLLER and ROOT == support.ROOT, "EXACT_ORIGINAL_PAIR_CONTROLLER_REQUIRED")
functions = [node for node in ast.parse(source(DONOR, DONOR_SHA)).body
             if isinstance(node, ast.FunctionDef) and node.name in {"signed_slot", "execute_native"}]
need({node.name for node in functions} == {"signed_slot", "execute_native"}, "ORIGINAL_JOINT_RUNNER_MISSING")
raw = ast.unparse(ast.Module(body=functions, type_ignores=[]))
old_decision = "RUN_DAILY02_2024_AND_MONTH33_2018_AFTER_FISCAL130"
need(raw.count(old_decision) == 1, "ORIGINAL_SLOT_BINDING_SITE_CHANGED")
exec(compile(raw.replace(old_decision, "RUN_DAILY04_2024_AND_MONTH43_2018_AFTER_FISCAL134"), str(DONOR), "exec"), globals())


def verify_release(expected):
    ref = pin(HERE / RELEASE_NAME)
    data = read_pin(ref)
    need(ref["sha256"] == expected and data["status"] == "FROZEN_DAY04_MONTH43_NATIVE_WIRING_ONLY"
         and data["pair"] == PAIR and data["job"] == JOB_NAME
         and set(data["members"]) == {*CODE, Path(__file__).name}, "EXACT_NATIVE_WIRING_RELEASE_REQUIRED")
    for name, item in data["members"].items():
        path = HERE / name
        need(path.parent == HERE and path.resolve() == path and pin(path) == item, "NATIVE_WIRING_SOURCE_CHANGED:" + name)
    return ref


def invoke(out, name, entry, *args):
    command = [sys.executable, "-I", "-B", str(entry), *args]
    with subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as child:
        launched = seal(out / (name + ".LAUNCH.json"), {"pid": child.pid, "argv": command, "at": now().isoformat()})
        stdout, stderr = child.communicate()
    seal(out / (name + ".WAIT.json"), {"source": "ACTUAL_CHILD_WAIT", "pid": child.pid, "at": now().isoformat(),
         "launch": launched, "exit": child.returncode, "stdout": stdout, "stderr": stderr})
    need(child.returncode == 0 and not stderr, "ORIGINAL_NATIVE_SEQUENCE_REFUSED:" + name + ":" + stdout[-1800:]+stderr[-800:])
    return json.loads(stdout)


def ready():
    command = [sys.executable, "-I", "-B", str(HERE / "scope_preview.py")]
    child = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=180, check=False)
    need(not child.stderr, "ORIGINAL_SCOPE_PREVIEW_STDERR:" + child.stderr)
    return json.loads(child.stdout), child.returncode


def run_native(expected):
    manifest = verify_release(expected)
    need(os.environ.get("CODEX_THREAD_ID") == ISSUER, "ONLY_ORIGINAL_CONTROLLER_MAY_DISPATCH_NATIVE_PAIR")
    prepared, code = ready()
    if code:
        return prepared, code
    need(prepared["status"] == "FROZEN_DAY04_MONTH43_ACTUAL_PREDECESSORS_READ_BACK" and prepared["pair"] == PAIR,
         "EXACT_NATIVE_PLAN_AND_PREDECESSORS_REQUIRED")
    custody = prepared["custody"]
    fiscal = custody["fiscal"]["final"]
    cross = custody["cross_if_preceded"]
    need(not JOB.exists() and verify_release(expected) == manifest, "PRESERVE_EXISTING_NATIVE_JOB_OR_RELEASE")
    out = HERE / "controller_after_cross_run_001"
    out.mkdir()
    try:
        seal(out / "START.json", {"at": now().isoformat(), "pid": os.getpid(), "pair": PAIR,
             "release": manifest, "fiscal": fiscal, "cross_terminal": cross["terminal"]})
        stage = invoke(out, "01-stage", CONTROLLER_ENTRY, "stage")
        need(stage["status"] == "READY_FOR_ORIGINAL_COORDINATOR_ISSUANCE" and stage["stage"] is True
             and stage["pair"] == PAIR and stage["fiscal"] == fiscal, "EXACT_PREPARED_NATIVE_PAIR_REQUIRED")
        execute_native(out, stage, {"cross_terminal": cross["terminal"]})
        args = ["--job", JOB_NAME]
        released = invoke(out, "03-release", HERE / "release.py", "release", *args)
        reopened = invoke(out, "04-terminal-readback", HERE / "release.py", "terminal-readback", *args)
        need(released == reopened and reopened["status"] == "ACTUAL_PAIR_DAY04_MONTH43_RELEASED"
             and reopened["pair"] == PAIR and reopened["actual_parent_wait"] == pin(JOB/"WAIT.json")
             and reopened["same_inode_release"] == pin(JOB/"SAME_INODE_RELEASE.json")
             and reopened["formal_write"] is False, "ORIGINAL_NATIVE_FINAL_READBACK_MISMATCH")
        result = {"status": "DAY04_MONTH43_NATIVE_A_B_AND_SAME_INODE_READ_BACK",
                  "at": now().isoformat(), "job": JOB_NAME, "pair": PAIR, "native": pin(JOB/"NATIVE_TERMINAL_READBACK.json"),
                  "release": reopened["same_inode_release"], "cross_terminal": cross["terminal"], "formal_write": False}
        seal(out / "RESULT.json", result)
        return result, 0
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        seal(out / "FAILURE.json", {"status": "PRESERVE_NATIVE_ATTEMPT", "at": now().isoformat(),
                                   "pair": PAIR, "job": JOB_NAME, "reason": str(error)})
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("verify", "preview", "run"))
    parser.add_argument("--release-sha256", required=True)
    args = parser.parse_args()
    try:
        need(sys.flags.isolated and sys.flags.dont_write_bytecode, "EXACT_ISOLATED_NATIVE_WIRING_COMMAND")
        manifest = verify_release(args.release_sha256)
        if args.action == "verify":
            value, code = {"status": "SEALED_NATIVE_WIRING_VERIFIED_NO_ACTION", "release": manifest,
                           "pair": PAIR, "job": JOB_NAME}, 0
        elif args.action == "preview":
            value, code = ready()
        else:
            value, code = run_native(args.release_sha256)
    except (ValueError, OSError, TypeError, KeyError, subprocess.SubprocessError) as error:
        value, code = {"status": "REFUSED_PRESERVE", "reason": str(error)}, 2
    print(json.dumps(value, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
