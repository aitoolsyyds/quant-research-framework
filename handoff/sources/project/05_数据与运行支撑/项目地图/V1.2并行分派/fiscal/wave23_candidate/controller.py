"""Unsigned Wave23 controller draft. Only staging verification and predecessor readback."""
import argparse
from datetime import datetime
import importlib.util
import json
from pathlib import Path
import subprocess
import sys

import stage

HERE, LANES = stage.HERE, stage.LANES
TECH = LANES / "technical/after_cross15_parallel_candidate"
TECH_BOARD = TECH / "controller_launch"
CROSS = LANES / "cross26/wave15_after_fiscal_candidate"
CROSS_SCOPE = "cross26.00.2016.segment.160_168"
NATIVES = [196483, 196547]
CODE = {
    CROSS / "gate.py": "8c9a248ac1c71df4726175376a92f6cf1ed84b2db697fbc2f0c52a24d808e9b8",
    TECH / "cross_proof.py": "92907eb48e12c8786f56a0018e197c049c07332fed0551b130b0f9a17625f1e2",
    TECH / "managed.py": "edaa88a602a43e46a31034f43cd170a4091fcc54350db0b73c911a20b04a1f41",
    TECH / "borrow.py": "f7ff2c74e75d06c320fd13d1dd45976be8281f78c49af1fc0c63d587d2dfb247",
}
PIN = HERE / "STAGING.json"
FISCAL_BOUNDARY = (120, 46181664)
TECH_READ = [sys.executable, "-B", str(Path(__file__).resolve()), "_read-tech"]
HALT = {"authorization_issued": False, "production_started": False, "formal_written": False, "lock_opened": False}


class Waiting(ValueError):
    pass


def instant(value):
    at = datetime.fromisoformat(value)
    stage.require(at.utcoffset() is not None, "WAVE23_RECEIPT_TIMEZONE_REQUIRED")
    return at


def ordered(*values):
    clocks = [instant(value) for value in values]
    stage.require(all(before <= after for before, after in zip(clocks, clocks[1:])),
                  "WAVE23_PREDECESSOR_CLOCK_ORDER")


def inode(value):
    return {field: value[field] for field in ("path", "device", "inode")}


def zero(value):
    return type(value) is int and value == 0


def receipt(path):
    if not path.is_file():
        raise Waiting("AWAITING_ORIGINAL_RECEIPT:" + str(path))
    ref = stage.pin(path)
    return ref, stage.exact(path, ref)


def identity(fiscal, cross, tech, live):
    lock = fiscal["lock"]
    stage.require(lock == cross["lock"] == tech["lock"] == live
                  and lock["path"] == str(stage.LOCK) and
                  all(type(lock[k]) is int and lock[k] > 0 for k in ("device", "inode")),
                  "WAVE23_SHARED_INODE_CHANGED")
    stage.require(fiscal["scope"] == stage.PRIOR and cross["scope"] == CROSS_SCOPE
                  and tech["natives"] == NATIVES, "WAVE23_WRONG_PREDECESSOR")
    stage.require(all(zero(item) for item in fiscal["exits"] + cross["exits"] + tech["exits"])
                  and [len(item["exits"]) for item in (fiscal, cross, tech)] == [3, 3, 5],
                  "WAVE23_PARENT_A_B_OR_SUPPLEMENT_EXIT_FAILED")
    ordered(fiscal["released"], fiscal["formal"], cross["launched"], cross["waited"], cross["released"],
            tech["launched"], tech["waited"], tech["checked"], tech["released"], tech["finished"])
    return lock


def verify_stage(digest):
    ref, data = receipt(PIN)
    stage.require(ref["sha256"] == digest and data["status"] == "WAVE23_NATIVE_READONLY_STAGING_PASSED"
                  and data["scope"] == stage.SCOPE and data["periods"] == stage.PERIODS
                  and data["source_queue"]["identity"] == stage.OWNER_ID
                  and (data["expected_keys"], data["expected_samples"]) == (stage.KEYS, stage.SAMPLES)
                  and data["native_preflight"]["stdout"]["numeric_body_opens"] == 0
                  and all(data[key] is value for key, value in HALT.items()), "WAVE23_STAGING_REPLAY_MISMATCH")
    for name in ("policy", "wrapper", "producer", "comparator", "independent_adapter", "wave22_formal"):
        entry = data[name]
        stage.require(stage.pin(Path(entry["path"])) == entry, "WAVE23_FROZEN_RUNTIME_DRIFT:" + name)
    for month, (year, decision, oracle_sha) in stage.FINGERPRINTS.items():
        oracle = data["expected"][month]
        ref_oracle = oracle["ready"]
        current = stage.exact(Path(ref_oracle["path"]), ref_oracle)["months"][month]
        stage.require(ref_oracle["sha256"] == oracle_sha and oracle["year"] == int(year)
                      and current["decision_at"] == decision == data["calendar"][month]["decision_at"]
                      and current["expected_rows"] == oracle["expected_rows"]
                      and current["keys"] == oracle["frozen_sample_count"] == 2916,
                      f"WAVE23_YEAR_SAMPLE_PAIR_CHANGED:{month}")
    stage.require(stage.source_queue() == data["source_queue"], "WAVE23_ORIGINAL_FRESH_OWNER_CHANGED")
    return ref, data


def original_module(path):
    spec = importlib.util.spec_from_file_location("_original_cross15_gate", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def checked_fiscal(gate, stage_data):
    compared = gate.fiscal_custody()
    formal = stage.exact(Path(compared["formal"]["path"]), compared["formal"])
    native = stage.exact(Path(formal["actual_native_terminal"]["path"]), formal["actual_native_terminal"])
    released = stage.exact(Path(compared["native"]["release"]["path"]), compared["native"]["release"])
    stage.require(compared["formal"] == stage_data["wave22_formal"]
                  and (formal["official_months"], formal["official_keys"]) == FISCAL_BOUNDARY,
                  "WAVE23_ORIGINAL_FORMAL_FISCAL120_REQUIRED")
    state = dict(scope=compared["fiscal_scope"], lock=compared["lock"],
                 formal=compared["coordinator_start_after"], released=released["closed_at"],
                 exits=[native["parent_exit_code"], *[native["native"][name]["exit_code"]
                                                     for name in ("compute", "check")]])
    return compared, state


def checked_cross(cross, fiscal):
    observed = cross.predecessor()
    launch = stage.exact(Path(observed["launch"]["path"]), observed["launch"])
    wait = stage.exact(Path(observed["wait"]["path"]), observed["wait"])
    slot = stage.exact(CROSS / observed["attempt"] / "COORDINATOR_SLOT.json", launch["slot"])
    stage.require(slot["prerequisites"]["fiscal"] == fiscal and launch["scope"] == CROSS_SCOPE,
                  "WAVE23_CROSS15_FISCAL_CUSTODY_DRIFT")
    state = dict(scope=launch["scope"], lock=observed["same_inode"], launched=launch["at"],
                 waited=wait["at"], released=observed["latest_at"],
                 exits=[wait["native_exit"], *[stage.exact(Path(ref["path"]), ref)["native_exit"]
                                               for rows in observed["native_terminals"].values() for ref in rows]])
    return observed, state


def checked_technical(managed, cross):
    wait_pin, wait = receipt(TECH_BOARD / "NATIVE_WAIT.json")
    launch = stage.exact(TECH_BOARD / "LAUNCH.json", wait["launch"])
    slot = stage.exact(Path(launch["slot"]["path"]), launch["slot"])
    stage.require(slot["predecessor"] == cross and slot["order"] == NATIVES,
                  "WAVE23_TECHNICAL_WRONG_CROSS15_OR_DUAL_SCOPE")
    proof = managed.existing()
    stage.require(proof is not None and proof["wait"] == wait_pin and proof["slot"] == launch["slot"],
                  "WAVE23_ORIGINAL_ACTUAL_TECHNICAL_PARENT_REQUIRED")
    result = stage.exact(Path(proof["native_result"]["path"]), proof["native_result"])
    supplement_pin, supplement = receipt(TECH_BOARD / "SUPPLEMENT_RESULT.json")
    release_pin, release = receipt(TECH_BOARD / "SAME_INODE_RELEASE.json")
    # Original checked_supplements can only use the existing release. The audit also
    # denies any lease open if the file vanishes between these calls.
    managed.checked_supplements(supplement, proof)
    stage.require(supplement["same_inode_release"] == release_pin
                  and release["native_result"] == proof["native_result"]
                  and release["native_parent_wait"] == wait_pin,
                  "WAVE23_TECHNICAL_RELEASE_UNRELATED_TO_REAL_PARENT")
    for check in supplement["checks"]:
        ordered(wait["at"], supplement["at_started"], check["started_at"], check["checked_at"],
                release["acquired_at"], release["closed_at"], supplement["at_finished"])
    checked = max((check["checked_at"] for check in supplement["checks"]), key=instant)
    state = dict(natives=[row["native"] for row in result["outcomes"]], lock=inode(release),
                 launched=launch["at"], waited=wait["at"], checked=checked,
                 released=release["closed_at"], finished=supplement["at_finished"],
                 exits=[wait["native_exit"], *[row["native_exit"] for row in result["outcomes"]],
                        *[row["exit"] for row in supplement["checks"]]])
    refs = dict(proof=proof, launch=wait["launch"], supplement=supplement_pin, release=release_pin)
    return refs, state


def guard(event, args):
    stage.guard(event, args)
    if event != "subprocess.Popen":
        return
    argv = args[1]
    if argv == TECH_READ:
        return
    if argv[:4] == [sys.executable, "-I", "-B", str(TECH / "cross_proof.py")]:
        stage.require(len(argv) == 6 and argv[4] == "original-review"
                      and argv[5] in {"attempt-001", "attempt-002"}, "WAVE23_CHILD_REVIEW_ONLY")
    else:
        memory_probes = (["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"])
        stage.require(Path(argv[0]).name in {"ps", "lsof"} or argv in memory_probes,
                      "WAVE23_STATUS_COMMANDS_ONLY:" + str(argv))


def ready(data):
    code = {str(path): stage.pin(path) for path in CODE}
    stage.require(all(code[str(path)]["sha256"] == digest for path, digest in CODE.items()),
                  "WAVE23_ORIGINAL_PREDECESSOR_CODE_DRIFT")
    gate = original_module(CROSS / "gate.py")
    fiscal, fiscal_state = checked_fiscal(gate, data)
    proc = subprocess.run(TECH_READ, input=json.dumps(fiscal), cwd=stage.ROOT,
                          capture_output=True, text=True, timeout=180, check=False)
    if proc.returncode == 75:
        pending = json.loads(proc.stdout)
        raise Waiting(pending["reason"])
    stage.require(proc.returncode == 0, "WAVE23_ORIGINAL_TECH_READBACK_REFUSED:" + proc.stderr.strip())
    cross, cross_state, technical, technical_state = json.loads(proc.stdout)
    live = gate.prior.lock_state()
    if live["observed_open_pids"]:
        raise Waiting("WAVE23_SHARED_INODE_HAS_CURRENT_OPENERS")
    lock = identity(fiscal_state, cross_state, technical_state, inode(live))
    stage.require(lock == data["shared_lock"], "WAVE23_STAGED_INODE_DRIFT")
    return dict(Wave22=fiscal, Cross15=cross, technical=technical, clocks=[fiscal_state, cross_state, technical_state],
                same_inode=lock, live_descriptors=live["observed_open_pids"], original_code=code)


def read_technical():
    sys.addaudithook(guard)
    sys.path.insert(0, str(TECH))
    import managed
    import cross_proof
    try:
        cross, cross_state = checked_cross(cross_proof, json.load(sys.stdin))
        technical, technical_state = checked_technical(managed, cross)
    except (Waiting, FileNotFoundError, cross_proof.Pending, managed.native.Pending) as exc:
        print(json.dumps({"reason": str(exc)}))
        return 75
    print(json.dumps([cross, cross_state, technical, technical_state]))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("verify-stage", "readiness"))
    parser.add_argument("staging_sha256")
    args = parser.parse_args()
    stage.require(sys.flags.optimize == 0, "UNOPTIMIZED_OWNER_REQUIRED")
    sys.addaudithook(guard)
    try:
        ref, data = verify_stage(args.staging_sha256)
        answer = dict(staging=ref, scope=data["scope"], calendar=data["calendar"], **HALT)
        result = ({"status": "WAVE23_PRIVATE_STAGE_VERIFIED"} if args.action == "verify-stage" else
                  {"status": "WAVE23_PREDECESSORS_VERIFIED_AWAIT_SIGNER", "predecessors": ready(data)})
    except (Waiting, FileNotFoundError) as exc:
        print(json.dumps(dict(status="WAVE23_WAITING_FOR_ORIGINAL_EVIDENCE", reason=str(exc), **HALT),
                         ensure_ascii=False))
        return 75
    print(json.dumps(answer | result, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(read_technical() if sys.argv[1:] == ["_read-tech"] else main())
