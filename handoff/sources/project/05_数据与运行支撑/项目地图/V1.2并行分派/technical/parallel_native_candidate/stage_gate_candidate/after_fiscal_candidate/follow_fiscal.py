"""Dispatch the exact staged pair only after fiscal Wave21's native and formal evidence."""

import argparse
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import time

import fiscal_proof


stage, native, P = fiscal_proof.stage, fiscal_proof.native, fiscal_proof.P
HOME = Path(__file__).resolve().parent
OWNER = stage.OWNER
WAVE20 = fiscal_proof.LANES / "fiscal/wave20/adoption_candidate"
STAGE_GATE_SHA = "39fbe72611401e6b2344330c1879ef612b508c243468a168740a3cc3c351dd43"
SLOT_NAME = "after_fiscal_wave21_196163_196419.json"
WINDOW_MINUTES = 10


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def prior_inode():
    formal = P.read(stage.canonical(WAVE20 / "FORMAL_ACCEPTANCE.json"))
    previous = fiscal_proof.checked(formal["actual_native_terminal"], WAVE20 / "NATIVE_TERMINAL_READBACK.json")
    released = fiscal_proof.checked(previous["release"],
                                    WAVE20.parent / "production_candidate/controller_launch/SAME_INODE_RELEASE.json")
    shared = fiscal_proof.same_inode(released)
    require(formal["status"] == "PASS_FISCAL_201906_201907_OFFICIAL"
            and (formal["official_months"], formal["official_keys"]) == (116, 44623548)
            and previous["published_under_same_inode"] == shared and shared["path"] == str(P.LOCK)
            and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
            and released["acquired"] is released["closed"] is True, "ORIGINAL_FISCAL116_INODE_ANCHOR_REQUIRED")
    return shared


def stage_journal(native_binding, path):
    if not path.is_file():
        raise native.Pending("WAITING_FOR_ACTUAL_STAGE_GATE_PUBLICATION")
    ref = P.pin(stage.canonical(path))
    rows = [json.loads(line) for line in path.read_bytes().splitlines()]
    if not rows or rows[-1]["event"] == "ORIGINAL_STAGE_INVOCATION":
        raise native.Pending("WAITING_FOR_ORIGINAL_STAGE_NATIVE_RETURN")
    require(len(rows) >= 2 and rows[-2]["event"] == "ORIGINAL_STAGE_INVOCATION"
            and rows[-1]["event"] == "ORIGINAL_STAGE_RETURN" and
            sum(row["event"] == "ORIGINAL_STAGE_RETURN" and fiscal_proof.exit_zero(row["exit"]) for row in rows) == 1,
            "ORIGINAL_STAGE_FAILED_OR_DUPLICATE_ATTEMPT_PRESERVED")
    start, ended = rows[-2:]
    require(start["argv"] == stage.CMD and start["predecessor"] == native_binding["predecessor"]["wait"]
            and fiscal_proof.exit_zero(ended["exit"]) and type(ended["seconds"]) in (float, int)
            and 0 <= ended["seconds"] and native.clock(start["at"]) <= native.clock(ended["at"])
            and json.loads(ended["stdout"]) == native_binding["staged"]
            and P.pin(path) == ref,
            "REAL_STAGE_GATE_MUST_MATCH_CURRENT_EXACT_NATIVE_BINDING")
    return dict(journal=ref, command=start["argv"], started_at=start["at"], completed_at=ended["at"],
                original_stage=native_binding["staged"]["staging"])


def target_scope(binding):
    require(binding["schema"] == "PRICE265_TWO_NATIVE_SUPERVISORS_V1"
            and binding["scope"] == P.SCOPE_ID and binding["issuer"] == native.COORDINATOR
            and binding["order"] == list(stage.PAIR) and binding["pair"] == P.pin(OWNER / "PAIR.json")
            and [row["native"] for row in binding["staged"]["candidates"]] == list(stage.PAIR),
            "EXACT_STAGED_196163_196419_PAIR_REQUIRED")
    rows = []
    for item in binding["staged"]["candidates"]:
        owner = OWNER / f"2010_03_{item['native']}"
        manifest = fiscal_proof.checked(item["manifest"], owner / "PREFLIGHT.json")
        require(item["owner"] == str(owner)
                and (item["dates"], item["keys"], item["blocks"], item["original_frozen_samples"], item["formula_calls"])
                    == (252, 79632, 63, 0, 0)
                and (manifest["component_keys"], manifest["phase_rss_cap_bytes"], manifest["threads"]) ==
                    (79632, 1 << 30, 2) and len(manifest["target_days"]) == 252
                and len(manifest["price_parts"]) == 12 and manifest["prespecified_keys"] == [],
                "FROZEN_SECURITY_YEAR_SCOPE_OR_RESOURCE_CAP_DRIFT")
        rows.append(dict(native=item["native"], manifest=item["manifest"], owner=item["owner"],
                         target_date_sha256=native.launch.E.digest(manifest["target_days"]),
                         first=manifest["target_days"][0], last=manifest["target_days"][-1],
                         days=252, keys=79632, blocks=63, original_samples=0, planned_supplement=5292))
    return rows


def ready():
    fiscal = fiscal_proof.verify(prior_inode())
    stage_ref = stage.exact_pin(stage.HOME / "stage_gate.py", STAGE_GATE_SHA)
    stage.check_plan()
    if not (stage.HOME / "STAGE_INVOCATIONS.jsonl").is_file():
        raise native.Pending("WAITING_FOR_ACTUAL_STAGE_GATE_PUBLICATION")
    wave19 = stage.actual_terminal()
    binding = native.binding()
    journal = stage_journal(binding, stage.HOME / "STAGE_INVOCATIONS.jsonl")
    previous_supplement = P.read(Path(wave19["supplement"]["path"]))
    require(binding["predecessor"]["same_inode"] == fiscal["same_inode"]
            and binding["predecessor"]["wait"] == wave19["wait"]
            and binding["predecessor"]["native"] == wave19["native"]
            and binding["predecessor"]["supplement"] == wave19["supplement"]
            and native.clock(previous_supplement["at_finished"]) <= native.clock(journal["started_at"]),
            "EXPECTED_STAGE_WAVE19_FISCAL21_INODE_CHAIN_DRIFT")
    return dict(schema="PRICE265_AFTER_FISCAL118_CUSTODY_V1", fiscal=fiscal, stage_gate=stage_ref,
                stage=journal, native_binding=binding, exact_scope=target_scope(binding))


def slot_document(proof, start):
    prerequisite = max(native.clock(proof["fiscal"]["at"]), native.clock(proof["stage"]["completed_at"]))
    require(start.utcoffset() is not None and start >= prerequisite, "SLOT_TIME_PRECEDES_FISCAL_FORMAL_OR_STAGE")
    return {**proof["native_binding"], "start_at": start.isoformat(),
            "end_at": (start + timedelta(minutes=WINDOW_MINUTES)).isoformat()}


def native_command(slot):
    return [str(P.ROOT / ".venv-qlib/bin/python"), "-B", "-u", str(OWNER / "run.py"), "run",
            "--slot", slot["path"], "--slot-sha256", slot["sha256"]]


def verify_success(path, parent, slot, shared):
    stdout = path / "native.stdout"
    result_pin = P.read(stage.canonical(stdout))
    result_path = Path(result_pin["path"])
    require(result_path.is_absolute() and result_path.parent.parent == OWNER / "attempts"
            and result_path.name == "NATIVE_RESULT.json", "EXACT_ORIGINAL_NATIVE_RESULT_PATH_REQUIRED")
    result = fiscal_proof.checked(result_pin, result_path)
    require(result["status"] == "PASS_TWO_ORIGINAL_NATIVE_LANES" and result["own_descriptor_closed"] is True
            and result["same_inode"] == shared and result["slot"] == slot and result["formal_credit"] == 0
            and [row["native"] for row in result["outcomes"]] == list(stage.PAIR),
            "EXACT_NATIVE_TERMINAL_AND_DUAL_OUTCOME_REQUIRED")
    for row in result["outcomes"]:
        owner = result_path.parent / str(row["native"])
        launch = P.read(stage.canonical(owner / "LAUNCH.json"))
        wait = P.read(stage.canonical(owner / "WAIT.json"))
        report = fiscal_proof.checked(row["result"], owner / "LANE_RESULT.json")
        prior = OWNER / f"2010_03_{row['native']}"
        readback = fiscal_proof.checked(report["readback"], prior / "READBACK.json")
        original_check = fiscal_proof.checked(report["native_check_exit"],
            prior / "native" / f"{row['native']}_isolated_check/check.exit.json")
        require(row["source"] == "ACTUAL_PARENT_WAIT" and fiscal_proof.exit_zero(row["native_exit"])
                and {k: v for k, v in row.items() if k != "result"} == wait
                and row["pid"] == report["pid"] == launch["pid"] and report["native"] == row["native"]
                and report["formal_credit"] == 0
                and fiscal_proof.same_inode(report["lease"]) == shared
                and readback["structure_differences"] == readback["numeric_differences"] == 0
                and (readback["record"]["native"], readback["record"]["keys"], readback["record"]["samples"]) ==
                    (row["native"], 79632, 0)
                and original_check["source"] == "OWN_SUBPROCESS_WAIT"
                and fiscal_proof.exit_zero(original_check["native_exit"]) and original_check["reason"] is None
                and native.clock(row["at"]) <= native.clock(parent["at"]),
                "EXACT_DISJOINT_NATIVE_LANE_READBACK_REQUIRED")
    return result_pin


def existing():
    intent_path = HOME / "DISPATCH_INTENT.json"
    if not intent_path.is_file():
        return None
    wait_path = HOME / "NATIVE_WAIT.json"
    require(wait_path.is_file(), "NATIVE_DISPATCH_INTENT_EXISTS_WITHOUT_ACTUAL_WAIT_PRESERVE")
    wait = P.read(stage.canonical(wait_path))
    launch = fiscal_proof.checked(wait["launch"], HOME / "NATIVE_LAUNCH.json")
    intent = fiscal_proof.checked(launch["intent"], intent_path)
    custody = fiscal_proof.checked(intent["custody"], HOME / "CUSTODY.json")
    slot_path = OWNER / "slots" / SLOT_NAME
    require(launch["slot"] == P.pin(stage.canonical(slot_path)), "EXACT_NATIVE_SLOT_PIN_REQUIRED")
    slot = P.read(slot_path)
    require(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["pid"] == launch["pid"]
            and launch["source"] == "ACTUAL_CHILD_LAUNCH"
            and launch["argv"] == native_command(launch["slot"])
            and str(slot_path) == intent["planned_slot"] and intent["coordinator"] == native.COORDINATOR
            and {key: value for key, value in slot.items() if key not in ("start_at", "end_at")} == custody["native_binding"]
            and wait["stdout"] == P.pin(stage.canonical(HOME / "native.stdout"))
            and wait["stderr"] == P.pin(stage.canonical(HOME / "native.stderr")),
            "EXISTING_NATIVE_PARENT_WAIT_BINDING_DRIFT")
    require(fiscal_proof.exit_zero(wait["native_exit"]), "NATIVE_PARENT_FAILED_PRESERVE_NO_SECOND_DISPATCH")
    require(launch["birth_identity"] and launch["birth_identity"][0] == wait["pid"],
            "EXISTING_NATIVE_BIRTH_IDENTITY_MISSING")
    result = verify_success(HOME, wait, launch["slot"], custody["fiscal"]["same_inode"])
    return dict(status="ACTUAL_EXISTING_NATIVE_SUCCESS_REUSED", stage_credit=0, production_reinvoked=False,
                wait=P.pin(wait_path), native_result=result, formal_credit=0)


def execute(proof):
    require(os.environ.get("CODEX_THREAD_ID") == native.COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")
    slots = OWNER / "slots"
    attempts = OWNER / "attempts"
    for path in (slots, attempts):
        if os.path.lexists(path):
            require(path.resolve() == path and path.is_dir() and not any(path.iterdir()),
                    "OTHER_NATIVE_SLOT_OR_ATTEMPT_PRESENT_PRESERVE")
    paths = (HOME / "CUSTODY.json", HOME / "DISPATCH_INTENT.json", HOME / "NATIVE_LAUNCH.json",
             HOME / "NATIVE_WAIT.json", HOME / "native.stdout", HOME / "native.stderr")
    require(not any(os.path.lexists(path) for path in paths), "OTHER_OR_PARTIAL_WRAPPER_MATERIAL_PRESENT_PRESERVE")
    require(ready() == proof, "FISCAL_AND_STAGE_PROOF_MOVED_BEFORE_SIGNATURE")
    slot_path = slots / SLOT_NAME
    start = native.now()
    document = slot_document(proof, start)
    custody = native.publish(paths[0], proof)
    intent = native.publish(paths[1], dict(custody=custody, planned_slot=str(slot_path), decided_at=start.isoformat(),
                                          coordinator=native.COORDINATOR))
    slots.mkdir(exist_ok=True)
    slot = native.publish(slot_path, document)
    require(native.authorize(slot_path, slot["sha256"]) == document and ready() == proof,
            "NATIVE_SLOT_AUTHORIZATION_OR_FISCAL_PROOF_CHANGED_BEFORE_DISPATCH")
    argv = native_command(slot)
    with paths[4].open("xb") as out, paths[5].open("xb") as err:
        child = subprocess.Popen(argv, cwd=P.ROOT, stdout=out, stderr=err, start_new_session=True)
        launch = None
        identity = None
        try:
            identity = P.process_identity(child.pid)
            launch = native.publish(paths[2], dict(source="ACTUAL_CHILD_LAUNCH", argv=argv, intent=intent, slot=slot,
                                                   parent=os.getpid(), pid=child.pid,
                                                   birth_identity=identity, at=native.now().isoformat()))
        finally:
            exit_code = child.wait()
    wait = dict(source="ACTUAL_PARENT_WAIT", launch=launch, pid=child.pid, native_exit=exit_code,
                at=native.now().isoformat(), stdout=P.pin(paths[4]), stderr=P.pin(paths[5]))
    wait_ref = native.publish(paths[3], wait)
    require(fiscal_proof.exit_zero(exit_code), "NATIVE_PARENT_FAILED_PRESERVE_NO_SECOND_DISPATCH")
    require(identity and identity[0] == child.pid, "ACTUAL_NATIVE_BIRTH_IDENTITY_MISSING")
    result = verify_success(HOME, wait, slot, proof["fiscal"]["same_inode"])
    return dict(status="ACTUAL_DUAL_NATIVE_PARENT_SUCCESS", wait=wait_ref, native_result=result,
                scope=proof["exact_scope"], formal_credit=0)


def dispatch(wait_seconds, poll_seconds):
    require(os.environ.get("CODEX_THREAD_ID") == native.COORDINATOR, "EXACT_COORDINATOR_CHAT_REQUIRED")
    lock = HOME / "dispatch_follower.lock"
    require(lock.resolve() == lock, "NONCANONICAL_PRIVATE_DISPATCH_LOCK")
    with lock.open("a") as private:
        fcntl.flock(private.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        repeat = existing()
        if repeat is not None:
            return repeat
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                return execute(ready())
            except native.Pending:
                if (HOME / "DISPATCH_INTENT.json").exists():
                    raise ValueError("PENDING_AFTER_DISPATCH_INTENT_PRESERVE")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(remaining, poll_seconds))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "dispatch", "wait-dispatch"))
    parser.add_argument("--wait-seconds", type=int, default=7200)
    parser.add_argument("--poll-seconds", type=int, default=15)
    args = parser.parse_args()
    try:
        if args.action == "preflight":
            result = existing() or dict(status="READY_FOR_COORDINATOR_SIGNATURE", custody=ready(),
                                        slot_written=False, native_started=False, formal_credit=0)
        else:
            require(0 <= args.wait_seconds <= 10800 and 1 <= args.poll_seconds <= 60, "BOUNDED_WAIT_REQUIRED")
            result = dispatch(args.wait_seconds if args.action == "wait-dispatch" else 0, args.poll_seconds)
    except (native.Pending, BlockingIOError) as error:
        print(json.dumps(dict(status="PENDING_NO_LAUNCH", reason=str(error) or "PRIVATE_FOLLOWER_ACTIVE")))
        return 75
    except (ValueError, AssertionError, OSError, KeyError, subprocess.SubprocessError) as error:
        print(json.dumps(dict(status="REFUSED_OR_FAILED", reason=str(error)), ensure_ascii=False))
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    assert __debug__
    raise SystemExit(main())
