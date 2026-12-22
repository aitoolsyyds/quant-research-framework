"""Rehearse the original first-segment control and supervisor with real short private subprocesses."""
from datetime import timedelta
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import managed as E

C, M, A = E.C, E.M, E.A


def fence(root):
    def check(event, args):
        if event.startswith("socket."):
            raise PermissionError("PRIVATE_REHEARSAL_NO_NETWORK")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == E.LOCK or path.name.endswith((".parquet", ".csv", ".npy", ".npz", ".jsonl.gz")):
                raise PermissionError("PRIVATE_REHEARSAL_NO_PRODUCTION_LOCK_OR_INPUT_BODY")
            flags = args[2] or 0
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                E.need(path.is_relative_to(root), "PRIVATE_REHEARSAL_NO_SHARED_WRITE")
        if event in {"os.remove", "os.rename", "os.mkdir", "os.rmdir", "os.symlink", "os.link"}:
            for path in args[:2] if event in {"os.link", "os.rename", "os.symlink"} else args[:1]:
                E.need(Path(path).resolve().is_relative_to(root), "PRIVATE_REHEARSAL_NO_SHARED_MUTATION")
    sys.addaudithook(check)


def refuses(f, fragment):
    try:
        f()
    except (ValueError, AssertionError) as error:
        E.need(fragment in str(error), "UNEXPECTED_PRIVATE_REFUSAL:" + str(error))
        return str(error)
    raise AssertionError("PRIVATE_OPENED_AN_UNALLOWED_PHASE:" + fragment)


def actual_phase(root, role, argv, lease_device, lease_inode, exit_code):
    path = root / "native" / E.TASK
    lpath, wpath = path / f"{role}.launch.json", path / f"{role}.exit.json"
    launch, wait = [C.read(C.pin(p), p) for p in (lpath, wpath)]
    log = json.loads((path / f"{role}.log").read_bytes())
    E.need(launch["argv"] == argv and launch["pid"] == wait["pid"] == log["pid"]
           and launch["identity"] == wait["identity"] and log["parent"] == os.getpid()
           and [log["device"], log["inode"]] == [lease_device, lease_inode]
           and wait["source"] == "OWN_SUBPROCESS_WAIT" and type(wait["native_exit"]) is int
           and wait["native_exit"] == exit_code and launch["rss_cap"] == 1 << 30,
           "PRIVATE_PROOF_ACTUAL_ROOT_SUPERVISION_AND_INHERITED_FD")
    if not exit_code:
        C.true_native(launch, wait)
    return {"launch": C.pin(lpath), "wait": C.pin(wpath), "observed_pid": wait["pid"], "exit": exit_code,
            "inherited_private_fd": log}


def fixture(root, original):
    script = root / "private_worker.py"
    script.write_text("import json, os, sys, time\n"
                      "fd, status = map(int, sys.argv[1:]); st = os.fstat(fd)\n"
                      "print(json.dumps(dict(pid=os.getpid(), parent=os.getppid(), device=st.st_dev, inode=st.st_ino)), flush=True)\n"
                      "time.sleep(.5); raise SystemExit(status)\n", encoding="utf-8")
    original_ref, queue, selected, frozen = E.archived()
    bad = root / "actual-original-sequence-a-failure"
    ok = root / "private-serial-a-b"
    bad.mkdir()
    ok.mkdir()
    original_job = M.bind_owner(selected, bad / "new-private-owner")
    plan = C.read(original_job["plan"])
    E.need(plan["offsets"] == [0, 8] and plan["expected_keys"] == 16484 and len(plan["prespecified_sample_keys"]) == 46
           and plan["full_output_endpoints"] == 251 and not (bad / "new-private-owner/output").exists(),
           "PRIVATE_PREVIEW_ORIGINAL_2017_FROZEN_OWNER_REBIND")
    rebound = original.segment_invocation(plan, original_job["plan"])
    E.need(rebound[-2:] == [str(bad / "new-private-owner/PLAN_REF.json"), str(bad / "new-private-owner/output")],
           "ONLY_PRIVATE_REFERENCE_REBOUND")
    q = A.save(bad / "QUEUE.json", queue | {"jobs": [original_job, *queue["jobs"][1:]]})
    day_proofs = []

    def must_never_make_b(*_):
        raise AssertionError("ORIGINAL_B_BUILDER_WAS_CALLED_AFTER_FAILED_A")

    def must_never_save(*_):
        raise AssertionError("FAILED_A_WAS_COMMITTED")

    with (root / "private-fixture-lease").open("x+b") as lease:
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        private = os.fstat(lease.fileno())
        def argv(code):
            return [str(C.NATIVE), "-B", str(script), str(lease.fileno()), str(code)]

        failure, would_be_b = argv(17), argv(0)
        driver = M.Serial(M.plain_supervisor(original, bad, lease), C.clock(A.L.now()) + timedelta(seconds=20),
                          [(E.TASK, "compute", lambda: failure), (E.TASK, "check", lambda: would_be_b)])
        refusal = refuses(lambda: E.run_original(original, lambda checked: E.need(checked == E.SCOPE, "PRIVATE_SAME_SCOPE"),
                          bad, q, driver, must_never_save, segment_invocation=lambda *_: failure,
                          make_validation=must_never_make_b), "native phase failed")
        false_b = refuses(lambda: invoke(driver, "check", would_be_b), "EXACT_SERIAL")
        a = actual_phase(bad, "compute", failure, private.st_dev, private.st_ino, 17)
        bpaths = bad / "native" / E.TASK
        E.need(not (bpaths / "check.launch.json").exists() and not (bpaths / "check.exit.json").exists()
               and not (bad / "new-private-owner/COMPLETED.json").exists()
               and not (bad / "new-private-owner/VALIDATION_PLAN.json").exists(),
               "FAILED_A_PRIVATE_ADMISSION_SPAWNED_B_OR_COMPLETION")

        good_a, good_b = argv(0), argv(0)
        expect = [(E.TASK, "compute", lambda: good_a), (E.TASK, "check", lambda: good_b)]
        serial = M.Serial(M.plain_supervisor(original, ok, lease), C.clock(A.L.now()) + timedelta(seconds=20), expect)
        expired = M.Serial(serial.native, C.clock(A.L.now()) - timedelta(seconds=1), expect)
        late = refuses(lambda: invoke(expired, "compute", good_a), "EXACT_SERIAL")
        changed = refuses(lambda: invoke(serial, "compute", argv(5)), "EXACT_SERIAL")
        for role, command in zip(("compute", "check"), (good_a, good_b), strict=True):
            invoke(serial, role, command)
            day_proofs.append(actual_phase(ok, role, command, private.st_dev, private.st_ino, 0))
    with (root / "private-fixture-lease").open("rb") as again:
        fcntl.flock(again, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = os.fstat(again.fileno())
        E.need((current.st_dev, current.st_ino) == (private.st_dev, private.st_ino), "PRIVATE_DESCRIPTOR_SAME_INODE_CLOSED_RECOVERABLE")
    return {"original_queue": original_ref, "frozen_first_plan": selected["plan"], "rebound_private_native_argv": rebound,
            "actual_private_original_driver_failed_A": a, "original_B_builder_not_called_and_no_B_spawn": True,
            "actual_private_sequence_A_B": day_proofs, "same_private_descriptor_reacquired": True,
            "refusals": [refusal, false_b, late, changed]}


def invoke(controller, role, argv):
    controller.EXACT_ARGV = argv
    controller.phase(E.TASK, role)


def stage_contract(root):
    # Model only the future proof metadata here. The original preflight retains
    # responsibility for the actual daily/monthly A/B and formal event validation.
    actual = C.read(C.pin(E.CANDIDATE / "ACTUAL_PREVIEW.json",
                          "95e793bcb0b9e05927886cc78bb2e1e13011df81274cc63d9c7ba52777eebe9d"))
    ready = deepcopy(actual)
    private_owner = root / "private-future-owner"
    private_lock = {"path": str(root / "private-fixture-only"), "device": 881, "inode": 229}
    ready["status"] = E.READY
    ready["production_inode_metadata"] = private_lock
    ready["native_template"]["future_owner"] = str(private_owner)
    ready["actual_daily_month_predecessor"] = {
        "status": "ORIGINAL_DAILY_MONTH_FORMAL_RELEASE_VERIFIED", "refs": {"fixture_only": True},
        "actual_formal_wait": {"fixture_only": True}, "original_AB": {"fixture_only": True}, "observed_open_pids": [],
        "released_at": "2026-12-08T10:01:00+00:00", "formal_at": "2026-12-08T10:02:00+00:00",
    }
    held = deepcopy(ready)
    held["status"] = held["actual_daily_month_predecessor"]["status"] = "WAIT_OTHER_PRODUCTION_INODE_OPENERS"
    held["actual_daily_month_predecessor"]["observed_open_pids"] = [os.getpid()]
    competing = deepcopy(held)
    competing["actual_daily_month_predecessor"]["observed_open_pids"] = [os.getpid(), os.getpid()+1]
    late = deepcopy(ready)
    late["status"] = "WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE"
    with (
        patch.multiple(E.P, FUTURE_OWNER=private_owner, ACTIVE_JOURNAL=root / "absent-journal"),
        patch.object(E.M, "lock_identity", return_value=private_lock),
    ):
        before, after = E.stage_fields(ready), E.stage_fields(held, held=True)
        E.need(before == after, "EXCLUSIVE_SELF_DESCRIPTOR_MUST_PRESERVE_SLOT_FIELDS")
        blocked = refuses(lambda: E.stage_fields(competing, held=True), "EXCLUSIVE_SELF_DESCRIPTOR")
        absent = refuses(lambda: E.stage_fields(late), "WAIT_FOR_RESOLVED_ORIGINAL_DAILY_MONTH_AND_RELEASE")
    return {"fixture_only": True, "identical_fields_before_and_only_own_descriptor": True,
            "other_descriptor_refused": blocked, "missing_daily_month_refused": absent}


def main():
    root = Path(mkdtemp(dir=HERE, prefix="private-original-2017-")).resolve()
    fence(root)
    proven = fixture(root, E.original_reader())
    probe = C.read(C.pin(HERE / "ACTUAL_MANAGED_PREVIEW.json"))
    with patch.dict(os.environ, {"CODEX_THREAD_ID": "separate-private-test"}, clear=False):
        no_auth = refuses(lambda: E.auth("0" * 64), "COORDINATOR_ORIGINAL_CHAT_REQUIRED")
    return {"status": "PRIVATE_ORIGINAL_FIRST_SEGMENT_ACTUAL_A_FAILURE_NO_B_AND_SUPERVISION_REHEARSED",
            "scope": E.SCOPE, "segment": E.SEGMENT, "fixture": str(root), "verification": proven,
            "future_stage_contract_fixture": stage_contract(root),
            "unauthorized_dispatch_rejected_before_lock_or_slot": no_auth, "live_predecessor": probe["status"],
            "production_lock_opened": False, "production_started": False, "issued": False, "formal_credit": 0}


if __name__ == "__main__":
    assert sys.flags.isolated and sys.flags.dont_write_bytecode
    print(json.dumps(main(), ensure_ascii=False, indent=2))
