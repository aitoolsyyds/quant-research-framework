"""Read back the real prefix and prove bounded original supervision using private toy processes."""
from datetime import timedelta
import fcntl
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace

import managed_tail as M

C, A = M.C, M.A


def audit(root):
    def guard(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == M.LOCK or path.suffix in {".npy", ".parquet"}:
                raise ValueError("PRODUCTION_LOCK_OR_INPUT_BODY_FORBIDDEN")
            if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), path
        if event in {"os.remove", "os.rename", "os.mkdir", "os.rmdir", "os.symlink", "os.link"}:
            for name in args[:2] if event in {"os.link", "os.rename", "os.symlink"} else args[:1]:
                assert Path(name).resolve().is_relative_to(root), name
    sys.addaudithook(guard)


def private_prefix(root, original):
    pre, qref, frozen, plans = C.archive()
    prefix = pre["retained_physical"]["jobs"]
    C.check_segments(frozen, plans, prefix)
    actual = [M.actual_job(original, frozen, f, r["completion"]) for f, r in
              zip(frozen["jobs"][:12], prefix, strict=True)]
    bridge = C.load(M.BRIDGE, M.BRIDGE_SHA, "_private_verified_2016_scope_selection")
    work_queue = A.save(root / "read_only_twelve.json", frozen | {"jobs": actual})
    def impossible(*_):
        raise AssertionError("EXISTING_ORIGINAL_GROUP_MUST_SKIP_NEW_WORK")
    original_serial = original.reuse(original.run_segments, {"H": root, "save": impossible,
                                       "original": SimpleNamespace(job=bridge.job)})
    verified = original_serial({"scope": C.SCOPE, "scope_queue": work_queue,
                                "allowed_segments": [r["id"] for r in actual]},
                               SimpleNamespace(phase=impossible))
    assert len(verified["validated_groups"]) == 12 and verified["formal_credit"] == 0
    assert not (root / "native").exists()
    preview = M.bind_owner(frozen["jobs"][12], root / "private_rebind")
    rebound_plan = C.read(preview["plan"])
    actual_argv = original.segment_invocation(rebound_plan, preview["plan"])
    assert rebound_plan["offsets"] == [192, 200] and rebound_plan["expected_keys"] == 16640
    assert not (root / "private_rebind/output").exists()
    return {"frozen_queue": qref, "groups_original_rechecked": len(verified["validated_groups"]), "native_called": False,
            "keys": 194506, "state_samples": 217, "original_rebind_argv_private_reference_only": actual_argv}


def checked_reject(fn, text):
    try:
        fn()
    except (ValueError, AssertionError) as error:
        assert text in str(error), error
        return str(error)
    raise AssertionError("missing refusal: " + text)


def private_serial(root, original):
    script = root / "toy.py"
    script.write_text(
        "import json, os, sys, time\n"
        "fd, code = map(int,sys.argv[1:]); recv=os.fstat(fd)\n"
        "print(json.dumps({'pid':os.getpid(),'ppid':os.getppid(),'device':recv.st_dev,'inode':recv.st_ino}),flush=True)\n"
        "time.sleep(0.5); sys.exit(code)\n", encoding="utf-8")
    traces = []
    with (root / "private-lease.lock").open("x+b") as lease:
        lock = os.fstat(lease.fileno())
        fcntl.flock(lease.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        native = M.plain_supervisor(original, root, lease)
        sequence = [("private_segment_1", "compute", 0), ("private_segment_1", "check", 0),
                    ("private_segment_2", "compute", 0), ("private_segment_2", "check", 31),
                    ("private_segment_3", "compute", 0)]
        requests = [[str(C.NATIVE), "-B", str(script), str(lease.fileno()), str(code)] for _, _, code in sequence]
        expect = [(task, role, lambda cmd=cmd: cmd) for (task, role, _), cmd in zip(sequence, requests, strict=True)]
        deadline = C.clock(A.L.now()) + timedelta(seconds=30)
        controller = M.Serial(native, deadline, expect)
        controller.EXACT_ARGV = requests[1]
        bad_order = checked_reject(lambda: controller.phase("private_segment_1", "check"), "EXACT_SERIAL")
        controller.EXACT_ARGV = requests[0][:-1] + ["9"]
        bad_arguments = checked_reject(lambda: controller.phase("private_segment_1", "compute"), "EXACT_SERIAL")
        expired = M.Serial(native, C.clock(A.L.now()) - timedelta(seconds=1), expect)
        expired.EXACT_ARGV = requests[0]
        bad_clock = checked_reject(lambda: expired.phase("private_segment_1", "compute"), "EXACT_SERIAL")
        assert not (root / "native").exists()
        for (task, role, code), argv in zip(sequence[:4], requests[:4], strict=True):
            controller.EXACT_ARGV = argv
            if code:
                checked_reject(lambda: controller.phase(task, role), "native phase failed")
            else:
                controller.phase(task, role)
            path = root / "native" / task
            launch, wait = [C.read(C.pin(path / f"{role}.{suffix}.json")) for suffix in ("launch", "exit")]
            child = json.loads((path / f"{role}.log").read_bytes())
            assert launch["argv"] == argv and launch["pid"] == wait["pid"] == child["pid"]
            assert child["ppid"] == os.getpid() and (lock.st_dev, lock.st_ino) == (child["device"], child["inode"])
            assert wait["source"] == "OWN_SUBPROCESS_WAIT" and wait["native_exit"] == code
            if not code:
                C.true_native(launch, wait)
            traces.append({"segment": task, "role": role, "actual_launch": launch, "actual_wait": wait,
                           "inherited_private_inode": child})
        failed = root / "native/private_segment_2/check.exit.json"
        preserved = C.pin(failed)
        controller.EXACT_ARGV = requests[-1]
        after_failure = checked_reject(lambda: controller.phase("private_segment_3", "compute"), "EXACT_SERIAL")
        controller.EXACT_ARGV = requests[3]
        try:
            controller.phase("private_segment_2", "check")
        except FileExistsError:
            pass
        else:
            raise AssertionError("previous failed native path must not be overwritten")
        assert C.pin(failed) == preserved and not (root / "native/private_segment_3").exists()
    return {"actual_private_phases": traces, "failed_checkpoint_intact": preserved,
            "refusals": [bad_order, bad_arguments, bad_clock, after_failure],
            "no_third_owner_started": True, "next_retry_requires_new_owner": True}


def main():
    root = Path(tempfile.mkdtemp(prefix="private-tail-", dir=M.HERE))
    audit(root)
    original = C.original()
    known = private_prefix(root, original)
    private = private_serial(root, original)
    expected = C.archive()[0]["previous_actual_wave16"]["identity"]
    wrong = expected | {"inode": expected["inode"] + 1}
    invalid_inode = checked_reject(lambda: M.observe_idle(wrong), "PRODUCTION_INODE_CHANGED")
    if not M.TECH_READBACK.is_file():
        absent = checked_reject(lambda: M.technical_proof(expected), "WAIT_FOR_198060_ORIGINAL_PARENT_AB_AND_READBACK")
    else:
        absent = "REAL_198060_READBACK_PRESENT_AFTER_TASK_START"
    completion = root / "TOY_COMPLETION.json"
    first = M.publish_completion(completion, {"fixture_only": True})
    try:
        M.publish_completion(completion, {"fixture_only": True, "replacement": True})
    except FileExistsError:
        assert C.pin(completion) == first
    else:
        raise AssertionError("DURABLE_COMPLETION_MUST_NOT_BE_REPLACED")
    result = {"status": "PRIVATE_TAIL_REHEARSAL_PASSED", "formal_credit": 0,
              "production_lock_opened": False, "production_started": False, "shared_books_written": False,
              "original_prefix": known, "private_supervision": private, "no_completion_replacement": first,
              "wrong_inode_rejected": invalid_inode, "predecessor_observation": absent, "fixture_owner": str(root)}
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    assert not sys.argv[1:]
    main()
