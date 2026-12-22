"""Exercise refusal, retained-prefix scheduling and atomic claims without factor workers."""

from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import board048 as board


def protect(event, args):
    if event == "fcntl.flock":
        raise AssertionError("test requested a shared or private flock")
    if event == "open" and isinstance(args[0], (str,bytes)):
        path = Path(os.path.abspath(os.fsdecode(args[0])))
        if path == board.prior.LOCK or path.suffix in {".parquet",".npy",".zip"}:
            raise AssertionError(f"test opened an excluded data body or original lock: {path}")
    if event == "subprocess.Popen":
        program, argv = Path(os.fsdecode(args[0])), args[1]
        if program.name not in {"ps","lsof"} and not (
            program == Path(sys.executable)
            and Path(argv[2]) in {Path(__file__), board.HERE / "board048.py"}
        ):
            raise AssertionError(f"test attempted a non-test subprocess: {program}")


def failure(call, expected):
    try:
        call()
    except (board.prior.NotReady, ValueError) as error:
        assert str(error) == expected, error
        return str(error)
    raise AssertionError(f"expected refusal: {expected}")


def worker(mode, folder, label):
    deadline = time.monotonic() + 5
    while not (folder / "GO").is_file():
        assert time.monotonic() < deadline
        time.sleep(.01)
    try:
        if mode == "claim":
            board.claim_owner(folder / "owner",folder / "native")
            board.publish(folder / "owner/IDENTITY.json", {"label":label,"classification":"ISOLATED_TEST_ONLY"})
        else:
            board.publish(folder / "RECEIPT.json", {"label":label,"classification":"ISOLATED_TEST_ONLY"})
    except (FileExistsError,board.prior.NotReady):
        return 75
    return 0


def race(folder, mode):
    folder.mkdir()
    children = [subprocess.Popen([sys.executable,"-B",str(Path(__file__)), "--worker", mode, str(folder), label])
                for label in ("first","second")]
    (folder / "GO").touch(exist_ok=False)
    codes = [child.wait(timeout=10) for child in children]
    assert sorted(codes) == [0,75]
    path = folder / ("owner/IDENTITY.json" if mode == "claim" else "RECEIPT.json")
    value = board.doc(board.pin(path))
    assert value["label"] == ("first","second")[codes.index(0)]
    assert value["classification"] == "ISOLATED_TEST_ONLY"
    return {"exit_codes":codes,"one_complete_record":board.pin(path),"winner":value["label"]}


def native_command_probe(folder):
    folder.mkdir()
    fixture_owner = folder / "fake_board"
    board.claim_owner(fixture_owner, folder / "native" / board.TASK)
    plan = board.rebind(board.doc(board.pin(board.PLAN)), fixture_owner)
    plan_ref = board.publish(fixture_owner / "PLAN.json",plan)
    board.publish(fixture_owner / "PLAN_REF.json",plan_ref)
    originals = board.prefix()
    queue = board.queue_for(originals,board.job(plan_ref,fixture_owner),plan["request"],plan["gold"])
    retained = board.validate_prefix(queue, originals)
    frozen = {ref["path"]:ref for _, proof in retained for ref in proof["pairs"]}
    assert len(frozen)==12 and sum(proof["keys"] for _, proof in retained)==47632

    class StopBeforeNative(Exception):
        pass

    class Recorder:
        def phase(self, task, phase):
            self.actual = (task, phase,self.EXACT_ARGV)
            raise StopBeforeNative

    recorder = Recorder()
    queue_ref = board.publish(folder / "QUEUE.json",queue)
    selection = dict(scope=board.SCOPE,scope_queue=queue_ref,allowed_segments=[j["id"] for j in queue["jobs"]])
    continuation = board.native_continuation(folder,fixture_owner)
    wrong = failure(lambda: continuation(selection | {"allowed_segments":[board.SEGMENT]},recorder),
                    "ROOT_CONTIGUOUS_FACTOR_SELECTION")
    try:
        continuation(selection,recorder)
    except StopBeforeNative:
        task,phase,argv=recorder.actual
        assert [task,phase]==[board.TASK,"compute"]
        assert argv==board.prior.segment_invocation(plan,plan_ref)
        assert not (folder/"native").exists() and not (fixture_owner/"output").exists()
    else:
        raise AssertionError("original scheduler never reached its selected compute boundary")
    assert all(board.pin(Path(path)) == ref for path,ref in frozen.items())
    return dict(original_scheduler=board.pin(Path(board.ORIGINAL.__file__)), future_phase=phase,
                task=task, argv=argv, retained_payloads=len(frozen), retained_keys=47632,
                older_segments_restarted=0, new_native_workers=0, jumped_prefix_refusal=wrong)


def main(folder):
    assert folder.parent == board.HERE and not folder.exists()
    folder.mkdir()
    sys.addaudithook(protect)
    prior_lock = board.prior.lock_state()
    assert not board.SLOT.exists()
    outputs = {}
    for action,reason in (("run","COORDINATOR_SLOT_MISSING"),("review","ACTUAL_NATIVE_TERMINAL_PENDING")):
        child = subprocess.run([sys.executable,"-B",str(board.HERE / "board048.py"),action],
                               text=True,capture_output=True)
        message = json.loads(child.stdout)
        assert child.returncode == 75 and not child.stderr and message["error"] == reason
        outputs[action] = dict(exit=child.returncode,message=message)
    current = board.prepare(False)
    assert not current["shared_lock_attempted"] and not current["production_started"]
    moment = datetime.fromisoformat(board.now())
    prepared = board.pin(board.PLAN)
    body = dict(issuer_chat=board.prior.COORDINATOR, decision="RUN_THIS_SEGMENT_IN_EXISTING_QUEUE",
                task=board.TASK, output_owner=str(board.OWNER), prepared_plan=prepared, queue_order=board.QUEUE_ORDER,
                launcher=board.pin(board.HERE/"board048.py"), start_at=(moment-timedelta(seconds=1)).isoformat(),
                end_at=(moment+timedelta(seconds=10)).isoformat())
    outputs["in_memory_only"] = {
        "wrong_role":failure(lambda: board.slot_header(body | {"issuer_chat":"FIXTURE_WRONG_ISSUER"},moment,prepared),
                             "WRONG_COORDINATOR_ROLE_OR_DECISION"),
        "wrong_scope":failure(lambda: board.slot_header(body | {"task":board.prior.TASK},moment,prepared),
                              "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE"),
        "wrong_owner":failure(lambda: board.slot_header(body | {"output_owner":str(board.prior.OWNER)},moment,prepared),
                              "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE"),
        "wrong_order":failure(lambda: board.slot_header(body | {"queue_order":board.QUEUE_ORDER[::-1]},moment,prepared),
                              "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE"),
    }
    # A real preceding slot file is still not valid authorization for this scope.
    real_slot = board.SLOT
    old_slot = board.prior.SLOT
    board.SLOT = old_slot
    try:
        outputs["old_slot_integrity"] = failure(lambda: board.authorize("f"*64),"COORDINATOR_SLOT_HASH_MISMATCH")
        outputs["old_slot_scope"] = failure(lambda: board.authorize(board.pin(old_slot)["sha256"]),
                                            "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE")
    finally:
        board.SLOT = real_slot
    outputs["original_continuation"] = native_command_probe(folder / "continuation_boundary")
    outputs["atomic_directory_claim"] = race(folder / "claim_race", "claim")
    outputs["atomic_complete_publication"] = race(folder / "publish_race", "publish")
    stranded = folder / "claimed_without_completion"
    board.claim_owner(stranded,folder / "stranded_native")
    outputs["no_automatic_retry_on_incomplete_claim"] = failure(
        lambda: board.claim_owner(stranded,folder / "stranded_native"),
        "OWNER_ALREADY_CLAIMED_OR_PARTIAL_REVIEW_REQUIRED")
    assert not (stranded/"COMPLETED.json").exists()
    assert not board.SLOT.exists() and not board.OWNER.exists() and not board.NATIVE.exists()
    return board.publish(folder / "TEST_RESULT.json",dict(status="PASS_ISOLATED_NATIVE_ROUTING_AND_REFUSALS",
                       at=board.now(), outputs=outputs, observed_real_openers_before=prior_lock,
                       observed_real_openers_after=board.prior.lock_state(), shared_lock_opens=0,
                       actual_factor_children=0, actual_slot_created=False, formal_writes=0))


if __name__ == "__main__":
    if sys.argv[1] == "--worker":
        sys.addaudithook(protect)
        code = worker(sys.argv[2],Path(sys.argv[3]),sys.argv[4])
    else:
        print(json.dumps(main(Path(sys.argv[1]).resolve()),ensure_ascii=False))
        code = 0
    raise SystemExit(code)
