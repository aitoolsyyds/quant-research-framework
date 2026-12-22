"""Exercise the inherited controller and the exact Wave23 custody contract on private files."""

import ast
from datetime import datetime, timedelta, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from unittest.mock import patch

import custody as g
import managed as native
import predecessors as h


ORIGINAL_TEST = g.WAVE15 / "verify_private.py"
ORIGINAL_DIGEST = "828102829eab7a7ddee5026a50d6601c14073c73db1b2d8e50bd840676266a59"
raw = ORIGINAL_TEST.read_bytes()
assert sha256(raw).hexdigest() == ORIGINAL_DIGEST
nodes = ast.parse(raw.decode().replace("CROSS160", "CROSS176")).body
selected = {"refuses", "dispatch_and_retry", "lock_exercise", "selected_phases"}
exec(compile(ast.Module(body=[node for node in nodes if isinstance(node, ast.FunctionDef)
                              and node.name in selected], type_ignores=[]), str(ORIGINAL_TEST), "exec"), globals())


def audit(root, fake_post):
    def guard(event, args):
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != g.prior.LOCK and not path.is_relative_to(h.JOURNAL), "PRODUCTION_SHARED_LEASE_OR_JOURNAL"
            if args[2] and args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root) or path == Path(os.devnull), ("OUTSIDE_PRIVATE_OPEN", path)
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink"}:
            paths = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
            assert all(Path(p).resolve().is_relative_to(root) for p in paths), ("OUTSIDE_PRIVATE_WRITE", paths)
        if event == "subprocess.Popen":
            argv = args[1]
            assert (argv[:3] == [sys.executable, "-B", "-c"] or Path(argv[0]).name == "ps"
                    or list(argv[:3]) == [sys.executable, "-B", str(fake_post)]), argv
        assert not event.startswith("socket."), "NETWORK_FORBIDDEN"
    sys.addaudithook(guard)


def fixture_time(minute=0):
    return datetime(2026, 12, 9, 3, minute, tzinfo=timezone(timedelta(hours=11))).isoformat()


def store(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    return g.publish(path, value)


def slot(root):
    root.mkdir()
    owner = root / "private-unclaimed-output"
    prep, contract = (store(root / f"{name}.json", {"private": name}) for name in ("plan", "contract"))
    now = datetime.now(timezone.utc)
    data = {"issuer_chat": g.prior.COORDINATOR, "decision": "RUN_THIS_SEGMENT_IN_EXISTING_QUEUE", "task": g.TASK,
            "output_owner": str(owner), "prepared_plan": prep, "launcher": g.pin(native.ENTRY),
            "continuation_contract": contract, "queue_order": g.ORDER, "attempt": "attempt-001",
            "start_at": (now - timedelta(seconds=1)).isoformat(), "end_at": (now + timedelta(minutes=2)).isoformat()}

    def verify(name, row, digest=None):
        path = root / (name + ".json")
        ref = store(path, row)
        return native.validate_slot(path, digest or ref["sha256"], "attempt-001", owner,
                                    Path(prep["path"]), Path(contract["path"]))
    assert verify("true-private", data) == data
    refuses(lambda: verify("old-segment", data | {"task": "cross26.00.2016.segment.160_168"}), "WRONG_EXACT_SCOPE")
    refuses(lambda: verify("wrong-order", data | {"queue_order": g.ORDER[::-1]}), "WRONG_EXACT_SCOPE_OWNER_PLAN_OR_QUEUE")
    refuses(lambda: verify("wrong-window", data | {"end_at": (now + timedelta(minutes=16)).isoformat()}),
            "BOUNDED_SLOT_REQUIRED")
    refuses(lambda: verify("wrong-digest", data, "0" * 64), "COORDINATOR_SLOT_DIGEST_MISMATCH")
    return {"private_slot_valid": True, "old_scope_wrong_order_digest_and_excessive_window_refused": True}


def routed_private_dispatch(root):
    root.mkdir()
    attempt = root / "attempt-001"
    owner = root / "unclaimed-physical-owner"
    shared = {"path": str(root / "unopened-shared-marker"), "device": 71, "inode": 55}
    now = datetime.now(timezone.utc)
    stage = {"coordinator_start_after": (now - timedelta(seconds=10)).isoformat(), "technical": {"fixture": True},
             "fiscal": {"fixture": True}, "lock": shared}
    readback = shared | {"observed_open_pids": []}
    child = [sys.executable, "-B", "-c", "import time; time.sleep(.25); raise SystemExit(17)"]
    with (patch.object(native, "owned", return_value=(attempt,owner)),
          patch.object(g, "predecessors", return_value=(stage,readback)) as observed,
          patch.object(native, "command", return_value=child),
          patch.dict(os.environ, {"CODEX_THREAD_ID": g.prior.COORDINATOR})):
        selected = native.Candidate("attempt-001")
        template = selected.slot_template()
        assert template["prerequisites"] == stage and template["queue_order"] == g.ORDER
        values = template | {"start_at": now.isoformat(), "end_at": (now + timedelta(minutes=1)).isoformat()}
        slot_ref = store(selected.slot, values)
        observed.return_value = (stage | {"fiscal": {"fixture": "wrong"}},readback)
        refuses(lambda: selected.dispatch(slot_ref["sha256"]), "CURRENT_FISCAL122_OR_FORMAL_QUEUE_DRIFT")
        assert not selected.board.exists() and not owner.exists()
        observed.return_value = (stage,readback)
        assert selected.dispatch(slot_ref["sha256"]) == 17
        proof = g.pin(selected.board/"WAIT.json")
        assert g.doc(proof)["native_exit"] == 17
        refuses(lambda: selected.dispatch(slot_ref["sha256"]), "PRESERVE_PREVIOUS_DISPATCH")
        assert g.pin(selected.board/"WAIT.json") == proof and not owner.exists()
    return {"original_prepared_plan_used": template["prepared_plan"], "actual_private_wait": proof,
            "moved_fiscal_predecessor_and_second_dispatch_refused": True}


def require_waiting(call, code):
    try:
        call()
    except (h.Waiting, g.prior.NotReady) as error:
        assert code in str(error), repr(error)
    else:
        raise AssertionError("EXPECTED_INCOMPLETE_WAIT:" + code)


def create_formal_fixture(root, adopter):
    adopter.parent.mkdir()
    control, journal = root / "books", root / "journal"
    control.mkdir()
    adopted = adopter.parent
    adopter.write_text("import hashlib,json,time\nfrom pathlib import Path\n"
                       "p=Path(__file__).with_name('FORMAL_ACCEPTANCE.json'); data=p.read_bytes()\n"
                       "time.sleep(.18)\nprint(json.dumps(dict(path=str(p),bytes=len(data),sha256=hashlib.sha256(data).hexdigest())))\n")
    result = {"path": str(root/"native-proof.json"), "sha256": "hash-probe", "bytes": 1}
    native = {"wait": {"path": "private fake actual native wait"}, "release": {"path": "private fake actual release"},
              "verification": result, "terminal": {"path": "private fake actual native result"},
              "closed_at": fixture_time(0), "lock": {"path": str(root/"not-opened"),"device": 12, "inode": 122}}
    terminal = store(adopted/"NATIVE_TERMINAL_READBACK.json", {
        "parent_actual_wait": native["wait"], "production_verification": result, "release": native["release"]})
    binding = store(adopted/"ADOPTION_BINDING.json", {"terminal": terminal, "task_id": h.FISCAL_SCOPE, "verification": result})
    review = store(adopted/"INDEPENDENT_REVIEW.json", {"status": "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE23_EVIDENCE",
                                                     "scope": h.FISCAL_SCOPE, "binding": binding, "driver": g.pin(adopter),
                                                     "original_terminals": terminal, "official_added": 0})
    marker = store(adopted/"REVIEW_INVOCATION.json", {"argv": [sys.executable, "-B", str(adopter), "attempt-001", "review"],
                                                   "at": fixture_time(0)})
    review_out = store(adopted/"review.stdout", {"private": True})
    review_err = store(adopted/"review.stderr", {})
    store(adopted/"REVIEW_PROCESS_WAIT.json", {"source": "ACTUAL_PARENT_WAIT", "native_exit": 0, "invocation": marker,
                                             "stdout": review_out, "stderr": review_err, "at": fixture_time(1)})
    periods = [str(i) for i in range(120)] + list(h.EXPECTED)
    recovery = {"verification": result}
    index = {"pairs": {h.FISCAL_SCOPE: {"structure_keys": h.KEYS, "prespecified_numeric_cases": h.SAMPLES,
            "recovery": recovery, "months": {p: {"keys": n, "prespecified_numeric_cases": 2916} for p,n in h.EXPECTED.items()}}}}
    event = {"event": h.EVENT, "task_id": h.FISCAL_SCOPE, "accepted_keys": h.FISCAL_AFTER[1], "added_keys": h.KEYS,
             "prespecified_numeric_cases": h.SAMPLES, "periods": list(h.EXPECTED), "standalone_recovery": recovery,
             "effects": False, "at": fixture_time(1)}
    progress = {"FISCAL162_formal_axis_current": {"accepted_periods": periods, "accepted_keys": h.FISCAL_AFTER[1]},
                "OTHER39_cross26_formal_state_axis_current": {"accepted_scopes": {}}}
    event_book = control / h.BOOKS[1]
    event_book.write_text(json.dumps(event) + "\n")
    b = {h.BOOKS[0]: store(control/h.BOOKS[0], progress), h.BOOKS[1]: g.pin(event_book),
         h.BOOKS[2]: store(control/h.BOOKS[2], index)}
    formal = {"status": "PASS_FISCAL_201912_202001_OFFICIAL", "scope": h.FISCAL_SCOPE, "task": h.FISCAL_SCOPE,
              "official_months": h.FISCAL_AFTER[0], "official_keys": h.FISCAL_AFTER[1], "keys_this_pair": h.KEYS,
              "samples_this_pair": h.SAMPLES, "repeat_added": 0,"added": [h.FISCAL_SCOPE], "at": fixture_time(2),
              "formal_index": b[h.BOOKS[2]],"original_journal_review": review,"actual_native_terminal": terminal}
    formal_ref = store(adopted / "FORMAL_ACCEPTANCE.json", formal)
    argv = [sys.executable, "-B", str(adopter), "attempt-001", "post", binding["sha256"], review["sha256"]]
    post = adopted/"post-001"
    intent = store(post/"POST_INTENT.json", {"scope": h.FISCAL_SCOPE, "role": "FORMAL_FISCAL_POST", "argv": argv,
                                            "binding": binding,"review": review,"native_readback": native["terminal"],
                                            "at": fixture_time(3)})
    with (post/"post.stdout").open("xb") as out, (post/"post.stderr").open("xb") as err, subprocess.Popen(
        argv, stdout=out, stderr=err, start_new_session=True,
    ) as child:
        identifier = g.prior.process_identity(child.pid)
        launch = store(post/"POST_LAUNCH.json", {"scope": h.FISCAL_SCOPE, "role": "FORMAL_FISCAL_POST",
                       "source": "ACTUAL_CHILD_LAUNCH", "pid": child.pid, "dispatcher_pid": os.getpid(),
                       "identity": identifier, "argv": argv, "intent": intent, "at": fixture_time(4)})
        code = child.wait(timeout=5)
    assert code == 0 and identifier
    wait_body = {"scope": h.FISCAL_SCOPE, "role": "FORMAL_FISCAL_POST", "source": "ACTUAL_PARENT_WAIT",
                 "pid": child.pid, "exit": code, "launch": launch, "intent": intent, "at": fixture_time(5),
                 "stdout": g.pin(post/"post.stdout"), "stderr": g.pin(post/"post.stderr")}
    wait = store(post/"POST_WAIT.json", wait_body)
    final = {"status": "WAVE23_FISCAL122_READBACK", "scope": h.FISCAL_SCOPE, "formal_receipt": formal_ref,
             "native_readback": native["terminal"], "native_wait": native["wait"], "same_inode_release": native["release"],
             "post_wait": wait, "independent_review": review, "adoption_binding": binding,
             "formal_books": b, "formal_event": event, "at": fixture_time(6)}
    final_path = adopted/"FINAL_READBACK.json"
    store(final_path, final)
    return control, journal, final_path, native, final, wait_body


def formal(root, adopter):
    control, journal, final_path, native_result, final, wait = create_formal_fixture(root, adopter)
    with (patch.object(h, "ADOPTION", adopter.parent), patch.object(h, "FINAL", final_path),
          patch.object(h.frozen, "CONTROL", control), patch.object(h, "JOURNAL", journal)):
        value = h.fiscal_formal(native_result, g.prior.process_identity)
        assert value["formal_books"] == final["formal_books"] and value["actual_formal_wait"] == final["post_wait"]
        refuses(lambda: h.fiscal_formal(native_result | {"release": {"path": "wrong native release"}}, g.prior.process_identity), "NATIVE_REVIEW_AND_FORMAL122")
        old = g.doc(g.pin(h.frozen.WAVE15.parents[1] / "fiscal/wave22_controller/adoption_candidate/FORMAL_ACCEPTANCE.json"))
        refuses(lambda: h.formal_books(final, native_result, old), "CURRENT_ORIGINAL_THREE_BOOKS")
        bad = store(adopter.parent/"post-002/POST_WAIT.json", wait)
        refuses(lambda: h.fiscal_formal(native_result, g.prior.process_identity), "EXACTLY_ONE_ORIGINAL_WAVE23_FORMAL_PARENT")
        assert g.pin(Path(bad["path"])) == bad
    return {"real_private_child_wait_success": value["actual_formal_wait"], "old_or_wrong_native_and_duplicate_post_refused": True}


def verify():
    root = Path(mkdtemp(prefix="wave16-private-",dir=g.HERE))
    fake_adopter = root/"adoption"/"adopt.py"
    audit(root, fake_adopter)
    frozen_ref, checked = g.frozen_receipt()
    retained = g.retained()
    actual_prefix = g.validate_prefix(g.doc(g.doc(retained["result"])["queue"]),g.prefix())
    assert len(actual_prefix) == 11 and sum(p["keys"] for _,p in actual_prefix) == 177866
    if not (h.TECH/"controller_launch/NATIVE_WAIT.json").is_file():
        require_waiting(lambda: h.technical(retained),"WAITING_FOR_196483_196547_ACTUAL_PARENT")
    with patch.object(h, "FINAL", root/"never-published-final.json"), patch.object(
        h, "technical", return_value=({"private": True},{"private": True},[])), patch.object(
        h, "BOARD", root/"native-not-started"):
        require_waiting(lambda: h.ready(retained, g.prior.process_identity),"WAITING_FOR_WAVE23_FORMAL122_FINAL_READBACK")
    for name in ("retry", "locks", "native-fixtures"):
        (root/name).mkdir()
    result = {"status": "PASS_CROSS176_PRIVATE_MANAGED_SCOPE_AND_ORIGINAL_CUSTODY",
              "frozen_preflight": frozen_ref,"retained_actual_segments": len(actual_prefix),
              "target": {"scope": g.TASK,"keys":g.KEYS,"original_state_samples":g.SAMPLES},
              "slot": slot(root/"slot"),"cold_retry":dispatch_and_retry(root/"retry"),
              "routed_dispatch": routed_private_dispatch(root/"routed-dispatch"),
              "lock_fixture":lock_exercise(root/"locks"),"native_fixture":selected_phases(root/"native-fixtures"),
              "formal_fixture":formal(root,fake_adopter),
              "missing_wave23_formal_waits":True, "production_lock_opened":False, "production_started":False,
              "production_order_issued":False, "formal_write":False}
    result["candidate_files"] = {n:g.pin(g.HERE/n) for n in ("managed.py","custody.py","predecessors.py","probe.py",Path(__file__).name)}
    return store(root/"MANAGED_VERIFICATION.json",result)


if __name__ == "__main__":
    assert __debug__ and not sys.argv[1:]
    print(json.dumps(verify(),ensure_ascii=False))
