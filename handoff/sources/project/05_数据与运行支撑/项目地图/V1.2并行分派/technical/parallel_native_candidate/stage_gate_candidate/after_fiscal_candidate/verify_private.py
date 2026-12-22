"""Verify fiscal and native custody in bounded private fixtures without production."""

from contextlib import contextmanager
from dataclasses import replace
from datetime import timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

import follow_fiscal as candidate


P, stage, native, fiscal = candidate.P, candidate.stage, candidate.native, candidate.fiscal_proof
HOME = candidate.HOME


@contextmanager
def isolated(root):
    enabled = True
    def audit(event, args):
        if not enabled:
            return
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            assert path != P.LOCK, "PRODUCTION_LOCK_PATH_FORBIDDEN"
            if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                assert path.is_relative_to(root), ("OUTSIDE_PRIVATE_WRITE", path)
        elif event in ("os.mkdir", "os.rmdir", "os.remove", "os.link", "os.rename", "os.symlink"):
            names = args[:2] if event in ("os.link", "os.rename", "os.symlink") else args[:1]
            assert all(Path(name).resolve().is_relative_to(root) for name in names), args
    sys.addaudithook(audit)
    try:
        yield
    finally:
        enabled = False


def reject(callback, reason):
    try:
        callback()
    except (ValueError, AssertionError, native.Pending) as error:
        assert reason in str(error), str(error)
        return str(error)
    raise AssertionError("EXPECTED_REFUSAL:" + reason)


def historic_and_false_fiscal(root):
    old = candidate.WAVE20.parent
    contract = fiscal.Contract(old / "production_candidate", candidate.WAVE20, old / "wave20_run.py",
                               old / "CONTROLLER_ORDER.json", {"201906": 389286, "201907": 388800},
                               (116, 44623548), "PASS_PRIVATE_REHEARSAL_WITH_ORIGINAL_WAVE20_EVIDENCE")
    anchor = candidate.prior_inode()
    historical = fiscal.verify(anchor, contract)
    assert historical["scope"] == "fiscal162.201906.201907"
    old_as_new = reject(lambda: fiscal.verify(anchor, replace(contract, months=fiscal.WAVE21.months)),
                        "OLD_OR_FALSE_FISCAL_PARENT_WAIT")
    wrong_inode = reject(lambda: fiscal.verify(anchor | {"inode": 1}, contract), "FISCAL_ORIGINAL_APPROVED_INODE")
    dummy = root / "false_fiscal"
    dummy.mkdir()
    fake_adopt = dummy / "adoption"
    fake_adopt.mkdir()
    native.publish(fake_adopt / "FORMAL_ACCEPTANCE.json", {"scope": fiscal.FISCAL_SCOPE,
                   "status": "PASS_FISCAL_201908_201909_OFFICIAL", "official_months": 118})
    fake_contract = replace(fiscal.WAVE21, work=dummy / "production", adopter=fake_adopt)
    fake_formal = reject(lambda: fiscal.verify(anchor, fake_contract), "WAITING_FOR_FISCAL_WAVE21_ACTUAL_PARENT_WAIT")

    failed = root / "failed_fiscal"
    board = failed / "controller_launch"
    board.mkdir(parents=True)
    child = subprocess.Popen([sys.executable, "-B", "-c", "raise SystemExit(17)"], start_new_session=True)
    actual = child.wait(timeout=10)
    assert actual == 17
    actual_wait = native.publish(board / "WAIT.json", dict(source="ACTUAL_PARENT_WAIT", scope=fiscal.FISCAL_SCOPE,
                                 at=native.now().isoformat(), native_exit=actual, pid=child.pid, fixture_only=True))
    broken = replace(fiscal.WAVE21, work=failed)
    dispatch_home = root / "blocked_dispatch"
    dispatch_home.mkdir()
    with (patch.object(candidate, "HOME", dispatch_home),
          patch.object(candidate, "ready", side_effect=lambda: fiscal.verify(anchor, broken)),
          patch.dict(os.environ, {"CODEX_THREAD_ID": native.COORDINATOR}),
          patch.object(candidate, "execute", side_effect=AssertionError("MUST_NOT_START_NATIVE")) as run):
        real_failure = reject(lambda: candidate.dispatch(0, 1), "FISCAL_ACTUAL_PARENT_FAILED")
        run.assert_not_called()
    assert {p.name for p in dispatch_home.iterdir()} == {"dispatch_follower.lock"}
    return dict(historical_schema_replayed=historical, actual_fiscal_child_exit=actual,
                actual_fiscal_child_wait=actual_wait, native_dispatched_after_fiscal_error=False,
                fake_formal_without_original_parent=fake_formal, historical_scope_rejected=old_as_new,
                wrong_inode_rejected=wrong_inode, failure=real_failure)


NATIVE_FIXTURE = r"""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys
import time

owner = Path(__file__).resolve().parent
def pin(p):
    data = p.read_bytes()
    return dict(path=str(p), bytes=len(data), sha256=sha256(data).hexdigest())
def note(p, data):
    with p.open("x") as out:
        json.dump(data, out)
    return pin(p)

assert sys.argv[1:3] == ["run", "--slot"] and sys.argv[4] == "--slot-sha256"
slot_path = Path(sys.argv[3])
slot = pin(slot_path)
assert slot["sha256"] == sys.argv[5] and slot_path.parent == owner / "slots"
doc = json.loads(slot_path.read_bytes())
assert doc["order"] == [196163,196419]
time.sleep(0.15)
with (owner / "test_child_invocations.jsonl").open("a") as stream:
    stream.write("1\n")
if (owner / "stub_failure").exists():
    raise SystemExit(19)
shared = doc["predecessor"]["same_inode"]
finished = []
for native in doc["order"]:
    p = owner / "attempts" / "stub" / str(native)
    p.mkdir(parents=True)
    child = subprocess.Popen([sys.executable, "-c", "pass"], start_new_session=True)
    note(p / "LAUNCH.json", dict(pid=child.pid, synthetic=True))
    code = child.wait(timeout=5)
    wait = dict(source="ACTUAL_PARENT_WAIT", native_exit=code, pid=child.pid, native=native,
                at=datetime.now(timezone.utc).isoformat())
    note(p / "WAIT.json", wait)
    data = owner / f"2010_03_{native}"
    check = data / "native" / f"{native}_isolated_check" / "check.exit.json"
    check.parent.mkdir(parents=True)
    readback = note(data / "READBACK.json", dict(private=True, structure_differences=0, numeric_differences=0,
                    record=dict(native=native, keys=79632, samples=0)))
    exit = note(check, dict(private=True, source="OWN_SUBPROCESS_WAIT", native_exit=0, reason=None))
    result = note(p / "LANE_RESULT.json", dict(native=native, pid=child.pid, lease=shared, formal_credit=0,
                   native_check_exit=exit, readback=readback))
    finished.append(wait | {"result": result})
parent_result = note(owner / "attempts" / "stub" / "NATIVE_RESULT.json",
                     dict(status="PASS_TWO_ORIGINAL_NATIVE_LANES", own_descriptor_closed=True,
                          same_inode=shared, slot=slot, formal_credit=0, outcomes=finished))
print(json.dumps(parent_result))
"""


def fixed_dispatch_inputs(root):
    owner = root / "owner"
    dispatch_home = root / "control"
    owner.mkdir()
    dispatch_home.mkdir()
    (owner / "run.py").write_text(NATIVE_FIXTURE)
    after = native.now() - timedelta(minutes=2)
    supplement = native.publish(root / "private_supplement.json", dict(at_finished=after.isoformat(), fixture_only=True))
    shared = candidate.prior_inode()
    binding = dict(schema="PRICE265_TWO_NATIVE_SUPERVISORS_V1", issuer=native.COORDINATOR,
                   scope=P.SCOPE_ID, order=list(stage.PAIR), predecessor=dict(supplement=supplement, same_inode=shared))
    proof = dict(native_binding=binding, fiscal=dict(at=after.isoformat(), same_inode=shared),
                 stage=dict(completed_at=after.isoformat()), exact_scope=list(stage.PAIR), fixture_only=True)
    return owner, dispatch_home, proof


def test_native_dispatch(root, fail):
    root.mkdir()
    owner, dispatch_home, proof = fixed_dispatch_inputs(root)
    if fail:
        (owner / "stub_failure").touch()
    with patch.object(candidate, "HOME", dispatch_home), patch.dict(os.environ, {"CODEX_THREAD_ID": "fixture_other"}):
        coordinator_refusal = reject(lambda: candidate.dispatch(0, 1), "EXACT_COORDINATOR_CHAT_REQUIRED")
    assert not list(dispatch_home.iterdir()) and not (owner / "slots").exists()
    with (patch.object(candidate, "OWNER", owner), patch.object(candidate, "HOME", dispatch_home),
          patch.object(candidate, "ready", return_value=proof),
          patch.object(native, "WORK", owner), patch.object(native, "binding", return_value=proof["native_binding"]),
          patch.dict(os.environ, {"CODEX_THREAD_ID": native.COORDINATOR})):
        old_time = native.clock(proof["fiscal"]["at"]) - timedelta(seconds=1)
        too_early = reject(lambda: candidate.slot_document(proof, old_time), "SLOT_TIME_PRECEDES")
        if fail:
            first = reject(lambda: candidate.dispatch(0, 1), "NATIVE_PARENT_FAILED_PRESERVE_NO_SECOND_DISPATCH")
            repeated = reject(lambda: candidate.dispatch(0, 1), "NATIVE_PARENT_FAILED_PRESERVE_NO_SECOND_DISPATCH")
        else:
            first = candidate.dispatch(0, 1)
            repeated = candidate.dispatch(0, 1)
            assert (first["status"], repeated["status"]) == (
                "ACTUAL_DUAL_NATIVE_PARENT_SUCCESS", "ACTUAL_EXISTING_NATIVE_SUCCESS_REUSED")
            assert first["native_result"] == repeated["native_result"] and repeated["production_reinvoked"] is False
            signed = owner / "slots" / candidate.SLOT_NAME
            content = signed.read_bytes()
            signed.write_bytes(content + b" ")
            drift_refusal = reject(lambda: candidate.dispatch(0, 1), "EXACT_NATIVE_SLOT_PIN_REQUIRED")
            signed.write_bytes(content)
    slot_path = owner / "slots" / candidate.SLOT_NAME
    slot = P.read(slot_path)
    assert {key: value for key, value in slot.items() if key not in ("start_at", "end_at")} == proof["native_binding"]
    assert (native.clock(slot["end_at"]) - native.clock(slot["start_at"])).total_seconds() == 600
    wait = P.read(dispatch_home / "NATIVE_WAIT.json")
    assert wait["native_exit"] == (19 if fail else 0)
    assert (owner / "test_child_invocations.jsonl").read_text().splitlines() == ["1"]
    return dict(first=first, repeated=repeated, actual_private_parent_wait=wait, actual_private_native_invocations=1,
                original_slot_contract_executed=True, timestamp_refusal=too_early, window_seconds=600,
                other_coordinator_refusal=coordinator_refusal, slot_drift_refusal=None if fail else drift_refusal)


def test_stage_provenance(root):
    def trial(name, records):
        p = root / name
        p.write_text("".join(json.dumps(row) + "\n" for row in records))
        return p
    ready_ref = dict(path="FIXTURE::expected_original_stage")
    now = native.now().isoformat()
    expected = dict(predecessor=dict(wait={"path": "FIXTURE::actual_Wave19_wait"}),
                    staged=dict(staging=ready_ref))
    start = dict(event="ORIGINAL_STAGE_INVOCATION", argv=stage.CMD, at=now,
                 predecessor=expected["predecessor"]["wait"])
    good = dict(event="ORIGINAL_STAGE_RETURN", exit=0, stdout=json.dumps(expected["staged"]), at=now, seconds=1)
    observed = candidate.stage_journal(expected, trial("fresh_stage_journal", [start, good]))
    assert observed["original_stage"] == ready_ref
    bogus = reject(lambda: candidate.stage_journal(expected, trial("false_stage_journal",
                     [start, good | {"stdout": json.dumps({"alternate": True})}])), "REAL_STAGE_GATE_MUST_MATCH")
    stale = reject(lambda: candidate.stage_journal(expected, trial("old_stage_journal",
                     [start | {"predecessor": {"path": "FIXTURE::old_Wave18"}}, good])), "REAL_STAGE_GATE_MUST_MATCH")
    duplicate = reject(lambda: candidate.stage_journal(expected, trial("duplicate_stage_journal",
                         [start, good, start, good])), "FAILED_OR_DUPLICATE_ATTEMPT")
    return dict(private_contract_observed=observed, forged_stage=bogus, stale_stage=stale, duplicate_publication=duplicate)


def live_preflight():
    process = subprocess.run([sys.executable, "-B", str(HOME / "follow_fiscal.py"), "preflight"],
                             capture_output=True, text=True, check=False, timeout=45)
    actual = json.loads(process.stdout)
    assert (process.returncode == 75 and actual["status"] == "PENDING_NO_LAUNCH"
            or process.returncode == 0 and actual["status"] in (
                "READY_FOR_COORDINATOR_SIGNATURE", "ACTUAL_EXISTING_NATIVE_SUCCESS_REUSED"))
    return dict(exit=process.returncode, reply=actual)


if __name__ == "__main__":
    assert __debug__ and not sys.argv[1:]
    with TemporaryDirectory(prefix="private_after_fiscal_", dir=HOME) as temp, isolated(Path(temp)):
        work = Path(temp)
        summary = dict(status="PASS_PRIVATE_FISCAL21_AFTER_STAGE_NATIVE_CONTROLLER_CONTRACT",
                       fiscal_checks=historic_and_false_fiscal(work),
                       stage_source_checks=test_stage_provenance(work),
                       native_success_fixture=test_native_dispatch(work / "success", False),
                       native_failure_fixture=test_native_dispatch(work / "failure", True),
                       live_read_only=live_preflight(),
                       actual_native_stage_invoked=False, actual_production_slot_written=False,
                       production_lock_accessed=False, production_started=False)
    print(json.dumps(summary, ensure_ascii=False, indent=2))
