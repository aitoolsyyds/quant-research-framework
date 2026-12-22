"""Observe the actual Wave 9 owner and all native exit receipts without taking a lock."""
from datetime import datetime
import json
from pathlib import Path
import sys
import time

OUT = Path(__file__).resolve().parent
sys.path.insert(0, str(OUT.parent))
import prepare as p

PID = 94063
JOURNAL = p.WORK / "TRIALS.jsonl"
ACQUIRED = "LOCK_ACQUIRED"
COMPLETE = "ALL_READ_BACK"
LEAVING = "LEAVING_LOCK_CONTEXT"


def journal_rows():
    body = JOURNAL.read_bytes()
    return [json.loads(row) for row in body.split(b"\n")[:-1] if row]


def acquisition(rows):
    lease, = (row for row in rows if row["event"] == ACQUIRED)
    assert lease["pid"] == PID and lease["identity"]
    assert (lease["device"],lease["inode"]) == (16777232,103179891)
    assert lease["path"] == str(p.prior.LOCK)
    slot_path = p.WORK/"COORDINATOR_SLOT.json"
    assert p.prior.pin(slot_path) == lease["slot"]
    slot = p.prior.read(slot_path)
    assert slot["issuer_chat"] == p.MODERATOR and slot["task"] == p.TASK
    assert slot["prepared_plan"] == p.prior.pin(p.RUN/"PREFLIGHT.json")
    assert slot["output_owner"] == str(p.RUN)
    assert datetime.fromisoformat(slot["start_at"]) <= datetime.fromisoformat(lease["at"]) < datetime.fromisoformat(slot["end_at"])
    assert lease["command"][-2:] == ["run-after-predecessors",lease["slot"]["sha256"]]
    return lease


def read_phase(task, phase, lease):
    process = p.RUN/"native"/task
    start, end = (process/f"{phase}.{label}.json" for label in ("launch","exit"))
    launch, terminal = p.prior.read(start), p.prior.read(end)
    assert (launch["pid"],launch["identity"]) == (terminal["pid"],terminal["identity"])
    assert launch["shared_lock"] == lease["path"] and launch["lock_fd_inherited"] is True
    assert terminal["source"] == "OWN_SUBPROCESS_WAIT" and terminal["reason"] is None and terminal["native_exit"] == 0
    assert p.prior.process_identity(launch["pid"]) != tuple(launch["identity"])
    return dict(task=task,phase=phase,pid=launch["pid"],identity=launch["identity"],
                launch=p.prior.pin(start),exit=p.prior.pin(end),native_exit=terminal["native_exit"],
                resource_peak=terminal["peak_sampled_rss"],command=launch["argv"])


def terminal(rows, lease):
    assert rows[-1]["event"] == LEAVING and not any(row["event"] == "ERROR" for row in rows)
    assert any(row["event"] == COMPLETE for row in rows)
    assert p.prior.process_identity(PID) != tuple(lease["identity"])
    state = p.reference.lock_state()
    assert (state["device"],state["inode"]) == (lease["device"],lease["inode"])
    expected = [12,12,12,12,12,3]
    completed = [r for r in rows if r["event"] == "COMPUTE_COMPLETE"]
    assert [r["published"] for r in completed] == expected
    assert [r["opened_prepared"] for r in completed] == [12,0,0,0,0,0]
    assert [r["full"] for r in completed] == [False,False,False,False,False,True]
    assert all(r["native"] == p.NATIVE for r in completed)
    phases = []
    for number,row in enumerate(completed,1):
        task = f"{p.NATIVE}_segment{number:03d}"
        actual = read_phase(task,"compute",lease)
        assert row["task"] == task and row["exit"] == actual["exit"]
        phases.append(actual)
    check = read_phase(f"{p.NATIVE}_isolated_check","check",lease)
    all_pids = {PID,check["pid"],*(r["pid"] for r in phases)}
    assert not all_pids.intersection(state["openers"])
    actual, = (r for r in rows if r["event"] == "CANDIDATE_READBACK")
    assert (actual["native"],actual["keys"],actual["samples"]) == (p.NATIVE,79632,0)
    assert actual["evidence"] == p.prior.pin(p.RUN/"READBACK.json")
    return dict(status="NATIVE_STAGES_CLOSED_AND_OWNER_RELEASE_OBSERVED",at=p.wave.now(),acquisition=lease,
                leaving_lock=rows[-1],release_observation=state,native_compute=phases,native_check=check,
                journal=p.prior.pin(JOURNAL),original_readback=actual["evidence"],
                owner_process_identity_absent=True, original_owner_exit_code_observed_here=None,
                initial_observation=p.prior.pin(OUT/"LIVE_OBSERVATION.json"),observed_argv=list(sys.orig_argv),
                lock_attempted=False, data_outputs_opened_before_release=0)


def wait():
    rows = journal_rows()
    lease = acquisition(rows)
    live = p.prior.process_identity(PID) == tuple(lease["identity"])
    state = p.reference.lock_state()
    if live:
        assert PID in state["openers"]
    p.prior.write(OUT/"LIVE_OBSERVATION.json",dict(at=p.wave.now(),lease=lease,
                  identity_matches=live,lock_state=state,native=p.NATIVE,
                  observed_events=[row["event"] for row in rows],candidate_parquet_opened=False))
    print(json.dumps(dict(observation="ORIGINAL_WAVE9_OWNER",live=live,openers=state["openers"])),flush=True)
    while p.prior.process_identity(PID) == tuple(lease["identity"]):
        time.sleep(5)
    rows = journal_rows()
    try:
        proof = terminal(rows,lease)
    except (AssertionError,FileNotFoundError,ValueError) as error:
        p.prior.write(OUT/"NATIVE_TERMINAL_FAILURE.json",dict(at=p.wave.now(),journal=p.prior.pin(JOURNAL),
                      failure=repr(error),errors=[r for r in rows if r["event"] == "ERROR"],
                      last_event=rows[-1],lock_attempted=False,product_opened=False))
        raise
    dest = OUT/"NATIVE_TERMINAL_READBACK.json"
    p.prior.write(dest,proof)
    print(json.dumps(dict(status=proof["status"],release=proof["release_observation"],receipt=p.prior.pin(dest))),
          flush=True)


if __name__ == "__main__":
    wait()
