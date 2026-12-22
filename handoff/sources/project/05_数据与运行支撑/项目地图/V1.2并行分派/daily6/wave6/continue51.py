"""Observe predecessor receipts and run only the registered 51/2023 Board scope."""
import argparse
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave5"))
import stage51 as G

S, R = G.S, G.R
TASK, RUN, PREP = G.NEXT, G.BOARD_RUN, G.FROZEN
OLD_RUN = HERE.parent / "wave3/run_001"
TECH, CROSS, FISCAL = G.TECH, G.CROSS, G.FISCAL
MONTH = S.PARALLEL / "monthly"
REGISTERED = HERE.parent / "wave5/REGISTRATION.json"
KEYS, SAMPLES = 63930, 72
CANDIDATE = HERE / "CANDIDATE_51_2023.json"
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"


def write(path, body):
    R.require(path.resolve() == path and (path.is_relative_to(HERE) or path.is_relative_to(RUN)),
              "EXACT_DAILY6_WAVE6_SCOPE")
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def journal(event, **body):
    path = HERE / "ACTIVITY.jsonl"
    with path.open("a") as stream:
        stream.write(json.dumps(body | {"at": R.now(), "event": event}, ensure_ascii=False) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def checked(ref):
    S.match(ref)
    return S.read(ref["path"])


def reference(path):
    return S.pin(path) if path.is_file() else None


def lines(path):
    if not path.is_file():
        return []
    data = path.read_bytes()
    fragments = data.splitlines()
    if fragments and not data.endswith(b"\n"):
        fragments.pop()  # A live append may have reached only part of its final line.
    return [json.loads(line) for line in fragments if line.startswith(b"{")]


def process_list():
    result = subprocess.check_output(["ps", "-ww", "-axo", "pid=,ppid=,stat=,etime=,command="], text=True)
    rows = []
    for line in result.splitlines():
        pid, parent, state, elapsed, command = line.split(maxsplit=4)
        if state.startswith("Z"):
            continue
        if not re.search(r"(?:/MacOS/Python|/bin/python(?:[0-9.]+)?) -B ", command):
            continue
        rows.append(dict(pid=int(pid), ppid=int(parent), state=state, elapsed=elapsed, command=command))
    return rows


def selected(rows, prefix, filename):
    return [r for r in rows if f"{prefix}/{filename}" in r["command"]]


def same_ident(row, st, lock_device="device", lock_inode="inode"):
    return (row[lock_device], row[lock_inode]) == (st.st_dev, st.st_ino)


def technical(rows, st):
    history = lines(TECH / "TRIALS.jsonl")
    lease, = [row for row in history if row["event"] == "LOCK_ACQUIRED"]
    assert same_ident(lease, st)
    active = selected(rows, "technical/wave7", "activate_wave7.py")
    close = [row for row in history if row["event"] == "LEAVING_LOCK_CONTEXT"]
    errors = [row for row in history if row["event"] == "ERROR"]
    results = [row for row in history if row["event"] == "CANDIDATE_READBACK"]
    published = any(r["event"] == "ALL_READ_BACK" for r in history)
    ready = bool(close and published and not active and not errors)
    refs = []
    if ready:
        assert {r["native"] for r in results} == {186819, 188803}
        for row in results:
            report = checked(row["evidence"])
            assert report["record"]["native"] == row["native"]
            assert report["record"]["keys"] == 79632
            assert report["structure_differences"] == report["numeric_differences"] == 0
            refs.append(row["evidence"])
        final = TECH / "EXECUTION_SUPERVISOR_EXIT.json"
        if final.is_file():
            terminal = S.read(final)
            assert terminal["pid"] == lease["pid"] and terminal["exit_code"] == 0
            refs.append(S.pin(final))
    pending = None if active or ready else "TECHNICAL_OWNER_ABSENT_WITHOUT_VALID_CLOSE"
    if errors:
        pending = "TECHNICAL_PREDECESSOR_ERROR"
    return dict(ready=ready, active=active, holder=lease, release=close, handoff_refs=refs, pending=pending,
                trace=reference(TECH / "TRIALS.jsonl"),
                compute_chunks=sum(r["event"] == "COMPUTE_COMPLETE" for r in history))


def cross(rows, st, tech):
    active = selected(rows, "cross26/wave3", "run_segment.py")
    evidence_path = CROSS / "RESULT.json"
    failure = CROSS / "QUEUE_BLOCKER.json"
    ready = evidence_path.is_file() and not active
    result = {}
    if ready:
        evidence = S.read(evidence_path)
        assert evidence["task"] == "cross26.00.2016.segment.016_024"
        assert evidence["status"] == "ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"
        z = evidence["evidence"]
        acquire = checked(z["admission"])
        assert same_ident(acquire, st)
        assert tech["ready"] and datetime.fromisoformat(tech["release"][0]["at"]) <= datetime.fromisoformat(acquire["at"])
        assert evidence["shared_lease_released"]["inode"] == st.st_ino
        assert z["new_keys"] == 15808 and z["new_samples"] == 16
        result = {phase: z["native"][phase]["exit"] for phase in ("compute", "check")}
        assert all(checked(ref)["native_exit"] == 0 for ref in result.values())
    pending = None if active or ready else ("CROSS26_WAITER_EXPIRED_WITHOUT_NATIVE_PASS" if failure.is_file()
                                          else "CROSS26_NATIVE_WAITER_MISSING_WITHOUT_PASS")
    return dict(ready=ready, active=active, result=reference(evidence_path), expiry=reference(failure),
                native=result, pending=pending)


def fiscal(rows, st, cross_state):
    active = selected(rows, "fiscal/wave11", "queue_wait.py")
    final = FISCAL / "queue_wait.exit"
    report = FISCAL / "VERIFICATION.json"
    stage = S.read(FISCAL / "STAGING.json")
    assert stage["scope"] == "fiscal162.201712.201801"
    ready = final.is_file() and final.read_text().strip() == "0" and report.is_file() and not active
    result = {}
    if ready:
        v = S.read(report)
        assert cross_state["ready"] and v["scope"] == stage["scope"] and v["prespecified_differences"] == 0
        assert same_ident(v["shared_lock"], st)
        assert v["verification_published_under_shared_flock"] and v["prespecified_samples"] == 5832
        for phase in ("compute", "check"):
            run = FISCAL / "run-001"
            terminal = run / f"{phase}.exit.json"
            identity = S.read(run / f"{phase}.identity.json")
            assert S.read(terminal)["exit_code"] == 0 and S.read(terminal)["pid"] == identity["pid"]
            assert same_ident(identity, st, "inherited_lock_device", "inherited_lock_inode")
            result[phase] = S.pin(terminal)
    pending = None if active or ready else ("FISCAL_QUEUED_PREDECESSOR_NONZERO" if final.is_file()
                                           else "FISCAL_WAITER_MISSING_WITHOUT_PASS")
    return dict(ready=ready, active=active, result=reference(report), waiter_exit=reference(final), native=result,
                queue_log=reference(FISCAL / "queue_wait.log"), pending=pending)


def monthly(rows, st, reservations, *, read_only):
    # Only a real runner or an explicit live reservation affects the ordering.
    by_dir = {}
    for row in rows:
        command = row["command"]
        match = re.search(r"(?:^|/)monthly/(wave\d+)/(?:recovery|next_recovery|queue_wait)\.py(?: +|$)", command)
        if match and (" run " in command or "queue_wait.py" in command):
            by_dir.setdefault(match[1], []).append(row)
    if not read_only:
        for wave, active in by_dir.items():
            if wave not in reservations:
                root = MONTH / wave
                hint = next((p for p in (root / "QUEUED.json", root / "RESULT.json") if p.is_file()), None)
                reservations[wave] = dict(at=R.now(), process=active, receipt=reference(hint) if hint else None)
                journal("EARLIER_MONTHLY_NATIVE_OWNER_OBSERVED", wave=wave, reservation=reservations[wave])

    pending, done = {}, {}
    for wave, entry in reservations.items():
        path = MONTH / wave
        reports = list(path.glob("month61.*/VERIFIED.json"))
        terminal = path / "production_run.exit"
        active = by_dir.get(wave, [])
        accepted = terminal.is_file() and terminal.read_text().strip() == "0" and len(reports) == 1 and not active
        if accepted:
            proof = S.read(reports[0])
            assert proof["status"] == "PASS" and proof["B_summary"]["differences"] == {"structure": 0, "sample": 0}
            native = [proof[k]["receipt"] for k in ("native_compute", "native_B")]
            assert all(checked(r)["native_exit"] == checked(r)["supervisor_exit"] == 0 for r in native)
            acquired = [r for r in lines(path / "ACTIVITY.jsonl") if r["event"] == "SHARED_HEAVY_LOCK_ACQUIRED"]
            assert acquired and same_ident(acquired[-1], st)
            done[wave] = dict(scope=proof["scope"], report=S.pin(reports[0]), native=native,
                              waiter_exit=S.pin(terminal), lease=acquired[-1])
        else:
            pending[wave] = dict(reservation=entry, active=active, terminal=reference(terminal))
    forecast = S.read(MONTH / "wave10/RESULT.json")
    assert forecast["scope"] == "month61.33.2012"
    return dict(ready=not pending and not by_dir, active=by_dir, pending=pending, completed=done,
                staged_plan=reference(MONTH / "wave10/RESULT.json"),
                staged_only=forecast["operational_state"] == "PREFLIGHT_COMPLETE_WAITING_AFTER_NAMED_PREDECESSORS_NO_NATIVE_RUN"
                            and "wave10" not in reservations)


def observe(reservations, *, read_only):
    st = R.LOCK.stat()
    rows = process_list()
    tech = technical(rows, st)
    cross_state = cross(rows, st, tech)
    fisc = fiscal(rows, st, cross_state)
    month = monthly(rows, st, reservations, read_only=read_only)
    openers = R.process_snapshot()
    unknown_lock_owners = [p for p in openers["openers"] if int(p) != os.getpid()]
    return dict(at=R.now(), scope=TASK, shared_lock={"path": str(R.LOCK), "device": st.st_dev, "inode": st.st_ino},
                order=["technical/wave7", "cross26/wave3", "fiscal/wave11", "any already queued monthly", TASK],
                technical=tech, cross26=cross_state, fiscal=fisc, monthly=month, openers=openers,
                ready=tech["ready"] and cross_state["ready"] and fisc["ready"] and month["ready"]
                      and not unknown_lock_owners)


def formal_baseline():
    axis, _, _, _, refs = G.read_from_ledger()
    assert refs["next"] == TASK
    return dict(axis=axis, scope=TASK, formal_50=refs["formally_accepted_predecessor"],
                source_ledger=refs["ledger"], prior_slot_distinct=True)


def bind_runtime():
    R.HERE, R.RUN, R.ORACLE, R.OUTPUT = HERE, RUN, RUN / "oracle", RUN / "outputs/real_first"
    R.TASK, R.PREP, R.KEYS, R.SAMPLES = TASK, PREP, KEYS, SAMPLES
    R.write = write
    R.formal_readback = formal_baseline
    # The original helper dispatches its projection and expectation via its module source path.
    # Point that dispatcher at the exact 51/2023 oracle entry in this file.
    R.__file__ = str(Path(__file__).resolve())


def registration():
    reg = S.read(REGISTERED)
    assert reg["scope"] == TASK and reg["expected_structural_keys"] == KEYS and reg["expected_B_samples"] == SAMPLES
    assert Path(reg["board_root"]) == RUN and RUN.resolve() == RUN and RUN.is_relative_to(S.BOARD)
    for ref in (reg["evidence_refs"] + reg["prepared_cache_refs"] + reg["original_programs"]
                + [reg["entry"], reg["policy"], reg["provisional_config"], reg["prior_formal"],
                   reg["dry_runs"]["51_policy_exact"]["log"], reg["dry_runs"]["51_policy_exact"]["exit"]]):
        S.match(ref)
    return reg


def finalize_candidate(result, result_file):
    receipt = checked(result["receipt"])
    ready = checked(result["ready"])
    assert result["status"] == "PASS" and result["scope_id"] == TASK and receipt["task_id"] == TASK
    assert result["structure"]["checked"] == KEYS and result["independent_comparison"]["checked"] == SAMPLES
    assert result["structure"]["differences"] == result["independent_comparison"]["differences"] == 0
    assert all(checked(result["native"][p]["exit"])["native_exit"] == 0 for p in ("compute", "check"))
    write(CANDIDATE, dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE,
                         task_id=TASK, keys=KEYS, samples=SAMPLES, identity=receipt["task_identity"],
                         calculate_only=True, effects=False, all_keys_independent_arithmetic=False,
                         efficacy_authorized=False, canonical_key_sha256=ready["canonical_key_sha256"],
                         frozen_matrix=S.pin(S.FROZEN/"ALL_SCOPE_READY.json"), board_registration=S.pin(REGISTERED),
                         first_scope_plan=S.pin(PREP/"PLAN.json"), samples_plan=S.pin(PREP/"SAMPLES.json"),
                         computed=result["ready"], parts=result["partitions"], B_receipt=result["receipt"],
                         original_scheduler=result["scheduler_exit"], native=result["native"],
                         admission=result["admission"], original_oracle=result["oracle"],
                         original_result=S.pin(result_file)))
    journal("ADOPTION_CANDIDATE_READY", candidate=S.pin(CANDIDATE))


def execute(reservations, prior):
    if not prior["ready"]:
        return False
    reg = registration()
    with R.LOCK.open("rb") as lease:
        try:
            lock = R.same_lock(lease.fileno())
        except BlockingIOError:
            return False
        actual = observe(reservations, read_only=False)
        R.require(actual["ready"] and lock["inode"] == actual["shared_lock"]["inode"],
                  "PREDECESSOR_CHANGED_AFTER_ACQUISITION")
        baseline = formal_baseline()
        assert shutil.disk_usage(RUN).free > (8 << 30) + (64 << 20)
        admission = RUN / "HEAVY_ADMISSION.json"
        assert not admission.exists() and not (RUN / "state").exists() and not (RUN / "oracle").exists()
        write(admission, dict(at=R.now(), task=TASK, pid=os.getpid(), descriptor=lease.fileno(),
                              lock_path=str(R.LOCK), earlier=actual, formal=baseline, **lock))
        journal("SHARED_HEAVY_ACQUIRED", admission=S.pin(admission))
        config = R.prepare_native_config({"exact_policy": reg["policy"]}, lease.fileno())
        code, _, terminal = R.native_phase("scheduler", R.command(config, RUN / "policy.json", "run"),
                                           lease=lease.fileno())
        R.require(code == 0, "51_2023_NATIVE_SCHEDULER_NONZERO")
        result = R.verified_result(config, terminal, admission)
        result_file = HERE / "RESULT.json"
        write(result_file, result)
        finalize_candidate(result, result_file)
    journal("SHARED_HEAVY_RELEASED", result=S.pin(result_file), candidate=S.pin(CANDIDATE))
    return True


def changes_for(candidate_pin):
    """Controller can bind the original daily6 transaction to this exact candidate."""
    sys.path.insert(0, str(HERE.parent / "wave2"))
    import adopt49
    old = adopt49.ledger_tools()
    S.match(candidate_pin)
    assert candidate_pin == S.pin(CANDIDATE)
    row = S.read(CANDIDATE)
    assert (row["task_id"], row["keys"], row["samples"]) == (TASK, KEYS, SAMPLES)
    scoped = FunctionType(adopt49.changes_for.__code__, adopt49.changes_for.__globals__ | {
        "TASK": TASK, "KEYS": KEYS, "SAMPLES": SAMPLES, "CANDIDATE": CANDIDATE, "ROUTE": ROUTE})
    return old.L, scoped(old.L, candidate_pin)


def run_wait(seconds, terminal_hold):
    registration()
    timeline = HERE / "ACTIVITY.jsonl"
    reservations = {r["wave"]: r["reservation"] for r in lines(timeline)
                    if r["event"] == "EARLIER_MONTHLY_NATIVE_OWNER_OBSERVED"}
    journal("DAILY6_OBSERVING_AFTER_EXISTING_PREDECESSORS", pid=os.getpid(), scope=TASK,
            month_already_reserved=sorted(reservations), watcher_budget_seconds=seconds)
    deadline = time.monotonic() + seconds
    previous = None
    steady_blocked_at = None
    while True:
        status = observe(reservations, read_only=False)
        snapshot = tuple((status[n]["ready"], bool(status[n]["active"]), status[n].get("pending"))
                         for n in ("technical", "cross26", "fiscal")) + (tuple(status["monthly"]["pending"]),)
        if snapshot != previous:
            journal("ACTUAL_PREDECESSOR_STATE", **status)
            previous = snapshot
        if status["ready"] and execute(reservations, status):
            return 0
        # Leave room for the predecessor owner to update its own queue. Never acquire past a missing terminal.
        handoff_needed = status["cross26"]["pending"] or status["fiscal"]["pending"] or status["technical"]["pending"]
        if handoff_needed and not any(status[k]["active"] for k in ("technical", "cross26", "fiscal")):
            steady_blocked_at = steady_blocked_at or time.monotonic()
        else:
            steady_blocked_at = None
        if time.monotonic() >= deadline or (steady_blocked_at and time.monotonic()-steady_blocked_at > terminal_hold):
            path = Path(mkdtemp_for_block()) / "WAIT_BLOCKER.json"
            write(path, status)
            journal("WAIT_ENDED_WITHOUT_PRODUCTION", waiting_proof=S.pin(path))
            return 75
        time.sleep(20)


def mkdtemp_for_block():
    from tempfile import mkdtemp
    return mkdtemp(prefix="blocked-", dir=HERE)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("observe", "wait", "oracle"))
    parser.add_argument("extra", nargs="*")
    args = parser.parse_args()
    R.require(__debug__, "ORIGINAL_ASSERTIONS_REQUIRED")
    assert RUN == G.BOARD_RUN and RUN.is_relative_to(S.BOARD)
    bind_runtime()
    if args.action == "observe":
        reservations = {r["wave"]: r["reservation"] for r in lines(HERE / "ACTIVITY.jsonl")
                        if r["event"] == "EARLIER_MONTHLY_NATIVE_OWNER_OBSERVED"}
        print(json.dumps(observe(reservations, read_only=True), ensure_ascii=False))
        return 0
    if args.action == "oracle":
        phase, fd = args.extra
        R.oracle_child(phase, int(fd))
        return 0
    seconds, grace = map(int, args.extra)
    with (HERE / "queue-owner.lock").open("a+b") as local:
        fcntl.flock(local, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return run_wait(seconds, grace)


if __name__ == "__main__":
    raise SystemExit(main())
