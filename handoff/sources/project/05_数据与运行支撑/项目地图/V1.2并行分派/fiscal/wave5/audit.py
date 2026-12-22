"""Read the exact old FISCAL162 state and build a two-pair recovery plan."""
from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import fcntl
from hashlib import file_digest
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

WORK = Path(__file__).resolve().parent
ROOT = WORK.parents[4]
FACTOR = ROOT / "因子研究与量化选股"
PIPE = FACTOR / "本地自动流水线_2026-12-03"
GOAL = FACTOR / "Goal接手推进_2026-12-03"
QUEUE = GOAL / "fiscal_queue_v2"
LIVE = PIPE / "runtime/state"
CTL = FACTOR / "中控/新中控接手_2026-12-01"
HEAVY = WORK.parents[1] / "v12-heavy.lock"
PYTHON = ROOT / ".venv-qlib/bin/python"
APR = "fiscal162.201704.201705"
JUN = "fiscal162.201706.201707"
EXCLUDED = "fiscal162.201708.201709"
TASKS = (APR, JUN)
PAUSED_OWNER = 54806

sys.path.insert(0, str(PIPE / "scheduler_v2"))
sys.path.insert(0, str(QUEUE))
import evidence_v2
import ledger_context
import pipeline
from contracts import digest
from processes import adapter_proof, process_identity
import state

E = evidence_v2.old
SRC = GOAL / "fiscal_future56_post_candidate_v2"
spec = spec_from_file_location("_wave5_adopted_mixed_evidence", SRC / "fiscal201708_mixed.py")
mixed = module_from_spec(spec)
spec.loader.exec_module(mixed)


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    with path.open("x", encoding="utf-8") as file:
        json.dump(value, file, ensure_ascii=False, indent=2)
        file.write("\n")


def pin(path):
    assert path.is_absolute() and path.resolve() == path, path
    with path.open("rb") as file:
        h = file_digest(file, "sha256").hexdigest()
    return dict(path=str(path), bytes=path.stat().st_size, sha256=h)


def checked(ref):
    p = Path(ref["path"])
    assert pin(p) == ref, p
    return p


def read_db(root=LIVE):
    db = sqlite3.connect((root / "pipeline.sqlite3").as_uri() + "?mode=ro", uri=True)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA query_only=ON")
    return db


def scheduler_capture(root=LIVE):
    with closing(read_db(root)) as db:
        db.execute("BEGIN")
        return dict(owner=state.read_owner(db), paused=state.is_paused(db),
                    generation=state.pause_generation(db), tasks=state.records(db),
                    transitions=db.execute("SELECT count(*) FROM transitions").fetchone()[0])


def lock_holder(path):
    # Nonblocking shared-state probe. This opens the original inode read-only.
    with path.open("rb") as stream:
        inode = path.stat().st_ino
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"held": True, "inode": inode}
        fcntl.flock(stream, fcntl.LOCK_UN)
        return {"held": False, "inode": inode}


def ps_members(groups):
    value = subprocess.check_output(["/bin/ps", "-axo", "pid=,ppid=,pgid=,state="], text=True)
    found = {}
    for line in value.splitlines():
        pid, ppid, pgid, status = line.split()
        if int(pgid) in groups:
            found[int(pid)] = dict(ppid=int(ppid), pgid=int(pgid), os_state=status)
    return found


def official_context(pending=TASKS):
    context, _ = ledger_context.load()
    base = context["base"]
    # Also recheck the adopted standalone event binding, not just the progress total.
    collector = ledger_context.archive.v1
    official = collector.read_ledger(CTL, base)
    target = type("FormalProofContext", (), {"v1": collector, "L": collector.ledger, "pin": staticmethod(pin)})
    exact = mixed.accepted_record(target, base, official)
    assert exact is not None and exact["task_id"] == EXCLUDED
    assert all(k not in official["index"]["pairs"] for k in pending)
    assert all(p not in official["official"] for task in pending for p in task.split(".")[1:])
    return context, official, exact


def capture():
    context, official, excluded = official_context()
    base = context["base"]
    assert base["root"] == LIVE
    snapshot = scheduler_capture()
    owner = snapshot["owner"]
    assert (owner["pid"], owner["pgid"]) == (PAUSED_OWNER, PAUSED_OWNER)
    assert process_identity(PAUSED_OWNER) == (PAUSED_OWNER, owner["start_identity"])
    active = {k: r for k, r in snapshot["tasks"].items() if r["state"] in {"checking", "running"}}
    assert tuple(sorted(active)) == TASKS
    assert active[APR]["phase"] == "check" and active[JUN]["phase"] == "compute"
    assert active[APR]["pid"] == 67237 and active[JUN]["pid"] == 67240
    status_path = LIVE / "status.json"
    status = read(status_path)
    assert {r["id"] for r in status["active_tasks"]} == set(active)
    assert all(r["pid"] == active[r["id"]]["pid"] for r in status["active_tasks"])
    lock = lock_holder(LIVE / "scheduler.lock")
    assert lock["held"]
    resources = status["resources"]
    assert (resources["production_active"], resources["comparison_active"]) == (1, 1)
    members = ps_members({PAUSED_OWNER, *(r["pgid"] for r in active.values())})
    assert members[PAUSED_OWNER]["os_state"].startswith("T")

    lanes = {}
    for task, row in active.items():
        assert row["identity"] == base["nodes"][task]["identity"]
        field = "check_command" if row["phase"] == "check" else "command"
        command = base["nodes"][task]["task"][field]
        base["core"].recheck_inputs(base["nodes"][task], "compute")
        base["core"].recheck_inputs(base["nodes"][task], "check")
        attempt = pipeline.attempt_directory(LIVE, row)
        launch, completion = pipeline.worker_evidence(LIVE, row)
        child = adapter_proof(attempt, launch)
        assert launch["argv_sha256"] == digest(command)
        assert completion is None and not (attempt / "exit.json").exists()
        assert not (attempt / "receipt.json").exists()
        assert process_identity(row["pid"]) == (row["pgid"], row["start_identity"])
        assert members[row["pid"]]["ppid"] == PAUSED_OWNER
        assert members[row["pid"]]["os_state"].startswith("T")
        assert members[child["adapter_pid"]]["ppid"] == row["pid"]
        assert members[child["adapter_pid"]]["os_state"].startswith("Z")
        assert process_identity(child["adapter_pid"]) is None
        group_members = {pid for pid, detail in members.items() if detail["pgid"] == row["pgid"]}
        assert group_members == {row["pid"], child["adapter_pid"]}
        lanes[task] = dict(
            row=row, argv=command, worker=launch, adapter=child,
            adapter_state=members[child["adapter_pid"]]["os_state"],
            old_phase_exit=None, old_check_receipt=None, stable_output=False,
            launch_files=[pin(attempt / f"{name}.json")
                          for name in ("worker_launched", "adapter_launched")],
        )
    assert {pid for pid, detail in members.items() if detail["pgid"] == PAUSED_OWNER} == {PAUSED_OWNER}

    apr_out = Path(base["nodes"][APR]["task"]["outputs"][0])
    terminal, native = E.native(LIVE, APR, active[APR], "compute", base["nodes"][APR]["task"]["command"], base["core"])
    ready, rp = E.doc(apr_out / "RESULT_READY.json")
    result, result_ref = E.doc(apr_out / "result.json", ready["result"])
    attempt, ap = E.doc(apr_out / "attempt.json")
    assert attempt["pid"] == terminal["pid"] and attempt["release"] == ready["policy"]
    policy = checked(ready["policy"])
    assert (str(policy), ready["policy"]["sha256"]) == tuple(base["nodes"][APR]["task"]["command"][6:8])
    assert ready["effects"] is result["effects"] is False and ready["native_scope"] == APR
    assert result["prepared_objects"] == 709 and result["prepared_bytes"] == 350760923
    refs, months = E.verify_outputs(apr_out, ready, result, APR.split(".")[1:], base["months"])
    value, fingerprint = E.payload_inventory(apr_out, base["nodes"][APR]["work_resource"]["output_bytes"],
                                             refs, base["core"].encoded)
    assert len(refs) == 896 and sum(m["keys"] for m in months.values()) == 754596
    apr_commit_pins = [p for month in ready["commits"].values() for p in month["commits"].values()]
    assert len(apr_commit_pins) == 128
    lanes[APR].update(
        stable_output=True, native_producer=native, output_directory=str(apr_out),
        producer_result=result_ref, producer_ready=rp, producer_attempt=ap,
        payload_inventory=value, payload_stat_fingerprint=fingerprint,
        frozen_policy=ready["policy"], months=months, commit_pins=apr_commit_pins,
        payload_pins=list(refs.values()), required_followup="independent_check_only",
    )

    jun_out = Path(base["nodes"][JUN]["task"]["outputs"][0])
    jun_attempt, jun_ap = E.doc(jun_out / "attempt.json")
    j_policy, j_sha = base["nodes"][JUN]["task"]["command"][6:8]
    checked(jun_attempt["plan"])
    assert (jun_attempt["plan"]["path"], jun_attempt["plan"]["sha256"]) == (j_policy, j_sha)
    assert jun_attempt["release"] == jun_attempt["plan"] and jun_attempt["pid"] == lanes[JUN]["adapter"]["adapter_pid"]
    assert set(p.name for p in jun_out.iterdir()) == {"attempt.json", "ledger.jsonl"}
    events = Counter(json.loads(line)["event"] for line in (jun_out / "ledger.jsonl").read_bytes().splitlines())
    assert events == {"START": 1, "PRIOR_VERIFIED": 1, "PREPARED_STARTED": 523, "PREPARED_RETURNED": 523}
    lanes[JUN].update(
        stable_output=False, bucket_commits=0, journal_events=dict(events),
        audit_log=pin(jun_out / "ledger.jsonl"), producer_attempt=jun_ap,
        output_directory=str(jun_out), frozen_policy=jun_attempt["plan"],
        planned_keys=sum(base["months"][p]["total_keys"] for p in JUN.split(".")[1:]),
        required_followup="fresh_isolated_compute_then_check",
    )

    exclusion = snapshot["tasks"][EXCLUDED]
    assert exclusion["identity"] == excluded["identity"] and exclusion["state"] == "pending"
    assert exclusion["compute_attempts"] == exclusion["check_attempts"] == 0
    assert exclusion["result_identity"] is exclusion["receipt"] is None
    assert scheduler_capture() == snapshot and read(status_path) == status
    assert ps_members({PAUSED_OWNER, *(r["pgid"] for r in active.values())}) == members
    evidence = dict(
        at=now(), official_months=len(official["official"]), official_keys=sum(official["official"].values()),
        formal_excluded_task=EXCLUDED, exclusion_identity=excluded["recovery"]["independent_recovery_identity"],
        original_exclusion_row=exclusion, original_owner=owner, original_sqlite_paused=snapshot["paused"],
        original_pause_generation=snapshot["generation"], active_scope_cache=lanes,
        original_scheduler_lock=lock, status=pin(status_path), observed_process_members=members,
        heavy_lock=lock_holder(HEAVY), live_original_state_written=False,
        config=pin(QUEUE / "config.json"), registry=pin(QUEUE / "registry.json"),
        original_scheduler=pin(PIPE / "scheduler_v2/pipeline.py"),
        original_state_api=pin(PIPE / "scheduler_v2/state.py"),
        original_process_api=pin(PIPE / "scheduler_v2/processes.py"),
        adopted_collector=pin(SRC / "post.py"), adopted_exclusion_module=pin(SRC / "fiscal201708_mixed.py"),
        official_three_input_sha256={name: pin(CTL / name) for name in official["raw"]},
    )
    return evidence, snapshot


if __name__ == "__main__":
    assert __debug__ and sys.argv[1:] == ["inspect"]
    evidence, _ = capture()
    save(WORK / "LIVE_READBACK.json", evidence)
    print(json.dumps({"scope": list(TASKS), "apr_files": 896, "jun_commits": 0,
                      "actual_native_check_launched": False, "formal_months": evidence["official_months"],
                      "heavy_lock": evidence["heavy_lock"]}))
