"""Run original recovery on a SQLite backup using simulated process identities."""
from contextlib import closing, redirect_stdout
import fcntl
from io import StringIO
from pathlib import Path
import shutil
import signal
import sqlite3
import sys
from types import FunctionType, SimpleNamespace

import audit
import pipeline
import state

sys.path.insert(0, str(audit.WORK.parent / "wave3"))
import queue_hold

# Never assign pipeline.os or any global process function. The original cloned
# recovery function receives its own inert killpg and process table.
class Model:
    def __init__(self, evidence):
        self.owner = evidence["original_owner"]
        self.workers = evidence["active_scope_cache"]
        self.identities = {self.owner["pid"]: (self.owner["pgid"], self.owner["start_identity"])}
        self.identities.update({v["worker"]["pid"]: (v["worker"]["pgid"], v["worker"]["start_identity"])
                                for v in self.workers.values()})
        self.allowed = {v["worker"]["pgid"] for v in self.workers.values()}
        self.foreign = 901774
        self.calls = []
        self.lease = None

    def process_identity(self, pid):
        return self.identities.get(pid)

    def group_rss(self):
        return {group: 4096 for group, _ in self.identities.values()} | {self.foreign: 4096}

    def killpg(self, group, signum):
        assert group in self.allowed, f"Attempted out-of-scope group {group}"
        self.calls.append({"group": group, "signal": signal.Signals(signum).name})
        # A stopped worker does not drain on SIGTERM. Model a later forced
        # release without ever delivering an actual system signal.
        if signum == signal.SIGKILL:
            del self.identities[group]
        if not self.allowed.intersection(self.identities) and self.lease is not None:
            fcntl.flock(self.lease.fileno(), fcntl.LOCK_UN)

    def recover(self, root):
        mock = {"process_identity": self.process_identity, "group_rss": self.group_rss}
        reconcile = FunctionType(pipeline.reconcile.__code__,
                                 pipeline.reconcile.__globals__ | mock)
        context = pipeline.recover.__globals__ | mock | {
            "os": SimpleNamespace(killpg=self.killpg), "reconcile": reconcile,
        }
        original = FunctionType(pipeline.recover.__code__, context)
        with redirect_stdout(StringIO()) as output:
            code = original(root)
        return code, __import__("json").loads(output.getvalue())


def active_gate(root, evidence, identity):
    cached = evidence["active_scope_cache"]
    now = audit.scheduler_capture(root)
    active = {k: r for k, r in now["tasks"].items() if r["state"] in {"checking", "running"}}
    if active != {k: facts["row"] for k, facts in cached.items()}:
        raise ValueError("ACTIVE_SCOPE_CACHE_DRIFT")
    owner = evidence["original_owner"]
    if now["owner"] != owner or identity(owner["pid"]) != (owner["pgid"], owner["start_identity"]):
        raise ValueError("OWNER_IDENTITY_DRIFT")
    for row in active.values():
        if identity(row["pid"]) != (row["pgid"], row["start_identity"]):
            raise ValueError("WORKER_IDENTITY_DRIFT")
    return now


def reject(action, expected):
    try:
        action()
    except ValueError as exc:
        assert expected == str(exc)
    else:
        raise AssertionError(f"Missing expected rejection {expected}")


def seed(root, evidence):
    root.mkdir()
    with closing(audit.read_db()) as src, closing(sqlite3.connect(root / "pipeline.sqlite3")) as dest:
        src.backup(dest)
    for task, lane in evidence["active_scope_cache"].items():
        phase = lane["row"]["phase"]
        old = audit.LIVE / "attempts" / task / f"{phase}-001"
        new = root / "attempts" / task / old.name
        new.parent.mkdir(parents=True)
        shutil.copytree(old, new)
    old_compute = audit.LIVE / "attempts" / audit.APR / "compute-001"
    shutil.copytree(old_compute, root / "attempts" / audit.APR / old_compute.name)
    shutil.copy2(audit.LIVE / "status.json", root / "status.json")


def main():
    assert __debug__ and sys.argv[1:] == ["rehearse"]
    root = audit.WORK / "copied_state"
    evidence = audit.read(audit.WORK / "LIVE_READBACK.json")
    baseline = audit.scheduler_capture()
    seed(root, evidence)
    model = Model(evidence)
    assert active_gate(root, evidence, model.process_identity) == baseline
    # Acquire a real independent copied-file flock; another scheduler owner must fail.
    with (root / "scheduler.lock").open("a+b") as held:
        model.lease = held
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        reject(lambda: attempt_owner(root), "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK")
        code, owner_running = model.recover(root)
        assert code == 3 and owner_running["status"] == "LIVE_SCHEDULER_PAUSE_REQUESTED"
        assert model.calls == []
        paused = audit.scheduler_capture(root)
        assert paused["paused"] and paused["generation"] == baseline["generation"] + 1
        assert paused["tasks"] == baseline["tasks"]

        with closing(state.connect(root)) as db:
            injected = "fiscal162.201710.201711"
            state.update(db, injected, "running", "FIXTURE_FOREIGN_ROW")
            reject(lambda: active_gate(root, evidence, model.process_identity), "ACTIVE_SCOPE_CACHE_DRIFT")
            state.update(db, injected, "pending", baseline["tasks"][injected]["reason"])
        assert audit.scheduler_capture(root)["tasks"] == baseline["tasks"]

        apr_pid = evidence["active_scope_cache"][audit.APR]["row"]["pid"]
        orig = model.identities[apr_pid]
        model.identities[apr_pid] = (orig[0], "not-the-cached-worker-identity")
        reject(lambda: active_gate(root, evidence, model.process_identity), "WORKER_IDENTITY_DRIFT")
        model.identities[apr_pid] = orig
        assert model.calls == []
        active_gate(root, evidence, model.process_identity)
        # Model a controller's separately verified exit of the original owner.
        del model.identities[model.owner["pid"]]
        code, gone = model.recover(root)
        assert code == 0 and gone["status"] == "OWNED_ORPHANS_RECONCILED_PAUSED"
        assert set(gone["task_ids"]) == set(audit.TASKS)
        assert set(gone["signaled_groups"]) == model.allowed
        assert not model.allowed.intersection(model.identities)
        assert model.foreign in model.group_rss()
    with state.owner(root):
        pass
    after = audit.scheduler_capture(root)
    assert after["paused"] and after["generation"] == baseline["generation"] + 2
    for task, phase, calculated in ((audit.APR, "check", 1), (audit.JUN, "compute", 0)):
        row = after["tasks"][task]
        assert row["state"] == "interrupted" and row["phase"] == phase
        assert row["calculated"] == calculated and row["pid"] is row["result_identity"] is row["receipt"] is None
    other = set(baseline["tasks"]) - set(audit.TASKS)
    assert all(after["tasks"][k] == baseline["tasks"][k] for k in other)
    assert not (root / "attempts" / audit.APR / "check-001/exit.json").exists()
    assert not (root / "attempts" / audit.JUN / "compute-001/exit.json").exists()

    context, _, adopted = audit.official_context()
    base = context["base"]
    node = base["nodes"][audit.EXCLUDED]
    with closing(state.connect(root)) as db, state.conductor(root), state.owner(root):
        before, held = queue_hold.hold_slot(db, node, adopted)
        assert before == baseline["tasks"][audit.EXCLUDED]
        assert held["state"] == "blocked" and held["result_identity"] is held["receipt"] is None
        assert queue_hold.hold_slot(db, node, adopted) == (held, held)
        # A separate transaction on the copy explicitly enables claim checks.
        assert state.request_resume(db, state.pause_generation(db))
        assert state.claim(db, audit.EXCLUDED, "compute", "fresh", "test") is None
        assert state.records(db)[audit.EXCLUDED] == held
        state.set_pause(db, True)
    assert audit.scheduler_capture() == baseline
    report = dict(
        parent_alive_exit=3, simulated_orphan_recovery_exit=0,
        original_owner_retained_in_live=True, real_copy_flock_rejected_second_owner=True,
        real_copy_flock_released=True, extra_active_row_rejected=True, mismatched_worker_identity_rejected=True,
        virtual_signal_calls=model.calls, foreign_group_untouched=True, actual_signal_calls=0,
        interrupted_rows={k: after["tasks"][k] for k in audit.TASKS},
        unrelated_rows_preserved=len(other), already_formal_hold_state=held,
        original_unknown_exits_retained=True, held_slot_repeated_without_extra_transition=True,
        live_scheduler_state_matched_after=True, copied_database=audit.pin(root / "pipeline.sqlite3"),
    )
    audit.save(audit.WORK / "REHEARSAL.json", report)
    print(dict(status="PASS", recover_calls=[3, 0], actual_signals=0, untouched=len(other)))


def attempt_owner(root):
    with state.owner(root):
        pass


if __name__ == "__main__":
    main()
