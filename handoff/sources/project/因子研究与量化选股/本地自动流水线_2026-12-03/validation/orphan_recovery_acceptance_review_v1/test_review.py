"""Exercise the frozen consumers on the same isolated native evidence."""
import ast
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result

candidate = module("orphan_candidate", HERE / "collector.py")
PIPE = candidate.PIPE
TASK = candidate.TASK
rec = module("fiscal_recovery_for_review", candidate.RECOVERY / "recovery.py")
ctx = rec.context()
core = ctx["core"]


def source_function(relative, name, **scope):
    """Run the exact function body without importing unrelated data adapters."""
    path = PIPE / relative
    tree = ast.parse(path.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    namespace = dict(os=os, Path=Path, re=re, json=json, sqlite3=sqlite3) | scope
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(path), "exec"), namespace)
    return namespace[name]


def doc_for_checker(path):
    data, pin = candidate.exact_doc(path)
    return pin, data


def doc_for_stage(path, pin=None, *, cap):
    data, actual = candidate.exact_doc(path, pin)
    candidate.need(actual["bytes"] <= cap, "TEST_BOUNDED_CONTROL")
    return data, actual


fiscal_check = source_function("adapters/check_fiscal.py", "native_compute_exit",
                               require=candidate.need, doc=doc_for_checker)
month19 = source_function("month61_first_batch_adoption_v2/stage.py", "native_success",
                           need=candidate.need, doc=doc_for_stage,
                           STAMP=re.compile(r"[0-9a-f]{64}"), STAGE=candidate.evidence.STAGE)
finite13_clean = source_function("validation/finite_handover_supervisor_v2/supervisor.py", "clean_rows",
                                 require=candidate.need)
finite13 = source_function("validation/finite_handover_supervisor_v2/supervisor.py", "old_handoff",
                            require=candidate.need, clean_rows=finite13_clean,
                            wait_until=lambda _w, _c, gate, _r: gate())
v2 = source_function("validation/automatic_multifamily_acceptance_v2/observations.py", "native",
                     need=candidate.need, HEX=re.compile(r"[0-9a-f]{64}"), TOKEN=re.compile(r"[0-9a-f]{32}"))


class Cache:
    doc = staticmethod(candidate.exact_doc)
    bound = staticmethod(lambda pin, path: candidate.exact_doc(path, pin)[0])


class Fixture(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="orphan-fixture-", dir=HERE)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        original = ctx["plan"][TASK]
        self.task = original["task"] | {"outputs": [str(self.root / "out")]}
        self.plan = {TASK: original | {"task": self.task}}
        self.db = core.state.connect(self.root, create=True)
        self.addCleanup(self.db.close)
        core.state.register(self.db, self.plan)
        argv = core.digest(self.task["command"])
        core.state.claim(self.db, TASK, "compute", "fresh", argv)
        with self.db:
            self.db.execute("UPDATE tasks SET claim_token=? WHERE id=?", (candidate.TOKEN, TASK))
        core.state.attach(self.db, TASK, candidate.WORKER["pid"], candidate.WORKER["pgid"],
                          candidate.WORKER["start_identity"])
        self.compute = core.attempt_directory(self.root, self.row())
        self.compute.mkdir(parents=True)
        self.launch = candidate.WORKER | dict(claim_token=candidate.TOKEN, argv_sha256=argv)
        self.adapter = self.launch | dict(adapter_pid=candidate.ADAPTER["pid"],
                                         adapter_start_identity=candidate.ADAPTER["start_identity"])
        self.done = self.launch | dict(adapter_pid=candidate.ADAPTER["pid"], native_exit=0)
        for name, content in (("worker_launched", self.launch), ("adapter_launched", self.adapter),
                              ("worker_completed", self.done)):
            self.put(self.compute / (name + ".json"), content)

    def row(self):
        return core.state.records(self.db)[TASK]

    def put(self, path, value):
        path.write_bytes(core.encoded(value))
        return candidate.exact_doc(path)[1]

    def reconcile(self, code=0, *, present=None, groups=None):
        with patch.object(core, "process_identity", side_effect=(present or {}).get), \
             patch.object(core, "group_rss", return_value=groups or {}), \
             core.state.conductor(self.root), core.state.owner(self.root):
            core.reconcile(self.db, self.root)
        row = self.row()
        self.assertEqual((row["state"], row["compute_attempts"], row["check_attempts"]), ("interrupted", 1, 0))
        self.assertEqual((row["phase"], row["calculated"]), ("check", 1) if code == 0 else ("compute", 0))

    def checked(self):
        proof = core.terminal_proof(self.compute, self.launch, self.done)
        self.reconcile()
        core.state.update(self.db, TASK, "pending", previous="interrupted")
        argv = core.digest(self.task["check_command"])
        _, token = core.state.claim(self.db, TASK, "check", "fresh", argv)
        check = core.attempt_directory(self.root, self.row())
        check.mkdir()
        out = Path(self.task["outputs"][0])
        out.mkdir()
        self.put(out / "attempt.json", dict(pid=candidate.ADAPTER["pid"]))
        receipt = check / "receipt.json"
        identity = self.row()["identity"]
        with patch.dict(os.environ, {"PIPELINE_TASK_IDENTITY": identity, "PIPELINE_RECEIPT": str(receipt)}):
            term, _ = fiscal_check(TASK, out)
        self.assertEqual(term, candidate.exact_doc(self.compute / "exit.json")[1])
        launch = dict(pid=12001, pgid=12001, start_identity="d"*64, claim_token=token, argv_sha256=argv)
        done = launch | dict(adapter_pid=12002, native_exit=0)
        self.put(check / "worker_launched.json", launch)
        self.put(check / "adapter_launched.json", launch | dict(adapter_pid=12002, adapter_start_identity="f"*64))
        self.put(check / "worker_completed.json", done)
        check_term = core.terminal_proof(check, launch, done) | dict(phase="check", mode="fresh", reason=None,
                                                                    supervisor_exit=0, reconciled_orphan=False)
        self.put(check / "exit.json", check_term)
        self.put(receipt, dict(task_id=TASK, task_identity=identity, complete=True, status="passed",
                               scope=dict(stage=candidate.evidence.STAGE, efficacy_authorized=False)))
        core.state.update(self.db, TASK, "passed", previous="checking", receipt=str(receipt), result_identity="e"*64)
        return proof

    def new(self, proof, phase="compute"):
        command = self.task["command" if phase == "compute" else "check_command"]
        with patch.object(core, "process_identity", return_value=None), patch.object(core, "group_rss", return_value={}):
            return candidate.bind_native(proof)(self.root, TASK, self.row(), phase, command, core)

    def test_consumers_receive_same_native_proof(self):
        proof = self.checked()
        row = self.row()
        cmd = self.task["command"]
        with self.assertRaisesRegex(ValueError, "UNSUCCESSFUL_NATIVE_EXIT:compute"):
            candidate.old_native(self.root, TASK, row, "compute", cmd, core)
        with self.assertRaisesRegex(ValueError, "PARENT_NATIVE_COMMAND_DID_NOT_EXIT_ZERO"):
            month19(core, self.root, TASK, row, self.task)
        verified, pin = self.new(proof)
        self.assertIsNone(verified["supervisor_exit"])
        self.assertEqual(verified["native_exit"], 0)
        self.assertEqual(pin["pid"], candidate.ADAPTER["pid"])
        self.assertEqual(self.new(proof, "check")[0]["supervisor_exit"], 0)
        self.assertEqual(v2(dict(root=self.root, cache=Cache(), core=core),
                            self.task, row, "compute", "fresh")["pid"], candidate.ADAPTER["pid"])

    def test_finite13_requires_original_owner_even_after_new_nine_owner_publishes(self):
        class World:
            old_ids = {TASK: "fixed"}
            old_owner = candidate.OWNER
            def snapshot(self):
                return dict(rows={TASK: {"identity": "fixed", "state": "passed", "pid": None}},
                            owner=dict(pid=12003, pgid=12003, start_identity="c"*64))
        with self.assertRaisesRegex(ValueError, "OLD_.*(OWNER|QUEUE)"):
            finite13(World(), None)

    def test_recovery_chain_binds_actual_new_child_and_rejects_failed_wait(self):
        proof = self.checked()
        journal = self.root / "journal"
        journal.mkdir()
        def save(name, **values):
            return self.put(journal / (name + ".json"), dict(effects=False, **values))
        recovery_code = candidate.RECOVERY / "recovery.py"
        adopted = dict(task=TASK, worker=candidate.WORKER, adapter=candidate.ADAPTER, commits=128,
                       known_adapter_native_exit=0, orphan_wrapper_wait_exit=None, crashed_scheduler_exit=None,
                       phase_terminal=proof)
        owner = dict(pid=12003, pgid=12003, start_identity="f"*64)
        refs = {}
        refs["eligible_to_adopt"] = save("eligible_to_adopt", bundle=ctx["bundle"], proof=adopted,
                                         code=dict(path=str(recovery_code), bytes=recovery_code.stat().st_size,
                                                   sha256=candidate.RECOVERY_SHA))
        refs["scheduler_owns_queue"] = save("scheduler_owns_queue", owner=owner, crashed_owner=candidate.OWNER,
                                            proof=adopted, effects_authorized=False)
        python = PIPE.parents[1] / ".venv-qlib/bin/python"
        refs["scheduler_launch_intent"] = save("scheduler_launch_intent", argv=[
            str(python), "-B", "-u", str(recovery_code), "_worker", refs["eligible_to_adopt"]["sha256"]])
        finish = dict(pid=owner["pid"], native_exit=0, source="OWN_SUBPROCESS_WAIT", original_scheduler_exit=None,
                      orphan_wrapper_wait_exit=None, bundle=ctx["bundle"], eligibility=refs["eligible_to_adopt"],
                      wait_stop=None)
        refs["scheduler_terminal"] = save("scheduler_terminal", **finish)
        refs["old_nine_recovered"] = save("old_nine_recovered", status="OLD_NINE_PASSED_AFTER_ORPHAN_ADOPTION",
                                          new_owner=owner, original_owner=candidate.OWNER, original_scheduler_exit=None,
                                          orphan_wrapper_wait_exit=None, child_scheduler_native_exit=0, task=TASK,
                                          compute_attempts=1, check_attempts=1, next_thirteen_started=False,
                                          old_nine={k:n["identity"] for k,n in ctx["plan"].items()})
        with patch.object(candidate, "JOURNAL", journal), patch.object(core, "process_identity", return_value=None), \
             patch.object(core, "group_rss", return_value={}):
            context = dict(nodes=ctx["plan"], bundle=ctx["bundle"], core=core)
            self.assertEqual(candidate.recovery_chain(context, refs), proof)
            refs["scheduler_terminal"] = save("scheduler_terminal", **(finish | dict(native_exit=1)))
            with self.assertRaisesRegex(ValueError, "RECOVERED_OLD_NINE_CHILD_DID_NOT_CLOSE"):
                candidate.recovery_chain(context, refs)
            (journal / "halted.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "EXACT_RECOVERY_JOURNAL_SCOPE"):
                candidate.recovery_chain(context, refs)

    def test_other_task_native_behavior_is_delegated(self):
        sentinel = object()
        def legacy(*args):
            return sentinel
        bound = candidate.bind_native(None, reader=legacy)
        self.assertIs(bound(self.root, "other", None, "compute", [], core), sentinel)
        self.assertIs(bound(self.root, TASK, None, "check", [], core), sentinel)

    def test_missing_completion_stays_compute(self):
        (self.compute / "worker_completed.json").unlink()
        self.reconcile(code=None)
        self.assertFalse((self.compute / "exit.json").exists())

    def test_nonzero_completion_stays_compute(self):
        self.put(self.compute / "worker_completed.json", self.done | dict(native_exit=3))
        self.reconcile(code=3)
        self.assertFalse((self.compute / "exit.json").exists())

    def test_live_worker_is_not_reconciled(self):
        p = candidate.WORKER
        with self.assertRaisesRegex(core.ContractError, "LIVE_OWNED_WORKER_USE_RECOVER"):
            self.reconcile(present={p["pid"]: (p["pgid"], p["start_identity"])})
        self.assertEqual(self.row()["state"], "running")

    def test_unknown_live_group_is_not_reconciled(self):
        with self.assertRaisesRegex(core.ContractError, "LIVE_GROUP_IDENTITY_UNVERIFIED"):
            self.reconcile(groups={candidate.WORKER["pgid"]: 1024})
        self.assertEqual(self.row()["state"], "running")

    def test_scheduler_lease_serializes_reconciliation(self):
        with core.state.owner(self.root):
            with self.assertRaisesRegex(core.ContractError, "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK"):
                self.reconcile()
        self.reconcile()
        self.assertIsNone(candidate.exact_doc(self.compute / "exit.json")[0]["supervisor_exit"])

    def test_claim_token_drift_stays_compute(self):
        self.put(self.compute / "worker_launched.json", self.launch | dict(claim_token="b"*32))
        self.reconcile(code=None)
        self.assertFalse((self.compute / "exit.json").exists())

    def test_argv_drift_stays_compute(self):
        self.put(self.compute / "worker_launched.json", self.launch | dict(argv_sha256="b"*64))
        self.reconcile(code=None)
        self.assertFalse((self.compute / "exit.json").exists())

    def test_legacy_ledger_keeps_single_writer_and_replays_without_new_count(self):
        old_test = module("frozen_ledger_fixture", candidate.LEGACY / "test_collector.py")
        with patch.object(old_test.tempfile, "TemporaryDirectory", wraps=tempfile.TemporaryDirectory) as tmp:
            original = tmp._mock_wraps
            tmp.side_effect = lambda: original(dir=self.root)
            for method in ("test_success_first_pair_no_recount_and_idempotent",
                           "test_interrupted_multi_file_publish_recovers_once"):
                subcase = old_test.LedgerTest(method)
                result = unittest.TestResult()
                subcase.run(result)
                self.assertTrue(result.wasSuccessful(), (result.errors, result.failures))

    def test_nonzero_actual_marker_rejects_even_if_terminal_still_claims_zero(self):
        self.checked()
        self.put(self.compute / "worker_completed.json", self.done | dict(native_exit=1))
        changed = core.terminal_proof(self.compute, self.launch, self.done | dict(native_exit=1))
        with self.assertRaisesRegex(ValueError, "ORPHAN_EXACT_ARGV_CLAIM_ADAPTER_WAIT"):
            self.new(changed)

    def test_changed_adapter_identity_fails_recovery_even_if_witness_rehashes(self):
        self.checked()
        self.put(self.compute / "adapter_launched.json", self.adapter | dict(adapter_start_identity="6"*64))
        new = core.terminal_proof(self.compute, self.launch, self.done)
        with self.assertRaisesRegex(ValueError, "ORPHAN_EXACT_ARGV_CLAIM_ADAPTER_WAIT"):
            self.new(new)

    def test_parent_zero_and_unknown_check_fail(self):
        proof = self.checked()
        term_path = self.compute / "exit.json"
        computed, _ = candidate.exact_doc(term_path)
        self.put(term_path, computed | dict(supervisor_exit=0))
        with self.assertRaisesRegex(ValueError, "ORPHAN_NATIVE_PHASE_OR_PARENT_STATUS"):
            self.new(proof)
        check_path = self.compute.parent / "check-001" / "exit.json"
        check, _ = candidate.exact_doc(check_path)
        self.put(check_path, check | dict(supervisor_exit=None, reconciled_orphan=True))
        with self.assertRaisesRegex(ValueError, "UNSUCCESSFUL_NATIVE_EXIT:check"):
            self.new(proof, "check")

    def test_live_identity_rejects_even_after_marker_is_written(self):
        proof = self.checked()
        p = candidate.ADAPTER
        with patch.object(core, "process_identity", side_effect={p["pid"]: (p["pgid"], p["start_identity"])}.get):
            with self.assertRaisesRegex(ValueError, "ORIGINAL_OR_RECOVERY_PROCESS_STILL_PRESENT"):
                candidate.orphan_native(self.root, self.row(), self.task["command"], core, proof)

    def test_completion_without_adapter_has_incomplete_proof(self):
        (self.compute / "adapter_launched.json").unlink()
        self.reconcile()
        term, _ = candidate.exact_doc(self.compute / "exit.json")
        self.assertEqual(set(term["proofs"]), {"worker_launched", "worker_completed"})
        self.assertIsNone(term["adapter_start_identity"])


def live_observation():
    root = ctx["root"]
    rows, owner, paused, generation = rec.snapshot(core, root)
    row = rows[TASK]
    base = root / "attempts" / TASK / "compute-001"
    files = {k: candidate.exact_doc(base / f"{k}.json") for k in (*sorted(candidate.MARKERS), "exit")
             if (base / f"{k}.json").is_file()}
    digest = core.digest(ctx["plan"][TASK]["task"]["command"])
    launch = files["worker_launched"][0]
    adapter = files["adapter_launched"][0]
    assert launch == candidate.WORKER | dict(claim_token=candidate.TOKEN, argv_sha256=digest)
    assert adapter == launch | dict(adapter_pid=candidate.ADAPTER["pid"], adapter_start_identity=candidate.ADAPTER["start_identity"])
    if row["phase"] == "compute":
        assert row["claim_token"] == candidate.TOKEN and row["claim_argv_sha256"] == digest
    return dict(at=datetime.now(timezone.utc).isoformat(), pid=os.getpid(), origin="read_only_control_observation",
                task={k: row[k] for k in ("id", "state", "phase", "pid", "pgid", "start_identity",
                                         "compute_attempts", "check_attempts", "calculated", "identity",
                                         "claim_token", "claim_argv_sha256")},
                owner=owner, paused=paused, pause_generation=generation,
                producer_argv=ctx["plan"][TASK]["task"]["command"],
                original_scheduler_exit=None,
                process_identity={str(p["pid"]): core.process_identity(p["pid"])
                                  for p in (candidate.OWNER, candidate.WORKER, candidate.ADAPTER)},
                group_observed=candidate.WORKER["pgid"] in core.group_rss(), live_lock_probed=False,
                markers={k: dict(value=v[0], pin=v[1]) for k,v in files.items()},
                marker_absence_at_observation=sorted((candidate.MARKERS | {"exit"}) - files.keys()),
                paid_body_reads=0, live_writes=0, signals=0)


if __name__ == "__main__":
    if sys.argv[1:] == ["--observe"]:
        with (HERE / "live_observation.json").open("x") as f:
            json.dump(live_observation(), f, ensure_ascii=False, indent=2)
            f.write("\n")
    else:
        print(f"ARTIFICIAL_TEST_PID={os.getpid()}", flush=True)
        unittest.main(verbosity=2)
