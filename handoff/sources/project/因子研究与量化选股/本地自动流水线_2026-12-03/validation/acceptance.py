"""Run the actual scheduler against isolated synthetic tasks, without production data."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest

from validate import STAGE

HERE = Path(__file__).resolve().parent
PIPELINE = HERE.parent / "scheduler/pipeline.py"
PYTHON = str(HERE.parents[2] / ".venv-qlib/bin/python")
MIB, GIB = 2**20, 2**30


def encode(path, doc):
    path.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n")
    return path


def bind(path):
    return dict(path=str(path), sha256=sha256(path.read_bytes()).hexdigest())


def header(**kwargs):
    return dict(schema_version=1, stage=STAGE, efficacy_authorized=False, **kwargs)


class Case:
    def __init__(self, root):
        self.root = root
        self.results = root / "outputs"
        self.results.mkdir()
        self.state = root / "state"
        self.input = encode(root / "input.json", {"version": 1})
        self.worker = root / "synthetic_adapter.py"
        shutil.copyfile(HERE / "synthetic_adapter.py", self.worker)
        self.validator = root / "validate.py"
        shutil.copyfile(HERE / "validate.py", self.validator)
        self.prefix = [PYTHON, "-B", "-u", str(self.worker)]
        self.config = header(scope={"origin": "SYNTHETIC"}, tasks=[],
                             resource_limits=dict(production_slots=2, comparison_slots=1, memory_budget_bytes=256*MIB,
                                                  min_free_disk_bytes=8*GIB, log_bytes=4096,
                                                  classes={"production": dict(lane="production", rss_bytes=96*MIB,
                                                                                threads=1, output_bytes=MIB),
                                                           "comparison": dict(lane="comparison", rss_bytes=96*MIB,
                                                                                threads=1, output_bytes=MIB)}))
        self.policy = header(state_dir=str(self.state), output_roots=[str(self.results)], entries=[])
        self.add_registry()

    def add_registry(self):
        argv_path = re.escape(str(self.results)) + r"/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*"
        pins = [bind(Path(PYTHON)), bind(self.worker), bind(self.validator)]
        limits = dict(rss_bytes=256*MIB, output_bytes=MIB, threads=1, timeout_seconds=60)
        self.policy["entries"] = [
            dict(role=role, argv_prefix=self.prefix[:], pins=pins, tail_regex=[role, argv_path, mode],
                 checkpoint_safe=role == "compute", cwd=str(self.root), limits=limits,
                 output_schema="declared_outputs_v1" if role == "compute" else "validator_receipt_v1")
            for role, mode in (("compute", "good|fail|bad_value|slow|resumable|loud|rss|forged|precreate_check_path"),
                               ("check", "normal|no_receipt"))
        ]

    def add(self, name, *, mode="good", check="normal", deps=(), resume="fresh_only", output=None, timeout=10):
        target = self.results / (output or name)
        task = dict(id=name, family="SYNTHETIC", dependencies=list(deps),
                    command=[] if resume == "reuse_only" else [*self.prefix, "compute", str(target), mode],
                    check_command=[*self.prefix, "check", str(target), check], cwd=str(self.root),
                    inputs=[bind(self.input)], outputs=[str(target)], resume_policy=resume, resource_class="production",
                    timeout_seconds=timeout, max_attempts=2)
        self.config["tasks"].append(task)
        return target, task

    def save(self):
        encode(self.root / "config.json", self.config)
        encode(self.root / "policy.json", self.policy)

    def argv(self, action):
        return [PYTHON, "-B", str(PIPELINE), "--config", str(self.root / "config.json"),
                "--policy", str(self.root / "policy.json"), action]

    def call(self, action):
        return subprocess.run(self.argv(action), capture_output=True, text=True, timeout=25)

    def snapshot(self):
        return json.loads((self.state / "status.json").read_bytes())

    def rows(self):
        uri = (self.state / "pipeline.sqlite3").as_uri() + "?mode=ro"
        with sqlite3.connect(uri, uri=True) as db:
            db.row_factory = sqlite3.Row
            return {r["id"]: dict(r) for r in db.execute("SELECT * FROM tasks")}


def wait_for(predicate, timeout=10):
    end = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > end:
            raise AssertionError("SYNTHETIC_STATE_TIMEOUT")
        time.sleep(.04)


class PipelineAcceptance(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory(prefix="pipeline_synthetic_", dir=HERE / "runs")
        self.addCleanup(temp.cleanup)
        self.c = Case(Path(temp.name))

    def terminate_on_failure(self, runner):
        def cleanup():
            if runner.poll() is None:
                self.c.call("pause")
                try:
                    runner.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    runner.kill()
                    runner.communicate()
        self.addCleanup(cleanup)
        return runner

    def launch(self, action="run"):
        return self.terminate_on_failure(subprocess.Popen(self.c.argv(action), stdout=subprocess.PIPE,
                                                          stderr=subprocess.PIPE, text=True))

    def finish(self, runner):
        out, err = runner.communicate(timeout=15)
        return runner.returncode, out + err

    def assert_state(self, task, state):
        row = self.c.rows()[task]
        self.assertEqual(row["state"], state, row)
        return row

    def test_normal_dependency_idempotence_and_output_drift(self):
        base, _ = self.c.add("base")
        self.c.add("dependent", deps=("base",))
        self.c.save()
        run = self.c.call("plan")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertFalse(self.c.state.exists(), "plan created scheduler state")
        self.assertFalse(base.exists(), "plan ran fixture")
        run = self.c.call("run")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        for name in ("base", "dependent"):
            row = self.assert_state(name, "passed")
            self.assertEqual((row["compute_attempts"], row["check_attempts"]), (1, 1))
        first = self.c.rows()
        run = self.c.call("run")
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertEqual(self.c.rows(), first, "second run changed committed attempt/receipt")
        commit_before = bind(base/"COMMIT.json")
        receipt_before = bind(Path(first["base"]["receipt"]))
        body_path = base/"values.json"
        old_size = body_path.stat().st_size
        body_path.write_bytes(body_path.read_bytes().replace(b'"x": 3', b'"x": 4'))
        self.assertEqual(body_path.stat().st_size, old_size)
        self.assertEqual(bind(base/"COMMIT.json"), commit_before)
        self.assertEqual(bind(Path(first["base"]["receipt"])), receipt_before)
        self.c.call("run")
        self.assertNotIn(self.c.rows()["base"]["state"], {"passed", "reused"})
        self.assertEqual(self.c.rows()["base"]["compute_attempts"], 1)
        self.assert_state("dependent", "blocked")

    def test_failed_math_and_failed_dependencies(self):
        self.c.add("failed_process", mode="fail")
        self.c.add("failed_math", mode="bad_value")
        child, _ = self.c.add("dependent", deps=("failed_process", "failed_math"))
        self.c.add("independent")
        self.c.save()
        self.c.call("run")
        self.assert_state("failed_process", "failed")
        self.assert_state("failed_math", "failed")
        self.assert_state("independent", "passed")
        self.assert_state("dependent", "blocked")
        self.assertFalse(child.exists())

    def test_producer_cannot_self_certify_and_exit_zero_alone_fails(self):
        out, _ = self.c.add("forger", mode="forged", check="no_receipt")
        self.c.save()
        run = self.c.call("run")
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertTrue((out/"COMMIT.json").is_file())
        self.assertTrue((out/"checker_did_run.json").is_file())
        self.assert_state("forger", "failed")

    def test_precreated_checker_attempt_cannot_supply_success(self):
        out, _ = self.c.add("precreated", mode="precreate_check_path", check="no_receipt")
        self.c.save()
        run = self.c.call("run")
        self.assertNotEqual(run.returncode, 0, run.stdout + run.stderr)
        self.assertTrue((out/"COMMIT.json").is_file())
        row = self.c.rows()["precreated"]
        self.assertNotIn(row["state"], {"passed", "reused"})
        # If the scheduler chose a fresh path and executed the checker, its exit-0/no-receipt still fails.
        self.assertIsNone(row["receipt"])

    def test_reuse_only_does_not_calculate_and_rejects_partial(self):
        good, _ = self.c.add("old_good", resume="reuse_only")
        partial, _ = self.c.add("old_partial", resume="reuse_only")
        good.mkdir()
        partial.mkdir()
        body = encode(good/"values.json", {"x":3,"y":-1})
        encode(good/"COMMIT.json", dict(task_id="old_good", body_sha256=bind(body)["sha256"], version="synthetic-v1"))
        encode(partial/"PART.json", {"x":3})
        self.c.save()
        self.c.call("run")
        row = self.assert_state("old_good", "reused")
        self.assertEqual((row["compute_attempts"], row["check_attempts"]), (0, 1))
        self.assertNotIn(self.c.rows()["old_partial"]["state"], {"passed", "reused"})
        self.assertFalse(list(good.glob("attempt_*.json")))
        self.assertEqual(self.c.snapshot()["counts"]["reused"], 1)

    def test_same_state_duplicate_scheduler_cannot_claim_task_twice(self):
        target, _ = self.c.add("single", mode="resumable", resume="checkpoint")
        self.c.save()
        first = self.launch()
        wait_for(lambda: (target/"PART.json").is_file())
        competing = self.c.call("run")
        self.assertNotEqual(competing.returncode, 0, competing.stdout + competing.stderr)
        self.assertIn("LOCK", competing.stdout + competing.stderr)
        self.assertEqual(self.c.rows()["single"]["compute_attempts"], 1)
        self.c.call("pause")
        self.finish(first)

    def test_pause_requires_explicit_resume_and_preserves_checkpoint(self):
        target, _ = self.c.add("resumable", mode="resumable", resume="checkpoint")
        self.c.save()
        first = self.launch()
        part = target / "PART.json"
        wait_for(part.is_file)
        prior = (part.stat().st_ino, bind(part))
        stopped = self.c.call("pause")
        self.assertEqual(stopped.returncode, 0, stopped.stdout + stopped.stderr)
        self.finish(first)
        self.assert_state("resumable", "paused")
        self.c.call("run")
        self.assert_state("resumable", "paused")
        self.assertEqual(self.c.rows()["resumable"]["compute_attempts"], 1)
        done = self.c.call("resume")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assert_state("resumable", "passed")
        self.assertEqual((part.stat().st_ino, bind(part)), prior)
        self.assertEqual(self.c.rows()["resumable"]["compute_attempts"], 2)

    def test_start_identity_prevents_signalling_unrelated_process(self):
        self.c.add("stale")
        self.c.save()
        proof = self.c.call("run")
        self.assertEqual(proof.returncode, 0, proof.stdout + proof.stderr)
        sleeper = subprocess.Popen(["/bin/sleep", "30"], start_new_session=True)
        self.addCleanup(sleeper.wait)
        self.addCleanup(lambda: sleeper.terminate() if sleeper.poll() is None else None)
        with sqlite3.connect(self.c.state / "pipeline.sqlite3") as db:
            db.execute("UPDATE tasks SET state='running', phase='compute', pid=?, pgid=?, start_identity=? WHERE id='stale'",
                       (sleeper.pid, sleeper.pid, "stale-start-identity"))
        report = self.c.call("run")
        self.assertIsNone(sleeper.poll(), "unrelated process received a signal")
        self.assertNotEqual(report.returncode, 0)
        self.assertIn("NO_LIVE_ORIGINAL_PROCESS", report.stdout + report.stderr)
        self.assert_state("stale", "interrupted")

    def test_real_scheduler_interruption_recovers_owned_checkpoint(self):
        target, _ = self.c.add("interrupted", mode="resumable", resume="checkpoint")
        self.c.save()
        runner = self.launch()
        part = target/"PART.json"
        wait_for(part.is_file)
        fixture = json.loads((target/"attempt_1.json").read_bytes())
        self.assertEqual(os.getpgid(fixture["pid"]), fixture["pgid"])
        keep = (part.stat().st_ino, bind(part))
        runner.kill()
        runner.wait()
        self.assertEqual(runner.returncode, -signal.SIGKILL)
        competing = self.c.call("run")
        self.assertNotEqual(competing.returncode, 0)
        self.assertIn("LOCK", competing.stdout + competing.stderr)
        os.killpg(fixture["pgid"], signal.SIGTERM)  # Only this fixture's observed group.
        runner.communicate(timeout=5)
        stopped = self.c.call("run")
        self.assertNotEqual(stopped.returncode, 0)
        self.assert_state("interrupted", "interrupted")
        done = self.c.call("resume")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual((part.stat().st_ino, bind(part)), keep)
        self.assertEqual(self.assert_state("interrupted", "passed")["compute_attempts"], 2)

    def test_timeout_owns_group_and_incomplete_artifact_is_not_adopted(self):
        destination, _ = self.c.add("late", mode="slow", timeout=2)
        self.c.save()
        self.c.call("run")
        row = self.assert_state("late", "failed")
        msg = (row["reason"] or "").upper()
        self.assertIn("TIME", msg)
        observed = json.loads((destination/"attempt_1.json").read_bytes())
        self.assertNotEqual(observed["pgid"], os.getpgid(0))
        with self.assertRaises(ProcessLookupError):
            os.kill(observed["pid"], 0)
        self.assertFalse((destination/"COMMIT.json").exists())

    def test_log_budget_is_bounded(self):
        self.c.add("loud", mode="loud")
        self.c.save()
        self.c.call("run")
        logs = list(self.c.state.rglob("*.log"))
        self.assertTrue(logs)
        self.assertTrue(all(p.stat().st_size <= 4608 for p in logs), [(p.name, p.stat().st_size) for p in logs])

    def test_rss_excess_interrupts_before_commit(self):
        out, _ = self.c.add("rss", mode="rss", timeout=8)
        self.c.save()
        self.c.call("run")
        row = self.assert_state("rss", "failed")
        self.assertIn("RSS", (row["reason"] or "").upper())
        self.assertFalse((out/"COMMIT.json").exists())

    def test_global_resources_account_for_calculation_and_comparison(self):
        self.c.config["resource_limits"]["memory_budget_bytes"] = 128*MIB
        a, _ = self.c.add("a")
        self.c.add("b")
        self.c.save()
        result = self.c.call("run")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue((a/"COMMIT.json").exists())
        with sqlite3.connect(self.c.state/"pipeline.sqlite3") as db:
            transitions = db.execute("SELECT id, state FROM transitions ORDER BY seq").fetchall()
        active = set()
        seen = set()
        for task_id, state in transitions:
            if state in {"running", "checking"}:
                active.add(task_id)
                seen.add(state)
            else:
                active.discard(task_id)
            self.assertLessEqual(len(active), 1, transitions)
        self.assertEqual(seen, {"running", "checking"})

    def test_disk_reserve_requires_estimated_output_too(self):
        target, _ = self.c.add("disk_bound")
        self.c.config["resource_limits"]["min_free_disk_bytes"] = shutil.disk_usage(self.c.root).free - 128*MIB
        self.c.config["resource_limits"]["classes"]["production"]["output_bytes"] = 512*MIB
        for entry in self.c.policy["entries"]:
            entry["limits"]["output_bytes"] = 512*MIB
        self.c.save()
        self.c.call("run")
        self.assertFalse(target.exists(), "disk-reserve rejection launched a worker")
        self.assertNotIn(self.c.rows()["disk_bound"]["state"], {"passed", "reused"})

    def test_stage_and_unregistered_mode_fail_before_execution(self):
        target, task = self.c.add("sentinel", mode="sentinel")
        self.c.config["efficacy_authorized"] = True
        self.c.save()
        stage = self.c.call("run")
        self.assertNotEqual(stage.returncode, 0)
        self.assertIn("STAGE", stage.stdout + stage.stderr)
        self.assertFalse(target.exists())
        self.c.config["efficacy_authorized"] = False
        self.c.save()
        unsupported = self.c.call("run")
        self.assertNotEqual(unsupported.returncode, 0)
        self.assertIn("UNREGISTERED", unsupported.stdout + unsupported.stderr)
        self.assertFalse(target.exists())

    def test_ancestor_overlapping_outputs_rejected_at_plan(self):
        self.c.add("parent", output="parent")
        self.c.add("child", output="parent/subdir")
        self.c.save()
        out = self.c.call("plan")
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("OVERLAP", out.stdout + out.stderr)
        self.assertFalse(self.c.state.exists())

    def test_checker_pin_drift_prevents_cached_success(self):
        self.c.add("case")
        self.c.save()
        first = self.c.call("run")
        self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
        self.c.validator.write_text(self.c.validator.read_text() + "\n# changed checker dependency\n")
        drift = self.c.call("run")
        self.assertNotEqual(drift.returncode, 0)
        self.assertIn("PIN_DRIFT", drift.stdout + drift.stderr)
        self.c.add_registry()
        self.c.save()
        self.c.call("run")
        self.assert_state("case", "blocked")
        self.assertEqual(self.c.rows()["case"]["compute_attempts"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
