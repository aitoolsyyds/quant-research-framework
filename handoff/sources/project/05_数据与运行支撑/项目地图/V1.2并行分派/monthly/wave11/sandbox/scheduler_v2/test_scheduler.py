"""Replay B's public fixtures and test scheduler-specific recovery edges."""

from pathlib import Path
from hashlib import sha256
import json
import os
import runpy
import shutil
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pipeline
from processes import process_identity
import state


HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent / "validation"


def run_suite(scratch):
    sys.path.insert(0, str(VALIDATION))
    suite = runpy.run_path(str(VALIDATION / "acceptance.py"))
    base = suite["PipelineAcceptance"]
    base.setUp.__globals__["HERE"] = scratch
    base.setUp.__globals__["PIPELINE"] = HERE/"pipeline.py"
    for filename in ("synthetic_adapter.py", "validate.py"):
        shutil.copyfile(VALIDATION / filename, scratch / filename)
    (scratch / "runs").mkdir()

    class Extra(base):
        def extend(self, compute_change="", check_change=""):
            path = self.c.worker
            source = path.read_text()
            starts = "    output.mkdir(exist_ok=True)"
            checks = "    build_check(output)\n    return 0"
            assert source.count(starts) == source.count(checks) == 1
            path.write_text(source.replace(starts, compute_change + starts)
                            .replace(checks, check_change + checks))
            self.c.add_registry()
            self.c.policy["entries"][0]["tail_regex"][2] += "|retry|retry_forever|partial_retry|payload|gate"

        def archive_fixture(self, out, task_id):
            out.mkdir()
            payload = json.dumps({"x": 3, "y": -1}).encode()
            (out / "values.json").write_bytes(payload)
            (out / "COMMIT.json").write_text(json.dumps(dict(
                task_id=task_id, body_sha256=sha256(payload).hexdigest(), version="synthetic-v1")))

        def enable_gate(self):
            self.extend(compute_change="""    if mode == 'gate':
        output.mkdir(exist_ok=True)
        exclusive_json(output / 'READY_TO_SETTLE.json', {'pid': os.getpid()})
        while not (output / 'GATE.json').is_file():
            time.sleep(0.025)
""")

        def test_bounded_safe_retry(self):
            self.extend("""    if mode == 'retry_forever' or (mode == 'retry' and ATTEMPT == '1'):
        return 75
    if mode == 'partial_retry':
        output.mkdir()
        exclusive_json(output / 'PART.json', {'x': 3})
        return 75
""")
            self.c.add("a_retry", mode="retry")
            self.c.add("b_exhaust", mode="retry_forever")
            self.c.add("c_partial", mode="partial_retry")
            self.c.save()
            run = self.c.call("run")
            self.assertEqual(run.returncode, 1, run.stdout + run.stderr)
            self.assertEqual(self.assert_state("a_retry", "passed")["compute_attempts"], 2)
            self.assertEqual(self.assert_state("b_exhaust", "failed")["compute_attempts"], 2)
            self.assertEqual(self.assert_state("c_partial", "failed")["compute_attempts"], 1)

        def test_payload_drift_with_unchanged_manifest(self):
            self.extend("""    if mode == 'payload':
        output.mkdir(exist_ok=True)
        (output / 'data.bin').write_bytes(b'AAA')
""")
            out, _ = self.c.add("case", mode="payload")
            self.c.save()
            run = self.c.call("run")
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            source = out / "data.bin"
            old_stat = source.stat()
            manifest = (out / "COMMIT.json").read_bytes()
            source.write_bytes(b"BBB")
            os.utime(source, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns))
            self.assertEqual((out / "COMMIT.json").read_bytes(), manifest)
            self.assertEqual(self.c.call("run").returncode, 1)
            self.assertEqual(self.assert_state("case", "blocked")["compute_attempts"], 1)

        def test_reuse_runs_registered_checker_again(self):
            self.extend(check_change="""    if (output.parent / 'linked_payload.bin').read_bytes() != b'payload v1':
        raise ValueError('EXTERNAL_PAYLOAD_DRIFT')
""")
            out, _ = self.c.add("archive", resume="reuse_only")
            out.mkdir()
            proof = out.parent / "linked_payload.bin"
            proof.write_bytes(b"payload v1")
            payload = json.dumps({"x": 3, "y": -1}).encode()
            (out / "values.json").write_bytes(payload)
            (out / "COMMIT.json").write_text(json.dumps(dict(
                task_id="archive", body_sha256=sha256(payload).hexdigest(), version="synthetic-v1")))
            self.c.save()
            initial = self.c.call("run")
            self.assertEqual(initial.returncode, 0, initial.stdout + initial.stderr)
            first = self.assert_state("archive", "reused")
            proof.write_bytes(b"payload v2")
            self.assertEqual(self.c.call("run").returncode, 1)
            after = self.assert_state("archive", "failed")
            self.assertEqual(after["check_attempts"], first["check_attempts"] + 1)
            self.assertEqual(after["compute_attempts"], 0)

        def test_command_and_declared_output_must_agree(self):
            target, task = self.c.add("case")
            task["command"][5] = str(target.with_name("another_task"))
            self.c.save()
            attempt = self.c.call("plan")
            self.assertEqual(attempt.returncode, 2)
            self.assertIn("COMMAND_OUTPUT_BINDING", attempt.stdout)
            self.assertFalse(self.c.state.exists())

        def test_status_versions_resources_and_idle_pause(self):
            self.c.add("case")
            self.c.save()
            self.assertEqual(self.c.call("run").returncode, 0)
            before = self.c.snapshot()
            self.assertEqual(set(before["versions"]), {"config_sha256", "policy_sha256", "scope_sha256"})
            self.assertEqual(before["resources"]["production_active"], 0)
            self.assertEqual(before["resources"]["comparison_slots"], 1)
            self.assertEqual(before["pending_queue_total"], 0)
            self.assertEqual(self.c.call("pause").returncode, 0)
            self.assertIs(self.c.snapshot()["paused"], True)
            self.assertEqual(self.c.call("run").returncode, 3)
            self.assertEqual(self.c.call("resume").returncode, 0)
            self.assertIs(self.c.snapshot()["paused"], False)

        def test_crash_preserves_lease_and_requires_explicit_resume(self):
            target, _ = self.c.add("recover", mode="resumable", resume="checkpoint")
            self.c.save()
            first = self.launch()
            suite["wait_for"](lambda: (target / "PART.json").is_file())
            record = self.c.rows()["recover"]
            pid = record["pid"]
            self.assertEqual(record["pgid"], pid)
            self.assertTrue(record["start_identity"])
            self.addCleanup(self.stop_fixture_group, pid)
            first.kill()
            first.communicate(timeout=5)
            blocked = self.c.call("run")
            self.assertEqual(blocked.returncode, 2)
            self.assertIn("LOCK", blocked.stdout)
            self.stop_fixture_group(pid)
            suite["wait_for"](lambda: self.c.call("run").returncode == 1, timeout=8)
            self.assert_state("recover", "interrupted")
            self.assertEqual(self.c.rows()["recover"]["compute_attempts"], 1)
            resumed = self.c.call("resume")
            self.assertEqual(resumed.returncode, 0, resumed.stdout + resumed.stderr)
            self.assertEqual(self.assert_state("recover", "passed")["compute_attempts"], 2)

        def test_resume_does_not_clear_new_pause_during_initial_readback(self):
            self.c.add("passed")
            self.c.save()
            self.assertEqual(self.c.call("run").returncode, 0)
            root, _, plan, _ = pipeline.load_plan(self.c.root/"config.json", self.c.root/"policy.json")
            with state.connect(root) as db:
                state.set_pause(db, True)
                intent = state.pause_generation(db)
                original = pipeline.verify_stored
                paused = []

                def reverify(*args):
                    original(*args)
                    state.set_pause(db, True)
                    paused.append(state.pause_generation(db))

                with patch.object(pipeline, "verify_stored", side_effect=reverify):
                    pipeline.initial_state(db, plan, root, resume=True, resume_generation=intent)
                self.assertEqual(paused, [intent+1])
                self.assertTrue(state.is_paused(db))
                pipeline.initial_state(db, plan, root, resume=True, resume_generation=intent)
                self.assertTrue(state.is_paused(db), "older intent must not erase a newly published pause")

        def test_same_tick_pause_settles_native_zero_without_launching_checker(self):
            self.enable_gate()
            target, _ = self.c.add("gated", mode="gate")
            self.c.save()
            runner = self.launch()
            identity = process_identity(runner.pid)
            suite["wait_for"]((target/"READY_TO_SETTLE.json").is_file)
            try:
                self.assertEqual(process_identity(runner.pid), identity)
                os.kill(runner.pid, signal.SIGSTOP)
                self.assertEqual(self.c.call("pause").returncode, 0)
                (target/"GATE.json").write_text("{}")
                marker = self.c.state/"attempts/gated/compute-001/worker_completed.json"
                suite["wait_for"](marker.is_file)
                self.assertEqual(json.loads(marker.read_bytes())["native_exit"], 0)
            finally:
                if process_identity(runner.pid) == identity:
                    os.kill(runner.pid, signal.SIGCONT)
            self.assertEqual(self.finish(runner)[0], 3)
            row = self.c.rows()["gated"]
            self.assertEqual((row["state"], row["phase"], row["calculated"], row["check_attempts"]),
                             ("pending", "check", 1, 0))
            self.assertEqual(self.c.call("resume").returncode, 0)
            self.assertEqual(self.assert_state("gated", "passed")["compute_attempts"], 1)

        def test_checkpoint_pause_does_not_use_one_failure_budget(self):
            target, task = self.c.add("one_slot", mode="resumable", resume="checkpoint")
            task["max_attempts"] = 1
            self.c.save()
            runner = self.launch()
            part = target/"PART.json"
            suite["wait_for"](part.is_file)
            before = part.read_bytes()
            self.assertEqual(self.c.call("pause").returncode, 0)
            self.assertEqual(self.finish(runner)[0], 3)
            self.assertEqual(self.assert_state("one_slot", "paused")["compute_failures"], 0)
            finish = self.c.call("resume")
            self.assertEqual(finish.returncode, 0, finish.stdout + finish.stderr)
            row = self.assert_state("one_slot", "passed")
            self.assertEqual((row["compute_attempts"], row["compute_failures"]), (2, 0))
            self.assertEqual(part.read_bytes(), before)

        def test_interrupted_prerequisite_suspends_then_restores_verified_dependent(self):
            old, _ = self.c.add("upstream", resume="reuse_only")
            self.c.add("downstream", deps=("upstream",))
            self.archive_fixture(old, "upstream")
            self.c.save()
            self.assertEqual(self.c.call("run").returncode, 0)
            prior = self.assert_state("downstream", "passed")
            with state.connect(self.c.state) as db:
                state.update(db, "upstream", "interrupted", "synthetic check interruption")
            self.assertEqual(self.c.call("run").returncode, 1)
            held = self.assert_state("downstream", "blocked")
            self.assertEqual((held["held_state"], held["receipt"], held["result_identity"]),
                             ("passed", prior["receipt"], prior["result_identity"]))
            done = self.c.call("resume")
            self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
            restored = self.assert_state("downstream", "passed")
            self.assertEqual((restored["receipt"], restored["result_identity"], restored["compute_attempts"],
                              restored["check_attempts"]), (prior["receipt"], prior["result_identity"], 1, 1))

        def test_explicit_recover_stops_only_attested_orphan_group(self):
            target, _ = self.c.add("leased", mode="resumable", resume="checkpoint")
            self.c.save()
            runner = self.launch()
            suite["wait_for"](lambda: (target/"PART.json").is_file() and self.c.rows()["leased"]["pid"] is not None)
            row = self.c.rows()["leased"]
            owned = process_identity(row["pid"])
            with subprocess.Popen(["/bin/sleep", "30"], start_new_session=True) as unrelated:
                try:
                    runner.kill()
                    runner.communicate(timeout=5)
                    self.assertEqual(process_identity(row["pid"]), owned)
                    # Exercise recovery from the durable group proof even without the
                    # scheduler's later PID attachment.
                    with state.connect(self.c.state) as db:
                        state.update(db, "leased", "running", pid=None, pgid=None, start_identity=None)
                    recovered = self.c.call("recover")
                    self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
                    self.assertEqual(json.loads(recovered.stdout)["signaled_groups"], [row["pgid"]])
                    self.assertIsNone(process_identity(row["pid"]))
                    self.assertIsNone(unrelated.poll(), "unrelated group received recovery signal")
                    self.assertIs(self.c.snapshot()["paused"], True)
                    self.assert_state("leased", "interrupted")
                finally:
                    if unrelated.poll() is None:
                        unrelated.terminate()
                    if process_identity(row["pid"]) == owned:
                        self.stop_fixture_group(row["pgid"])
            self.assertEqual(self.c.call("resume").returncode, 0)
            self.assertEqual(self.assert_state("leased", "passed")["compute_attempts"], 2)

        def test_recover_completed_orphan_moves_fresh_output_to_check_only(self):
            self.enable_gate()
            target, _ = self.c.add("settled", mode="gate")
            self.c.save()
            runner = self.launch()
            suite["wait_for"]((target/"READY_TO_SETTLE.json").is_file)
            runner.kill()
            runner.communicate(timeout=5)
            (target/"GATE.json").write_text("{}")
            done = self.c.state/"attempts/settled/compute-001/worker_completed.json"
            suite["wait_for"](done.is_file)
            recovered = self.c.call("recover")
            self.assertEqual(recovered.returncode, 0, recovered.stdout + recovered.stderr)
            row = self.assert_state("settled", "interrupted")
            self.assertEqual((row["phase"],row["calculated"],row["check_attempts"]), ("check",1,0))
            self.assertEqual(self.c.call("resume").returncode, 0)
            self.assertEqual(self.assert_state("settled", "passed")["compute_attempts"], 1)

        def test_sighup_is_a_managed_shutdown(self):
            target, _ = self.c.add("hangup", mode="resumable", resume="checkpoint")
            self.c.save()
            runner = self.launch()
            suite["wait_for"](lambda: (target/"PART.json").is_file() and self.c.rows()["hangup"]["pid"] is not None)
            row = self.c.rows()["hangup"]
            runner.send_signal(signal.SIGHUP)
            self.assertEqual(self.finish(runner)[0], 130)
            self.assertIsNone(process_identity(row["pid"]))
            self.assertEqual(self.assert_state("hangup", "interrupted")["compute_failures"], 0)

        def test_checker_binds_actual_adapter_pid_and_committed_exit(self):
            self.extend(check_change="""    attempt = Path(os.environ['PIPELINE_RECEIPT']).parent
    native = json.loads((attempt.parent/'compute-001/exit.json').read_bytes())
    produced = json.loads((output/'attempt_1.json').read_bytes())
    assert native['phase'] == 'compute' and native['mode'] == 'fresh'
    assert native['native_exit'] == 0 and native['reason'] is None
    assert native['pid'] == native['adapter_pid'] == produced['pid'] != native['supervisor_pid']
    assert native['supervisor_pgid'] == produced['pgid']
    assert native['adapter_start_identity'] and native['claim_token']
    for pin in native['proofs'].values():
        assert sha256(Path(pin['path']).read_bytes()).hexdigest() == pin['sha256']
""")
            self.c.add("native_proof")
            self.c.save()
            result = self.c.call("run")
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assert_state("native_proof", "passed")

        def test_one_group_stop_error_does_not_skip_other_groups(self):
            def fake(pid, stop_error=None):
                return SimpleNamespace(pid=pid, peak_rss=0, last_rss=0, drain=Mock(),
                    process=SimpleNamespace(poll=Mock(return_value=None), returncode=-15),
                    stop=Mock(side_effect=stop_error))
            bad = fake(1, OSError("synthetic stop error"))
            good = fake(2)
            active = {"bad":bad, "good":good}
            with (patch.object(pipeline, "group_rss", return_value={}),
                  patch.object(pipeline, "worker_limit", return_value=None),
                  patch.object(pipeline, "worker_completion", return_value=None),
                  patch.object(pipeline, "attempt_end") as finish):
                with self.assertRaisesRegex(ValueError, "WORKER_GROUP_CONTROL_ERRORS.*bad"):
                    pipeline.progress_workers(None, active, {"bad":{}, "good":{}}, self.c.root,
                                              8*(2**30), stopping="paused")
                self.assertIs(finish.call_args.args[2], good)
                good.stop.assert_called_once()
                self.assertEqual(list(active), ["bad"])

        def test_legacy_sqlite_state_is_rejected_without_creating_locks(self):
            self.c.add("case")
            self.c.save()
            self.c.state.mkdir()
            database = self.c.state/"pipeline.sqlite3"
            with sqlite3.connect(database) as db:
                db.execute("CREATE TABLE sentinel (id INTEGER)")
            prior = sha256(database.read_bytes()).hexdigest()
            result = self.c.call("run")
            self.assertEqual(result.returncode, 2)
            self.assertIn("V2_REQUIRES_SEPARATE_STATE_DIRECTORY", result.stdout)
            self.assertEqual(sha256(database.read_bytes()).hexdigest(), prior)
            self.assertEqual([p.name for p in self.c.state.iterdir()], ["pipeline.sqlite3"])

        @staticmethod
        def stop_fixture_group(pid):
            try:
                os.killpg(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

    loader = unittest.defaultTestLoader
    tests = unittest.TestSuite([loader.loadTestsFromTestCase(base)])
    tests.addTests(Extra(name) for name in Extra.__dict__ if name.startswith("test_"))
    return unittest.TextTestRunner(verbosity=2).run(tests)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="public_scheduler_", dir=HERE) as fixture_dir:
        outcome = run_suite(Path(fixture_dir))
    raise SystemExit(not outcome.wasSuccessful())
