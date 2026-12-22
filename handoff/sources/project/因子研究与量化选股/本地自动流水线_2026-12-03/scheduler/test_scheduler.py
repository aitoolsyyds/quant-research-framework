"""Replay B's public fixtures and test scheduler-specific recovery edges."""

from pathlib import Path
from hashlib import sha256
import json
import os
import runpy
import shutil
import signal
import sys
from tempfile import TemporaryDirectory
import unittest


HERE = Path(__file__).resolve().parent
VALIDATION = HERE.parent / "validation"


def run_suite(scratch):
    sys.path.insert(0, str(VALIDATION))
    suite = runpy.run_path(str(VALIDATION / "acceptance.py"))
    base = suite["PipelineAcceptance"]
    base.setUp.__globals__["HERE"] = scratch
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
            self.c.policy["entries"][0]["tail_regex"][2] += "|retry|retry_forever|partial_retry|payload"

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
