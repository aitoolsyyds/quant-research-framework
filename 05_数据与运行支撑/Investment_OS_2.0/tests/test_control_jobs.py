"""Research queue regressions. No network, worker process or live Portal state."""
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlencode

from domains.control import storage
from domains.research_integrations import routes, store
from domains.user_config.store import PolicyError


JOB = "a" * 32
OTHER = "b" * 32
OP = "knowledge.search"
PARAMS = {"query": "fixture"}


class JobForms(unittest.TestCase):
    def post(self, **fields):
        request = Mock(path=routes.PAGE)
        request.read_post_body.return_value = urlencode(dict(csrf="fixture", **fields)).encode()
        jobs = request.research_jobs
        jobs.get.return_value = {"operation": "vibe.experiment"}
        jobs.resume_queued.return_value = {"id": JOB, "operation": "vibe.experiment"}
        routes.ResearchToolsRoutes.do_POST(request)
        return request

    def test_resume_returns_to_matching_section_only(self):
        request = self.post(action="resume_queued", job=JOB, return_section="cost")
        request.research_jobs.resume_queued.assert_called_once_with(JOB)
        request.send_body.assert_called_once_with(303, "text/plain", b"", routes.link("cost", job=JOB))
        wrong = self.post(action="resume_queued", job=JOB, return_section="risk")
        wrong.research_jobs.resume_queued.assert_not_called()
        self.assertEqual(wrong.error_json.call_args.args[0].status, 409)

    def test_resume_rejects_replacement_params(self):
        request = self.post(action="resume_queued", job=JOB, query="different")
        request.research_jobs.resume_queued.assert_not_called()
        self.assertEqual(request.error_json.call_args.args[0].status, 400)

    def test_unresolved_detail_does_not_issue_fresh_request_ids(self):
        for status, error in (("interrupted", "OUTCOME_UNKNOWN"), ("failed", "INTEGRATION_JOB_TIMEOUT"),
                              ("failed", "INTEGRATION_RESULT_REJECTED")):
            with self.subTest(status=status, error=error):
                job = dict(id=JOB, operation="vibe.experiment", params={}, status=status, error=error)
                with patch.object(routes, "shell", return_value='<main id="content"></main>'):
                    page = routes.render("", "csrf", {"jobs": [job]}, "cost", job)
                self.assertNotIn('name="request_id"', page)
                self.assertIn("结果未明时不可重试", page)

    def test_legacy_started_cancellation_cannot_rearchive_the_same_source(self):
        source = dict(id=JOB, operation="vibe.experiment", status="succeeded", created_at="fixture")
        archive = dict(id=OTHER, operation="mlflow.archive", status="cancelled", started_at="fixture",
                       params={"source_job_id": JOB}, error=None, created_at="fixture")
        with patch.object(routes, "shell", return_value='<main id="content"></main>'):
            page = routes.render("", "csrf", {"jobs": [archive, source]}, "experiments", archive)
        self.assertIn("结果未明时不可重试", page)
        self.assertNotIn('name="request_id"', page)


class JobQueue(unittest.TestCase):
    def setUp(self):
        temp = storage.guard.ROOT / ".临时计算"
        storage.guard.require_external_output(temp)
        self.assertEqual(temp.resolve(), temp)
        directory = self.enterContext(tempfile.TemporaryDirectory(dir=temp, prefix="jobs-test-"))
        self.root = storage.verify_state(Path(directory))
        self.enterContext(patch.object(store, "ThreadPoolExecutor"))
        # Patch the adapter only. The external volume guard still runs its own checks.
        process = Mock(PIPE=subprocess.PIPE, TimeoutExpired=subprocess.TimeoutExpired)
        self.enterContext(patch.object(store, "subprocess", process))
        self.launch = process.Popen
        self.stop = self.enterContext(patch.object(store.Jobs, "stop_child"))
        store.initialize_jobs(self.root)
        self.jobs = self.open_writer()
        self.enqueue = self.jobs.pool.submit

    def open_writer(self):
        writer = store.Jobs(self.root)
        self.addCleanup(writer.close)
        return writer

    def execute(self):
        callback, *args = self.enqueue.call_args.args
        callback(*args)

    def test_rejection_of_submit_and_resume_preserves_one_recoverable_request(self):
        self.enqueue.side_effect = RuntimeError("pool rejected the request")
        for action in (lambda: self.jobs.submit(OP, PARAMS, JOB), lambda: self.jobs.resume_queued(JOB)):
            with self.assertRaisesRegex(PolicyError, "INTEGRATION_QUEUE_UNAVAILABLE") as raised:
                action()
            self.assertEqual(raised.exception.status, 503)
            row = self.jobs.get(JOB)
            self.assertEqual((row["status"], row["started_at"], row["params"]), ("not_started", None, PARAMS))
            self.assertTrue(row["ended_at"])
            self.assertEqual(row, self.jobs.submit(OP, PARAMS, JOB))
            self.execute()  # A late callback after the executor reported rejection.
            self.launch.assert_not_called()
        self.enqueue.side_effect = None
        self.assertEqual(self.jobs.resume_queued(JOB)["id"], JOB)
        self.assertEqual(self.enqueue.call_count, 3)
        self.assertEqual(len(self.jobs.latest()), 1)

    def test_missing_executable_is_not_an_unknown_result(self):
        self.jobs.submit(OP, PARAMS, JOB)
        self.launch.side_effect = FileNotFoundError("fixture")
        self.execute()
        row = self.jobs.get(JOB)
        self.assertEqual((row["status"], row["started_at"], row["error"]),
                         ("not_started", None, "INTEGRATION_RUNTIME_UNAVAILABLE"))
        self.assertEqual(self.jobs.resume_queued(JOB)["params"], PARAMS)
        self.assertEqual(self.enqueue.call_args.args[1:], (JOB, OP, store.canonical(PARAMS)))

    def test_duplicate_dispatch_and_completion_keep_original_receipt(self):
        queued = self.jobs.submit(OP, PARAMS, JOB)
        self.assertEqual(queued, self.jobs.submit(OP, dict(PARAMS), JOB))
        with self.assertRaisesRegex(PolicyError, "INTEGRATION_REQUEST_CONFLICT"):
            self.jobs.submit(OP, {"query": "changed"}, JOB)
        self.launch.return_value.returncode = 0
        self.launch.return_value.communicate.return_value = ('{"fixture":true}', "")
        artifact = {"result": {"synthetic": True}}
        with patch("domains.research_integrations.accept.receive", return_value=artifact) as receive:
            self.execute()
            self.execute()
        receive.assert_called_once_with(JOB, OP, PARAMS, {"fixture": True}, jobs_root=self.jobs.root)
        result = self.jobs.get(JOB)
        self.assertEqual((result["status"], result["artifact"]), ("succeeded", artifact))
        self.assertEqual(result, self.jobs.submit(OP, PARAMS, JOB))
        self.assertEqual(result, self.jobs.cancel(JOB))
        self.assertEqual(self.enqueue.call_count, 1)
        self.assertEqual(self.launch.call_count, 1)

        query = {"query": "change at receipt"}
        self.jobs.submit(OP, query, OTHER)

        def replace_binding(*args, **kwargs):
            with self.jobs.connection() as db:
                db.execute("UPDATE job_bindings SET input_sha256=? WHERE id=?", (store.digest("other"), OTHER))
            return artifact

        with patch("domains.research_integrations.accept.receive", side_effect=replace_binding):
            self.execute()
            self.execute()
        row = self.jobs.get(OTHER)
        self.assertEqual((row["status"], row["error"], row["artifact_sha256"]),
                         ("interrupted", "UNVERIFIED_OR_CHANGED_INPUT", None))
        self.assertEqual(self.jobs.get(JOB), result)
        with self.assertRaisesRegex(PolicyError, "NOT_SAFE_TO_RESUME"):
            self.jobs.submit(OP, query, "c" * 32)

    def test_cancel_before_start_and_during_execution(self):
        self.jobs.submit(OP, PARAMS, JOB)
        self.assertEqual(self.jobs.cancel(JOB)["status"], "cancelled")
        self.execute()
        self.launch.assert_not_called()
        self.jobs.submit(OP, PARAMS, OTHER)
        child = self.launch.return_value
        child.returncode = 0

        def cancel(*args, **kwargs):
            self.jobs.cancel(OTHER)
            return "{}", ""

        child.communicate.side_effect = cancel
        with patch("domains.research_integrations.accept.receive") as receive:
            self.execute()
            receive.assert_not_called()
        row = self.jobs.get(OTHER)
        self.assertEqual(row["status"], "interrupted")
        self.assertEqual(self.jobs.cancel(OTHER), row)
        self.stop.assert_called_once_with(child)

        late = "c" * 32
        self.jobs.submit(OP, {"query": "loss while running"}, late)

        def revoke(*args, **kwargs):
            with self.jobs.connection() as db:
                db.execute("DELETE FROM job_bindings WHERE id=?", (late,))
            return "{}", ""

        child.communicate.side_effect = revoke
        with patch("domains.research_integrations.accept.receive", return_value={"result": {}}) as receive:
            self.execute()
            receive.assert_not_called()
        row = self.jobs.get(late)
        self.assertEqual((row["status"], row["error"], row["artifact_sha256"]),
                         ("interrupted", "UNVERIFIED_OR_CHANGED_INPUT", None))

    def test_previously_started_cancellation_blocks_a_new_identifier(self):
        self.jobs.submit(OP, PARAMS, JOB)
        with self.jobs.connection() as db:
            db.execute("UPDATE jobs SET status='cancelled',started_at='fixture',error=NULL WHERE id=?", (JOB,))
        with self.assertRaisesRegex(PolicyError, "NOT_SAFE_TO_RESUME"):
            self.jobs.submit(OP, PARAMS, OTHER)
        self.assertEqual(len(self.jobs.latest()), 1)

    def test_preclaim_read_fault_does_not_strand_queued_job(self):
        self.jobs.submit(OP, PARAMS, JOB)
        original = self.jobs.connection
        with patch.object(self.jobs, "connection", side_effect=[OSError("transient"), original()]):
            self.execute()
        self.assertEqual(self.jobs.get(JOB)["status"], "not_started")
        self.launch.assert_not_called()

    def test_closed_owner_cannot_mutate_or_claim_after_restart(self):
        self.jobs.submit(OP, PARAMS, JOB)
        callback, *args = self.enqueue.call_args.args
        self.jobs.close()
        successor = self.open_writer()
        queued = successor.resume_queued(JOB)
        self.jobs.close()
        self.assertEqual(successor.get(JOB), queued)
        callback(*args)
        self.launch.assert_not_called()
        for action in (lambda: self.jobs.submit(OP, PARAMS, OTHER), lambda: self.jobs.cancel(JOB),
                       lambda: self.jobs.set_enabled("knowledge", False), lambda: self.jobs.resume_queued(JOB)):
            with self.assertRaisesRegex(PolicyError, "INTEGRATION_QUEUE_CLOSED"):
                action()
        self.assertEqual(successor.latest(), [queued])

    def test_stop_error_still_classifies_all_jobs_and_releases_owner(self):
        self.jobs.submit(OP, PARAMS, JOB)
        self.jobs.submit(OP, {"query": "waiting"}, OTHER)
        with self.jobs.connection() as db:
            db.execute("UPDATE jobs SET status='running', started_at='fixture' WHERE id=?", (JOB,))
        self.jobs.processes[JOB] = Mock()
        self.stop.side_effect = OSError("stop failed")
        with self.assertRaises(OSError):
            self.jobs.close()
        self.stop.side_effect = None
        reader = store.JobReader(self.root)
        self.assertEqual(reader.get(JOB)["status"], "interrupted")
        self.assertEqual(reader.get(OTHER)["status"], "not_started")
        self.open_writer()

    def test_changed_binding_cannot_launch(self):
        self.jobs.submit(OP, PARAMS, JOB)
        with self.jobs.connection() as db:
            db.execute("DELETE FROM job_bindings WHERE id=?", (JOB,))
        self.execute()
        self.launch.assert_not_called()
        self.assertNotIn(self.jobs.get(JOB)["status"], ("queued", "running"))

        self.jobs.submit(OP, {"query": "disable before launch"}, OTHER)
        self.jobs.set_enabled("knowledge", False)
        self.execute()
        self.launch.assert_not_called()
        row = self.jobs.get(OTHER)
        self.assertEqual((row["status"], row["error"]), ("not_started", "INTEGRATION_DISABLED"))
        self.jobs.set_enabled("knowledge", True)
        self.assertEqual(self.jobs.resume_queued(OTHER)["status"], "queued")

    def test_linked_work_paths_cannot_launch(self):
        work = self.jobs.root / "work"
        target = self.root / "elsewhere"
        target.mkdir()
        for identifier, path in ((JOB, work), (OTHER, work / OTHER)):
            with self.subTest(path=path):
                self.jobs.submit(OP, {"query": identifier}, identifier)
                path.parent.mkdir(exist_ok=True)
                path.symlink_to(target, target_is_directory=True)
                try:
                    self.execute()
                    self.launch.assert_not_called()
                    row = self.jobs.get(identifier)
                    self.assertEqual((row["status"], row["started_at"]), ("not_started", None))
                    with self.assertRaisesRegex(PolicyError, "INTEGRATION_WORK_REDIRECTED"):
                        self.jobs.resume_queued(identifier)
                finally:
                    path.unlink()
        self.assertEqual(list(target.iterdir()), [])

    def test_diagnostic_never_overwrites_link_target(self):
        self.jobs.submit(OP, PARAMS, JOB)
        target = self.root / "sentinel"
        target.write_text("untouched")
        child = self.launch.return_value
        child.returncode = 1

        def fail(*args, **kwargs):
            work = self.jobs.root / "work" / JOB
            work.mkdir(parents=True, exist_ok=True)
            (work / "failure_type.txt").symlink_to(target)
            return "", "RuntimeError: FIXTURE_FAILED"

        child.communicate.side_effect = fail
        self.execute()
        self.assertEqual(target.read_text(), "untouched")

    def test_timeout_and_lost_receipt_cannot_be_retried_under_a_new_id(self):
        child = self.launch.return_value
        child.returncode = 0
        child.communicate.side_effect = [subprocess.TimeoutExpired("fixture", 120), ("", ""), ("bad json", "")]
        for identifier in (JOB, OTHER):
            params = {"query": identifier}
            self.jobs.submit(OP, params, identifier)
            self.execute()
            row = self.jobs.get(identifier)
            self.assertEqual(row["status"], "interrupted")
            self.assertEqual(self.jobs.submit(OP, params, identifier), row)
            with self.assertRaisesRegex(PolicyError, "NOT_SAFE_TO_RESUME"):
                self.jobs.resume_queued(identifier)
            with self.assertRaisesRegex(PolicyError, "NOT_SAFE_TO_RESUME"):
                self.jobs.submit(OP, params, "c" * 32)
        self.stop.assert_called_once_with(child)
        self.assertEqual(self.enqueue.call_count, 2)

    def test_duplicate_callback_cannot_complete_another_claim(self):
        self.jobs.submit(OP, PARAMS, JOB)
        with self.jobs.connection() as db:
            db.execute("UPDATE jobs SET status='running', started_at='fixture' WHERE id=?", (JOB,))
        original = self.jobs.connection
        with patch.object(self.jobs, "connection", side_effect=[OSError("transient"), original()]):
            self.execute()
        self.assertEqual(self.jobs.get(JOB)["status"], "running")
        self.launch.assert_not_called()
