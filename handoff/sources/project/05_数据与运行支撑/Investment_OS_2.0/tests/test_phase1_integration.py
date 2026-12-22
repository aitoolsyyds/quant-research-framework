"""Isolated integration tests. Never default to a local temporary directory."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from functools import partial
from hashlib import sha256
from http.client import HTTPConnection
from importlib.util import module_from_spec, spec_from_file_location
import socket
from http.server import ThreadingHTTPServer
from io import StringIO
import json
from datetime import datetime, UTC, timedelta
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import unittest
from unittest.mock import patch

import dev_server
import serve
from domains.control import authority, service, storage
from domains.control.__main__ import main as cli
from domains.data_support import close_scheduler
from domains.research_integrations import store
from domains.user_config.store import PolicyError
from test_control_contracts import run_example, score
from test_control_authority import PROBE, BUDGET, DECISION, CHECK
import test_control_batch_registry as batches

BINDING = dict(task_id="fixture-check", input_sha256=run_example()["inputs"]["sample"], config_version="v1")
SUBMIT = dict(BINDING, category="research", scope="synthetic_only", input_refs=["sample"],
              goal="Verify a fixture", business_key="event-1")
EVIDENCE = dict(source="fixture-log", evidence_ref="fixture:receipt")


def snapshot(root):
    return {str(p.relative_to(root)): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest())
            for p in root.rglob("*") if p.is_file()}


@contextmanager
def loopback(state, *, writable=False, offline=False, research=False):
    handler, jobs = (serve.OfflineApplication, None) if offline else serve.application(state, writable, research)
    factory = partial(handler, directory=str(serve.ROOT), state_dir=state)
    with ThreadingHTTPServer(("127.0.0.1", 0), factory) as server:
        def request(path, method="GET", data=None):
            conn = HTTPConnection("127.0.0.1", server.server_port, timeout=15)
            try:
                conn.request(method, path, body=data)
                reply = conn.getresponse()
                return reply.status, reply.read()
            finally:
                conn.close()
        request.base = f"http://127.0.0.1:{server.server_port}"
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield request
        finally:
            server.shutdown()
            thread.join(timeout=5)
            if research:
                jobs.close()
            if thread.is_alive():
                raise RuntimeError("Fixture server failed to stop")


class Isolated(unittest.TestCase):
    def setUp(self):
        temp = storage.guard.ROOT / ".临时计算"
        storage.guard.require_external_output(temp)
        self.assertEqual(temp.resolve(), temp)
        directory = tempfile.TemporaryDirectory(prefix="control-test-", dir=temp)
        self.addCleanup(directory.cleanup)
        self.root = storage.verify_state(Path(directory.name))
        self.call = partial(service.dispatch, state=self.root)
        self.write = partial(self.call, write=True)


class ControlIntegration(Isolated):
    def setUp(self):
        super().setUp()
        service.initialize_control(self.root)

    def test_race_reopen_and_business_deduplication(self):
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(lambda _: self.write("tasks.submit", SUBMIT), range(2)))
            self.assertEqual(results[0]["receipt"], results[1]["receipt"])
            self.assertEqual(sorted(r["replayed"] for r in results), [False, True])
            claims = list(pool.map(lambda u: self.write("tasks.claim", dict(BINDING, worker_id=u,
                                                                           lease_seconds=60)), ("a", "b")))
        self.assertEqual(sum(r["claimed"] for r in claims), 1)
        self.assertEqual(service.overview(self.root)["task_states"], {"running": 1})
        self.assertEqual(self.write("tasks.submit", dict(SUBMIT, params={"new": True}))["status"], "conflict")
        service.initialize_control(self.root)
        self.assertEqual(self.call("tasks.status", {"task_id": "fixture-check"})["status"], "running")

    def test_run_handoff_and_physical_reopen(self):
        self.write("tasks.submit", SUBMIT)
        self.write("tasks.claim", dict(BINDING, worker_id="a", lease_seconds=60))
        lease = dict(EVIDENCE, task_id="fixture-check", worker_id="a", fence=1)
        checkpoint = self.write("tasks.checkpoint", dict(lease, cursor={"key": 1}, artifact_sha256="a" * 64))
        self.assertEqual(self.call("tasks.status", {"task_id": "fixture-check"})["checkpoint_sha256"],
                         checkpoint["checkpoint_sha256"])
        with self.assertRaises(ValueError):
            self.write("contracts.record_run", dict(run_example(), inputs={"sample": "b" * 64}))
        self.write("contracts.record_run", run_example())
        packet = self.write("contracts.send", score())["packet"]
        received = self.write("contracts.receive", dict(transfer_id="t", receiver="03",
                                                         receipt_id="recv", packet=packet))
        self.assertEqual(received["status"], "received")
        self.assertEqual(self.call("contracts.history", {"transfer_id": "t"})["endpoint_receipts"], [])
        self.assertEqual(self.write("tasks.finish", dict(lease, outcome="succeeded"))["status"], "succeeded")
        self.assertEqual(service.overview(self.root)["task_states"], {"succeeded": 1})

    def test_unapproved_scope_change_cannot_unbind_exhausted_task(self):
        auth = dict(DECISION, decision_id="budget-policy", object_id="analysis-seat",
                    scope="budget.configure", max_minor=1000, expires_at="2099-01-05T11:00:00Z",
                    object_version=authority.budget_terms_digest(BUDGET))
        service.import_decision("fixture:limit", verifier=lambda _: auth, state=self.root)
        self.write("tasks.submit", dict(SUBMIT, task_id="job-1"))
        self.write("authority.record_budget", dict(BUDGET, quota_state="exhausted"))
        claim = dict(BINDING, task_id="job-1", worker_id="acct-a", lease_seconds=60)
        with self.assertRaisesRegex(PermissionError, "quota_exhausted"):
            self.write("tasks.claim", claim)
        reduced = dict(BUDGET, event_id="b2", observed_at="2026-01-05T10:00:00Z", tasks=["job-2"])
        self.write("authority.record_budget", reduced)
        with self.assertRaisesRegex(PermissionError, "unknown"):
            self.write("tasks.claim", claim)
        revised = dict(auth, revision=2, object_version=authority.budget_terms_digest(reduced),
                       source_sha256="f"*64)
        service.import_decision("fixture:revised", verifier=lambda _: revised, state=self.root)
        with self.assertRaisesRegex(PermissionError, "unknown"):
            self.write("tasks.claim", claim)
        self.write("authority.record_budget", dict(reduced, revision=2, event_id="b3",
                                                  observed_at="2026-01-05T11:00:00Z"))
        self.assertTrue(self.write("tasks.claim", claim)["claimed"])
        # A later revoked or stale observation cannot silently release job-2.
        self.write("authority.record_budget", dict(BUDGET, event_id="b4", tasks=["job-1"],
                                                  observed_at="2026-01-05T12:00:00Z"))
        with self.assertRaisesRegex(PermissionError, "unknown"):
            self.write("tasks.begin_action", dict(task_id="job-1", worker_id="acct-a", fence=1,
                                                   action_key="sample", action_sha256="f"*64))
        self.assertEqual(self.call("authority.budget", {"resource_id": "analysis-seat"})["affected_tasks"],
                         ["job-1", "job-2"])

        # A late duplicate submission must not bypass its budget on the original task.
        with self.subTest("exhausted duplicate after claim"):
            main = dict(SUBMIT, task_id="primary", business_key="duplicate-event")
            self.write("tasks.submit", main)
            self.write("tasks.claim", dict(claim, task_id="primary"))
            duplicate = self.write("tasks.submit", dict(main, task_id="alternate"))
            self.assertEqual(duplicate["task_id"], "primary")
            self.write("authority.record_budget", dict(BUDGET, resource_id="other-seat", event_id="extra",
                                                       tasks=["alternate"], quota_state="exhausted"))
            status = self.call("authority.budget", {"resource_id": "other-seat"})
            self.assertEqual(status["affected_tasks"], ["primary"])
            self.assertEqual(status["history"][-1]["tasks"], ["alternate"])
            lease = dict(task_id="primary", worker_id="acct-a", fence=1)
            with self.assertRaisesRegex(PermissionError, "quota_exhausted"):
                self.write("tasks.renew", dict(lease, lease_seconds=60))
            with self.assertRaisesRegex(PermissionError, "quota_exhausted"):
                self.write("tasks.begin_action", dict(lease, action_key="attempt", action_sha256="f"*64))
            self.assertIsNone(self.call("tasks.status", {"task_id":"primary"})["pending_action"])

    def test_task_resource_and_revocation_checked_under_lock(self):
        ref = "fixture-check"
        auth = dict(DECISION, object_id=ref, expires_at="2099-01-05T11:00:00Z")
        service.import_decision("fixture:grant", verifier=lambda _: auth, state=self.root)
        self.write("tasks.submit", dict(SUBMIT, scope="research.read", approval_ref="policy",
                                       params={"decision": dict(CHECK, object_id=ref)}))
        claim = dict(BINDING, worker_id="acct-a", lease_seconds=60)
        with self.assertRaises(PermissionError):
            self.write("tasks.claim", dict(claim, worker_id="other"))
        self.assertTrue(self.write("tasks.claim", claim)["claimed"])
        revoked = dict(auth, revision=2, disposition="revoke", source_sha256="d"*64)
        service.import_decision("fixture:revocation", verifier=lambda _: revoked, state=self.root)
        with self.assertRaises(PermissionError):
            self.write("tasks.begin_action", dict(task_id=ref, worker_id="acct-a", fence=1,
                                                   action_key="sample", action_sha256="f"*64))
        self.assertIsNone(self.call("tasks.status", {"task_id":ref})["pending_action"])
        self.write("tasks.submit", dict(SUBMIT, task_id="job-1", business_key="event-2"))
        self.write("authority.record_budget", dict(BUDGET, quota_state="exhausted"))
        with self.assertRaisesRegex(PermissionError, "quota_exhausted"):
            self.write("tasks.claim", dict(claim, task_id="job-1"))
        self.write("tasks.submit", dict(SUBMIT, task_id="independent", business_key="event-3"))
        self.assertTrue(self.write("tasks.claim", dict(claim, task_id="independent"))["claimed"])

    def test_named_inputs_and_scope_are_frozen(self):
        self.write("tasks.submit", SUBMIT)
        for change in ({"inputs":{"sample":"b"*64, "extra":BINDING["input_sha256"]}},
                       {"inputs":{"alias":BINDING["input_sha256"]}}, {"scope":"real"}):
            with self.assertRaises(ValueError):
                self.write("contracts.record_run", dict(run_example(), **change))
        with self.assertRaises(ValueError):
            self.call("contracts.get_run", {"run_id":"run-1"})

    def test_live_summary_reflects_expiration_dependencies_and_clock(self):
        self.write("tasks.submit", SUBMIT)
        self.write("tasks.submit", dict(SUBMIT, task_id="later", business_key="future",
                                       not_before="2099-01-01T00:00:00Z"))
        self.write("tasks.submit", dict(SUBMIT, task_id="after", business_key="depends",
                                       dependencies=["fixture-check"]))
        self.write("tasks.claim", dict(BINDING, worker_id="one", lease_seconds=60))
        with patch.object(service, "datetime") as clock:
            clock.now.return_value = datetime.now(UTC) + timedelta(seconds=90)
            self.assertEqual(service.overview(self.root)["task_states"], {"interrupted":1, "waiting_condition":2})

    def test_authority_batch_and_cli(self):
        self.assertEqual(self.call("authority.capabilities", {"task_id": PROBE["task_id"]})["items"], [])
        self.write("authority.record_probe", PROBE)
        self.assertEqual(len(self.call("authority.capabilities", {"task_id": PROBE["task_id"]})["available"]), 1)
        with self.assertRaises(PermissionError):
            service.import_decision("local:claimed", verifier=lambda _: None, state=self.root)
        with self.assertRaises(ValueError):
            self.write("authority.import_verified_decision", {})
        sample = batches.BatchRegistryTests()
        sample.plan = batches.registry.read_plan(batches.TASK, task_table_sha256=batches.digest(batches.TASK),
                                                  batch_id=batches.BATCH)
        record = self.write("batch_registry.register", sample.keyed())
        self.assertEqual(record, self.call("batch_registry.get", {"batch_id": batches.BATCH}))
        result = StringIO()
        with redirect_stdout(result), patch.object(sys, "stdin", StringIO(json.dumps(SUBMIT))):
            cli(["tasks.submit", "--state-dir", str(self.root), "--write"])
        self.assertEqual(json.loads(result.getvalue())["status"], "queued")
        for invalid in ('{"task_id":"a","task_id":"b"}', '{"task_id":NaN}', '[]'):
            with patch.object(sys, "stdin", StringIO(invalid)), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                cli(["tasks.status", "--state-dir", str(self.root)])

    def test_partial_write_flag_cannot_authorize_a_task(self):
        with patch.object(sys, "stdin", StringIO(json.dumps(SUBMIT))), redirect_stderr(StringIO()), \
                redirect_stdout(StringIO()), self.assertRaises(SystemExit) as result:
            cli(["tasks.submit", "--state-dir", str(self.root), "--w"])
        self.assertEqual(result.exception.code, 2)
        self.assertEqual(service.overview(self.root)["task_states"], {})

    def test_mode_is_explicit_and_disconnect_rolls_back(self):
        for name, body, write, error in (("tasks.submit", SUBMIT, False, PermissionError),
                                          ("authority.issues", {}, True, PermissionError),
                                          ("unknown.method", {}, True, ValueError)):
            with self.assertRaises(error):
                self.call(name, body, write=write)
        before = snapshot(self.root)
        with patch.object(service, "verify_state", side_effect=[self.root, RuntimeError("disconnect")]):
            with self.assertRaisesRegex(RuntimeError, "disconnect"):
                self.write("tasks.submit", SUBMIT)
        self.assertEqual(service.overview(self.root)["task_states"], {})
        self.assertIsNone(service.overview(self.root)["last_event"])
        self.assertEqual({p: s[1] for p,s in before.items()}, {p: s[1] for p,s in snapshot(self.root).items()})

    def test_reject_database_redirect_and_unrelated_file(self):
        path = self.root / "control.sqlite3"
        other = path.with_name("foreign.sqlite3")
        path.rename(other)
        path.symlink_to(other)
        with self.assertRaises(RuntimeError):
            self.write("tasks.submit", SUBMIT)
        path.unlink()
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE foreign_data(id TEXT)")
        db.close()
        before = snapshot(self.root)
        with self.assertRaises(ValueError):
            service.initialize_control(self.root)
        self.assertEqual(before, snapshot(self.root))


class PortalBoundary(Isolated):
    def test_fresh_isolated_boot_never_imports_live_storage(self):
        serve.initialize(self.root)
        program = """
import sys
from unittest.mock import patch
from domains.control import storage
from pathlib import Path
import serve
with patch.object(storage, "verify_storage", side_effect=AssertionError("live path")):
    factory, reader = serve.application(Path(sys.argv[1]), False)
    assert reader.latest() == []
    assert 'domains.t7_storage' not in sys.modules
"""
        child = subprocess.run([sys.executable, "-B", "-c", program, str(self.root)], timeout=30,
                               text=True, capture_output=True, cwd=serve.ROOT)
        self.assertEqual(child.returncode, 0, child.stderr)

    def test_reject_scheduler_state_before_any_work_or_error_log(self):
        with patch.object(close_scheduler, "write_status") as log:
            for state, isolated in ((storage.STATE, True), (self.root, False)):
                with self.assertRaises(ValueError):
                    close_scheduler.check_due(state, lambda: self.fail("clock should not be used"), isolated)
            log.assert_not_called()

    def test_separate_init_and_read_only_refresh(self):
        with self.assertRaises(RuntimeError):
            serve.application(self.root, False)
        self.assertFalse(list(self.root.iterdir()))
        serve.main(["--initialize", "--state-dir", str(self.root)])
        serve.initialize(self.root)
        before = snapshot(self.root)
        self.assertNotIn("research-integrations/.owner.lock", before)
        connect, popen = socket.socket.connect, subprocess.Popen
        effects = []
        def local_only(sock, address):
            if not isinstance(address, tuple) or address[0] != "127.0.0.1":
                effects.append("external connection")
                raise AssertionError("external connection")
            return connect(sock, address)
        def check_command(argv, *args, **kwargs):
            if argv[:3] != ["/usr/sbin/diskutil", "info", "-plist"]:
                effects.append("unexpected process")
                raise AssertionError("unexpected process")
            return popen(argv, *args, **kwargs)
        with patch.object(socket.socket, "connect", local_only), patch.object(subprocess, "Popen", check_command), \
                patch.object(store, "Jobs", side_effect=AssertionError("must not start jobs")), \
                patch.object(close_scheduler, "main", side_effect=AssertionError("scheduler")), \
                loopback(self.root) as request:
            for _ in range(2):
                for path in ["/apps/web/", "/api/dev-version", "/api/control/overview",
                             "/api/research-tools", "/api/opportunities", "/api/user-config"]:
                    with self.subTest(path=path):
                        code, body = request(path)
                        self.assertEqual(code, 200, body[:220])
                self.assertEqual(json.loads(request("/api/research-tools")[1])["jobs"], [])
                self.assertEqual(request("/api/control/status", "HEAD"), (200, b""))
            for verb in ("POST", "PUT", "DELETE", "PATCH"):
                self.assertEqual(request("/api/research-tools", verb)[0], 405)
            self.assertEqual(request("/apps/web/../../serve.py")[0], 404)
            self.assertEqual(request("/local/policies.sqlite3")[0], 404)
            self.assertEqual(json.loads(request("/api/control/status")[1])["mode"], "read_only")
        self.assertEqual(before, snapshot(self.root))
        self.assertEqual(effects, [])

    def test_explicit_configuration_write_does_not_awaken_queue(self):
        serve.initialize(self.root)
        before = snapshot(self.root)
        with loopback(self.root, writable=True) as request:
            self.assertEqual(request("/api/research-tools", "POST")[0], 403)
            self.assertEqual(json.loads(request("/api/control/status")[1])["research_writes"], False)
        self.assertEqual(before, snapshot(self.root))
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
            serve.main(["--enable-research-jobs", "--state-dir", str(self.root)])

    def test_offline_shell_and_refusal(self):
        absent = self.root / "absent"
        with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("offline")):
            for action in (lambda: serve.initialize(absent), lambda: service.initialize_control(absent),
                           lambda: self.write("tasks.submit", SUBMIT), lambda: store.Jobs(absent)):
                with self.assertRaises(RuntimeError):
                    action()
            with loopback(absent, offline=True) as request:
                self.assertEqual(request("/apps/web/")[0], 200)
                self.assertFalse(json.loads(request("/api/control/status")[1])["state_at_start"])
                self.assertEqual(request("/api/user-config")[0], 503)
                self.assertEqual(request("/api/research-tools", "POST")[0], 405)
        self.assertFalse(absent.exists())

    def test_legacy_launch_and_scheduler_require_separate_opt_in(self):
        with patch.object(sys, "argv", ["dev_server.py"]), patch.object(serve, "main") as preview, \
                patch.object(subprocess, "Popen", side_effect=AssertionError("child process")):
            dev_server.main()
            preview.assert_called_once_with([])
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as err:
                close_scheduler.main([])
            self.assertEqual(err.exception.code, 2)


class JobRecovery(Isolated):
    def setUp(self):
        super().setUp()
        store.initialize_jobs(self.root)
        self.params = {"query": "fixture"}
        self.job_id = "a" * 32
        self.op = "knowledge.search"
        mock = patch.object(store.ThreadPoolExecutor, "submit")
        self.enqueue = mock.start()
        self.addCleanup(mock.stop)

    def _filing(self):
        import os
        from domains.research_integrations import edgar_source, tracking_source

        reader = store.JobReader(self.root)
        folder = reader.root / "work" / self.job_id
        folder.mkdir(parents=True)
        index = dict(accessionNumber=["0001507605-25-000001"], form=["10-K"], filingDate=["2025-03-01"],
                     reportDate=["2024-12-31"], acceptanceDateTime=["2025-03-01T15:00:00Z"],
                     primaryDocument=["example.htm"])
        raw = dict(cik=1507605, name="Fixture", tickers=["MARA"], filings=dict(recent=index))
        facts = {name: {"units": {"USD": [dict(accn=index["accessionNumber"][0], start="2024-01-01",
                  end="2024-12-31", filed="2025-03-01", form="10-K", val=value)]}}
                 for name, value in zip(edgar_source.CASH_FLOW_CONCEPTS, (85, 15), strict=True)}
        stamp = "2026-01-02T10:00:00Z"
        ts = datetime.fromisoformat(stamp).timestamp()
        for name, obj in (("submissions", raw), ("companyfacts", {"cik": 1507605, "facts": {"us-gaap": facts}})):
            path = folder / (name + ".json")
            path.write_text(json.dumps(obj))
            os.utime(path, (ts, ts))
        result, _ = edgar_source.source_result(folder, {})
        native = dict(symbol="MARA", cik="0001507605", sources=result["sources"], automatic_publication=False)
        repo, version, license_id = store.TOOLS["edgartools"]
        upstream = dict(repo=repo, commit=version, license=license_id,
                        license_sha256=tracking_source.LICENSE_DIGESTS["edgartools"])
        receipt = dict(run_id=self.job_id, integration_id="edgartools.filings", consumer="01", received_at=stamp,
                       native_reference=native, scope="local_research_only", effect_on_production="none",
                       upstream=upstream, input_sha256=store.digest({}), output_sha256=store.digest(result))
        return reader, folder, result, receipt

    def _store_filing(self):
        reader, folder, result, receipt = self._filing()
        artifact = dict(result=result, receipt=receipt, receipt_sha256=store.digest(receipt))
        ts = receipt["received_at"]
        with sqlite3.connect(reader.db) as db:
            db.execute("INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?)",
                       (self.job_id, receipt["integration_id"], "{}", "succeeded", ts, ts, ts, None,
                        store.canonical(artifact), store.digest(artifact)))
        db.close()
        self.assertTrue(reader.get(self.job_id)["source_verified"])
        store.Jobs._check_source(reader, "vibe.cashflow", store.canonical(dict(source_job_id=self.job_id)))
        return reader, folder

    def test_missing_filing_keeps_receipt_without_reuse(self):
        reader, folder = self._store_filing()
        original = folder / "submissions.json"
        saved = original.rename(folder / "saved")
        detail = reader.get(self.job_id)
        self.assertEqual(detail["artifact"]["result"]["symbol"], "MARA")
        self.assertFalse(detail["source_verified"])
        self.assertFalse(reader.latest()[0]["source_verified"])
        saved.rename(original)
        self.assertTrue(store.JobReader(self.root).get(self.job_id)["source_verified"])

    def test_replaced_filing_denied_before_queue(self):
        reader, folder = self._store_filing()
        path = folder / "companyfacts.json"
        path.write_bytes(path.read_bytes() + b" ")
        with self.assertRaisesRegex(PolicyError, "INTEGRATION_SOURCE_UNVERIFIED"):
            store.Jobs._check_source(reader, "vibe.cashflow", store.canonical(dict(source_job_id=self.job_id)))
        self.enqueue.assert_not_called()

    def test_redirected_filing_denied_on_worker_read(self):
        from domains.research_integrations import tracking_source

        reader, folder = self._store_filing()
        path = folder / "companyfacts.json"
        saved = path.rename(folder / "copy")
        path.symlink_to(saved)
        with self.assertRaisesRegex(ValueError, "TRACKING_SOURCE_BINDING_MISMATCH"):
            tracking_source.read_source(reader.root, self.job_id, operations={"edgartools.filings"})

    def _derived(self, operation, params, result, root):
        from domains.research_integrations import accept, tracking_source

        tool = operation.split(".")[0]
        repo, version, license_id = store.TOOLS[tool]
        upstream = dict(repo=repo, commit=version, license=license_id,
                        license_sha256=tracking_source.LICENSE_DIGESTS[tool])
        payload = dict(operation=operation, consumer=store.OPERATIONS[operation][0], upstream=upstream, result=result)
        artifact = accept.receive("b" * 32, operation, params, payload, jobs_root=root)
        stamp = artifact["receipt"]["received_at"]
        detail = dict(id="b" * 32, operation=operation, params=params, status="succeeded", error=None,
                      created_at=stamp, started_at=stamp, ended_at=stamp, artifact=artifact,
                      artifact_sha256=store.digest(artifact))
        accept.check_display_receipt(detail, root)
        return detail

    def _cashflow(self):
        from domains.research_integrations.cashflow_source import scenario_inputs

        reader, folder = self._store_filing()
        params = dict(source_job_id=self.job_id, growth_pct="0", discount_pct="0")
        result = dict(scenario_inputs(reader.root, params), scope="research_cash_flow_scenario",
                      execution_eligible=False, upstream_call="fundmath.npv", present_value_usd="350")
        return reader.root, folder, self._derived("vibe.cashflow", params, result, reader.root)

    def test_cashflow_display_rechecks_filing_and_recovers(self):
        from domains.research_integrations.accept import check_display_receipt

        root, folder, detail = self._cashflow()
        raw = folder / "companyfacts.json"
        saved = raw.rename(folder / "held")
        with self.assertRaises(ValueError):
            check_display_receipt(detail, root)
        saved.rename(raw)
        check_display_receipt(detail, root)

    def test_cashflow_display_rejects_resealed_reference(self):
        from domains.research_integrations.accept import check_display_receipt

        root, _, detail = self._cashflow()
        item = detail["artifact"]
        item["receipt"]["native_reference"]["source_receipt_sha256"] = "0" * 64
        item["receipt_sha256"] = store.digest(item["receipt"])
        detail["artifact_sha256"] = store.digest(item)
        with self.assertRaises(ValueError):
            check_display_receipt(detail, root)

    def test_archive_receipt_requires_stored_evidence(self):
        from domains.research_integrations import accept, tracking_source

        repo, version, license_id = store.TOOLS["mlflow"]
        upstream = dict(repo=repo, commit=version, license=license_id,
                        license_sha256=tracking_source.LICENSE_DIGESTS["mlflow"])
        result = dict(source_job_id=self.job_id, source_operation="quantstats.replay", source_artifact_sha256="1"*64,
                      source_receipt_sha256="2"*64, readback_verified=True, run_status="FINISHED",
                      mlflow_run_id="c"*32, artifact_path="accepted-artifact.json", experiment_id="1")
        payload = dict(operation="mlflow.archive", consumer="08", upstream=upstream, result=result)
        source = ("quantstats.replay", "1"*64, dict(receipt_sha256="2"*64))
        with patch.object(accept, "read_source", return_value=source), self.assertRaises(ValueError):
            accept.receive("b"*32, "mlflow.archive", {"source_job_id": self.job_id}, payload,
                           jobs_root=store.JobReader(self.root).root)

    def test_reuse_requires_matching_receipt_and_job(self):
        reader, _, result, receipt = self._filing()
        stamp, op, upstream = receipt["received_at"], receipt["integration_id"], receipt["upstream"]

        def verify(row, **fields):
            bound = dict(receipt, **fields)
            artifact = dict(result=result, receipt=bound, receipt_sha256=store.digest(bound))
            saved = dict(row, artifact=store.canonical(artifact), artifact_sha256=store.digest(artifact))
            return reader.row(saved)["source_verified"]

        job = dict(id=self.job_id, operation=op, params="{}", status="succeeded", error=None,
                   created_at=stamp, started_at=stamp, ended_at=stamp)
        self.assertTrue(verify(job, received_at="2026-01-02T11:00:00+01:00"))
        for field in upstream:
            with self.subTest(field=field):
                self.assertFalse(verify(job, upstream=dict(upstream, **{field: "different"})))
        self.assertFalse(verify(job, received_at="2026-01-02T10:00:00.000001Z"))
        self.assertFalse(verify(job, received_at=stamp[:-1]))
        self.assertFalse(verify(dict(job, started_at=None)))
        self.assertFalse(verify(dict(job, status="failed")))

    def test_recovery_preserves_identity_and_never_redispatches_unknown_work(self):
        writer = store.Jobs(self.root)
        second = "b" * 32
        try:
            first = writer.submit(self.op, self.params, self.job_id)
            self.assertEqual(first, writer.submit(self.op, self.params, self.job_id))
            self.assertEqual(self.enqueue.call_count, 1)
            with self.assertRaises(PolicyError):
                writer.submit(self.op, {"query":"changed"}, self.job_id)
            writer.submit(self.op, self.params, second)
            with writer.connection() as db:
                db.execute("UPDATE jobs SET status='running', started_at='start' WHERE id=?", (second,))
            with self.assertRaises(BlockingIOError):
                store.Jobs(self.root)
        finally:
            writer.close()
        reader = store.JobReader(self.root)
        self.assertEqual(reader.get(self.job_id)["status"], "not_started")
        self.assertEqual(reader.get(second)["status"], "interrupted")
        reopened = store.Jobs(self.root)
        try:
            self.assertEqual(self.enqueue.call_count, 2)
            with self.assertRaises(PolicyError):
                reopened.resume_queued(second)
            self.assertEqual(reopened.resume_queued(self.job_id)["params"], self.params)
            self.assertEqual(self.enqueue.call_count, 3)
            with self.assertRaises(PolicyError):
                reopened.resume_queued(self.job_id)
        finally:
            reopened.close()

    def test_portal_client_distinguishes_cancellation_before_and_after_launch(self):
        serve.initialize(self.root)
        spec = spec_from_file_location("portal_client", storage.PROJECT / "tools/v12_research_integrations/verify_portal.py")
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        with loopback(self.root, writable=True, research=True) as request:
            client = module.LocalPortal(request.base)
            self.assertEqual(module.verify_cancellation(client)["status"], "cancelled")
            original = client.submit

            def claimed(operation):
                job = original(operation)
                with sqlite3.connect(store.JobReader(self.root).db) as db:
                    db.execute("UPDATE jobs SET status='running',started_at='fixture' WHERE id=?", (job["id"],))
                db.close()
                return job

            with patch.object(client, "submit", side_effect=claimed):
                self.assertEqual(module.verify_cancellation(client)["status"], "interrupted")

    def test_http_controls_and_no_new_id_on_recovery(self):
        serve.initialize(self.root)
        spec = spec_from_file_location("portal_client", storage.PROJECT / "tools/v12_research_integrations/verify_portal.py")
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        with loopback(self.root, writable=True, research=True) as request:
            client = module.LocalPortal(request.base)
            bad = dict(action="submit", operation=self.op, params=self.params)
            self.assertEqual(client.call(bad, expected=400)["error"], "INVALID_INTEGRATION_REQUEST")
            self.assertEqual(client.call(bad, expected=403, token="REDACTED")["error"], "INVALID_CSRF")
            self.assertEqual(client.submit(self.op, self.params, self.job_id)["id"], self.job_id)
            self.assertEqual(client.submit(self.op, self.params, self.job_id)["id"], self.job_id)
            self.assertEqual(self.enqueue.call_count, 1)
        with loopback(self.root, writable=True, research=True) as request:
            client = module.LocalPortal(request.base)
            page = client.request(module.PAGE + "?section=tasks&job=" + self.job_id)[1].decode()
            self.assertIn('value="resume_queued"', page)
            self.assertNotIn("重新运行", page)
            recovered = client.call(dict(action="resume_queued", job=self.job_id))
            self.assertEqual(recovered["id"], self.job_id)
            self.assertEqual(len(client.call()["jobs"]), 1)
        reader = store.JobReader(self.root)
        with sqlite3.connect(reader.db) as db:
            db.execute("UPDATE jobs SET status='running',started_at='fixture' WHERE id=?", (self.job_id,))
        db.close()
        with loopback(self.root, writable=True, research=True) as request:
            client = module.LocalPortal(request.base)
            page = client.request(module.PAGE + "?section=tasks&job=" + self.job_id)[1].decode()
            self.assertIn("结果未明时不可重试", page)
            self.assertNotIn("重新运行", page)
            self.assertEqual(client.call(dict(action="resume_queued", job=self.job_id), expected=409)["error"],
                             "NOT_SAFE_TO_RESUME")
        self.assertEqual(self.enqueue.call_count, 2)

    def test_crash_restart_and_changed_params(self):
        reader = store.JobReader(self.root)
        with sqlite3.connect(reader.db) as db:
            db.execute("INSERT INTO jobs(id,operation,params,status,created_at) VALUES(?,?,?,'queued','fixture')",
                       (self.job_id, self.op, store.canonical(self.params)))
        db.close()
        before = snapshot(self.root)
        self.assertEqual(reader.get(self.job_id)["status"], "queued")
        self.assertEqual(before, snapshot(self.root))
        jobs = store.Jobs(self.root)
        try:
            self.assertEqual(jobs.get(self.job_id)["status"], "not_started")
            with self.assertRaises(PolicyError):
                jobs.resume_queued(self.job_id)
            other = "b" * 32
            jobs.submit(self.op, self.params, other)
            with jobs.connection() as db:
                db.execute("UPDATE jobs SET status='not_started',params='{}' WHERE id=?", (other,))
            with self.assertRaises(PolicyError):
                jobs.resume_queued(other)
            self.assertEqual(self.enqueue.call_count, 1)
        finally:
            jobs.close()
