"""Exercise the actual CLI boundaries without a managed service or a live store."""
from contextlib import ExitStack, closing, redirect_stderr, redirect_stdout
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
from io import StringIO
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import Mock, patch

import dev_server
import serve
from domains.control import storage
from domains.control import __main__ as control_cli
from domains.data_support import close_scheduler
from domains.research_integrations import store


class BootGuards(unittest.TestCase):
    def archive_fixture(self):
        root = Path(self.enterContext(TemporaryDirectory(dir=storage.guard.ROOT / ".临时计算")))
        project, mirror = root / "project", root / "mirror"
        project.mkdir()
        mirror.mkdir()
        self.enterContext(patch.object(storage, "PROJECT", project))
        self.enterContext(patch.object(storage.guard, "ROOT", mirror))
        return project, mirror

    def test_archive_exact_project_and_mirror(self):
        project, mirror = self.archive_fixture()
        (project / "local").write_bytes(b"local")
        self.assertEqual(storage.read_project_file("local", "bad"), b"local")
        (mirror / "old").mkdir()
        (project / "old").symlink_to(mirror / "old")
        (mirror / "old" / "case").write_bytes(b"sealed")
        for path in ("old/case", project / "old" / "case"):
            self.assertEqual(storage.read_project_file(path, "bad"), b"sealed")

    def test_archive_rejects_redirects_and_unavailable_volume(self):
        project, mirror = self.archive_fixture()
        (mirror / "case").write_bytes(b"sealed")
        (project / "case").symlink_to(mirror / "case")
        (project / "alias").symlink_to(mirror / "case")
        (project / "other").symlink_to(project / "case")
        for path in ("alias", "other", "../mirror/case", mirror / "case", "x/../case"):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "invalid path"):
                storage.read_project_file(path, "invalid path")
        with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("offline")):
            with self.assertRaisesRegex(RuntimeError, "offline"):
                storage.read_project_file("case", "bad")
        (mirror / "case").unlink()
        with self.assertRaises(FileNotFoundError):
            storage.read_project_file("case", "bad")

    def test_replay_reads_original_and_verified_t7_only(self):
        from hashlib import sha256
        from domains.opportunities import replay_intake
        project, mirror = self.archive_fixture()
        raw = b'{"trial":true}'
        ref = dict(path="card.json", sha256=sha256(raw).hexdigest())
        local = project / ref["path"]
        local.write_bytes(raw)
        self.assertEqual(replay_intake.artifact(ref), {"trial": True})
        remote = mirror / ref["path"]
        local.rename(remote)
        local.symlink_to(remote)
        self.assertEqual(replay_intake.artifact(ref), {"trial": True})
        remote.write_bytes(b'{"trial":false}')
        with self.assertRaisesRegex(ValueError, "SOURCE_FILE_HASH_MISMATCH"):
            replay_intake.artifact(ref)

    def test_replay_rejects_misplaced_or_unavailable_source(self):
        from hashlib import sha256
        from domains.opportunities import replay_intake
        project, mirror = self.archive_fixture()
        raw = b'{"ok":true}'
        ref = dict(path="case", sha256=sha256(raw).hexdigest())
        (mirror / "case").write_bytes(raw)
        for name in ("case", "other"):
            (project / name).symlink_to(mirror / "case")
        for name in ("other", "../mirror/case", str(project / "case"), str(mirror / "case")):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "SOURCE_OUTSIDE_PROJECT"):
                replay_intake.artifact(dict(ref, path=name))
        with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("offline")):
            with self.assertRaisesRegex(RuntimeError, "offline"):
                replay_intake.artifact(ref)

    def test_opportunity_empty_cutoff_never_means_latest(self):
        from domains.opportunities import store as opportunities
        with TemporaryDirectory(dir=storage.guard.ROOT / ".临时计算") as folder:
            db = Path(folder) / "opportunities.sqlite3"
            with closing(sqlite3.connect(db)) as conn:
                conn.executescript(opportunities.SCHEMA)
            for field in ("as_of", "known_as_of"):
                for bad in ("", False, 0):
                    with self.subTest(field=field, value=bad), self.assertRaisesRegex(ValueError, "UTC_TIMESTAMP_REQUIRED"):
                        opportunities.read_opportunities(db, scope="historical", **{field: bad})

    def test_opportunity_omitted_and_supplied_times(self):
        from domains.opportunities import store as opportunities
        clock = "2026-01-02T13:00:00.000000Z"
        older = "2026-01-01T13:00:00.000000Z"
        with TemporaryDirectory(dir=storage.guard.ROOT / ".临时计算") as folder:
            db = Path(folder) / "opportunities.sqlite3"
            with closing(sqlite3.connect(db)) as conn:
                conn.executescript(opportunities.SCHEMA)
            with patch.object(opportunities, "now", return_value=clock):
                for decision, received in ((None, None), (older, None), (None, older), (older, older)):
                    result = opportunities.read_opportunities(db, scope="historical",
                                                              as_of=decision, known_as_of=received)
                    self.assertEqual(result["evidence_as_of"], clock if decision is None else older)
                    self.assertEqual(result["portal_known_as_of"], clock if received is None else received)
                    self.assertEqual(result["items"], [])

    def policy_history(self):
        from datetime import datetime, timedelta, timezone
        from domains.user_config import store as policies
        folder = Path(self.enterContext(TemporaryDirectory(dir=storage.guard.ROOT / ".临时计算")))
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        clock = iter(start + timedelta(seconds=i) for i in range(20))
        store = policies.SimulationPolicies(folder / "policies.sqlite3", lambda: next(clock))
        store.initialize()
        settings = dict(budget="1000", currency="USD", risk_preference="test", max_order_qty="1",
                        max_positions=1, max_position_pct="10", max_gross_exposure_pct="30",
                        max_drawdown_pct="2", limit_action="block_new", drawdown_action="pause_and_review")
        draft = store.mutate("draft", "value", "", "local_api", settings=settings)
        active = store.mutate("activate", "value", draft["config_id"], "local_api", confirmed=True,
                              draft_id=draft["config_id"], draft_hash=policies.document(draft)[1])
        return store, draft, active

    def test_policy_time_explicit_empty_is_not_now(self):
        from domains.user_config.store import PolicyError
        store, draft, active = self.policy_history()
        self.assertEqual(store.state("value")["effective"], active)
        self.assertIsNone(store.state("value", draft["saved_at"])["effective"])
        with self.assertRaisesRegex(PolicyError, "INVALID_TIME"):
            store.state("value", "")

    def test_policy_activation_requires_its_exact_draft_on_read(self):
        from domains.user_config.store import document
        store, draft, active = self.policy_history()
        with store.transaction(write=True) as db:
            db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind='config' AND id=?",
                       (*document(dict(active, budget="9000")), active["config_id"]))
        with self.assertRaisesRegex(ValueError, "POLICY_HISTORY_INVALID"):
            store.state("value")
        with self.assertRaisesRegex(ValueError, "POLICY_HISTORY_INVALID"):
            store.mutate("draft", "value", active["config_id"], "local_api", settings={})

    def test_policy_withdrawal_requires_predecessor_on_read(self):
        from domains.user_config.store import document
        store, draft, active = self.policy_history()
        withdrawal = store.mutate("withdraw", "value", active["config_id"], "html_form",
                                  active_id=active["config_id"], confirmed=True)
        self.assertEqual(store.state("value")["effective_status"], "withdrawn")
        self.assertEqual(store.state("value", active["saved_at"])["effective"], active)
        with store.transaction(write=True) as db:
            db.execute("UPDATE portal_records SET body=?,digest=? WHERE kind='config' AND id=?",
                       (*document(dict(withdrawal, supersedes=draft["config_id"])), withdrawal["config_id"]))
        with self.assertRaisesRegex(ValueError, "POLICY_HISTORY_INVALID"):
            store.state("value")

    def policy_receipt(self):
        from domains.research_integrations import accept, tracking_source
        store, draft, active = self.policy_history()
        root = store.path.parent / "research-integrations"
        root.mkdir()
        self.enterContext(patch.object(tracking_source, "matches_upstream", return_value=True))
        self.enterContext(patch.object(accept, "matches_upstream", return_value=True))
        params = dict(strategy="value", source_config_id=active["config_id"])
        ref = accept.native_reference("01", "pandera.policy", params, root)
        result = dict(policy=ref["policy"], findings=[], validation_status="accepted",
                      configuration_changed=False, rows_checked=1)
        payload = dict(operation="pandera.policy", consumer="01", upstream={}, result=result)
        job = dict(operation="pandera.policy", params=params, status="succeeded", id="a"*32,
                   error=None, created_at=active["saved_at"], started_at=active["saved_at"])
        with patch.object(accept, "now", return_value=active["saved_at"]):
            artifact = accept.receive(job["id"], job["operation"], params, payload, jobs_root=root)
        job.update(artifact=artifact, artifact_sha256=accept.digest(artifact), ended_at=active["saved_at"])
        accept.check_display_receipt(job, root)
        return accept, job, root, store.path

    def test_policy_display_requires_saved_source(self):
        accept, job, root, path = self.policy_receipt()
        offline = path.rename(path.with_suffix(".offline"))
        with self.assertRaises(ValueError):
            accept.check_display_receipt(job, root)
        offline.rename(path)
        accept.check_display_receipt(job, root)

    def test_policy_display_checks_time_and_native_reference(self):
        accept, job, root, path = self.policy_receipt()
        job["created_at"] = "2025-12-31T23:59:00Z"
        with self.assertRaises(ValueError):
            accept.check_display_receipt(job, root)
        job["created_at"] = job["started_at"]
        artifact = job["artifact"]
        artifact["receipt"]["native_reference"]["formal_nav_effect"] = "changed"
        artifact["receipt_sha256"] = accept.digest(artifact["receipt"])
        job["artifact_sha256"] = accept.digest(artifact)
        with self.assertRaises(ValueError):
            accept.check_display_receipt(job, root)

    def test_policy_receive_requires_exact_checked_row(self):
        from copy import deepcopy
        accept, job, root, path = self.policy_receipt()
        for changes in (dict(rows_checked=True), dict(rows_checked=0), dict(rows_checked=2),
                        dict(configuration_changed=0), dict(validation_status="rejected")):
            result = dict(deepcopy(job["artifact"]["result"]), **changes)
            payload = dict(operation=job["operation"], consumer="01", upstream={}, result=result)
            with self.assertRaisesRegex(ValueError, "PANDERA_POLICY_READBACK_MISMATCH"):
                accept.receive(job["id"], job["operation"], job["params"], payload, jobs_root=root)

    def test_quote_reader_bound_to_registered_database(self):
        project, mirror = self.archive_fixture()
        state = mirror / "portal"
        folder = state / "data_support"
        folder.mkdir(parents=True)
        entry = project / "entry"
        entry.symlink_to(state)
        db = folder / "quote_batches.sqlite3"
        sqlite3.connect(db).close()
        with patch.object(storage, "ENTRY", entry), patch.object(storage, "STATE", state):
            self.assertEqual(storage.quote_database_for_read(folder), db)
            for other in (state, entry / "data_support", folder / ".." / "data_support"):
                with self.assertRaises(ValueError):
                    storage.quote_database_for_read(other)
            journal = db.with_name(db.name + "-journal")
            journal.touch()
            with self.assertRaises(RuntimeError):
                storage.quote_database_for_read(folder)
            journal.unlink()
            db.rename(folder / "other.sqlite3")
            db.symlink_to(folder / "other.sqlite3")
            with self.assertRaises(RuntimeError):
                storage.quote_database_for_read(folder)

    def test_abbreviations_cannot_grant_authority(self):
        with patch.object(serve, "initialize") as initialize, patch.object(serve, "application") as app, \
                patch.object(serve, "ThreadingHTTPServer") as server, redirect_stderr(StringIO()):
            app.return_value = (serve.OfflineApplication, None)
            for flags in (["--init"], ["--enable-w"], ["--enable-writes", "--enable-research"]):
                with self.subTest(flags=flags):
                    with self.assertRaises(SystemExit) as rejected:
                        serve.main(flags + ["--state-dir", str(serve.ROOT.parent), "--port", "0"])
                    self.assertEqual(rejected.exception.code, 2)
            initialize.assert_not_called()
            app.assert_not_called()
            server.assert_not_called()

    def test_status_distinguishes_disconnect_from_startup(self):
        handler = serve.AccessBoundary()
        handler.path = "/api/control/status"
        handler.ready = True
        handler.send_json = Mock()
        handler.check_stores = Mock(side_effect=RuntimeError("offline"))
        handler.do_GET()
        code, status = handler.send_json.call_args.args
        self.assertEqual(code, 200)
        self.assertIs(status["state_at_start"], True)
        self.assertIs(status.get("state_available"), False)

    def test_bad_scheduler_target_never_registered(self):
        scheduler = Mock()
        with patch.object(storage, "verify_storage") as live, patch.object(storage, "verify_state") as check:
            for target, isolated in ((storage.STATE, True), (storage.STATE, "yes"), (Path("fixture"), False)):
                with self.subTest(isolated=isolated), self.assertRaises(ValueError):
                    close_scheduler.install(scheduler, target, first_check=None, isolated=isolated)
            scheduler.add_job.assert_not_called()
            live.assert_not_called()
            check.assert_not_called()

    def test_scheduler_needs_full_opt_in_and_cannot_log_to_registered_state(self):
        with patch.object(close_scheduler, "_target", side_effect=AssertionError("scheduler started")), \
                redirect_stderr(StringIO()), self.assertRaises(SystemExit) as rejected:
            close_scheduler.main(["--enable-s"])
        self.assertEqual(rejected.exception.code, 2)
        with patch.object(storage, "verify_storage", side_effect=AssertionError("live state")), \
                patch.object(close_scheduler.tempfile, "NamedTemporaryFile") as create:
            with self.assertRaises(ValueError):
                close_scheduler.write_status(storage.STATE, {}, isolated=True)
            create.assert_not_called()

    def test_disconnect_blocks_even_an_explicit_write_handler(self):
        handler = serve.AccessBoundary()
        handler.path = "/api/user-config"
        handler.ready = handler.writable = True
        handler.send_json = Mock()
        handler.check_stores = Mock(side_effect=RuntimeError("offline"))
        handler.do_POST()
        handler.send_json.assert_called_once_with(503, {"error": "STATE_UNAVAILABLE"})


def snapshot(root):
    return {p.relative_to(root): (p.stat().st_mtime_ns, p.read_bytes() if p.is_file() else None)
            for p in (root, *root.rglob("*"))}


class IsolatedBoot(unittest.TestCase):
    def setUp(self):
        temp = storage.guard.ROOT / ".临时计算"
        storage.guard.require_external_output(temp)
        self.assertEqual(temp.resolve(strict=True), temp)
        directory = self.enterContext(TemporaryDirectory(prefix="boot-", dir=temp))
        self.state = storage.verify_state(Path(directory))
        self.enterContext(patch.object(storage, "verify_storage", side_effect=AssertionError("live storage")))
        self.enterContext(patch.object(store, "LOCAL", self.state))
        self.errors = self.enterContext(redirect_stderr(StringIO()))
        self.enterContext(redirect_stdout(StringIO()))

    def boot(self, inspect, *, dev=False, offline=False):
        state = self.state
        seen = []
        connect = socket.socket.connect
        database = sqlite3.connect
        violations = []

        def reject(*args, **kwargs):
            violations.append("unexpected write, process or connection")
            raise AssertionError(violations[-1])

        def local(sock, address):
            if not seen or address != seen[0]:
                reject()
            return connect(sock, address)

        def reader(address, *args, **kwargs):
            if not kwargs.get("uri") or address not in allowed_reads:
                reject()
            return database(address, *args, **kwargs)

        def volume(path):
            if path != state:
                reject()
            if offline:
                raise RuntimeError("offline")
            return storage.guard.ROOT

        errors = self.errors

        class Ephemeral(ThreadingHTTPServer):
            def __init__(self, address, handler):
                if address != ("127.0.0.1", 8765 if dev else 0):
                    reject()
                super().__init__(("127.0.0.1", 0), handler)
                seen.append(self.server_address)

            def serve_forever(self):
                def request(path, method="GET"):
                    conn = HTTPConnection(*self.server_address, timeout=5)
                    try:
                        conn.request(method, path)
                        try:
                            response = conn.getresponse()
                        except ConnectionError as exc:
                            raise AssertionError((path, errors.getvalue()[-1600:])) from exc
                        return response.status, response.read()
                    finally:
                        conn.close()

                thread = Thread(target=super().serve_forever, args=(0.01,))
                thread.start()
                try:
                    inspect(request)
                finally:
                    self.shutdown()
                    thread.join()

        allowed_reads = {(state / name).as_uri() + "?mode=ro" for name in
                         ("policies.sqlite3", "opportunities.sqlite3", "research-integrations/jobs.sqlite3",
                          "control.sqlite3")}
        before = snapshot(state)
        with ExitStack() as stack:
            for module, name in ((serve, "initialize"), (dev_server, "verify_storage"),
                                 (store, "Jobs"), (subprocess, "Popen"),
                                 (close_scheduler, "install"), (close_scheduler, "main"),
                                 (close_scheduler, "write_status"), (Path, "mkdir"), (os, "replace")):
                stack.enter_context(patch.object(module, name, reject))
            stack.enter_context(patch.object(socket.socket, "connect", local))
            stack.enter_context(patch.object(sqlite3, "connect", reader))
            stack.enter_context(patch.object(storage.guard, "require_external_output", volume))
            stack.enter_context(patch.object(serve, "ThreadingHTTPServer", Ephemeral))
            if dev:
                stack.enter_context(patch.object(serve, "LOCAL_STATE", state))
                stack.enter_context(patch.object(sys, "argv", ["dev_server.py"]))
                dev_server.main()
            else:
                serve.main(["--port", "0", "--state-dir", str(state)])
        self.assertEqual(len(seen), 1)
        self.assertFalse(violations)
        self.assertEqual(snapshot(state), before)

    def test_invalid_store_does_not_advertise_readiness(self):
        serve.initialize(self.state)
        factory, _ = serve.application(self.state, False)
        handler = object.__new__(factory.func)
        handler.state_dir = self.state
        handler.send_json = lambda status, body: (status, body)
        for name, sql in (
            ("control.sqlite3", "PRAGMA user_version=999"),
            ("control.sqlite3", "PRAGMA application_id=0"),
            ("control.sqlite3", "DROP TABLE control_authority_event"),
            ("control.sqlite3", "DROP INDEX control_task_one_pending_action"),
            ("control.sqlite3", "ALTER TABLE control_tasks RENAME COLUMN lease_until TO missing"),
            ("research-integrations/jobs.sqlite3", "DROP TABLE job_bindings"),
            ("research-integrations/jobs.sqlite3", "ALTER TABLE job_bindings RENAME COLUMN input_sha256 TO missing"),
            ("opportunities.sqlite3", "DROP TABLE opportunity_version"),
            ("policies.sqlite3", "UPDATE portal_records SET digest='bad' WHERE kind='namespace'"),
        ):
            with self.subTest(change=sql):
                path = self.state / name
                original = path.read_bytes()
                try:
                    with closing(sqlite3.connect(path)) as db:
                        db.execute(sql)
                        db.commit()
                    damaged = snapshot(self.state)
                    handler.path = "/api/control/status"
                    code, status = handler.do_GET()
                    self.assertEqual(code, 200)
                    self.assertTrue(status["state_at_start"])
                    self.assertFalse(status["state_available"])
                    handler.path = "/api/control/overview"
                    self.assertEqual(handler.do_GET(), (503, {"error": "STATE_UNAVAILABLE"}))
                    with self.assertRaises((ValueError, RuntimeError, sqlite3.Error)):
                        serve.application(self.state, False)
                    self.assertEqual(snapshot(self.state), damaged)
                finally:
                    path.write_bytes(original)
                handler.path = "/api/control/status"
                self.assertTrue(handler.do_GET()[1]["state_available"])

    def test_invalid_store_rejected_before_queue_start(self):
        serve.initialize(self.state)
        path = self.state / "research-integrations/jobs.sqlite3"
        with closing(sqlite3.connect(path)) as db:
            db.execute("DROP TABLE job_bindings")
        before = snapshot(self.state)
        with patch.object(store, "Jobs") as queue:
            with self.assertRaises((ValueError, RuntimeError, sqlite3.Error)):
                serve.application(self.state, True, True)
            queue.assert_not_called()
        self.assertEqual(snapshot(self.state), before)

    def test_control_cli_rejects_incomplete_schema_without_recording(self):
        serve.initialize(self.state)
        path = self.state / "control.sqlite3"
        payload = dict(task_id="fixture-check", input_sha256="1" * 64, config_version="v1",
                       category="research", scope="synthetic_only", input_refs=["sample"],
                       goal="Verify a fixture", business_key="event-1")
        args = ["--state-dir", str(self.state)]
        for sql in ("DROP TABLE control_authority_event",
                    "ALTER TABLE control_tasks RENAME COLUMN lease_until TO missing",
                    "DROP INDEX control_task_one_pending_action"):
            with self.subTest(change=sql):
                original = path.read_bytes()
                try:
                    with closing(sqlite3.connect(path)) as db:
                        db.execute(sql)
                    before = snapshot(self.state)
                    for command in ([], ["tasks.submit", "--write"]):
                        with self.subTest(command=command), patch.object(sys, "stdin", StringIO(json.dumps(payload))):
                            with self.assertRaises(SystemExit) as rejected:
                                control_cli.main(args + command)
                            self.assertEqual(rejected.exception.code, 2)
                    after = snapshot(self.state)
                    changed = [str(p) for p in before.keys() | after.keys() if before.get(p) != after.get(p)]
                    self.assertEqual(changed, [])
                finally:
                    path.write_bytes(original)
                control_cli.main(args)

    def test_control_overview_is_independent_of_other_stores(self):
        serve.initialize(self.state)
        (self.state / "opportunities.sqlite3").unlink()
        before = snapshot(self.state)
        with self.assertRaises(RuntimeError):
            serve.application(self.state, False)
        with redirect_stdout(StringIO()) as result:
            control_cli.main(["--state-dir", str(self.state)])
        self.assertTrue(json.loads(result.getvalue())["initialized"])
        self.assertEqual(before, snapshot(self.state))

    def test_real_cli_and_default_dev_refresh(self):
        serve.main(["--initialize", "--state-dir", str(self.state)])

        def inspect(request):
            for _ in range(2):
                for path in ("/apps/web/", "/api/dev-version", "/api/control/overview",
                             "/api/user-config", "/api/opportunities", "/api/research-tools"):
                    code, body = request(path)
                    self.assertEqual(code, 200, (path, body[:160]))
                for path in ("/api/workspace-snapshot", "/api/user-config/paper-readiness?strategy=value",
                             "/api/iex-technical-trial", "/apps/web/research-close-local-inbox"):
                    self.assertEqual(request(path)[0], 503, path)
                code, script = request("/apps/web/app.js")
                self.assertEqual(code, 200)
                self.assertIn(b"investment-os-preview.json", script)
                self.assertEqual(request("/api/control/status", "HEAD"), (200, b""))
                status = json.loads(request("/api/control/status")[1])
                self.assertEqual(status["mode"], "read_only")
                self.assertFalse(status["scheduler"] or status["research_writes"])
                self.assertTrue(status["state_at_start"])
                self.assertIs(status["state_available"], True)
                for verb in ("POST", "PUT", "PATCH", "DELETE"):
                    self.assertEqual(request("/api/user-config", verb)[0], 405)
                self.assertEqual(request("/api/research-tools", "POST")[0], 405)
            with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("lost")):
                self.assertEqual(request("/api/control/overview")[0], 503)
                self.assertEqual(request("/api/user-config", "POST")[0], 405)
                status = json.loads(request("/api/control/status")[1])
                self.assertTrue(status["state_at_start"])
                self.assertIs(status.get("state_available"), False)

        for dev in (False, True):
            with self.subTest(dev=dev):
                self.boot(inspect, dev=dev)

    def test_control_cli_default_overview_and_denied_mutation(self):
        with patch.object(control_cli, "STATE", self.state):
            for initialized in (False, True):
                if initialized:
                    serve.initialize(self.state)
                before = snapshot(self.state)
                for _ in range(2):
                    with redirect_stdout(StringIO()) as output:
                        control_cli.main([])
                    self.assertIs(json.loads(output.getvalue())["initialized"], initialized)
                with patch.object(sys, "stdin", StringIO("{}")), patch.object(sqlite3, "connect") as connect, \
                        self.assertRaises(SystemExit) as rejected:
                    control_cli.main(["tasks.submit"])
                self.assertEqual(rejected.exception.code, 2)
                connect.assert_not_called()
                self.assertEqual(snapshot(self.state), before)

    def test_isolated_scheduler_cannot_reach_legacy_adapter(self):
        scheduler = Mock()
        with patch.object(close_scheduler, "write_status") as write, \
                patch.dict(sys.modules, {"domains.historical_performance.managed_close_due": None}):
            with self.assertRaises(ValueError):
                close_scheduler.install(scheduler, self.state, first_check=None, isolated=True)
            scheduler.add_job.assert_not_called()
            write.assert_not_called()
        self.assertEqual(list(self.state.iterdir()), [])

    def test_registered_link_must_not_chain_through_another_alias(self):
        entry = self.state / "entry"
        alias = self.state / "alias"
        alias.symlink_to(self.state, target_is_directory=True)
        entry.symlink_to(alias, target_is_directory=True)
        with patch.object(storage, "ENTRY", entry), patch.object(storage, "STATE", self.state):
            for initializing in (False, True):
                with self.subTest(initializing=initializing), self.assertRaises(RuntimeError):
                    storage.verify_state(self.state, initializing=initializing)

    def test_default_offline_and_missing_store_do_not_initialize(self):
        def inspect(request):
            self.assertEqual(request("/apps/web/")[0], 200)
            self.assertFalse(json.loads(request("/api/control/status")[1])["state_at_start"])
            self.assertEqual(request("/api/control/overview")[0], 503)
            self.assertEqual(request("/api/user-config", "POST")[0], 405)

        self.boot(inspect, dev=True, offline=True)
        self.boot(inspect, dev=True)
        self.assertFalse(list(self.state.iterdir()))
        serve.initialize(self.state)
        (self.state / "control.sqlite3").unlink()
        self.boot(inspect, dev=True)

    def test_offline_write_modes_exit_before_binding_or_creating(self):
        absent = self.state / "absent"
        with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("lost")), \
                patch.object(serve, "ThreadingHTTPServer") as bind, patch.object(sqlite3, "connect") as connect:
            for flag in ("--initialize", "--enable-writes"):
                with self.assertRaises(SystemExit) as rejected:
                    serve.main(["--state-dir", str(absent), flag])
                self.assertEqual(rejected.exception.code, 2)
            bind.assert_not_called()
            connect.assert_not_called()
        self.assertFalse(absent.exists())

    def test_read_only_inputs_reject_redirect_before_boot(self):
        target = self.state / "fixture.sqlite3"
        target.touch()
        alias = self.state / "alias"
        alias.symlink_to(target)
        with patch.object(serve, "application", side_effect=AssertionError("opened state")):
            for flags in (["--history-db", str(alias), "--run-id", "a" * 64],
                          ["--research-close-worker-db", str(alias)],
                          ["--research-close-worker-db", str(target), "--research-close-inbox-db", str(alias)]):
                with self.subTest(flag=flags), self.assertRaises(SystemExit):
                    serve.main(["--state-dir", str(self.state), "--port", "0", *flags])

    def test_orphan_sidecars_and_dangling_links_refused_before_lock(self):
        for name in ("policies.sqlite3-journal", "opportunities.sqlite3-wal", "control.sqlite3-shm",
                     "research-integrations"):
            with self.subTest(name=name):
                path = self.state / name
                if name == "research-integrations":
                    path.symlink_to(self.state / "absent")
                else:
                    path.touch()
                with self.assertRaises(RuntimeError):
                    serve.initialize(self.state)
                self.assertEqual(list(self.state.iterdir()), [path])
                path.unlink()

    def test_creation_refuses_redirects_before_schema_writes(self):
        target = self.state / "other"
        target.touch()
        for name in (".initialize.lock", "research-integrations/jobs.sqlite3", "policies.sqlite3-journal",
                     "control.sqlite3-wal"):
            with self.subTest(name=name):
                path = self.state / name
                path.parent.mkdir(exist_ok=True)
                path.hardlink_to(target)
                try:
                    with patch.object(sqlite3, "connect", side_effect=AssertionError("schema write")), \
                            self.assertRaises(RuntimeError):
                        serve.initialize(self.state)
                finally:
                    path.unlink()
        redirected = self.state / "alias"
        redirected.symlink_to(self.state, target_is_directory=True)
        with self.assertRaises(RuntimeError):
            storage.verify_state(redirected / "new", initializing=True)
        self.assertFalse((self.state / "new").exists())
