"""Read through the actual offline HTTP stack and a temporary control DB."""
import json
import unittest
from urllib.parse import urlencode

import serve
import test_control_boot as boot
from domains.control import service
from domains.control.contracts import digest
from domains.portal.workspace import PAGES
from test_portal_workspace import original, correction, VERIFIED, PUBLISHED


class PortalReadback(unittest.TestCase):
    setUp = boot.IsolatedBoot.setUp
    boot = boot.IsolatedBoot.boot

    def prepare(self, grants):
        serve.main(["--initialize", "--state-dir", str(self.state)])
        row = original()
        self.pin = digest(row)
        self.query = dict(run_id=row["run_id"], account_id=row["account_id"])
        access = dict(self.query, permissions=grants, snapshot_sha256=self.pin,
                      last_verified_at=VERIFIED, effective_at=PUBLISHED, expires_at="2099-01-01T12:00:00Z",
                      status="active", corrections=[correction()])
        for packet in (row, access):
            (self.state / ("portal-" + digest(packet) + ".json")).write_text(json.dumps(packet))
        task = dict(task_id="local-review", category="test", business_key="portal-review",
                    goal="Read only pinned fixtures", scope=row["scope"], input_refs=["ledger"],
                    input_sha256=row["source_ledger_sha256"], config_sha256=row["config_sha256"],
                    config_version=row["config_id"])
        service.dispatch("tasks.submit", task, write=True, state=self.state)
        m = dict(schema_version="1.0.0", run_id=row["run_id"], task_id=task["task_id"], as_of=VERIFIED,
                 scope=row["scope"], component="Portal", source_ref="test", code_version="1.0",
                 sample_window=[row["config"]["effective_at"], row["valuation_at_utc"]],
                 command=["review"], config=dict(version=row["config_id"], digest=row["config_sha256"]),
                 ledger=dict(ledger_id=row["ledger_id"], digest=row["ledger_snapshot_sha256"],
                             event_upper_seq=row["event_upper_seq"]),
                 feedback_ids=[], exit_code=0, evidence_ref="isolated", inputs={"ledger": task["input_sha256"]},
                 environment={"test": "only"}, artifacts={"portal.snapshot": self.pin,
                                                         "portal.access": digest(access)})
        service.dispatch("contracts.record_run", m, write=True, state=self.state)

    def path(self, **kwargs):
        return "/api/workspace?" + urlencode({**self.query, **kwargs})

    def check_response_change(self, change, *, export=False, expected=403):
        from email.message import Message
        from types import SimpleNamespace
        from unittest.mock import patch
        from urllib.parse import urlsplit
        import test_acceptance_host as fixture
        from domains.portal import routes

        refs, _, _ = fixture.bundle(self.state)
        row, _, pin = fixture.register(self.state, refs)
        self.query = dict(run_id=row["run_id"], account_id=row["account_id"], snapshot_sha256=pin)
        handler = SimpleNamespace(state_dir=self.state, headers=Message(),
                                  server=SimpleNamespace(server_port=8080),
                                  send_json=lambda code, body: (code, body))
        handler.headers["Host"] = "127.0.0.1:8080"
        url = urlsplit(self.path(page="overview", export=int(export)))
        self.assertEqual(routes.get(handler, url)[0], 200)
        original_query = routes.Workspace.query

        def before_return(model, *args, **kwargs):
            result = original_query(model, *args, **kwargs)
            if change == "snapshot":
                (self.state / ("portal-" + pin + ".json")).rename(self.state / "unavailable.json")
            else:
                fixture.fixture_decision(self.state, row, change, revoked=True)
            return result

        with patch.object(routes.Workspace, "query", before_return):
            code, body = routes.get(handler, url)
        self.assertEqual(code, expected)
        self.assertIn("error", body)
        self.assertFalse({"items", "pages", "binding"} & body.keys())
        if change == "export":
            self.assertEqual(routes.get(handler, urlsplit(self.path()))[0], 200)

    def test_read_withdrawn_during_query(self):
        self.check_response_change("read")

    def test_export_withdrawn_during_query_preserves_read(self):
        self.check_response_change("export", export=True)

    def test_snapshot_unavailable_during_query(self):
        self.check_response_change("snapshot", expected=503)

    def test_all_pages_read_only_and_bound_export(self):
        self.prepare(["read", "export"])
        def inspect(request):
            for page in PAGES:
                status, payload = request(self.path(page=page))
                self.assertEqual(status, 200, payload)
                view = json.loads(payload)
                self.assertEqual(view["snapshot_sha256"], self.pin)
                self.assertEqual(view["binding"]["event_upper_seq"], 4)
                self.assertEqual(view["corrections"][0]["event_upper_seq"], 5)
                self.assertTrue(view["read_only"])
                args = dict(page=page, snapshot_sha256=self.pin, export=1)
                self.assertEqual(json.loads(request(self.path(**args))[1]), view)
            args = dict(page="opportunities", snapshot_sha256=self.pin, filters='{"path":"value"}')
            shown = json.loads(request(self.path(**args))[1])
            self.assertEqual([r["record_id"] for r in shown["items"]], ["op-1"])
            detail = json.loads(request(self.path(**args, record_id="op-1"))[1])
            self.assertEqual(detail, shown)
            self.assertEqual(request(self.path(), "POST")[0], 405)
            self.assertEqual(request(self.path(), "HEAD"), (200, b""))
            for args, status in ((dict(export=1), 400), (dict(account_id="other"), 403),
                                 (dict(page="fake"), 400), (dict(run_id="missing"), 404),
                                 (dict(snapshot_sha256="0"*64), 409), (dict(permissions="export"), 400)):
                self.assertEqual(request(self.path(**args))[0], status, args)
            self.assertEqual(request(self.path()+"&run_id=other")[0], 400)
        self.boot(inspect)

    def test_export_permission_and_changed_or_disconnected_input(self):
        self.prepare(["read"])
        def inspect(request):
            self.assertEqual(request(self.path())[0], 200)
            self.assertEqual(request(self.path(snapshot_sha256=self.pin, export=1))[0], 403)
        self.boot(inspect)
        path = self.state / ("portal-" + self.pin + ".json")
        path.write_text("{}")
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 409))
        self.boot(lambda request: self.assertEqual(request(self.path())[0], 503), dev=True, offline=True)
