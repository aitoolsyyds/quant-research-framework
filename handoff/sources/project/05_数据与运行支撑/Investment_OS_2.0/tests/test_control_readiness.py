"""In-memory control journal and independent source readers. No runners or T7 writes."""
from contextlib import nullcontext
from datetime import datetime
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

from domains.control import authority, contracts, readiness, service, tasks
from test_control_authority import BUDGET, CHECK, DECISION, ISSUE, NOW
from test_control_contracts import run_example

AT = authority._time(NOW)
PRIVATE = "/Users/private/contact.invalid"
SHA = "b" * 64


class Readiness(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        service._schema(self.db)
        self.db.execute("BEGIN")
        self.claims, self.bills, self.pins = {}, {}, {}
        self.readers = dict(decision_verifier=self.claims.get, billing_verifier=self.bills.get,
                            handoff_verifier=lambda: self.pins.copy())

    def read(self, now=AT, **readers):
        before = self.db.total_changes
        self.db.execute("PRAGMA query_only=ON")
        try:
            result = readiness._snapshot(self.db, now, **readers)
            for private in (PRIVATE, "source_ref", "recovery_token", "worker_id", "approval_ref",
                            "billing_receipt", SHA, "evidence_ref", "account@", "job-1"):
                self.assertNotIn(private, json.dumps(result, allow_nan=False))
            self.assertEqual(before, self.db.total_changes)
            return result
        finally:
            self.db.execute("PRAGMA query_only=OFF")

    def write(self, operation, payload):
        module, action = operation.split(".")
        if operation == "contracts.record_run":
            task = tasks.handle(self.db, "status", {"task_id": payload["task_id"]}, now=AT)
            service._check_run(task["definition"], payload)
        result = service.MODULES[module].handle(self.db, action, payload, now=AT)
        service._log(self.db, operation, payload, result, AT)
        return result

    def submit(self, key, **changes):
        body = dict(task_id=key, category="control", business_key=key, goal=PRIVATE,
                    input_refs=["input"], input_sha256=SHA, config_version="v1", scope="research.read")
        return self.write("tasks.submit", {**body, **changes})

    def grant(self, ref, **changes):
        self.claims[ref] = {**DECISION, **changes}
        event = authority.import_verified_decision(self.db, ref, now=AT, verifier=self.claims.get)
        service._log(self.db, "authority.import_verified_decision", ref, event, AT)

    def bind(self, *, names=None, worker="acct-a", **changes):
        bill = dict(BUDGET, account=worker, tasks=names or ["job-1"], **changes)
        self.grant("native", object_id="job-1")
        self.grant("terms", scope="budget.configure", subject=worker, max_minor=1000,
                   decision_id=bill["decision_id"], object_id=bill["resource_id"],
                   object_version=authority.budget_terms_digest(bill))
        self.bills[bill["billing_receipt"]] = bill
        self.write("authority.record_budget", bill)
        self.params = dict(decision=dict(CHECK, object_id="job-1"), resource_id=bill["resource_id"])
        self.submit("job-1", approval_ref="policy", params=self.params)

    def test_native_sources_required_and_task_scoped(self):
        self.bind()
        row = self.read()["tasks"][0]
        self.assertEqual((row["decision"], row["budget"]), ("unverified", "unverified"))
        row = self.read(**self.readers)["tasks"][0]
        self.assertEqual((row["decision"], row["budget"]), ("applicable", "within_budget"))
        self.claims["native"]["scope"] = "different"
        changed = self.read(**self.readers)["tasks"][0]
        self.assertEqual(changed["decision"], "unverified")
        self.assertNotEqual(changed["budget"], "within_budget")
        self.claims["native"]["scope"] = DECISION["scope"]
        self.bills[BUDGET["billing_receipt"]]["used_minor"] -= 1
        self.assertEqual(self.read(**self.readers)["tasks"][0]["budget"], "unverified")

    def test_unknown_ref_and_revocation_never_grant(self):
        self.bind()
        def unavailable(ref):
            raise PermissionError(PRIVATE)
        self.assertEqual(self.read(decision_verifier=unavailable)["tasks"][0]["decision"], "unverified")
        self.grant("withdrawal", object_id="job-1", revision=2, disposition="revoke")
        row = self.read(**self.readers)["tasks"][0]
        self.assertEqual(row["decision"], "revision_mismatch")
        self.assertNotEqual(row["budget"], "within_budget")

    def test_no_self_report_or_wrong_object(self):
        self.submit(PRIVATE, params={"approved": True, "feature": PRIVATE,
                                     "decision": dict(CHECK, object_id=PRIVATE)})
        self.grant("native", object_id=PRIVATE)
        self.submit("other", approval_ref="policy", params={"decision": dict(CHECK, object_id=PRIVATE)})
        rows = self.read(**self.readers)["tasks"]
        self.assertEqual([r["decision"] for r in rows], ["binding_mismatch"] * 2)
        self.assertEqual(self.read(decision_verifier={"approved": True})["checks"]["D00-07"]["status"],
                         "unverified")

    def test_alias_cannot_replace_canonical_task(self):
        self.bind(names=["alias"])
        self.submit("alias", business_key="job-1", approval_ref="policy", params=self.params)
        result = self.read(**self.readers)
        self.assertEqual(result["task_count"], 1)
        self.assertEqual(result["tasks"][0]["budget"], "binding_mismatch")

    def test_account_mismatch(self):
        self.bind(worker="different")
        self.assertEqual(self.read(**self.readers)["tasks"][0]["budget"], "binding_mismatch")

    def test_unlogged_or_insufficient_bill(self):
        self.bind(used_minor=990)
        self.assertEqual(self.read(**self.readers)["tasks"][0]["budget"], "insufficient")
        self.db.execute("DELETE FROM control_events WHERE operation='authority.import_verified_decision'")
        self.assertEqual(self.read(**self.readers)["tasks"][0]["decision"], "unverified")

    def test_exhaustion_and_expired_permission(self):
        self.bind(quota_state="exhausted")
        row = self.read(now=authority._time("2026-01-05T12:00:00Z"), **self.readers)["tasks"][0]
        self.assertEqual(row["decision"], "outside_window")
        self.assertEqual(row["budget"], "quota_exhausted")

    def test_transitive_coverage_pending_action_and_issue_history(self):
        self.submit("a", params={"feature": "D00-07"})
        self.submit("b", params={"feature": "D00-05"}, dependencies=["a"], paused=True)
        self.submit("c", dependencies=["a", "b"])
        self.write("tasks.claim", dict(task_id="a", worker_id=PRIVATE, config_version="v1",
                                       input_sha256=SHA, lease_seconds=10))
        lease = dict(task_id="a", worker_id=PRIVATE, fence=1)
        self.write("tasks.checkpoint", dict(lease, cursor={"raw": PRIVATE}, source=PRIVATE,
                                             evidence_ref=PRIVATE, artifact_sha256=SHA))
        self.write("tasks.begin_action", dict(lease, action_key=PRIVATE, action_sha256=SHA))
        self.write("authority.record_issue", dict(ISSUE, evidence=PRIVATE))
        self.write("authority.record_issue", dict(ISSUE, event_id="second"))
        result = self.read(now=authority._time("2026-01-05T10:01:00Z"))
        self.assertEqual(result["task_states"], {"interrupted": 1, "paused": 1, "waiting_condition": 1})
        self.assertEqual(result["affected_tasks"], 3)
        self.assertEqual(result["checks"]["D00-05"]["affected_tasks"], 2)
        self.assertEqual(result["dependencies"], 3)
        self.assertEqual(result["pending_actions"], 1)
        self.assertTrue(result["tasks"][0]["checkpoint"])
        self.assertEqual(result["tasks"][0]["recovery"], "needs_reconciliation")
        self.assertEqual((result["issues"]["events"], result["issues"]["open"]), (2, 1))
        self.assertEqual(self.db.execute("SELECT state FROM control_tasks WHERE task_id='a'").fetchone()[0],
                         "running")

    def run_record(self, key, component, inputs, artifacts, scope):
        self.submit(key, scope=scope, input_refs=list(inputs), input_sha256=next(iter(inputs.values())))
        run = dict(run_example(key), component=component, task_id=key, scope=scope, as_of=AT,
                   sample_window=[AT, AT], inputs=inputs, artifacts=artifacts, evidence_ref=PRIVATE + key)
        return self.write("contracts.record_run", run)

    def batch(self, receivers, key="batch", *, scope="real", stop=None):
        data = dict(snapshot_id=key, rule_version="v1", records_digest=SHA, available_at=AT)
        source = self.run_record(key, "05", {"input": SHA}, {"data": contracts.digest(data)}, scope)
        for receiver in receivers:
            name = key + receiver
            sent = self.write("contracts.send", dict(
                transfer_id=name, run_id=key, schema_version=contracts.VERSION, as_of=AT,
                source_ref=PRIVATE, sender="05", receiver=receiver, object_type="DataSnapshot", data=data))
            if stop == "send":
                continue
            receipt = self.write("contracts.receive", dict(
                receipt_id=name, receiver=receiver, transfer_id=name, packet=sent["packet"]))
            if stop == "receive":
                continue
            result = {k: receipt[k] for k in ("schema_version", "transfer_id", "receiver", "digest",
                                              "run_id", "receipt_id")}
            result["status"] = "accepted"
            if stop == "reject":
                result.update(status="rejected", reason=PRIVATE)
            run = self.run_record(name, receiver, {name: receipt["digest"]},
                                  {"receipt": contracts.digest(result)}, scope)
            endpoint = self.write("contracts.record_endpoint", dict(receipt_id=name, receiver_run_id=name,
                                  receiver_run_digest=run["digest"], result=result))
            self.pins[receiver] = contracts.digest([source, sent, receipt, run, endpoint])

    def test_five_independent_consumers_and_external_pins(self):
        self.batch(readiness.TARGETS)
        self.assertEqual(self.read()["checks"]["D00-10"]["same_snapshot"], 0)
        check = self.read(**self.readers)["checks"]["D00-10"]
        self.assertEqual((check["status"], check["same_snapshot"]), ("verified", 5))
        self.pins["Portal"] = self.pins["01"]
        self.assertEqual(self.read(**self.readers)["checks"]["D00-10"]["same_snapshot"], 4)

    def test_synthetic_or_missing_record_event_is_not_consumption(self):
        self.batch(["01"], scope="synthetic_only")
        self.batch(["02"], key="other")
        self.db.execute("DELETE FROM control_events WHERE operation='contracts.record_endpoint'")
        check = self.read(**self.readers)["checks"]["D00-10"]
        self.assertEqual(check["same_snapshot"], 0)
        for key in ("01", "02"):
            self.assertEqual(check["parties"][key]["invalid"], 1)

    def test_changed_request_digest_invalidates_only_that_receiver(self):
        self.batch(readiness.TARGETS)
        self.db.execute("UPDATE control_contracts SET request_sha256=? WHERE kind='endpoint' "
                        "AND identifier='batch04'", (SHA,))
        check = self.read(**self.readers)["checks"]["D00-10"]
        self.assertEqual(check["same_snapshot"], 4)
        self.assertFalse(check["parties"]["04"]["verified"])

    def test_public_reader_injects_adapters_and_preserves_control_if_jobs_missing(self):
        self.bind()
        self.db.execute("PRAGMA query_only=ON")
        root = Path(PRIVATE)
        info = Path(__file__).stat()
        with (patch.object(readiness, "datetime") as clock,
              patch.object(readiness.storage, "verify_state", return_value=root),
              patch.object(readiness.storage, "regular_file", return_value=False),
              patch.object(Path, "stat", return_value=info),
              patch.object(service, "_transaction", return_value=nullcontext(self.db)) as opened,
              patch.object(readiness.JobReader, "connection", side_effect=FileNotFoundError(PRIVATE))):
            clock.now.return_value = datetime.fromisoformat(AT)
            result = readiness.summary(root, **self.readers)
        opened.assert_called_once_with(root)
        self.assertTrue(result["read_only"])
        self.assertEqual(result["checks"]["D00-05"]["verified_tasks"], 1)
        self.assertEqual(result["jobs"]["status"], "unverified")
        self.assertNotIn(PRIVATE, json.dumps(result))

    def test_separate_batches_and_rejected_results(self):
        self.batch(["01", "02"])
        self.batch(["03", "04", "Portal"], "second")
        self.batch(["Portal"], "third", stop="reject")
        self.batch(["02"], "fourth", stop="send")
        self.batch(["03"], "fifth", stop="receive")
        check = self.read(**self.readers)["checks"]["D00-10"]
        self.assertEqual((check["status"], check["same_snapshot"]), ("unverified", 2))
        self.assertEqual(check["parties"]["Portal"]["rejected"], 1)
        self.assertEqual(check["parties"]["02"]["sent"], 2)
        self.assertEqual(check["parties"]["03"]["received"], 2)

    def test_job_input_and_unknown_outcome(self):
        self.db.execute("CREATE TABLE jobs(id,operation,params,status,error,started_at)")
        self.db.execute("CREATE TABLE job_bindings(id,input_sha256)")
        operation, raw = "knowledge.search", '{"query":"test"}'
        for key in ("a", "b", "c", "d"):
            self.db.execute("INSERT INTO jobs VALUES (?,?,?, 'interrupted', NULL, NULL)",
                            (key, operation, raw))
        self.db.execute("INSERT INTO job_bindings VALUES ('a',?),('b',?),('d',?)",
                        (contracts.digest(["a", operation, raw]), SHA,
                         contracts.digest(["d", operation, {"query":"test"}])))
        with patch.object(readiness.JobReader, "connection", return_value=nullcontext(self.db)):
            self.assertEqual(readiness._jobs(Path(PRIVATE)), dict(
                total=4, missing=1, mismatch=2, matched=1, unknown_outcomes=4))

    def test_no_path_or_native_exception_in_failure(self):
        with patch.object(readiness.storage, "verify_state", side_effect=RuntimeError(PRIVATE)):
            result = readiness.summary(Path(PRIVATE))
        self.assertEqual(result["status"], "unavailable")
        self.assertIsNone(result["task_count"])
        self.assertNotIn(PRIVATE, json.dumps(result))
        with self.assertRaises(TypeError):
            readiness.summary(Path(PRIVATE), approved=True)
