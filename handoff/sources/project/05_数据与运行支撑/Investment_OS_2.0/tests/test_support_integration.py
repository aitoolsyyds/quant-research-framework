"""Independent fixtures for source -> time -> universe -> store -> control inbox."""
from contextlib import closing, redirect_stdout, redirect_stderr
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from domains.control import contracts
from domains.data_support import pipeline, sources, storage, universe, __main__ as cli
from test_support_universe import history, scope

DAY = "2026-03-06"
PUB = DAY + "T21:04:00Z"
AVAILABLE = DAY + "T21:05:00Z"
CUTOFF = DAY + "T21:06:00Z"
INGEST = DAY + "T21:12:00Z"
READY = DAY + "T21:13:00Z"
NOW = DAY + "T21:20:00Z"


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class CrossModuleTests(unittest.TestCase):
    def setUp(self):
        self.scope = scope("ABC")
        self.dataset = {"version": "frozen-v1", "records": [history("ABC")]}
        universe_id = universe.build_universe_snapshot(self.dataset, self.scope, CUTOFF)["snapshot_sha256"]
        self.raw = encode([dict(key="ABC", observation_date=DAY, revision=1, verified=True, evidence_ref="raw",
                                published_at=PUB, available_at=AVAILABLE, received_at=INGEST,
                                processed_at=READY, effective_from=PUB,
                                data=dict(field="close", currency="USD", adjustment="split", actions=[],
                                          value="10.50"))])
        self.projection = sources.ReadScope("test", "prices", ("close", "date"), DAY, DAY, "daily", ("XNAS",))
        grant = sources.SourceLicense(self.projection, "terms", "not_required", DAY + "T00:00:00Z",
                                      "2026-03-07T00:00:00Z", research=True, retention=True)
        self.grants = {self.projection.dataset_key: grant}
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.db.row_factory = sqlite3.Row
        self.batches = sources.SourceBatches({self.projection.dataset_key: "fixture"}, self.grants.get,
                                            lambda *_: sources.RawRead(self.raw, 1, sha256(self.raw).hexdigest()),
                                            connection=self.db)
        doc = sources.Publication("test-close", "v1", PUB, AVAILABLE)
        self.assertEqual(self.batches.acquire("raw", self.projection, doc, at=INGEST)["status"], "acquired")
        self.licenses = {"terms": dict(source_ref="test", purpose="test", fields=["price"], receivers=["05","01","02"],
                                       valid_from=grant.valid_from, valid_until=grant.valid_until)}
        expected = [dict(security_id="ABC", batch_ids=["raw"], published_at=PUB, available_at=AVAILABLE,
                         ingested_at=INGEST, processed_at=READY,
                         values=dict(price=dict(value="10.50", unit="per_share", currency="USD")))]
        self.plan = dict(snapshot_id="s", run_id="run", source_ref="fixture", purpose="test",
                         as_of=CUTOFF, mode="historical", eligibility={"ABC":"eligible"}, allow_gaps=False,
                         versions=dict(code_commit="abc", dataset_commit="v1", transform="split-close-v1",
                                       config="c", rule_version="q", universe_version=universe_id),
                         inputs={"raw": dict(license_id="terms", source_ref="test", sha256=sha256(self.raw).hexdigest())},
                         rules=dict(max_age_seconds=4000, fields={"price": dict(
                             unit="per_share", currency="USD", min="0.01", max="100")}),
                         records_digest=sha256(encode(expected)).hexdigest())
        self.ctx = dict(plan=self.plan, licenses=self.licenses, now=NOW)

    def prepare(self):
        return pipeline.prepare_close(self.batches, self.dataset, self.scope, **self.ctx)

    def test_t7_and_distinct_control_inboxes(self):
        packet = self.prepare()
        pin = sha256(packet.encode()).hexdigest()
        temp = storage.TEMP
        storage.guard.require_external_output(temp)
        with tempfile.TemporaryDirectory(dir=temp) as root:
            store = storage.IsolatedStore(Path(root) / "private")
            ref = store.publish("close", "s", "v1", packet, writer="fixture")
            self.db.execute("BEGIN IMMEDIATE")
            contracts.install(self.db)
            for dest in ("01", "02"):
                params = dict(self.ctx, receiver=dest, transfer_id="to-" + dest, receipt_id="recv-" + dest,
                              expected_sha256=pin)
                receipt = pipeline.record_handoff(self.db, store.read(ref), self.batches, **params)
                self.assertEqual((receipt["receiver"], receipt["status"]), (dest, "received"))
                self.assertEqual(receipt["source_ref"], "sha256:" + pin)
                self.assertEqual(receipt, pipeline.record_handoff(self.db, packet, self.batches, **params))
            self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 4)
            self.assertNotIn("10.50", str(receipt))

    def test_receipt_collision_preserves_caller_work_without_orphan_send(self):
        packet = self.prepare()
        self.db.execute("BEGIN IMMEDIATE")
        contracts.install(self.db)
        params = dict(self.ctx, expected_sha256=sha256(packet.encode()).hexdigest())

        def deliver(dest, receipt_id):
            return pipeline.record_handoff(self.db, packet, self.batches, receiver=dest,
                                           transfer_id="to-" + dest, receipt_id=receipt_id, **params)

        first = deliver("01", "shared")
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            deliver("02", "shared")
        self.assertTrue(self.db.in_transaction)
        self.db.commit()
        history = contracts.handle(self.db, "history", {"transfer_id": "to-02"}, now=NOW)
        self.assertIsNone(history["sent"])
        self.assertEqual(history["receipts"], [])
        self.db.execute("BEGIN IMMEDIATE")
        self.assertEqual(deliver("01", "shared"), first)
        self.assertEqual(deliver("02", "fresh")["status"], "received")
        self.db.rollback()
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 2)

    def test_published_but_not_ingested(self):
        self.assertEqual(json.loads(self.prepare())["quality"]["covered_count"], 1)
        for row in (self.scope, self.dataset["records"][0]):
            row.update(received_at=row["available_at"], processed_at=row["available_at"])
        self.plan["mode"] = "replay"
        for cutoff in (CUTOFF, INGEST, READY):
            self.plan["as_of"] = cutoff
            self.plan["versions"]["universe_version"] = universe.build_universe_snapshot(
                self.dataset, self.scope, cutoff, replay=True)["snapshot_sha256"]
            if cutoff < READY:
                with self.assertRaises(ValueError):
                    self.prepare()
            else:
                self.assertEqual(json.loads(self.prepare())["data"]["available_at"], READY)

    def test_universe_and_source_pins_cannot_be_replaced(self):
        self.scope["candidate_set_complete"] = False
        with self.assertRaisesRegex(ValueError, "incomplete universe"):
            self.prepare()
        self.scope["candidate_set_complete"] = True
        self.plan["inputs"]["raw"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "batch changed"):
            self.prepare()

    def test_revocation_or_tampering_never_registers_inbox(self):
        packet = self.prepare()
        self.db.execute("BEGIN IMMEDIATE")
        contracts.install(self.db)
        ctx = dict(self.ctx, receiver="01", transfer_id="t", receipt_id="r", expected_sha256=sha256(packet.encode()).hexdigest())
        with self.assertRaises(ValueError):
            pipeline.record_handoff(self.db, packet.replace("10.50", "10.51"), self.batches, **ctx)
        self.licenses["terms"]["receivers"].remove("01")
        with self.assertRaisesRegex(ValueError, "license_scope"):
            pipeline.record_handoff(self.db, packet, self.batches, **ctx)
        self.grants.clear()
        with self.assertRaises(PermissionError):
            pipeline.record_handoff(self.db, packet, self.batches, **ctx)
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_contracts").fetchone()[0], 0)

    def test_future_adjustment_is_not_available_yet(self):
        data = json.loads(self.raw)
        data[0]["data"]["actions"] = [dict(event_id="X", type="split", ratio="2", effective_at=NOW)]
        body = encode(data)
        batch = sources.SourceBatches({self.projection.dataset_key:"fixture"}, self.grants.get,
                                      lambda *_: sources.RawRead(body, 1, sha256(body).hexdigest()))
        batch.acquire("raw", self.projection, sources.Publication("test-close","v1",PUB,AVAILABLE), at=INGEST)
        self.plan["inputs"]["raw"]["sha256"] = sha256(body).hexdigest()
        with self.assertRaisesRegex(ValueError, "future adjustment"):
            pipeline.prepare_close(batch, self.dataset, self.scope, **self.ctx)

    def test_later_correction_does_not_rewrite_earlier_cutoff(self):
        packet = self.prepare()
        pub = sources.Publication("test-close", "v2", PUB, INGEST, "v1")
        self.batches.acquire("next", self.projection, pub, at=READY)
        self.assertEqual(self.prepare(), packet)
        self.plan["as_of"] = NOW
        self.plan["versions"]["universe_version"] = universe.build_universe_snapshot(
            self.dataset, self.scope, NOW)["snapshot_sha256"]
        with self.assertRaisesRegex(ValueError, "not current"):
            self.prepare()


class ReadOnlyCli(unittest.TestCase):
    def test_no_data_or_execution_command(self):
        with redirect_stdout(StringIO()) as out, patch.object(cli.releases, "inventory",
                return_value={"assets": {"private": True}, "hashes": {}, "tables": 14}):
            cli.main(["inventory"])
            self.assertEqual(json.loads(out.getvalue()), {"tables": 14})
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as stopped:
            cli.main(["start"])
        self.assertEqual(stopped.exception.code, 2)


class ControlFixture(unittest.TestCase):
    """Only in-memory authority events. No subscription or live identity."""

    def setUp(self):
        from domains.control import authority
        self.control = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.control.row_factory = sqlite3.Row
        authority.install(self.control)
        self.authority = authority

    def decision(self, key, scope, obj, version, **changes):
        row = dict(decision_id=key, actor="fixture-owner", subject="fixture-account",
                   revision=1, object_id=obj, object_version=version, scope=scope, currency="USD",
                   max_minor=0, issued_at=PUB, valid_from=PUB, expires_at=NOW,
                   source_sha256="4"*64, disposition="grant")
        row.update(changes)
        ref = key + ":" + str(row["revision"])
        self.authority.import_verified_decision(self.control, ref, now=changes.get("issued_at", PUB),
                                                verifier={ref: row}.get)


class AuthorizedInput(ControlFixture):
    def setUp(self):
        from dataclasses import asdict
        from domains.data_support.evidence_access import EvidenceGrant
        super().setUp()
        self.cache = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.rows = b'[{"close":"10.5"}]'
        self.scope = sources.ReadScope("fixture-source", "close", ("close",), DAY, DAY, "daily")
        self.doc = sources.Publication("close-file", "rev1", PUB, AVAILABLE)
        self.license = sources.SourceLicense(self.scope, "terms", "not_required", PUB, NOW,
                                             research=True, retention=True, redistribution=False)
        self.request = dict(account="fixture-account", provider="fixture-vendor", task_id="input-task",
                            resource_id="fixture-pool", batch_id="input1", secret_ref="secret:fixture",
                            sha256=sha256(self.rows).hexdigest(), terms_ref="terms")
        self.args = dict(db=self.control, cache=self.cache, request=self.request, scope=self.scope,
                         publication=self.doc, decision_id="read", revision=1, now=INGEST,
                         locator="fixture/close", lookup=lambda key:self.license,
                         reader=self.read, verify=self.verify, context=object())
        self.calls = []
        self.access = EvidenceGrant("fixture-source", "rev1", self.request["sha256"], "3"*64,
                                    AVAILABLE, frozenset({"check_access"}), secret_ref="secret:fixture")
        self.version = contracts.digest([self.request, asdict(self.scope), asdict(self.doc)])
        self.decision("read", "research.read", "input1", self.version)
        self.budget = dict(resource_id="fixture-pool", provider="fixture-vendor", account="fixture-account",
                           subscription="offline", version="v1", currency="USD", limit_minor=0,
                           used_minor=0, unit_price_minor=0, billing_receipt="fixture:usage",
                           tasks=["input-task"], quota_state="available", event_id="usage1",
                           decision_id="budget", revision=1, observed_at=PUB)
        self.decision("budget", "budget.configure", "fixture-pool",
                      self.authority.budget_terms_digest(self.budget))
        self.authority.handle(self.control, "record_budget", self.budget, now=PUB)

    def verify(self, request, context):
        self.assertIs(context, self.args["context"])
        return self.access

    def read(self, locator, scope):
        self.calls.append((locator, scope))
        return sources.RawRead(self.rows, 1, sha256(self.rows).hexdigest())

    def take(self, **changes):
        return pipeline.acquire_authorized(**(self.args | changes))

    def rebudget(self, **changes):
        row = dict(self.budget, event_id="usage2", observed_at=AVAILABLE, **changes)
        self.authority.handle(self.control, "record_budget", row, now=AVAILABLE)

    def test_exact_read_and_idempotent_retry(self):
        out = self.take()
        self.assertEqual(out["status"], "acquired")
        self.assertEqual(out["sha256"], self.request["sha256"])
        self.assertEqual(out, self.take(now=READY))
        self.assertEqual(self.calls, [("fixture/close", self.scope)])
        self.assertNotIn("secret:", json.dumps(out))
        self.assertNotIn("fixture/close", json.dumps(out))

    def test_revoke_cached_read(self):
        self.take()
        self.decision("read", "research.read", "input1", self.version, disposition="revoke",
                      revision=2, issued_at=READY, valid_from=READY)
        for rev in (1, 2):
            with self.subTest(rev=rev), self.assertRaises(PermissionError):
                self.take(revision=rev, now=READY)
        self.assertEqual(len(self.calls), 1)

    def test_expiry_is_exclusive(self):
        with self.assertRaisesRegex(PermissionError, "outside_window"):
            self.take(now=NOW)
        self.assertFalse(self.calls)

    def test_no_scope_or_identity_substitution(self):
        from dataclasses import replace
        for edits in (dict(request=dict(self.request, account="other")),
                      dict(request=dict(self.request, batch_id="second")),
                      dict(request=dict(self.request, secret_ref="secret:other")),
                      dict(scope=replace(self.scope, fields=("volume",))),
                      dict(publication=replace(self.doc, document_id="other"))):
            with self.subTest(edits=edits), self.assertRaises(PermissionError):
                self.take(**edits)
        self.assertFalse(self.calls)

    def test_unknown_decision(self):
        with self.assertRaisesRegex(PermissionError, "missing"):
            self.take(decision_id="none")
        self.assertFalse(self.calls)

    def test_missing_and_replaced_terms(self):
        from dataclasses import replace
        for grant in (None, replace(self.license, terms_ref="other"),
                      replace(self.license, research=None), replace(self.license, retention=False),
                      replace(self.license, subscription="inactive")):
            with self.subTest(license=grant), self.assertRaises(PermissionError):
                self.take(lookup=lambda key: grant)
        self.assertFalse(self.calls)

    def test_access_denial_is_distinct_from_quota(self):
        from domains.data_support.evidence_access import AccessDenial
        self.access = AccessDenial.UNAUTHENTICATED
        with self.assertRaisesRegex(PermissionError, "UNAUTHENTICATED"):
            self.take()
        self.assertFalse(self.calls)

    def test_verifier_error_is_sanitized(self):
        def fail(*args):
            raise RuntimeError("private fixture string")
        with self.assertRaisesRegex(PermissionError, "VERIFIER_FAILED") as caught:
            self.take(verify=fail)
        self.assertNotIn("private", str(caught.exception))
        self.assertFalse(self.calls)

    def test_unrelated_credential_or_content(self):
        from dataclasses import replace
        for edits in (dict(secret_ref="secret:different"), dict(source_sha256="b"*64),
                      dict(revision_id="different"), dict(available_at=READY)):
            with self.subTest(edits=edits), self.assertRaises(PermissionError):
                self.take(verify=lambda *args: replace(self.access, **edits))
        self.assertFalse(self.calls)

    def test_budget_exhausted_before_retry(self):
        self.take()
        self.rebudget(quota_state="exhausted")
        with self.assertRaisesRegex(PermissionError, "quota_exhausted"):
            self.take()
        self.assertEqual(len(self.calls), 1)

    def test_insufficient_budget(self):
        self.rebudget(used_minor=1)
        with self.assertRaisesRegex(PermissionError, "insufficient"):
            self.take()
        self.assertFalse(self.calls)

    def test_budget_for_another_task_cannot_authorize_read(self):
        row = dict(self.budget, tasks=["different"])
        self.decision("other", "budget.configure", "fixture-pool", self.authority.budget_terms_digest(row))
        self.rebudget(tasks=["different"], decision_id="other")
        with self.assertRaises(PermissionError):
            self.take()
        self.assertFalse(self.calls)

    def test_paid_resource_excluded_even_when_budget_suffices(self):
        row = dict(self.budget, limit_minor=100, unit_price_minor=2)
        self.decision("other", "budget.configure", "fixture-pool",
                      self.authority.budget_terms_digest(row), max_minor=100)
        self.rebudget(limit_minor=100, unit_price_minor=2, decision_id="other")
        with self.assertRaisesRegex(PermissionError, "paid"):
            self.take()
        self.assertFalse(self.calls)

    def test_budget_evidence_not_yet_available(self):
        self.authority.handle(self.control, "record_budget", dict(self.budget, event_id="b2",
                              observed_at=AVAILABLE), now=READY)
        with self.assertRaisesRegex(PermissionError, "future"):
            self.take()
        self.assertFalse(self.calls)

    def test_revocation_during_io_cannot_commit(self):
        def revoked(*args):
            output = self.read(*args)
            self.access = None
            return output
        with self.assertRaises(PermissionError):
            self.take(reader=revoked)
        self.assertEqual(self.cache.execute("SELECT COUNT(*) FROM source_batches").fetchone()[0], 0)

    def test_reader_cannot_replace_pinned_bytes(self):
        self.rows = b"other"
        self.assertEqual(self.take()["status"], "corrupt_file")
        self.assertEqual(self.cache.execute("SELECT COUNT(*) FROM source_batches").fetchone()[0], 0)

    def test_rate_limit_preserves_native_retry_after(self):
        def limited(*args):
            raise sources.ReadFailure("rate_limited", response_code=429, retry_after_seconds=15)
        result = self.take(reader=limited)
        self.assertEqual(result["status"], "rate_limited")
        self.assertEqual(result["retry_after_seconds"], 15)
        self.assertEqual(self.take()["status"], "acquired")




class ControlledStorage(ControlFixture):
    def setUp(self):
        import sys
        super().setUp()
        storage.guard.require_external_output(storage.TEMP)
        root = Path(self.enterContext(tempfile.TemporaryDirectory(dir=storage.TEMP, prefix="support-")))
        self.store = storage.IsolatedStore(root / "test")
        self.record = dict(name="report", version="v1", input_version="snapshot", writer="fixture-account",
                           policy="keep", payload={"sample": 7})
        self.version = contracts.digest(self.record)
        self.decision("publish", "storage.publish", "report", self.version)
        self.probe = dict(task_id="cap-check", account="fixture-account", provider="local",
                          node=sys.executable, node_role="worker", scope="storage.sample", tool="python")
        self.event = dict(self.probe, event_id="probe1", native_receipt="fixture:run-1",
                          outcome="passed", observed_at=PUB)
        self.authority.handle(self.control, "record_probe", self.event, now=PUB)

    def publish(self, **changes):
        return pipeline.publish_authorized(self.control, self.store, dict(self.record, **changes),
                                           decision_id="publish", revision=1, now=READY)

    def sample(self, **changes):
        return pipeline.check_storage_node(self.control, self.store, dict(self.probe, **changes), now=READY)

    def test_reviewed_isolated_publication_readback(self):
        ref = self.publish()
        self.assertEqual(self.store.read(ref), {"sample": 7})
        self.assertEqual(ref, self.publish())
        self.assertEqual(ref, self.store.lookup("report", "v1", "snapshot"))

        original = self.store.read

        def revoke(ref):
            result = original(ref)
            self.decision("publish", "storage.publish", "report", self.version, disposition="revoke",
                          revision=2, issued_at=INGEST, valid_from=INGEST)
            return result

        with patch.object(self.store, "read", side_effect=revoke):
            with self.assertRaisesRegex(PermissionError, "revision_mismatch"):
                self.publish()
        self.assertEqual(self.store.read(ref), self.record["payload"])

    def test_revoked_publish_cannot_reuse_cache(self):
        ref = self.publish()
        self.decision("publish", "storage.publish", "report", self.version, disposition="revoke",
                      revision=2, issued_at=INGEST, valid_from=INGEST)
        with self.assertRaises(PermissionError):
            self.publish()
        self.assertEqual(self.store.read(ref), {"sample": 7})

    def test_payload_and_input_changes_require_matching_decision(self):
        for edit in (dict(payload={"sample": True}), dict(version="v2"),
                     dict(writer="other"), dict(input_version="new")):
            with self.subTest(edit=edit), self.assertRaises(PermissionError):
                self.publish(**edit)
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("report", "v1", "snapshot")

        original = self.store.read

        def revoke(ref):
            result = original(ref)
            self.decision("publish", "storage.publish", "report", self.version, disposition="revoke",
                          revision=2, issued_at=INGEST, valid_from=INGEST)
            return result

        with patch.object(self.store, "read", side_effect=revoke):
            with self.assertRaisesRegex(PermissionError, "revision_mismatch"):
                self.publish()
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("report", "v1", "snapshot")

    def test_no_overwrite_even_with_new_authority(self):
        ref = self.publish()
        changed = dict(self.record, payload={"sample": 8})
        self.decision("different", "storage.publish", "report", contracts.digest(changed))
        with self.assertRaisesRegex(ValueError, "conflict"):
            pipeline.publish_authorized(self.control, self.store, changed, decision_id="different",
                                        revision=1, now=READY)
        self.assertEqual(self.store.read(ref), {"sample": 7})

    def test_probe_and_environment_both_observed(self):
        report = self.sample()
        self.assertTrue(report["ok"])
        self.assertEqual(report["probe_event"], "probe1")
        self.assertEqual(self.store.read(report["output"]), {"A": 5})

    def test_reused_probe_cannot_write_sample(self):
        copied = dict(self.event, account="other-account", event_id="probe-copy")
        self.authority.handle(self.control, "record_probe", copied, now=PUB)
        for account in ("fixture-account", "other-account"):
            with self.assertRaisesRegex(PermissionError, "receipt conflict"):
                self.sample(account=account)
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("sample", "1", "fixture-1")

    def test_replaced_probe_cannot_be_used(self):
        new = dict(self.event, event_id="probe2", outcome="unauthenticated", observed_at=INGEST)
        self.authority.handle(self.control, "record_probe", new, now=INGEST)
        with self.assertRaisesRegex(PermissionError, "unauthenticated"):
            self.sample()
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("sample", "1", "fixture-1")

    def test_probe_bound_to_task_tool_and_account(self):
        for edit in (dict(tool="python-other"), dict(account="not-this-account"),
                     dict(task_id="elsewhere"), dict(node_role="reader")):
            with self.subTest(edit=edit), self.assertRaises(PermissionError):
                self.sample(**edit)

        original = self.store.read

        def withdraw(ref):
            result = original(ref)
            if ref["name"] == "sample":
                event = dict(self.event, event_id="interrupted", observed_at=INGEST,
                             outcome="unauthenticated", native_receipt="fixture:lost")
                self.authority.handle(self.control, "record_probe", event, now=INGEST)
            return result

        with patch.object(self.store, "read", side_effect=withdraw):
            with self.assertRaisesRegex(PermissionError, "unauthenticated"):
                self.sample()
        with self.assertRaises(FileNotFoundError):
            self.store.lookup("sample", "1", "fixture-1")

    def test_actual_probe_failure_overrides_prior_success(self):
        with patch.object(storage, "fixed_query", return_value=6):
            self.assertFalse(self.sample()["ok"])


class SnapshotLookup(unittest.TestCase):
    def setUp(self):
        from domains.data_support import snapshots
        from domains.data_support.evidence_access import EvidenceGrant, ReviewedExcerpt
        from test_support_evidence_access import fixture_chunk
        page = "Table 2: verified number 42.5%."
        raw = page.encode()
        self.pin = sha256(raw).hexdigest()
        index = dict(manifest=dict(source_id="fixture", revision_id="rev1",
                                    source_sha256=self.pin, available_at=AVAILABLE),
                     pages={"2": page}, chunks=[fixture_chunk(2, page, source=self.pin)])
        self.body = json.dumps(index, sort_keys=True)
        self.grant = EvidenceGrant("fixture", "rev1", self.pin, sha256(self.body.encode()).hexdigest(),
                                   AVAILABLE, frozenset({"search"}), (ReviewedExcerpt(2, 0, len(page), "2"),))
        self.rows = [dict(security_id="ABC", batch_ids=["report"], published_at=PUB,
                          available_at=AVAILABLE, ingested_at=INGEST, processed_at=READY,
                          values=dict(margin=dict(value="42.5", unit="percent", currency="none")))]
        self.plan = dict(snapshot_id="s1", run_id="run", source_ref="manifest", as_of=READY,
                         mode="replay", purpose="research", rules=dict(max_age_seconds=1200, fields={
                             "margin":dict(unit="percent", currency="none", min="0", max="100")}),
                         eligibility={"ABC":"eligible"}, allow_gaps=False,
                         versions=dict(dataset_commit="rev1", code_commit="v1", config="c1",
                                       transform="read", rule_version="q1", universe_version="u1"),
                         inputs=dict(report=dict(source_ref="fixture", sha256=self.pin, license_id="terms")),
                         records_digest=snapshots.digest(self.rows))
        self.sources = {"report":raw}
        self.terms = dict(terms=dict(source_ref="fixture", purpose="research", fields=["margin"],
                                     receivers=["05","01"], valid_from=PUB, valid_until=DAY+"T23:00:00Z"))
        self.packet = snapshots.build_snapshot(self.rows, plan=self.plan, sources=self.sources,
                                               licenses=self.terms, now=NOW)
        self.expected = sha256(self.packet.encode()).hexdigest()
        self.calls = []
        self.query = dict(paper_id="fixture", revision_id="rev1", decision_at=READY, query="42.5%",
                          page=2, table="2")

    def read(self, paper, version):
        self.calls.append((paper, version))
        return self.body

    def search(self, **changes):
        return pipeline.search_snapshot(self.packet, dict(self.query, **changes), batch_id="report",
                                        expected_sha256=self.expected, plan=self.plan, sources=self.sources,
                                        licenses=self.terms, now=NOW, context=object(),
                                        verify=lambda *_:self.grant, read_index=self.read)

    def test_original_page_bound_to_accepted_packet(self):
        result = self.search()
        self.assertEqual(result["status"], "matches")
        self.assertEqual(result["snapshot_sha256"], self.expected)
        self.assertEqual(result["hits"][0]["locator"], "urn:evidence:fixture#page=2&table=2")
        self.assertIn("42.5%", result["hits"][0]["excerpt"])
        self.assertEqual(self.calls, [("fixture", "rev1")])
        self.assertNotIn("records_digest", json.dumps(result))

    def test_no_answer_when_not_present(self):
        self.assertEqual(self.search(query="99.5%")["status"], "no_match")

    def test_reject_changed_source_or_body(self):
        self.sources["report"] = b"replaced"
        with self.assertRaisesRegex(ValueError, "unreproducible"):
            self.search()
        self.assertFalse(self.calls)

    def test_wrong_snapshot_hash(self):
        self.expected = "a"*64
        with self.assertRaisesRegex(ValueError, "packet_digest_mismatch"):
            self.search()
        self.assertFalse(self.calls)

    def test_recipient_removed(self):
        self.terms["terms"]["receivers"].remove("01")
        with self.assertRaisesRegex(ValueError, "license_scope"):
            self.search()
        self.assertFalse(self.calls)

    def test_permission_must_cover_both_clocks(self):
        for edit in (dict(valid_from=NOW), dict(valid_until=NOW)):
            original = self.terms["terms"].copy()
            self.terms["terms"].update(edit)
            with self.subTest(edit=edit), self.assertRaisesRegex(ValueError, "license_expired"):
                self.search()
            self.terms["terms"] = original
        self.assertFalse(self.calls)

    def test_query_cannot_change_identity_revision_or_clock(self):
        for edit in (dict(paper_id="other"),dict(revision_id="rev2"),dict(decision_at=NOW),dict(as_of=NOW)):
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                self.search(**edit)
        self.assertFalse(self.calls)

    def test_reject_unrelated_grant_before_reading_index(self):
        from dataclasses import replace
        self.grant = replace(self.grant, source_sha256="a"*64)
        result = self.search()
        self.assertEqual((result["status"], result["hits"]), ("denied", []))
        self.assertFalse(self.calls)

    def test_changed_index(self):
        self.body += " "
        result = self.search()
        self.assertEqual(result["reason"], "KNOWLEDGE_INDEX_HASH_CHANGED")
        self.assertEqual(result["hits"], [])

