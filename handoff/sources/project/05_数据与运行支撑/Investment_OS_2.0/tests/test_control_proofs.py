"""In-memory fixtures only. No production state, real credentials or services."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import test_control_readiness as fixture
from domains.control import proofs, readiness, service, storage
from domains.control.contracts import digest
from test_control_authority import BUDGET


class Proofs(unittest.TestCase):
    def setUp(self):
        self.state = Path("/isolated-test-only")
        self.case = fixture.Readiness()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.db = self.case.db
        self.files = {}
        self.enterContext(patch.object(storage, "verify_state", return_value=self.state))
        self.enterContext(patch.object(storage, "regular_file", return_value=False))
        self.enterContext(patch.object(service, "_transaction", self.transaction))
        self.enterContext(patch.object(proofs, "_artifact", self.artifact))
        clock = self.enterContext(patch.object(proofs, "datetime"))
        clock.now.return_value = datetime.fromisoformat(fixture.AT)

    @contextmanager
    def transaction(self, root):
        self.assertEqual(root, self.state)
        prior = self.db.execute("PRAGMA query_only").fetchone()[0]
        before = self.db.total_changes
        self.db.execute("PRAGMA query_only=ON")
        try:
            yield self.db
        finally:
            self.db.execute(f"PRAGMA query_only={prior}")
            self.assertEqual(before, self.db.total_changes)

    def put(self, item):
        key = digest(item)
        self.files[key] = deepcopy(item)
        return key

    def artifact(self, root, pin):
        self.assertEqual(root, self.state)
        if pin not in self.files or digest(self.files[pin]) != pin:
            raise ValueError(fixture.PRIVATE)
        return deepcopy(self.files[pin])

    def sources(self):
        original = self.case.grant

        def grant(ref, **claims):
            source = self.put(dict(test_only=True, native_ref=ref, actor="test-human"))
            original(ref, source_sha256=source, **claims)

        with patch.object(self.case, "grant", grant):
            self.case.bind()
        self.decisions = self.put(self.case.claims)
        self.bill = BUDGET["billing_receipt"]
        self.provider = self.put(dict(test_only=True, reference=self.bill))
        self.billing = self.put({self.bill: dict(request=self.case.bills[self.bill],
                                                source_sha256=self.provider)})
        return proofs.Pins(decisions=self.decisions, billing=self.billing)

    def transfers(self, **options):
        # Retain the five original return values independently of the stored journal.
        original = self.case.write
        issued = {}

        def capture(operation, payload):
            result = original(operation, payload)
            if operation.startswith("contracts."):
                issued[digest(result)] = deepcopy(result)
            return result

        with patch.object(self.case, "write", capture):
            self.case.batch(readiness.TARGETS, **options)
        records = list(issued.values())
        for n, receiver in enumerate(readiness.TARGETS):
            chain = [records[0], *records[1 + 4*n:5 + 4*n]]
            self.assertEqual(self.put(chain), self.case.pins[receiver])
        return self.put(self.case.pins)

    def test_no_discovery_no_request_options(self):
        pins = self.sources()
        with patch.object(proofs, "_artifact") as read:
            for wrong in (None, pins._asdict(), {"approved": True}, proofs.Pins("../file")):
                self.assertEqual(proofs.callbacks(self.state, trusted=wrong), {})
            self.assertEqual(proofs.callbacks(self.state), {})
            with self.assertRaises(TypeError):
                proofs.callbacks(self.state, source_ref="native")
            read.assert_not_called()

    def test_injected_summary_verifies_all_three_and_redacts(self):
        pins = self.sources()._replace(handoffs=self.transfers())
        readers = proofs.callbacks(self.state, trusted=pins)
        self.assertEqual(set(readers), {"decision_verifier", "billing_verifier", "handoff_verifier"})
        with (patch.object(readiness, "datetime") as clock,
              patch.object(Path, "stat", return_value=Path(__file__).stat()),
              patch.object(readiness.JobReader, "connection", side_effect=FileNotFoundError)):
            clock.now.return_value = datetime.fromisoformat(fixture.AT)
            result = readiness.summary(self.state, **readers)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["checks"]["D00-07"]["verified_tasks"], 1)
        self.assertEqual(result["checks"]["D00-05"]["verified_tasks"], 1)
        self.assertEqual(result["checks"]["D00-10"]["same_snapshot"], 5)
        for private in (*pins, self.bill, "test-human", self.provider, fixture.PRIVATE, "source_sha256"):
            self.assertNotIn(private, json.dumps(result))

    def test_missing_or_replaced_original_is_not_cached(self):
        pins = self.sources()
        readers = proofs.callbacks(self.state, trusted=pins)
        resolve = readers["decision_verifier"]
        self.assertIsNone(resolve("unregistered"))
        with self.assertRaises(TypeError):
            resolve("native", _pin=pins.billing)
        resolve("native")["subject"] = "different"
        self.assertEqual(resolve("native"), self.case.claims["native"])
        del self.files[self.case.claims["native"]["source_sha256"]]
        self.assertIsNone(resolve("native"))
        self.assertNotIn("decision_verifier", proofs.callbacks(self.state, trusted=pins))
        self.files[self.provider]["reference"] = "changed"
        self.assertIsNone(readers["billing_verifier"](self.bill))
        self.assertEqual(proofs.callbacks(self.state, trusted=pins), {})

    def test_independent_channels_and_missing_approval(self):
        pins = self.sources()._replace(decisions=None)
        readers = proofs.callbacks(self.state, trusted=pins)
        self.assertEqual(set(readers), {"billing_verifier"})
        row = self.case.read(**readers)["tasks"][0]
        self.assertEqual((row["decision"], row["budget"]), ("unverified", "unverified"))

    def test_issuer_revocation_ahead_of_journal(self):
        pins = self.sources()
        revoked = dict(self.case.claims["native"], revision=2, disposition="revoke",
                       source_sha256=self.put(dict(test_only=True, native_ref="stop")))
        later = self.put(dict(self.case.claims, stop=revoked))
        readers = proofs.callbacks(self.state, trusted=pins._replace(decisions=later))
        self.assertIsNone(readers["decision_verifier"]("native"))
        self.assertEqual(self.case.read(**readers)["tasks"][0]["decision"], "unverified")
        self.case.grant("stop", **revoked)
        row = self.case.read(**proofs.callbacks(self.state, trusted=pins._replace(decisions=later)))["tasks"][0]
        self.assertEqual(row["decision"], "revision_mismatch")
        self.assertNotEqual(row["budget"], "within_budget")

    def test_altered_issued_fields_and_receipt_reuse(self):
        pins = self.sources()
        changed = self.put(dict(self.case.claims, native=dict(self.case.claims["native"], scope="other")))
        wrong = self.put({"other": self.files[self.billing][self.bill]})
        self.assertEqual(proofs.callbacks(self.state, trusted=proofs.Pins(changed, wrong)), {})
        swapped = dict(self.case.bills[self.bill], tasks=["other"])
        revised = self.put({self.bill: dict(request=swapped, source_sha256=self.provider)})
        self.assertNotIn("billing_verifier", proofs.callbacks(self.state, trusted=pins._replace(billing=revised)))

    def test_new_bill_without_local_event_prevents_old_balance(self):
        pins = self.sources()
        new = dict(self.case.bills[self.bill], billing_receipt="later", event_id="next",
                   observed_at=fixture.AT, quota_state="exhausted")
        later = self.put(dict(self.files[self.billing], later=dict(
            request=new, source_sha256=self.put({"test_only": "later"}))))
        readers = proofs.callbacks(self.state, trusted=pins._replace(billing=later))
        self.assertNotIn("billing_verifier", readers)
        self.assertNotEqual(self.case.read(**readers)["tasks"][0]["budget"], "within_budget")

    def test_handoff_pin_requires_chain_and_exact_receiver(self):
        pins = proofs.Pins(handoffs=self.transfers())
        readers = proofs.callbacks(self.state, trusted=pins)
        swapped = self.put(dict(self.case.pins, Portal=self.case.pins["03"]))
        self.assertEqual(proofs.callbacks(self.state, trusted=proofs.Pins(handoffs=swapped)), {})
        del self.files[self.case.pins["Portal"]]
        self.assertEqual(readers["handoff_verifier"](), {})
        self.assertEqual(self.case.read(**readers)["checks"]["D00-10"]["status"], "unverified")

    def test_synthetic_handoff_cannot_be_promoted_by_pins(self):
        pins = proofs.Pins(handoffs=self.transfers(scope="synthetic_only"))
        self.assertEqual(proofs.callbacks(self.state, trusted=pins), {})

    def test_matching_issuer_index_without_journal_is_insufficient(self):
        pins = self.sources()
        self.db.execute("DELETE FROM control_authority_event")
        self.assertEqual(proofs.callbacks(self.state, trusted=pins), {})

    def test_rejected_endpoint_never_counts(self):
        pins = proofs.Pins(handoffs=self.transfers(stop="reject"))
        self.assertEqual(proofs.callbacks(self.state, trusted=pins), {})

    def test_missing_native_record_and_unavailable_volume(self):
        pins = self.sources()
        self.db.execute("DELETE FROM control_events WHERE operation='authority.record_budget'")
        readers = proofs.callbacks(self.state, trusted=pins)
        self.assertEqual(set(readers), {"decision_verifier"})
        with patch.object(storage, "verify_state", side_effect=RuntimeError(fixture.PRIVATE)):
            self.assertEqual(proofs.callbacks(self.state, trusted=pins), {})
            self.assertIsNone(readers["decision_verifier"]("native"))

    def manifest(self, pins, **changes):
        data = dict(schema="portal-control-source-v1", scope="audit_only",
                    as_of="2026-01-05T09:00:00Z", expires_at="2026-01-05T11:00:00Z",
                    pins={k:v for k,v in pins._asdict().items() if v is not None})
        return self.put(data | changes)

    def test_host_three_sources_and_withdrawal(self):
        pins = self.sources()._replace(handoffs=self.transfers())
        anchor = self.manifest(pins)
        with patch.dict(proofs.os.environ, {proofs.HOST_PIN:anchor}), patch.object(storage, 'STATE', self.state):
            readers = proofs.callbacks(self.state)
            self.assertEqual(set(readers), {"billing_verifier","decision_verifier","handoff_verifier"})
            self.assertEqual(readers["decision_verifier"]("native"),self.case.claims["native"])
            self.assertEqual(readers["billing_verifier"](self.bill), self.case.bills[self.bill])
            self.assertEqual(readers["handoff_verifier"](), self.case.pins)
            self.assertEqual(proofs.callbacks(self.state.parent), {})
            del self.files[anchor]
            self.assertIsNone(readers["decision_verifier"]("native"))
            self.assertIsNone(readers["handoff_verifier"]())
            self.assertEqual(proofs.callbacks(self.state), {})

    def test_host_rejects_stale_future_or_wrong_policy(self):
        pins = self.sources()
        with patch.dict(proofs.os.environ, {}), patch.object(storage, 'STATE', self.state):
            for change in [dict(scope='execute'),dict(as_of='2026-01-05T10:00:01Z'),
                           dict(expires_at=fixture.AT),dict(approved=True),dict(schema='other')]:
                proofs.os.environ[proofs.HOST_PIN] = self.manifest(pins, **change)
                self.assertEqual(proofs.callbacks(self.state), {})
            for value in ("", "../other", "0"*64, self.manifest(proofs.Pins()),
                          self.manifest(proofs.Pins(pins.decisions,pins.decisions))):
                proofs.os.environ[proofs.HOST_PIN] = value
                self.assertEqual(proofs.callbacks(self.state), {})

    def test_host_partial_intake_does_not_keep_previous_readers(self):
        pins = self.sources()
        anchor = self.manifest(pins._replace(billing=None))
        with patch.dict(proofs.os.environ, {proofs.HOST_PIN:anchor}), patch.object(storage, 'STATE', self.state):
            old = proofs.callbacks(self.state)
            self.assertEqual(set(old), {"decision_verifier"})
            proofs.os.environ[proofs.HOST_PIN] = self.manifest(pins._replace(decisions=None))
            self.assertIsNone(old['decision_verifier']('native'))
            self.assertEqual(set(proofs.callbacks(self.state)), {"billing_verifier"})
