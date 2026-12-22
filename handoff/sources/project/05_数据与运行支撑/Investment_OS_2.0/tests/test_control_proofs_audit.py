"""Independent issuer and journal are both synthetic and confined to memory."""
from datetime import datetime
import json
import unittest
from unittest.mock import patch

import test_control_proofs as fixtures
from domains.control import proofs, readiness, storage


class ProofAudit(unittest.TestCase):
    def setUp(self):
        self.h = h = fixtures.Proofs()
        h.setUp()
        self.addCleanup(h.doCleanups)
        self.enterContext(patch.object(storage, "STATE", h.state))
        self.enterContext(patch.dict(proofs.os.environ, {proofs.HOST_PIN: ""}))

    def publish(self, pins, **changes):
        proofs.os.environ[proofs.HOST_PIN] = self.h.manifest(pins, **changes)

    def test_provider_contradicts_replayed_bill(self):
        h = self.h
        pins = h.sources()
        bill = h.case.bills[h.bill]
        for change in (dict(reference="other"), dict(used_minor=0), dict(version="v2"),
                       dict(native_ref="native"), dict(usage=dict(used_minor=10)),
                       dict(revision=True), dict(request=dict(bill, account="other"))):
            with self.subTest(change=change):
                source = h.put(dict(h.files[h.provider], **change))
                billing = h.put({h.bill: dict(request=bill, source_sha256=source)})
                self.assertNotIn("billing_verifier",
                                 proofs.callbacks(h.state, trusted=pins._replace(billing=billing)))

    def test_decision_original_contradicts_index_and_journal(self):
        h = self.h
        source = h.put(dict(native_ref="native", actor="test-human", scope="other"))
        h.case.grant("native", source_sha256=source)
        self.publish(proofs.Pins(decisions=h.put(h.case.claims)))
        self.assertEqual(proofs.callbacks(h.state), {})

    def test_identity_free_object_is_not_an_original(self):
        h = self.h
        h.case.grant("native", source_sha256=h.put(dict(approved=True)))
        self.publish(proofs.Pins(decisions=h.put(h.case.claims)))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "mismatch")

    def test_mixed_batches_cannot_make_one_handoff(self):
        h = self.h
        first = h.files[h.transfers()]
        second = h.files[h.transfers(key="different")]
        self.publish(proofs.Pins(handoffs=h.put(dict(first, Portal=second["Portal"]))))
        self.assertEqual(proofs.callbacks(h.state), {})

    def test_repeated_receipt_outside_issuer_resource(self):
        h = self.h
        pins = h.sources()
        h.case.write("authority.record_budget", dict(h.case.bills[h.bill],
                     resource_id="other", event_id="different"))
        self.assertNotIn("billing_verifier", proofs.callbacks(h.state, trusted=pins))

    def test_missing_anchor_no_access_and_invalid_manifest_no_replay(self):
        h = self.h
        pins = h.sources()
        with patch.object(proofs, "_artifact") as read:
            result = proofs.audit(h.state)
            self.assertEqual(result["manifest"], "missing_host_digest")
            self.assertEqual(set(result["channels"].values()), {"not_checked"})
            read.assert_not_called()
        with patch.object(proofs.service, "_transaction") as opened:
            for change in (dict(scope="execute"), dict(schema="v2"),
                           dict(as_of="2026-01-05T10:00:00.000001Z"),
                           dict(expires_at="2026-01-05T10:00:00Z")):
                self.publish(pins, **change)
                self.assertEqual(proofs.audit(h.state)["manifest"], "invalid")
            self.publish(pins._replace(decisions=pins.billing))
            self.assertEqual(proofs.audit(h.state)["manifest"], "invalid")
            opened.assert_not_called()

    def test_single_pass_read_only_and_redacted(self):
        h = self.h
        pins = h.sources()._replace(handoffs=h.transfers())
        self.publish(pins, as_of="2026-01-05T10:00:00Z")
        with (patch.object(proofs, "_artifact", wraps=h.artifact) as read,
              patch.object(proofs.service, "_transaction", wraps=h.transaction) as opened,
              patch.object(readiness, "_chain", wraps=readiness._chain) as replay):
            report = proofs.audit(h.state)
        self.assertEqual(report, dict(read_only=True, scope="audit_only", manifest="verified",
                                     channels=dict(decisions="verified", billing="verified", handoffs="verified")))
        opened.assert_called_once_with(h.state)
        self.assertEqual(replay.call_count, len(readiness.TARGETS))
        reads = [call.args[1] for call in read.call_args_list]
        for pin in (*pins, h.provider, *h.case.pins.values(), *(v["source_sha256"] for v in h.case.claims.values())):
            self.assertEqual(reads.count(pin), 1)
            self.assertNotIn(pin, json.dumps(report))

    def test_partial_intake_and_missing_original_independent(self):
        h = self.h
        pins = h.sources()
        self.publish(pins)
        del h.files[h.provider]
        result = proofs.audit(h.state)
        self.assertEqual(result["channels"], dict(decisions="verified", billing="mismatch", handoffs="missing"))
        self.assertNotIn(fixtures.fixture.PRIVATE, json.dumps(result))
        self.publish(proofs.Pins(handoffs=h.put({"01": h.files[h.transfers()]["01"]})))
        self.assertEqual(proofs.audit(h.state)["channels"]["handoffs"], "partial")

    def test_revoke_and_expiry_invalidate_live_readers(self):
        h = self.h
        pins = h.sources()
        self.publish(pins, expires_at="2026-01-05T12:00:00Z")
        readers = proofs.callbacks(h.state)
        proofs.datetime.now.return_value = datetime.fromisoformat("2026-01-05T11:00:00Z")
        self.assertIsNone(readers["decision_verifier"]("native"))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "inactive")
        proofs.datetime.now.return_value = datetime.fromisoformat(fixtures.fixture.AT)
        h.case.grant("stop", **dict(h.case.claims["native"], revision=2, disposition="revoke",
                                    source_sha256=h.put(dict(native_ref="stop"))))
        self.assertIsNone(readers["decision_verifier"]("native"))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "mismatch")
        self.publish(pins._replace(decisions=h.put(h.case.claims)))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "inactive")
        self.assertIsNone(proofs.callbacks(h.state)["decision_verifier"]("native"))

    def test_withdrawn_during_audit_discards_every_channel(self):
        h = self.h
        self.publish(h.sources())

        def withdraw(root, pin):
            if pin == h.provider:
                proofs.os.environ.pop(proofs.HOST_PIN)
            return h.artifact(root, pin)

        with patch.object(proofs, "_artifact", side_effect=withdraw):
            report = proofs.audit(h.state)
        self.assertEqual(report["manifest"], "invalid")
        self.assertEqual(set(report["channels"].values()), {"not_checked"})

    def test_duplicate_source_and_event_identity(self):
        h = self.h
        pins = h.sources()
        h.case.grant("extra", decision_id="other", source_sha256=h.case.claims["native"]["source_sha256"])
        self.publish(pins._replace(decisions=h.put(h.case.claims)))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "mismatch")
        h.db.execute("UPDATE control_authority_event SET event_id='other' WHERE kind='budget'")
        self.assertEqual(proofs.audit(h.state)["channels"]["billing"], "mismatch")

    def test_original_revocation_marker_overrides_grant(self):
        h = self.h
        source = h.put(dict(native_ref="native", revoked=True))
        h.case.grant("native", source_sha256=source)
        self.publish(proofs.Pins(decisions=h.put(h.case.claims)))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "mismatch")

    def test_subset_of_decisions_is_not_full_coverage(self):
        h = self.h
        pins = h.sources()
        self.publish(pins._replace(decisions=h.put({"native": h.case.claims["native"]})))
        self.assertEqual(proofs.audit(h.state)["channels"]["decisions"], "partial")
        readers = proofs.callbacks(h.state)
        self.assertEqual(readers["decision_verifier"]("native"), h.case.claims["native"])
        self.assertIsNone(readers["decision_verifier"]("terms"))
        self.assertEqual(h.case.read(**readers)["tasks"][0]["budget"], "unverified")

    def test_valid_revisions_and_explicit_usage(self):
        h = self.h
        pins = h.sources()
        source = h.put(dict(native_ref="update", claims=dict(actor="test-human", revision=2,
                           object_version="v2", valid_from="2026-01-05T10:00:00+01:00")))
        h.case.grant("update", revision=2, object_version="v2", source_sha256=source)
        bill = h.case.bills[h.bill]
        provider = h.put(dict(reference=h.bill, request=bill))
        billing = h.put({h.bill: dict(request=bill, source_sha256=provider)})
        self.publish(pins._replace(decisions=h.put(h.case.claims), billing=billing))
        self.assertEqual(proofs.audit(h.state)["channels"],
                         dict(decisions="verified", billing="verified", handoffs="missing"))
        self.assertEqual(h.case.read(**proofs.callbacks(h.state))["tasks"][0]["decision"], "revision_mismatch")

    def test_journal_unavailable_never_echoes_private_identifiers(self):
        h = self.h
        self.publish(h.sources())
        with patch.object(proofs.service, "_transaction", side_effect=RuntimeError(fixtures.fixture.PRIVATE)):
            result = proofs.audit(h.state)
        self.assertEqual(result["channels"], dict(decisions="unavailable", billing="unavailable", handoffs="missing"))
        self.assertNotIn(fixtures.fixture.PRIVATE, json.dumps(result))
