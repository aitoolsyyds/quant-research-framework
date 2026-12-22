"""Fixed examples only. No services, jobs, business databases or market data."""
import hashlib
import json
import sqlite3
import unittest
from unittest.mock import patch
from contextlib import closing
from pathlib import Path

from domains.control import contracts


NOW = "2026-12-10T00:00:00Z"
AS_OF = "2026-12-08T02:06:00+05:00"
PACK = Path(__file__).resolve().parents[2] / "项目地图/V1.2_P1共用测试包_1.0.0"
PIN = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"


def checksum(value):
    encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def run_example(identifier="run-1"):
    return dict(schema_version="1.0.0", run_id=identifier, source_ref="synthetic://case-1",
                as_of=AS_OF, component="02", task_id="fixture-check", command=["fixture-check", "case-1"],
                environment={"python": "3.12", "platform": "fixture"}, code_version="rev-1",
                config={"version": "v1", "digest": checksum({"limit": 1})},
                inputs={"sample": checksum(["a", "b"])}, feedback_ids=["fb-1"],
                sample_window=["2026-12-07T00:00:00Z", "2026-12-07T21:06:00Z"],
                ledger={"ledger_id": "L1", "event_upper_seq": 4, "digest": checksum("snapshot")},
                exit_code=0, artifacts={"result": checksum(["a", "b"])},
                evidence_ref="synthetic://logs/" + identifier, scope="synthetic_only")


def score():
    return dict(transfer_id="t", run_id="run-1", schema_version="1.0.0", as_of=AS_OF,
                source_ref="synthetic://SCORES-A", sender="02", receiver="03", object_type="FactorScore",
                data=dict(instrument_id="SIM-US-001", symbol="TESTA", score="0.800000",
                          missing_reason=None, signal_available_at="2026-12-07T21:06:00Z"))


class Contracts(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("BEGIN IMMEDIATE")
        contracts.install(self.db)

    def call(self, action, payload, now=NOW):
        return contracts.handle(self.db, action, payload, now=now)

    def receive(self, packet, key="r"):
        return self.call("receive", dict(receipt_id=key, transfer_id="t", receiver="03", packet=packet))

    def test_D00_08_ok(self):
        run = run_example()
        saved = self.call("record_run", run)
        self.assertEqual(saved["digest"], checksum(run))
        self.assertEqual(saved["status"], "recorded")
        self.assertEqual(self.call("get_run", {"run_id": "run-1"})["manifest"], run)
        failed = dict(run, run_id="failed", failure="fixture error", exit_code=2, artifacts={})
        self.assertEqual(self.call("record_run", failed)["status"], "failed")
        self.assertEqual(self.call("get_run", {"run_id": "failed"})["manifest"], failed)

    def test_D00_08_error(self):
        run = run_example()
        del run["environment"]
        run["inputs"] = {}
        result = self.call("record_run", run)
        self.assertEqual(result["status"], "gap")
        self.assertEqual(set(result["gaps"]), {"environment", "inputs"})
        self.call("record_run", run_example("other"))
        check = self.call("verify_run", {"run_id": "run-1", "replay_id": "other"})
        self.assertEqual(check["status"], "gap")

    def test_D00_08_acceptance(self):
        run = run_example()
        self.call("record_run", run)
        replay = run_example("replay")
        replay["artifacts"] = {"result": hashlib.sha256(b'["a","b"]').hexdigest()}
        self.call("record_run", replay)
        result = self.call("verify_run", {"run_id": "run-1", "replay_id": "replay"})
        self.assertEqual(result["status"], "match")
        self.assertEqual(result["differences"], [])
        self.assertEqual(result["evidence_refs"], ["synthetic://logs/run-1", "synthetic://logs/replay"])
        for field, value in (("artifacts", {"result": "0"*64}), ("ledger", dict(run["ledger"], event_upper_seq=5)),
                             ("config", dict(run["config"], version="v2")), ("feedback_ids", [])):
            with self.subTest(field=field):
                self.call("record_run", dict(run_example(field), **{field: value}))
                diff = self.call("verify_run", {"run_id": "run-1", "replay_id": field})
                self.assertEqual((diff["status"], diff["differences"]), ("mismatch", [field]))
        with self.assertRaises(ValueError):
            self.call("verify_run", {"run_id": "run-1", "replay_id": "run-1"})

    def test_D00_10_ok(self):
        sent = self.call("send", score())
        self.assertEqual(sent["status"], "sent")
        packet = sent["packet"]
        self.assertEqual(packet, dict(score(), digest=checksum(score())))
        receipt = self.receive(packet)
        self.assertEqual(receipt["status"], "received")
        self.assertEqual(receipt["digest"], packet["digest"])
        history = self.call("history", {"transfer_id": "t"})
        self.assertEqual(history["receipts"], [receipt])
        self.assertEqual(history["endpoint_receipts"], [])

    def test_D00_10_error(self):
        packet = self.call("send", score())["packet"]
        self.assertEqual(self.call("history", {"transfer_id": "t"})["receipts"], [])
        with self.assertRaises(ValueError):
            self.call("receive", {"transfer_id": "t", "received": True})
        bad = dict(packet, data=dict(packet["data"], score="0.700000"))
        self.assertEqual(self.receive(bad)["reason"], "CHECKSUM_MISMATCH")
        bad["digest"] = checksum({k: v for k, v in bad.items() if k != "digest"})
        self.assertEqual(self.receive(bad, "rehashed")["reason"], "ID_CONTENT_CONFLICT")
        self.assertTrue(all(r["status"] == "rejected" for r in self.call("history", {"transfer_id": "t"})["receipts"]))

    def test_D00_10_acceptance(self):
        pack = self.call("pack", {})
        self.assertEqual(pack["manifest_sha256"], PIN)
        self.assertEqual(pack["sha256"], json.loads((PACK / "manifest.json").read_bytes())["sha256"])
        self.assertEqual(pack["fixture"], json.loads((PACK / "fixture.json").read_bytes()))
        self.assertEqual(pack["expected"], json.loads((PACK / "expected.json").read_bytes()))
        self.assertEqual(sum(map(len, pack["fixture"]["records"].values())), 32)
        for receiver in ("01", "02", "03", "04", "Portal"):
            with self.subTest(receiver=receiver):
                body = dict(score(), sender="05", receiver=receiver, transfer_id=receiver,
                            object_type="DataSnapshot", data=pack, source_ref="P1")
                packet = self.call("send", body)["packet"]
                for index, (change, reason) in enumerate([
                    ({"schema_version": "0.9.0"}, "VERSION_MISMATCH"),
                    ({"unknown": 1}, "FIELD_INVALID"),
                    ({"data": dict(pack, manifest_sha256="0"*64)}, "CHECKSUM_MISMATCH"),
                    ({"digest": None}, "CHECKSUM_MISSING"), ({}, None)
                ]):
                    observed = dict(packet, **change)
                    if not observed["digest"]:
                        del observed["digest"]
                    result = self.call("receive", dict(transfer_id=receiver, receiver=receiver,
                                       receipt_id=f"{receiver}-{index}", packet=observed))
                    self.assertEqual(result.get("reason"), reason)
                    self.assertEqual(result["status"], "rejected" if reason else "received")
                history = self.call("history", {"transfer_id": receiver})
                self.assertEqual([r["status"] for r in history["receipts"]], ["rejected"]*4 + ["received"])
                self.assertEqual(history["endpoint_receipts"], [])

    def test_endpoint_requires_consumer_input_and_output_evidence(self):
        packet = self.call("send", score())["packet"]
        receipt = self.receive(packet)
        fields = ("schema_version", "transfer_id", "receiver", "digest", "run_id", "receipt_id")
        result = {k: receipt[k] for k in fields}
        for status in ("accepted", "rejected"):
            result["status"] = status
            run = dict(run_example(status), component="03", inputs={"t": checksum(score())})
            if status == "rejected":
                result["reason"] = "MISSING_BATCH"
                run.update(exit_code=2, failure="MISSING_BATCH")
            run["artifacts"] = {"receipt": checksum(result)}
            saved = self.call("record_run", run)
            evidence = dict(receipt_id="r", receiver_run_id=status,
                            receiver_run_digest=saved["digest"], result=result)
            for invalid in (dict(evidence, receiver_run_digest="0"*64),
                            dict(evidence, result=dict(result, digest="0"*64)),
                            dict(evidence, result=dict(result, schema_version="0.9.0")),
                            dict(evidence, result=dict(result, accepted=True))):
                with self.assertRaises(ValueError):
                    self.call("record_endpoint", invalid)
            for name, override in (("foreign", {"component": "01"}),
                                   ("unrelated", {"inputs": {"t": "0"*64}}),
                                   ("tamper", {"artifacts": {"receipt": "0"*64}})):
                other = dict(run, run_id=name + status, **override)
                saved = self.call("record_run", other)
                with self.assertRaises(ValueError):
                    self.call("record_endpoint", dict(evidence, receiver_run_id=other["run_id"],
                                                       receiver_run_digest=saved["digest"]))
            actual = self.call("record_endpoint", evidence)
            self.assertEqual(actual["status"], status)
            self.assertEqual(actual["scope"], "synthetic_only")
            self.assertEqual(actual, self.call("record_endpoint", evidence))
        history = self.call("history", {"transfer_id": "t"})
        self.assertEqual([r["status"] for r in history["endpoint_receipts"]], ["accepted", "rejected"])
        self.assertEqual(history["endpoint_receipts"][1]["result"]["reason"], "MISSING_BATCH")

    def test_all_object_types_with_independent_p1_fields(self):
        fixture = json.loads((PACK / "fixture.json").read_bytes())["records"]
        run = self.call("record_run", run_example())
        examples = [
            ("RunRecord", "00", {"manifest_digest": run["digest"]}),
            ("Policy", "01", fixture["config"][0]["data"]),
            ("Policy", "01", fixture["config"][1]["data"]),
            ("ResearchCard", "01", fixture["judgment"][0]["data"]),
            ("FactorScore", "02", fixture["score_batch"][0]["data"]["rows"][-1]),
            ("PortfolioTarget", "02", fixture["target"][0]["data"]),
            ("RiskDecision", "03", {"target_id": "TARGET-01", "decision": "hold", "reason": "review"}),
            ("OrderIntent", "03", dict(intent_id="I", target_id="T", instrument_id="X", side="buy", quantity="4.000000")),
            ("ExecutionEvent", "03", dict(fixture["order_case"][0]["data"]["events"][1], intent_id="I")),
            ("LedgerSnapshot", "03", fixture["ledger"][0]["data"]),
            ("PerformanceReport", "04", fixture["report"][0]["data"]),
            ("Experiment", "04", dict(experiment_id="e", hypothesis="synthetic", result_digest=checksum("x"))),
        ]
        for i, (kind, owner, data) in enumerate(examples):
            with self.subTest(kind=kind, example=i):
                cutoff = NOW if kind in {"ExecutionEvent", "LedgerSnapshot", "PerformanceReport"} else AS_OF
                body = dict(score(), transfer_id=str(i), object_type=kind, sender=owner,
                            as_of=cutoff, receiver="Portal", data=data)
                packet = self.call("send", body)["packet"]
                self.assertEqual(packet["data"], data)
                self.assertEqual(packet["as_of"], cutoff)
                for bad in (dict(body, data=dict(data, unknown="x")), dict(body, sender="Portal")):
                    with self.assertRaises(ValueError):
                        self.call("send", dict(bad, transfer_id="invalid"))

    def test_exact_decimals_reasons_and_time(self):
        body = score()
        packet = self.call("send", body)["packet"]
        for i, patch in enumerate([{"score": n} for n in (None, 0.8, True, "NaN", "1e-7", "0.80", "0.8000000")]
                                  + [{"missing_reason": "unknown"}, {"score": None, "missing_reason": " "},
                                     {"signal_available_at": "2026-12-07T21:06:00.000001Z"},
                                     {"signal_available_at": "2026-12-07T21:06:00"}]):
            with self.subTest(patch=patch):
                incoming = dict(packet, data=dict(packet["data"], **patch))
                rejected = self.receive(incoming, str(i))
                self.assertIn(rejected["reason"], {"FIELD_INVALID", "SIGNAL_NOT_AVAILABLE"})
        sample = json.loads((PACK / "fixture.json").read_bytes())["records"]["ledger"][0]["data"]
        for bad in ({"quantity": 1}, {"quantity": "1.0"}, {"cash": 4.2}, {"cash": "1.234"},
                    {"cash": "NaN"}, {"event_upper_seq": True}):
            with self.assertRaises(ValueError):
                self.call("send", dict(body, transfer_id="bad", sender="03", object_type="LedgerSnapshot",
                                       as_of=NOW, data=dict(sample, **bad)))
        for stamp in ("2026-12-08", "2026-12-08T04:00:00", "2026-12-08T04:00:00+01:60",
                      "2026-11-31T00:00:00Z", "2026-12-08T04:00:00.0000001Z"):
            with self.assertRaises(ValueError):
                self.call("record_run", dict(run_example(), as_of=stamp))

    def test_retries_conflicts_and_outer_transaction(self):
        contracts.install(self.db)
        self.assertTrue(self.db.in_transaction)
        run = run_example()
        original = self.call("record_run", run)
        sent = self.call("send", score())
        packet = sent["packet"]
        receipt = self.receive(packet)
        changes = self.db.total_changes
        later = "2026-12-11T00:00:00Z"
        self.assertEqual(self.call("record_run", dict(reversed(list(run.items()))), later), original)
        self.assertEqual(self.call("send", score(), later), sent)
        self.assertEqual(self.receive(packet), receipt)
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            self.call("record_run", dict(run, code_version="rev2"))
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            self.call("send", dict(score(), receiver="04"))
        with self.assertRaisesRegex(ValueError, "ID_CONTENT_CONFLICT"):
            self.receive(dict(packet, digest="0"*64))
        self.assertEqual(self.call("history", {"transfer_id": "t"})["receipts"], [receipt])
        self.assertEqual(self.db.total_changes, changes)
        self.db.rollback()
        self.assertFalse(self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall())

    def test_no_outbox_no_valid_delivery(self):
        forged = dict(score(), digest=checksum(score()))
        self.assertEqual(self.receive(forged)["reason"], "SEND_MISSING")
        self.call("send", score())
        self.assertEqual(self.receive(forged)["reason"], "SEND_MISSING")
        self.assertEqual(self.receive(forged, "retry")["status"], "received")

    def test_evidence_corruption_and_invalid_requests(self):
        for patch in ({"exit_code": False}, {"exit_code": 2}, {"role": "admin"},
                      {"ledger": None}, {"sample_window": [NOW, AS_OF]}, {"inputs": {"x": "bad"}}):
            with self.assertRaises(ValueError):
                self.call("record_run", dict(run_example(), **patch))
        self.call("record_run", run_example())
        self.db.execute("UPDATE control_contracts SET body='{}' WHERE kind='run'")
        with self.assertRaisesRegex(ValueError, "EVIDENCE_CORRUPT"):
            self.call("get_run", {"run_id": "run-1"})

    def test_policy_time_follows_status(self):
        base = json.loads((PACK / "fixture.json").read_bytes())["records"]["config"][0]["data"]
        for i, change in enumerate(({"effective_at": None}, {"status": "draft"},
                                    {"effective_at": "2026-12-07T21:06:01Z"})):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.call("send", dict(score(), transfer_id=str(i), object_type="Policy", sender="01",
                                       data=dict(base, **change)))

    def test_compare_instants_without_losing_local_offsets(self):
        self.call("record_run", run_example())
        replay = dict(run_example("utc"), as_of="2026-12-07T21:06:00Z",
                      sample_window=["2026-12-07T11:00:00+11:00", AS_OF])
        self.call("record_run", replay)
        result = self.call("verify_run", {"run_id": "run-1", "replay_id": "utc"})
        self.assertEqual(result["status"], "match")
        self.assertEqual(self.call("get_run", {"run_id": "utc"})["manifest"], replay)

    def test_equal_but_incorrect_pack_digests_do_not_verify(self):
        expected = self.call("pack", {})["sha256"]["expected.json"]
        for field in ("inputs", "artifacts"):
            with self.subTest(field=field):
                for key in ("a", "b"):
                    run = dict(run_example(field + key), command=["contracts.pack"],
                               inputs={"manifest.json": PIN}, artifacts={"expected.json": expected})
                    run[field] = {next(iter(run[field])): "0" * 64}
                    self.call("record_run", run)
                check = self.call("verify_run", dict(run_id=field + "a", replay_id=field + "b"))
                self.assertEqual(check["status"], "mismatch")
                self.assertIn(field, check["differences"])

    def test_projected_synthetic_score_cannot_become_real(self):
        pack = self.call("pack", {})
        data = pack["fixture"]["records"]["score_batch"][0]["data"]["rows"][0]
        producer = dict(run_example(), inputs={"manifest.json": PIN}, artifacts={"score": checksum(data)})
        self.call("record_run", producer)
        packet = self.call("send", dict(score(), data=data, source_ref=producer["source_ref"]))["packet"]
        receipt = self.receive(packet)
        result = {k: receipt[k] for k in ("schema_version", "transfer_id", "receiver", "digest",
                                         "run_id", "receipt_id")}
        result["status"] = "accepted"
        run = dict(run_example("consumer"), component="03", scope="real",
                   inputs={"t": receipt["digest"]}, artifacts={"receipt": checksum(result)})
        saved = self.call("record_run", run)
        with self.assertRaisesRegex(ValueError, "SCOPE_MISMATCH"):
            self.call("record_endpoint", dict(receipt_id="r", receiver_run_id="consumer",
                                              receiver_run_digest=saved["digest"], result=result))
        self.assertEqual(self.call("history", {"transfer_id": "t"})["endpoint_receipts"], [])

    def test_non_synthetic_receipt_needs_traceable_inputs_and_actual_producer_output(self):
        pack = self.call("pack", {})
        source = dict(score(), transfer_id="upstream", run_id="synthetic")
        self.call("record_run", run_example("synthetic"))
        upstream = self.call("send", source)["packet"]
        for key, error in (("missing", "SCOPE_MISMATCH"), ("other_output", "RUN_MISMATCH"),
                           ("producer_pack", "SCOPE_MISMATCH"), ("consumer_pack", "SCOPE_MISMATCH"),
                           ("fixture_only", "SCOPE_MISMATCH"), ("indirect", "SCOPE_MISMATCH"), ("bound", None)):
            with self.subTest(key=key):
                payload = dict(score(), transfer_id=key, run_id=key, data=dict(score()["data"], symbol="EXAMPLE"))
                producer = dict(run_example(key), scope="real", artifacts={"score": checksum(payload["data"])})
                if key == "other_output":
                    producer["artifacts"] = {"other": checksum("other")}
                if key == "producer_pack":
                    producer["inputs"] = {"manifest.json": PIN}
                if key == "fixture_only":
                    producer["inputs"] = {"renamed": pack["sha256"]["fixture.json"]}
                if key == "indirect":
                    producer["inputs"] = {"alias": upstream["digest"]}
                if key != "missing":
                    self.call("record_run", producer)
                packet = self.call("send", payload)["packet"]
                received = self.call("receive", dict(receipt_id=key, transfer_id=key, receiver="03", packet=packet))
                result = {k: received[k] for k in ("schema_version", "transfer_id", "receiver", "digest",
                                                   "run_id", "receipt_id")}
                result["status"] = "accepted"
                inputs = {key: packet["digest"]}
                if key == "consumer_pack":
                    inputs["manifest.json"] = PIN
                consumer = dict(run_example("consumer-" + key), component="03", scope="real",
                                inputs=inputs, artifacts={"receipt": checksum(result)})
                saved = self.call("record_run", consumer)
                evidence = dict(receipt_id=key, receiver_run_id=consumer["run_id"],
                                receiver_run_digest=saved["digest"], result=result)
                if error:
                    with self.assertRaisesRegex(ValueError, error):
                        self.call("record_endpoint", evidence)
                    self.assertEqual(self.call("history", {"transfer_id": key})["endpoint_receipts"], [])
                else:
                    self.assertEqual(self.call("record_endpoint", evidence)["status"], "accepted")

    def real_score_endpoint(self, key, upstream_digest, *, status="accepted", extra_inputs=None):
        payload = dict(score(), transfer_id=key, run_id=key)
        self.call("record_run", dict(run_example(key), scope="real", inputs=dict(extra_inputs or {}, alias=upstream_digest),
                                     artifacts={"score": checksum(payload["data"])}))
        packet = self.call("send", payload)["packet"]
        receipt = self.call("receive", dict(transfer_id=key, receiver="03", receipt_id=key, packet=packet))
        result = {k: receipt[k] for k in ("schema_version", "transfer_id", "receiver", "digest",
                                          "run_id", "receipt_id")}
        result["status"] = status
        if status == "rejected":
            result["reason"] = "MISSING_BATCH"
        consumer = dict(run_example("consumer-" + key), component="03", scope="real",
                        inputs={key: packet["digest"]}, artifacts={"receipt": checksum(result)})
        saved = self.call("record_run", consumer)
        return dict(receipt_id=key, receiver_run_id=consumer["run_id"],
                    receiver_run_digest=saved["digest"], result=result)

    def assert_blocked_input(self, key, value):
        evidence = self.real_score_endpoint(key, value)
        with self.assertRaisesRegex(ValueError, "SCOPE_MISMATCH|INBOX_NOT_RECEIVED"):
            self.call("record_endpoint", evidence)
        self.assertEqual(self.call("history", {"transfer_id": key})["endpoint_receipts"], [])

    def test_whole_packet_hash_cannot_hide_synthetic_upstream(self):
        pack = self.call("pack", {})
        for name, content in (("pack", pack), ("fixture", pack["fixture"]), ("expected", pack["expected"])):
            with self.subTest(content=name):
                self.assert_blocked_input("canonical-" + name, checksum(content))
        self.call("record_run", dict(run_example("fixture"), component="05", inputs={"manifest.json": PIN},
                                     artifacts={"pack": checksum(pack)}))
        body = dict(score(), transfer_id="pack", run_id="fixture", sender="05", receiver="02",
                    object_type="DataSnapshot", data=pack)
        packet = self.call("send", body)["packet"]
        with self.subTest(stage="sent"):
            self.assert_blocked_input("sent-only", checksum(packet))
        receipt = self.call("receive", dict(transfer_id="pack", receiver="02", receipt_id="pack", packet=packet))
        self.assertEqual(receipt["observed_sha256"], checksum(packet))
        for field in ("digest", "observed_sha256"):
            with self.subTest(field=field):
                self.assert_blocked_input("fixture-" + field, receipt[field])

    def test_endpoint_accepts_independent_input_without_the_example_directory(self):
        with patch.object(contracts, "PACK_DIR", PACK / "absent"):
            request = self.real_score_endpoint("ordinary", checksum("independent input"))
            self.assertEqual(self.call("record_endpoint", request)["status"], "accepted")
            with self.assertRaisesRegex(ValueError, "CHECKSUM_MISSING"):
                self.call("pack", {})

    def test_renamed_examples_stay_excluded_without_the_example_directory(self):
        pack = self.call("pack", {})
        manifest = json.loads((PACK / "manifest.json").read_bytes())
        examples = [PIN, checksum(manifest), pack["sha256"]["fixture.json"],
                    pack["sha256"]["expected.json"], checksum(pack), checksum(pack["fixture"]),
                    checksum(pack["expected"]), checksum(pack["fixture"]["records"])]
        with patch.object(contracts, "PACK_DIR", PACK / "absent"):
            for index, pin in enumerate(examples):
                with self.subTest(pin=pin):
                    self.assert_blocked_input("alias-" + str(index), pin)

    def test_example_records_inside_snapshot_cannot_become_an_upstream_source(self):
        records = self.call("pack", {})["fixture"]["records"]
        data = dict(snapshot_id="alias", rule_version="r1", available_at=AS_OF,
                    records_digest=checksum(records))
        body = dict(score(), sender="05", object_type="DataSnapshot", transfer_id="feed",
                    run_id="feed", receiver="02", data=data)
        self.call("record_run", dict(run_example("feed"), component="05", scope="real",
                                     artifacts={"snapshot": checksum(body)}))
        packet = self.call("send", body)["packet"]
        receipt = self.call("receive", dict(transfer_id="feed", receiver="02",
                                            receipt_id="feed", packet=packet))
        self.assertEqual(receipt["status"], "received")
        self.assert_blocked_input("nested", packet["digest"])

    def test_renamed_example_artifact_cannot_pass_as_a_real_replay(self):
        artifact = self.call("pack", {})["sha256"]["expected.json"]
        for key in ("original", "second"):
            self.call("record_run", dict(run_example(key), scope="real", artifacts={"other": artifact}))
        result = self.call("verify_run", dict(run_id="original", replay_id="second"))
        self.assertEqual(result["status"], "mismatch")
        self.assertIn("artifacts", result["differences"])

    def test_rejected_packets_do_not_become_ordinary_inputs_after_a_valid_retry(self):
        data = dict(snapshot_id="snap", rule_version="r1", available_at=AS_OF, records_digest=checksum(["row"]))
        body = dict(score(), run_id="source", sender="05", receiver="02", object_type="DataSnapshot", data=data)
        self.call("record_run", dict(run_example("source"), component="05", scope="real",
                                     artifacts={"snapshot": checksum(body)}))
        packet = self.call("send", body)["packet"]
        bad = dict(packet, data=dict(data, snapshot_id="other"))
        rejected = self.call("receive", dict(transfer_id="t", receiver="02", receipt_id="bad", packet=bad))
        self.assertEqual(rejected["reason"], "CHECKSUM_MISMATCH")
        wrong = self.call("receive", dict(transfer_id="t", receiver="02", receipt_id="bad-hash",
                                          packet=dict(packet, digest="0" * 64)))
        self.assertEqual(wrong["digest"], packet["digest"])
        self.assert_blocked_input("no-valid-delivery", checksum(packet))
        retry = self.call("receive", dict(transfer_id="t", receiver="02", receipt_id="retry", packet=packet))
        self.assertEqual(retry["status"], "received")
        self.assert_blocked_input("bad-wire", wrong["observed_sha256"])
        for field in ("digest", "observed_sha256"):
            with self.subTest(field=field):
                self.assert_blocked_input("bad-" + field, rejected[field])
            with self.subTest(valid=field):
                evidence = self.real_score_endpoint("ok-" + field, retry[field])
                self.assertEqual(self.call("record_endpoint", evidence)["status"], "accepted")

    def test_missing_send_and_endpoint_rejection_are_not_upstream_evidence(self):
        orphan = self.receive(dict(score(), digest=checksum(score())))
        self.assertEqual(orphan["reason"], "SEND_MISSING")
        for field in ("digest", "observed_sha256"):
            with self.subTest(field=field):
                self.assert_blocked_input("orphan-" + field, orphan[field])
        rejected = self.real_score_endpoint("declined", checksum("normal input"), status="rejected")
        self.assertEqual(self.call("record_endpoint", rejected)["status"], "rejected")
        packet = self.call("history", {"transfer_id": "declined"})["sent"]["packet"]
        for i, value in enumerate((packet["digest"], checksum(packet))):
            with self.subTest(alias=i):
                self.assert_blocked_input("declined-" + str(i), value)

    def test_two_independent_pack_reads_match_the_pinned_output(self):
        expected = hashlib.sha256((PACK / "expected.json").read_bytes()).hexdigest()
        for index in ("first", "second"):
            ref = run_example(index)
            ref.update(command=["contracts.pack"], inputs={"manifest.json": PIN})
            with closing(sqlite3.connect(":memory:")) as db:
                pack = contracts.handle(db, "pack", {}, now=NOW)
            ref["artifacts"] = {"expected.json": pack["sha256"]["expected.json"]}
            self.assertEqual(ref["artifacts"]["expected.json"], expected)
            self.call("record_run", ref)
        self.assertEqual(self.call("verify_run", {"run_id": "first", "replay_id": "second"})["status"], "match")

    def test_p1_endpoint_evidence_is_always_synthetic(self):
        pack = self.call("pack", {})
        for receiver in ("01", "02", "03", "04", "Portal"):
            body = dict(score(), sender="05", receiver=receiver, transfer_id=receiver,
                        object_type="DataSnapshot", data=pack, source_ref="P1")
            packet = self.call("send", body)["packet"]
            receipt = self.call("receive", dict(transfer_id=receiver, receiver=receiver,
                                                receipt_id=receiver, packet=packet))
            self.assertEqual(receipt["manifest_sha256"], PIN)
            self.assertEqual(receipt["as_of"], AS_OF)
            result = dict(schema_version="1.0.0", transfer_id=receiver, receiver=receiver,
                          digest=checksum(body), run_id="run-1", receipt_id=receiver, status="accepted")
            for scope in ("real", "synthetic_only"):
                run = dict(run_example(receiver + scope), component=receiver, scope=scope,
                           inputs={receiver: checksum(body)}, artifacts={"receipt": checksum(result)})
                run_record = self.call("record_run", run)
                request = dict(receipt_id=receiver, receiver_run_id=run["run_id"],
                               receiver_run_digest=run_record["digest"], result=result)
                if scope == "real":
                    with self.assertRaises(ValueError):
                        self.call("record_endpoint", request)
                else:
                    self.assertEqual(self.call("record_endpoint", request)["manifest_sha256"], PIN)
            history = self.call("history", {"transfer_id": receiver})
            self.assertEqual([r["scope"] for r in history["endpoint_receipts"]], ["synthetic_only"])

    def test_snapshot_reference_and_missing_fields(self):
        data = {"snapshot_id": "snap", "rule_version": "r1", "available_at": AS_OF,
                "records_digest": checksum(["row"])}
        body = dict(score(), sender="05", object_type="DataSnapshot", data=data)
        packet = self.call("send", body)["packet"]
        bad = dict(packet)
        del bad["source_ref"]
        rejection = self.receive(bad)
        self.assertEqual(rejection["status"], "rejected")
        self.assertEqual(rejection["missing_fields"], ["source_ref"])
        self.assertEqual(self.receive(packet, "retry")["status"], "received")
        with self.assertRaises(ValueError):
            self.call("send", dict(body, transfer_id="later", data=dict(data, available_at=NOW)))

    def test_bad_packet_reports_what_changed_without_copying_unknown_values(self):
        packet = self.call("send", score())["packet"]
        rejection = self.receive(dict(packet, unknown="private", schema_version="0.9.0"))
        self.assertEqual(rejection["observed_schema_version"], "0.9.0")
        self.assertEqual(rejection["differences"], ["schema_version", "unknown"])
        self.assertNotIn("private", json.dumps(rejection))

    def test_replay_rejects_shared_evidence_and_failed_runs(self):
        first = run_example()
        self.call("record_run", first)
        self.call("record_run", dict(first, run_id="copy"))
        with self.assertRaises(ValueError):
            self.call("verify_run", {"run_id": "run-1", "replay_id": "copy"})
        for name in ("a", "b"):
            self.call("record_run", dict(run_example(name), exit_code=4, failure="no output", artifacts={}))
        self.assertEqual(self.call("verify_run", {"run_id": "a", "replay_id": "b"})["status"], "failed")

    def test_repeated_read_only_queries(self):
        self.call("record_run", run_example())
        self.call("record_run", run_example("other"))
        self.call("send", score())
        changes = self.db.total_changes
        self.db.execute("PRAGMA query_only=ON")
        for _ in range(2):
            self.call("get_run", {"run_id": "run-1"})
            self.call("verify_run", {"run_id": "run-1", "replay_id": "other"})
            self.call("pack", {})
            self.call("history", {"transfer_id": "t"})
        self.assertEqual(changes, self.db.total_changes)

    def test_sent_only_input_needs_receipt_from_intended_component(self):
        data = dict(snapshot_id="source", rule_version="r1", available_at=AS_OF,
                    records_digest=checksum(["independent row"]))
        self.call("record_run", dict(run_example("snapshot"), component="05", scope="real",
                                     artifacts={"snapshot": checksum(data)}))
        for receiver in ("02", "01"):
            key = "snapshot-" + receiver
            body = dict(score(), run_id="snapshot", sender="05", receiver=receiver,
                        transfer_id=key, object_type="DataSnapshot", data=data)
            packet = self.call("send", body)["packet"]
            for i, alias in enumerate((packet["digest"], checksum(packet))):
                with self.subTest(receiver=receiver, delivered=False, alias=i):
                    self.assert_blocked_input(f"sent-{receiver}-{i}", alias)
            receipt = self.call("receive", dict(transfer_id=key, receiver=receiver,
                                                receipt_id=key, packet=packet))
            self.assertEqual(receipt["status"], "received")
            for i, alias in enumerate((packet["digest"], checksum(packet))):
                with self.subTest(receiver=receiver, delivered=True, alias=i):
                    if receiver != "02":
                        self.assert_blocked_input(f"other-route-{i}", alias)
                    else:
                        evidence = self.real_score_endpoint(f"delivered-{i}", alias)
                        self.assertEqual(self.call("record_endpoint", evidence)["status"], "accepted")

    def test_same_body_is_not_proof_of_delivery(self):
        data = dict(snapshot_id="shared", rule_version="r1", available_at=AS_OF,
                    records_digest=checksum(["shared row"]))
        self.call("record_run", dict(run_example("shared"), component="05", scope="real",
                                     artifacts={"snapshot": checksum(data)}))
        packets = {}
        for receiver in ("01", "02"):
            key = "transfer-" + receiver
            body = dict(score(), run_id="shared", sender="05", receiver=receiver,
                        transfer_id=key, object_type="DataSnapshot", data=data)
            packets[receiver] = self.call("send", body)["packet"]
        self.assertNotEqual(packets["01"]["digest"], packets["02"]["digest"])
        for receiver in ("01", "02"):
            packet = packets[receiver]
            key = packet["transfer_id"]
            delivery = dict(transfer_id=key, receiver=receiver, receipt_id=key, packet=packet)
            self.assertEqual(self.call("receive", delivery)["status"], "received")
            with self.subTest(receiver=receiver):
                self.assert_blocked_input("payload-" + receiver, checksum(data))
        wrong = dict(delivery, receipt_id="misdirected", receiver="01")
        self.assertEqual(self.call("receive", wrong)["reason"], "ROUTE_MISMATCH")
        evidence = self.real_score_endpoint("valid-input", packet["digest"], extra_inputs={"body": checksum(data)})
        self.assertEqual(self.call("record_endpoint", evidence)["status"], "accepted")
