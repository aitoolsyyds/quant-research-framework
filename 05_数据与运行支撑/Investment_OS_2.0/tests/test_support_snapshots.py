"""Synthetic cross-sections only. Neither fixture grants nor receipts leave memory."""
import hashlib
import json
import unittest
from copy import deepcopy

from domains.data_support.snapshots import (
    build_snapshot, digest, quality_report, receive_snapshot, trace_score,
)


def sha(packet):
    return hashlib.sha256(packet.encode()).hexdigest()


def record(key, batch="raw-1"):
    return dict(security_id=key, batch_ids=[batch], published_at="2025-01-02T21:04:00Z",
                available_at="2025-01-02T21:05:00Z", ingested_at="2025-01-02T21:05:30Z",
                processed_at="2025-01-02T21:05:30Z",
                values={"score": dict(value="0.000000", unit="points", currency="none"),
                        "price": dict(value="10.50", unit="per_share", currency="USD")})


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.rows = [record("A"), record("B", "raw-2")]
        self.rows[1]["values"]["score"]["value"] = "-0.123456"
        self.sources = {"raw-1": b"first synthetic input", "raw-2": b"second synthetic input"}
        self.now = "2025-01-02T21:20:00Z"
        self.licenses = {
            "fixture": dict(source_ref="fixture-provider", purpose="test", receivers=["05", "01", "02"],
                            fields=["price", "score"], valid_from="2025-01-01T00:00:00Z",
                            valid_until="2025-01-03T00:00:00Z")}
        rules = dict(max_age_seconds=60, fields={
            "price": dict(unit="per_share", currency="USD", min="0.01", max="1000"),
            "score": dict(unit="points", currency="none", min="-1", max="1")})
        self.plan = dict(
            run_id="run-a", snapshot_id="snap-a", source_ref="fixture-manifest",
            as_of="2025-01-02T16:06:00-05:00", mode="replay", purpose="test",
            rules=rules, eligibility={"A": "eligible", "B": "eligible"}, allow_gaps=False,
            versions=dict(dataset_commit="d1", code_commit="c1", config="cfg1",
                          transform="test-transform-v2", rule_version="q1", universe_version="u1"),
            inputs={k: dict(source_ref="fixture-provider", sha256=hashlib.sha256(v).hexdigest(),
                            license_id="fixture") for k, v in self.sources.items()},
            records_digest=digest(self.rows))

    def report(self):
        args = {k: self.plan[k] for k in ("eligibility", "rules", "as_of", "mode", "purpose")}
        return quality_report(self.rows, **args)

    def build(self):
        return build_snapshot(self.rows, plan=self.plan, sources=self.sources,
                              licenses=self.licenses, now=self.now)

    def receive(self, packet, receiver="01", **changes):
        context = dict(plan=self.plan, sources=self.sources, licenses=self.licenses,
                       now=self.now, expected_sha256=self.pin)
        return receive_snapshot(packet, receiver=receiver, **(context | changes))

    def seal(self):
        packet = self.build()
        self.pin = sha(packet)
        return packet

    def refused(self, packet, reason, **changes):
        result = self.receive(packet, **changes)
        self.assertFalse(result["accepted"])
        self.assertEqual(result["reason"], reason)
        self.assertNotIn("packet", result)

    def test_D09_11_ok(self):
        """质量结果、问题定位及用途限制。"""
        result = self.report()
        self.assertEqual((result["status"], result["purpose"], result["restrictions"]),
                         ("complete", "test", []))
        self.rows[1]["values"]["price"]["currency"] = "EUR"
        result = self.report()
        self.assertEqual(result["issues"], [
            dict(code="currency", security_id="B", rows=[1], field="price")])
        self.assertEqual(result["restrictions"], ["invalid_rows", "coverage_gap"])
        self.assertEqual(result["gaps"], ["B"])

    def test_D09_11_error(self):
        """局部坏数据与整批不可用分别报告。"""
        self.rows[0]["values"]["score"]["value"] = "NaN"
        self.assertEqual(self.report()["status"], "partial")
        self.rows[1]["available_at"] = None
        result = self.report()
        self.assertEqual(result["status"], "unusable")
        self.assertEqual(result["counts"], {"unknown_time": 1, "invalid_decimal": 1})
        self.assertEqual(result["covered_count"], 0)
        self.assertIn("no_usable_rows", result["restrictions"])
        self.plan["allow_gaps"] = True
        with self.assertRaisesRegex(ValueError, "quality_failed"):
            self.build()

    def test_D09_11_acceptance(self):
        """插入重复主键和缺失价格，可准确定位并计数。"""
        self.rows.extend([record("A"), record("C")])
        self.plan["eligibility"]["C"] = "eligible"
        del self.rows[1]["values"]["price"]
        result = self.report()
        self.assertEqual(result["counts"], {"duplicate_key": 1, "missing": 1})
        self.assertCountEqual(result["issues"], [
            dict(code="duplicate_key", security_id="A", rows=[0, 2], field=None),
            dict(code="missing", security_id="B", rows=[1], field="price")])
        self.assertEqual((result["covered_count"], result["eligible_count"]), (1, 3))
        self.assertEqual(result["gaps"], ["A", "B"])
        self.assertEqual(result["missing_rows"], [])

    def test_coverage_90_of_100_unknown_and_ineligible(self):
        keys = [f"S{i:03}" for i in range(100)]
        self.plan["eligibility"] = dict.fromkeys(keys, "eligible") | {"U": "unknown", "X": "ineligible"}
        self.rows = [record(k) for k in keys[:90]]
        result = self.report()
        self.assertEqual((result["covered_count"], result["eligible_count"]), (90, 100))
        self.assertEqual(result["gaps"], keys[90:])
        self.assertEqual(result["missing_rows"], keys[90:])
        self.assertEqual(result["unknown"], ["U"])
        self.assertEqual(result["ineligible"], ["X"])
        self.assertIn("unresolved_eligibility", result["restrictions"])
        self.rows.extend([record("U"), record("X"), record("Y")])
        result = self.report()
        self.assertEqual(result["counts"], {"unknown": 1, "ineligible": 1, "outside_universe": 1})
        self.assertEqual((result["covered_count"], result["eligible_count"]), (90, 100))

    def test_zero_eligible_and_missing_primary_key(self):
        self.rows = []
        self.plan["eligibility"] = {"A": "unknown", "B": "ineligible"}
        result = self.report()
        self.assertEqual((result["status"], result["eligible_count"]), ("unusable", 0))
        self.rows.append(record(""))
        self.assertEqual(self.report()["counts"], {"missing_key": 1})
        self.plan["eligibility"]["A"] = None
        with self.assertRaisesRegex(ValueError, "invalid_eligibility"):
            self.report()

    def test_gap_policy_does_not_resolve_unknown_eligibility(self):
        self.plan["allow_gaps"] = True
        self.plan["eligibility"]["U"] = "unknown"
        with self.assertRaisesRegex(ValueError, "unresolved_eligibility"):
            self.build()
        self.plan["eligibility"]["U"] = "ineligible"
        self.assertEqual(json.loads(self.build())["quality"]["ineligible"], ["U"])

    def test_quality_checks_precise_values_units_and_freshness(self):
        self.rows[0]["values"]["price"].update(unit="cents", value="1000.000000000001")
        self.rows[1]["values"]["score"]["value"] = False
        self.rows[1]["available_at"] = "2025-01-02T21:04:59.999999Z"
        self.assertEqual(self.report()["counts"], dict(unit=1, out_of_range=1, invalid_decimal=1, stale=1))
        self.plan["rules"]["fields"]["price"]["min"] = "2000"
        with self.assertRaisesRegex(ValueError, "invalid_range"):
            self.report()

    def test_explicit_gap_policy_preserves_denominator(self):
        self.plan["eligibility"]["C"] = "eligible"
        with self.assertRaisesRegex(ValueError, "incomplete_coverage"):
            self.build()
        self.plan["allow_gaps"] = True
        packet = self.seal()
        result = json.loads(self.receive(packet)["packet"])["quality"]
        self.assertEqual((result["status"], result["eligible_count"], result["gaps"]),
                         ("partial", 3, ["C"]))
        self.rows[0]["values"]["price"]["value"] = None
        with self.assertRaisesRegex(ValueError, "quality_failed"):
            self.build()

    def test_D09_12_ok(self):
        """快照清单及来源关系。"""
        packet = self.seal()
        self.assertEqual(self.build(), packet)
        body = json.loads(packet)
        self.assertEqual(body["plan"], self.plan)
        self.assertEqual(body["records"], self.rows)
        self.assertEqual(body["data"], dict(snapshot_id="snap-a", rule_version="q1",
                                           records_digest=digest(self.rows), available_at="2025-01-02T21:05:30Z"))
        for row in body["records"]:
            for batch in row["batch_ids"]:
                self.assertEqual(body["plan"]["inputs"][batch]["sha256"],
                                 hashlib.sha256(self.sources[batch]).hexdigest())

    def test_D09_12_error(self):
        """引用丢失或内容变化，标记不能复现。"""
        packet = self.seal()
        self.sources.pop("raw-1")
        self.refused(packet, "unreproducible:missing:raw-1")
        self.sources["raw-1"] = b"changed"
        self.refused(packet, "unreproducible:changed:raw-1")
        with self.assertRaisesRegex(ValueError, "unreproducible:changed"):
            self.build()

    def test_D09_12_acceptance(self):
        """从任一评分能查回输入批次和计算版本。"""
        self.rows[1]["batch_ids"].append("raw-1")
        self.plan["records_digest"] = digest(self.rows)
        packet = self.seal()
        for row in self.rows:
            trace = trace_score(packet, row["security_id"])
            self.assertEqual(trace["score"], row["values"]["score"])
            self.assertEqual(trace["inputs"], {b: self.plan["inputs"][b] for b in row["batch_ids"]})
            self.assertEqual(trace["versions"], self.plan["versions"])
            self.assertEqual(trace["records_digest"], digest(self.rows))
        with self.assertRaises(KeyError):
            trace_score(packet, "absent")

    def test_broken_or_substituted_lineage(self):
        for ids in ([], ["unknown"], ["raw-1", "raw-1"]):
            self.rows[0]["batch_ids"] = ids
            with self.subTest(ids=ids), self.assertRaisesRegex(ValueError, "broken_link"):
                self.build()
        self.rows[0]["batch_ids"] = ["raw-2"]
        self.rows[1]["batch_ids"] = ["raw-1"]
        with self.assertRaisesRegex(ValueError, "records_changed"):
            self.build()

    def test_D09_13_ok(self):
        """数据包、接收回执或不适用原因。"""
        packet = self.seal()
        receipt = self.receive(packet)
        self.assertTrue(receipt["accepted"])
        self.assertEqual(receipt["scope"], "in_memory")
        self.assertEqual(receipt["sha256"], self.pin)
        self.assertEqual(receipt["packet"], packet)
        self.assertEqual(receipt, self.receive(packet))
        self.refused(packet, "license_scope", receiver="03")

    def test_D09_13_error(self):
        """字段或时间语义不兼容则拒收，不静默转换。"""
        packet = self.seal()
        other = deepcopy(self.plan)
        other["rules"]["fields"]["price"]["unit"] = "cents"
        self.refused(packet, "mismatch:rules", plan=other)
        del other["rules"]["fields"]["price"]
        self.refused(packet, "mismatch:rules", plan=other)
        self.refused(packet, "mismatch:mode", plan=self.plan | {"mode": "historical"})
        self.refused(packet, "mismatch:as_of", plan=self.plan | {"as_of": "2025-01-02T21:07:00Z"})

    def test_D09_13_acceptance(self):
        """两个模块收到同一快照，内容和版本一致。"""
        packet = self.seal()
        first = self.receive(packet, "01")
        copy = json.loads(first["packet"])
        copy["records"][0]["values"]["price"]["value"] = "99"
        first["versions"]["config"] = "local edit"
        second = self.receive(packet, "02")
        self.assertEqual((first["receiver"], second["receiver"]), ("01", "02"))
        for key in ("snapshot_id", "sha256", "packet", "as_of", "run_id", "source_ref"):
            self.assertEqual(first[key], second[key])
        self.assertEqual(json.loads(first["packet"])["plan"]["versions"], second["versions"])
        self.assertEqual(json.loads(second["packet"])["records"], self.rows)
        self.assertEqual(second["versions"]["config"], "cfg1")

    def test_tampering_even_with_recomputed_digests(self):
        packet = self.seal()
        body = json.loads(packet)
        body["records"][0]["values"]["score"]["value"] = "0.900000"
        body["data"]["records_digest"] = body["plan"]["records_digest"] = digest(body["records"])
        changed = json.dumps(body, sort_keys=True, separators=(",", ":"))
        self.refused(changed, "packet_digest_mismatch")
        self.refused(changed, "unreproducible:records_changed", expected_sha256=sha(changed))
        for key, value in (("approved", True), ("quality", {}), ("data", {})):
            changed = json.dumps(json.loads(packet) | {key: value}, sort_keys=True, separators=(",", ":"))
            self.refused(changed, "snapshot_mismatch", expected_sha256=sha(changed))

    def test_snapshot_alignment_all_versions_and_universe(self):
        packet = self.seal()
        self.refused(packet, "mismatch:snapshot_id", plan=self.plan | {"snapshot_id": "snap-b"})
        for key in self.plan["versions"]:
            versions = self.plan["versions"] | {key: "other"}
            with self.subTest(version=key):
                self.refused(packet, "mismatch:versions", plan=self.plan | {"versions": versions})
        self.plan["eligibility"]["X"] = "ineligible"
        self.refused(packet, "snapshot_mismatch")

    def test_license_rechecked_at_receive_for_scope_and_clock(self):
        packet = self.seal()
        self.refused(packet, "license_unknown", licenses={})
        grant = self.licenses["fixture"]
        self.refused(packet, "license_expired", now=grant["valid_until"])
        for k, v in (("fields", ["score"]), ("purpose", "other"), ("receivers", ["05"]),
                     ("source_ref", "different")):
            with self.subTest(scope=k):
                self.refused(packet, "license_scope", licenses={"fixture": grant | {k: v}})
        grant["approved"] = True
        with self.assertRaisesRegex(ValueError, "invalid_license"):
            self.build()

    def test_one_unlicensed_batch_prevents_construction_for_receiver(self):
        self.plan["inputs"]["raw-2"]["license_id"] = "limited"
        self.licenses["limited"] = self.licenses["fixture"] | {"receivers": ["05", "02"]}
        with self.assertRaisesRegex(ValueError, "license_scope"):
            build_snapshot(self.rows, plan=self.plan, sources=self.sources,
                           licenses=self.licenses, now=self.now, receiver="01")
        packet = self.seal()
        self.refused(packet, "license_scope")
        self.assertTrue(self.receive(packet, "02")["accepted"])

    def test_malformed_packets_and_unexpected_fields(self):
        self.seal()
        self.refused("{", "invalid_packet_or_context", expected_sha256=sha("{"))
        self.refused("{}", "invalid_packet", expected_sha256=sha("{}"))
        self.rows[0]["values"]["extra"] = self.rows[0]["values"]["price"]
        self.assertEqual(self.report()["counts"], {"unexpected_field": 1})
        del self.rows[0]["values"]["extra"]
        self.rows[0]["approved"] = True
        with self.assertRaisesRegex(ValueError, "invalid_row"):
            self.build()

    def test_replay_requires_final_processing_evidence(self):
        self.rows[0].pop("processed_at", None)
        self.assertEqual(self.report()["counts"], {"unknown_time": 1})
        self.rows[0]["processed_at"] = "2025-01-02T21:06:01Z"
        self.assertEqual(self.report()["counts"], {"not_visible": 1})
        self.rows[0]["processed_at"] = "2025-01-02T21:05:01Z"
        self.assertEqual(self.report()["counts"], {"time_order": 1})
        self.rows[0]["processed_at"] = "2025-01-02T21:05:59Z"
        self.plan["records_digest"] = digest(self.rows)
        self.assertEqual(json.loads(self.build())["data"]["available_at"], self.rows[0]["processed_at"])

    def test_replay_visibility_clock_and_future_revision(self):
        self.rows[0]["ingested_at"] = self.rows[0]["processed_at"] = "2025-01-02T21:12:00Z"
        self.assertEqual(self.report()["counts"], {"not_visible": 1})
        self.plan["mode"] = "historical"
        self.plan["records_digest"] = digest(self.rows)
        packet = self.seal()
        self.assertEqual(json.loads(packet)["data"]["available_at"], "2025-01-02T21:05:00Z")
        self.refused(packet, "future_cutoff", now="2025-01-02T21:05:59Z")
        self.refused(packet, "future_ingestion", now="2025-01-02T21:06:00Z")
        self.refused(packet, "invalid_time", now="2025-01-02T21:20:00")
        self.rows[0]["available_at"] = "2025-01-02T21:10:00Z"
        self.assertEqual(self.report()["counts"], {"not_visible": 1})
