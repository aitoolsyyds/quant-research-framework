import copy
from hashlib import sha256
import json
import sqlite3
import unittest

from domains.control import batch_registry as registry


BATCH = "2025-12-month56-mvp"
PARENT = BATCH.removesuffix("-mvp")
STAMP = "2026-12-12T03:00:00+00:00"
NOW = "2026-12-13T00:00:00Z"
CUTOFF = "2025-12-31T21:00:01Z"
SOURCE = "JKP153:ret_12_1"
FORMULA = "PROJECT_FIXEDSNAP_CLOSEADJ_COMPLETE_MONTH_ENDPOINTS_JKP_WINDOWS_v1"
ROUTE = {"source_id": SOURCE, "component": "raw", "formula_version": FORMULA}
HEADERS = (
    "batch_id,parent_batch_id,month,lane,frequency,first_observation,last_observation,"
    "observation_count,indicator_count,component_count,input_ids,status,mvp_source_id,component,formula_version\n"
)
TASK = (HEADERS
        + f'{BATCH},{PARENT},2025-12,month56,monthly,2025-12-31,2025-12-31,1,1,1,'
          f'"interface,calendar,roster,security,price,actions",WAITING_BOUND_FULL_SCOPE_ADAPTER,{SOURCE},raw,{FORMULA}\n'
        ).encode("utf-8-sig")


def seal(obj):
    return json.dumps(obj, sort_keys=True).encode()


def digest(data):
    return sha256(data).hexdigest()


def pin(path, content=None):
    return {"path": path, "sha256": digest(content if content is not None else path.encode())}


def expected(security_id):
    return {"security_id": security_id, "observation_date": "2025-12-31", **ROUTE, "cutoff_utc": CUTOFF}


def finite(security_id):
    return {**expected(security_id), "state": "FINITE", "raw_value": 0,
            "available_utc": "2025-12-31T21:00:00Z", "provenance_id": f"QUOTE-{security_id}"}


def null(security_id, state="RULE_NULL", reason="INSUFFICIENT_MONTH_COUNT"):
    return {**expected(security_id), "state": state, "raw_value": None, "reason": reason}


def freeze(payload):
    """Model a newly decoded fixture with fresh file pins, never a transport edit."""
    evidence = payload["evidence"]
    evidence["expected_keys"] = pin("expected_keys.json", seal(evidence["expected_rows"]))
    evidence["results"] = [pin("scores.json", seal(evidence["result_rows"]))]
    evidence["decoded"] = registry.decoded_binding(payload["plan"], evidence)
    return payload


def fixture_plan():
    return registry.read_plan(TASK, task_table_sha256=digest(TASK), batch_id=BATCH)


class BatchRegistryTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.execute("BEGIN IMMEDIATE")
        registry.install(self.db)
        self.plan = fixture_plan()

    def call(self, action, payload):
        return registry.handle(self.db, action, payload, now=NOW)

    def keyed(self, *, stamp=STAMP):
        plan = self.plan if hasattr(self, "plan") else fixture_plan()
        return freeze({
            "plan": copy.deepcopy(plan), "evidence_at": stamp,
            "evidence": {
                "kind": "keyed", "run_id": "RUN-example", "input_binding_sha256": digest(b"input binding"),
                "report": pin("receipt.json"),
                "sources": {role: {"version": "snapshot-v1", "clock_evidence": f"receipt:{role}",
                                   "files": [pin(f"{role}.csv")]}
                            for role in plan["required_inputs"] if role != "interface"},
                "expected_rows": [expected(sid) for sid in ("A", "B", "C", "D")],
                "result_rows": [finite("A"), null("B"), null("C", "HELD_SOURCE", "price absent")],
            },
        })

    def fixture_receipt(self, *, rows=2634, counts=None, patch=None):
        # The counts are a fixed copy of the published 2025-12 momentum example.
        result, keys = pin("2025-12.parquet"), pin("候选键.parquet")
        scope = seal({BATCH: {**keys, "rows": 2634, "unknown": 723, "status": "MODELED_SCOPE_ONLY"}})
        inputs = seal({"scope": digest(scope), "strict_known_at_proven": False,
                       "task_sha256": digest(TASK), "contract": {**ROUTE, "lane": "month56"}})
        counts = counts if counts is not None else {
            "VALID": 2429, "INSUFFICIENT_MONTH_COUNT": 203, "MISSING_REQUIRED_MONTHLY_RETURN": 2,
        }
        receipt = {**result, "counts": counts, "rows": rows, "binding": digest(inputs), "month": "2025-12"}
        receipt.update(patch or {})
        return {"evidence_at": STAMP, "input_manifest": inputs, "scope_manifest": scope,
                "receipt": seal(receipt), "receipt_path": "2025-12.json",
                "checked_result_sha256": result["sha256"], "checked_keys_sha256": keys["sha256"]}

    def test_D00_11_ok(self):
        payload = self.keyed()
        validated = self.call("validate", payload)
        self.assertEqual(validated["status"], "validated")
        self.assertEqual(self.call("list", {})["batches"], [])
        record = self.call("register", payload)
        self.assertEqual(record, self.call("register", payload))
        self.db.execute("CREATE TEMP TABLE control_batch_registry AS SELECT * FROM main.control_batch_registry WHERE 0")
        self.assertEqual(record, self.call("get", {"batch_id": BATCH}))
        self.assertEqual(self.call("list", {})["batches"], [record])
        self.assertEqual(record["coverage"], {
            "status": "partial", "expected": 4, "observed": 3, "missing_outputs": 1,
            "finite": 1, "rule_null": 1, "held": 1, "outside_unknown": 0,
            "states": {"FINITE": 1, "RULE_NULL": 1, "HELD_SOURCE": 1},
        })
        self.assertEqual(record["failure_scope"]["missing_keys"][0][0], "D")
        self.assertEqual(record["failure_scope"]["held_keys"][0]["reason"], "price absent")
        self.assertEqual(record["evidence_links"]["run_id"], "RUN-example")
        self.assertEqual(record["evidence_links"]["report"], pin("receipt.json"))
        self.assertEqual(record["plan"]["components"], [ROUTE])

    def test_D00_11_error(self):
        record = self.call("register", self.keyed())
        old = {"plan": {**self.plan, "legacy_status": "WAITING"},
               "evidence_at": "2026-12-12T08:00:00+00:00", "evidence": {"kind": "plan"}}
        self.assertEqual(self.call("register", old)["status"], "stale")
        old_result = self.keyed(stamp="2026-12-12T10:00:00+11:00")
        old_result["evidence"]["result_rows"].append(finite("D"))
        self.assertEqual(self.call("register", freeze(old_result))["status"], "stale")
        changed = self.keyed(stamp="2026-12-12T11:00:00+00:00")
        changed["evidence"]["result_rows"][0]["formula_version"] = "old_version"
        refused = self.call("register", freeze(changed))
        self.assertEqual(refused["status"], "version_conflict")
        self.assertEqual(refused["failure_scope"]["anomalies"][0]["issue"], "version_conflict")
        self.assertEqual(refused["current_receipt_id"], record["receipt_id"])
        self.assertEqual(self.call("get", {"batch_id": BATCH}), record)
        self.assertEqual([r["status"] for r in self.call("history", {"batch_id": BATCH})["records"]],
                         ["registered", "stale", "stale", "version_conflict"])
        self.assertFalse(record["full_scope_accepted"])
        self.assertFalse(record["business_adopted"])

    def test_D00_11_acceptance(self):
        payload = registry.adapt_momentum_receipt(self.plan, **self.fixture_receipt())
        receipt = self.call("register", payload)
        self.assertEqual(receipt["coverage"]["rule_null"], 203)
        self.assertEqual(receipt["coverage"]["held"], 2)
        self.assertEqual(receipt["coverage"]["missing_outputs"], 0)
        self.assertEqual(receipt["coverage"]["outside_unknown"], 723)
        self.assertEqual(receipt["coverage"]["status"], "partial")
        self.assertEqual(receipt["clock_status"], "modeled_only")
        self.assertEqual(receipt["method_validity"], "unassessed")
        self.assertFalse(receipt["full_scope_accepted"])
        self.assertFalse(receipt["business_adopted"])
        partial = registry.adapt_momentum_receipt(self.plan, **self.fixture_receipt(
            rows=2633, counts={"VALID": 2428, "INSUFFICIENT_MONTH_COUNT": 203,
                               "MISSING_REQUIRED_MONTHLY_RETURN": 2},
        ))
        partial["evidence_at"] = "2026-12-12T02:00:00Z"
        older = self.call("register", partial)
        self.assertEqual(older["status"], "stale")
        self.assertEqual(older["coverage"]["missing_outputs"], 1)
        self.assertEqual(self.call("get", {"batch_id": BATCH}), receipt)
        self.assertEqual(self.call("get", {"batch_id": PARENT})["status"], "not_found")

    def test_frozen_pins_cannot_hide_missing_and_held_rows(self):
        original = self.call("register", self.keyed())
        trimmed = self.keyed(stamp="2026-12-12T04:00:00Z")
        for field in ("expected_rows", "result_rows"):
            del trimmed["evidence"][field][2:]
        with self.assertRaises(ValueError):
            self.call("register", trimmed)
        evidence = trimmed["evidence"]
        evidence["decoded"] = registry.decoded_binding(trimmed["plan"], evidence)
        self.assertEqual(self.call("register", trimmed)["status"], "version_conflict")
        self.assertEqual(self.call("get", {"batch_id": BATCH}), original)
        self.assertEqual(original["coverage"]["status"], "partial")

    def test_binding_checks_rows_shards_and_sources_before_first_registration(self):
        payload = BatchRegistryTests().keyed()
        evidence = payload["evidence"]
        for field in ("expected_rows", "result_rows"):
            data = json.dumps(evidence[field], sort_keys=True, separators=(",", ":")).encode()
            self.assertEqual(evidence["decoded"][field], digest(data))
        for field in ("expected_rows", "result_rows", "results", "sources", "decoded"):
            with self.subTest(field=field):
                changed = copy.deepcopy(payload)
                e = changed["evidence"]
                if field == "expected_rows":
                    e[field][0]["cutoff_utc"] = "2026-01-01T00:00:00Z"
                elif field == "result_rows":
                    e[field][0]["raw_value"] = 1
                elif field == "results":
                    e[field][0] = pin("other")
                elif field == "sources":
                    e[field]["price"]["version"] = "v0"
                else:
                    del e[field]
                with self.assertRaises(ValueError):
                    self.call("register", changed)
        self.assertEqual(self.call("list", {})["batches"], [])

    def test_resealing_cannot_change_input_sources_or_redecode_the_same_shard(self):
        original = self.call("register", self.keyed())
        for field in ("sources", "result_rows"):
            with self.subTest(field=field):
                payload = self.keyed(stamp="2026-12-12T04:00:00Z")
                e = payload["evidence"]
                e["run_id"] = "other"
                if field == "sources":
                    e[field]["price"]["version"] = "old"
                else:
                    e[field][0]["raw_value"] = 123
                e["decoded"] = registry.decoded_binding(payload["plan"], e)
                self.assertEqual(self.call("register", payload)["status"], "version_conflict")
        self.assertEqual(self.call("get", {"batch_id": BATCH}), original)

    def two_shards(self):
        payload = self.keyed()
        evidence = payload["evidence"]
        rows = evidence["result_rows"]
        evidence["results"] = [pin("one.json", seal(rows[:2])), pin("two.json", seal(rows[2:]))]
        evidence["decoded"] = registry.decoded_binding(payload["plan"], evidence)
        return payload

    def test_reordered_shards_cannot_replace_partial_results_with_new_rows(self):
        payload = self.two_shards()
        original = self.call("register", payload)
        self.assertEqual(original["coverage"]["status"], "partial")
        payload["evidence_at"] = "2026-12-12T04:00:00Z"
        e = payload["evidence"]
        e["results"].reverse()
        e["result_rows"] = [finite("C"), finite("D"), finite("A"), null("B")]
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        refused = self.call("register", payload)
        self.assertEqual(refused["status"], "version_conflict")
        self.assertEqual(refused["current_receipt_id"], original["receipt_id"])
        self.assertEqual(self.call("get", {"batch_id": BATCH}), original)
        self.assertEqual(self.call("history", {"batch_id": BATCH})["records"], [original, refused])

    def test_reordered_rows_and_shards_preserve_partial_evidence(self):
        payload = self.two_shards()
        e = payload["evidence"]
        e["result_rows"].reverse()
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        original = self.call("register", payload)
        payload["evidence_at"] = "2026-12-12T04:00:00Z"
        e["results"].reverse()
        e["result_rows"].reverse()
        with self.assertRaises(ValueError):
            self.call("register", payload)
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        updated = self.call("register", payload)
        self.assertEqual(updated["status"], "registered")
        self.assertEqual(updated["coverage"], original["coverage"])
        self.assertEqual(updated["failure_scope"], original["failure_scope"])
        self.assertEqual(updated["coverage"]["missing_outputs"], 1)
        self.assertEqual(updated["coverage"]["held"], 1)
        self.assertEqual(updated, self.call("register", payload))
        payload["evidence_at"] = "2026-12-12T05:00:00Z"
        e["result_rows"].reverse()
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        self.assertEqual(self.call("register", payload)["status"], "registered")

    def test_changed_values_with_reordered_shards_conflict_even_after_another_run(self):
        payload = self.two_shards()
        self.call("register", payload)
        later = self.keyed(stamp="2026-12-12T04:00:00Z")
        later["evidence"]["run_id"] = "other"
        later["evidence"]["result_rows"].append(finite("D"))
        current = self.call("register", freeze(later))
        self.assertEqual(current["status"], "registered")
        payload["evidence_at"] = "2026-12-12T05:00:00Z"
        e = payload["evidence"]
        e["results"].reverse()
        e["result_rows"][0]["raw_value"] = 123
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        self.assertEqual(self.call("register", payload)["status"], "version_conflict")
        self.assertEqual(self.call("get", {"batch_id": BATCH}), current)

    def test_ordered_legacy_hash_still_protects_reordered_shards(self):
        payload = self.two_shards()
        legacy = self.call("validate", payload)
        del legacy["evidence_links"]["result_rows_by_key_sha256"]
        self.db.execute("""INSERT INTO control_batch_registry
                           (batch_id, fingerprint, status, registered_at, result)
                           VALUES (?, ?, 'registered', ?, ?)""",
                        (BATCH, digest(b"ordered"), STAMP, json.dumps(legacy)))
        payload["evidence_at"] = "2026-12-12T04:00:00Z"
        e = payload["evidence"]
        e["results"].reverse()
        e["result_rows"].reverse()
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        self.assertEqual(self.call("register", payload)["status"], "registered")
        payload["evidence_at"] = "2026-12-12T05:00:00Z"
        e["result_rows"].append(finite("D"))
        e["decoded"] = registry.decoded_binding(payload["plan"], e)
        self.assertEqual(self.call("register", payload)["status"], "version_conflict")
        self.assertEqual(self.call("get", {"batch_id": BATCH})["coverage"], legacy["coverage"])

    def test_legacy_receipt_without_decoded_hashes_remains_readable(self):
        legacy = self.call("validate", self.keyed())
        del legacy["evidence_links"]["decoded"]
        del legacy["evidence_links"]["result_rows_by_key_sha256"]
        self.db.execute("""INSERT INTO control_batch_registry
                           (batch_id, fingerprint, status, registered_at, result)
                           VALUES (?, ?, 'registered', ?, ?)""",
                        (BATCH, digest(b"legacy"), STAMP, json.dumps(legacy)))
        self.db.execute("PRAGMA query_only=ON")
        key = {"batch_id": BATCH}
        stored = self.call("get", key)
        self.assertNotIn("decoded", stored["evidence_links"])
        self.assertEqual(stored["coverage"], legacy["coverage"])
        self.assertEqual(self.call("history", key)["records"], [stored])
        self.assertEqual(self.call("list", {})["batches"], [stored])

    def test_run_cannot_rebind_after_an_intervening_run(self):
        first = self.keyed()
        self.call("register", first)
        second = self.keyed(stamp="2026-12-12T04:00:00Z")
        second["evidence"]["run_id"] = "RUN-B"
        current = self.call("register", freeze(second))
        self.assertEqual(current["status"], "registered")
        replay = self.keyed(stamp="2026-12-12T05:00:00Z")
        replay["evidence"]["input_binding_sha256"] = digest(b"replacement")
        conflict = self.call("register", freeze(replay))
        self.assertEqual(conflict["status"], "version_conflict")
        self.assertEqual(conflict["current_receipt_id"], current["receipt_id"])
        self.assertEqual(self.call("get", {"batch_id": BATCH}), current)

    def test_missing_monthly_return_is_not_a_rule_null(self):
        payload = self.keyed()
        payload["evidence"]["result_rows"] = [
            null(sid, reason="MISSING_REQUIRED_MONTHLY_RETURN") for sid in "ABCD"
        ]
        result = self.call("register", freeze(payload))
        self.assertEqual(result["coverage"]["rule_null"], 0)
        self.assertEqual(result["coverage"]["held"], 4)
        self.assertEqual(result["coverage"]["status"], "partial")
        self.assertEqual(result["status"], "rejected")
        self.assertEqual([item["state"] for item in result["failure_scope"]["held_keys"]], ["HELD_SOURCE"] * 4)
        self.assertEqual(self.call("get", {"batch_id": BATCH})["status"], "not_found")

    def test_rule_null_requires_a_known_reason_for_the_formula(self):
        for version, reason in ((FORMULA, "UNCLASSIFIED"), ("v0", "INSUFFICIENT_MONTH_COUNT")):
            with self.subTest(version=version, reason=reason):
                payload = self.keyed()
                payload["plan"]["components"][0]["formula_version"] = version
                e = payload["evidence"]
                e["result_rows"] = [null(sid, reason=reason) for sid in "ABCD"]
                for row in e["expected_rows"] + e["result_rows"]:
                    row["formula_version"] = version
                record = self.call("register", freeze(payload))
                self.assertEqual(record["status"], "rejected")
                self.assertEqual(record["coverage"]["rule_null"], 0)
                self.assertEqual(record["failure_scope"]["anomalies"][0]["issue"], "unverified_rule_null")

    def test_covered_keys_do_not_adopt_batch(self):
        payload = self.keyed()
        payload["evidence"]["result_rows"] = [finite("A"), null("B"), finite("C"), finite("D")]
        receipt = self.call("register", freeze(payload))
        self.assertEqual(receipt["coverage"]["status"], "complete_for_manifest")
        self.assertFalse(receipt["full_scope_accepted"])
        self.assertFalse(receipt["business_adopted"])

    def test_aggregate_counts_do_not_claim_key_reconciliation(self):
        fixture = self.fixture_receipt(counts={"VALID": 2634})
        scope = json.loads(fixture["scope_manifest"])
        scope[BATCH]["unknown"] = 0
        fixture["scope_manifest"] = seal(scope)
        inputs = json.loads(fixture["input_manifest"])
        inputs["scope"] = digest(fixture["scope_manifest"])
        fixture["input_manifest"] = seal(inputs)
        receipt = json.loads(fixture["receipt"])
        receipt["binding"] = digest(fixture["input_manifest"])
        fixture["receipt"] = seal(receipt)
        payload = registry.adapt_momentum_receipt(self.plan, **fixture)
        record = self.call("register", payload)
        self.assertEqual(record["coverage"]["status"], "counts_reconciled_for_manifest")
        self.assertFalse(record["full_scope_accepted"])

    def test_read_actions_work_with_writes_disabled(self):
        payload = self.keyed()
        record = self.call("register", payload)
        self.db.execute("PRAGMA query_only = ON")
        self.assertEqual(self.call("validate", payload)["status"], "validated")
        self.assertEqual(self.call("get", {"batch_id": BATCH}), record)
        self.assertEqual(self.call("history", {"batch_id": BATCH})["records"], [record])
        self.assertEqual(self.call("list", {})["batches"], [record])

    def test_same_time_conflict_and_newer_input_rebinding(self):
        payload = self.keyed()
        receipt = self.call("register", payload)
        self.assertEqual(receipt, self.call("register", {**payload, "evidence_at": "2026-12-12T14:00:00+11:00"}))
        payload["evidence"]["result_rows"].append(finite("D"))
        self.assertEqual(self.call("register", freeze(payload))["status"], "conflict")
        payload["evidence_at"] = "2026-12-12T04:00:00Z"
        payload["evidence"]["input_binding_sha256"] = digest(b"changed input binding")
        self.assertEqual(self.call("register", freeze(payload))["status"], "version_conflict")
        payload["evidence"]["run_id"] = "RUN-new"
        self.assertEqual(self.call("register", freeze(payload))["status"], "registered")
        self.assertEqual(len(self.call("history", {"batch_id": BATCH})["records"]), 4)

    def test_new_report_cannot_rebind_frozen_plan(self):
        record = self.call("register", self.keyed())
        payload = self.keyed(stamp="2026-12-12T04:00:00Z")
        payload["plan"]["task_table_sha256"] = digest(b"another task table")
        self.assertEqual(self.call("register", freeze(payload))["status"], "version_conflict")
        self.assertEqual(self.call("get", {"batch_id": BATCH}), record)

    def test_duplicate_unexpected_and_late_outputs_leave_rejection_evidence(self):
        payload = self.keyed()
        payload["evidence"]["result_rows"] += [
            finite("A"), finite("E"), {**finite("D"), "available_utc": "2025-12-31T21:00:02Z"},
        ]
        result = self.call("register", freeze(payload))
        self.assertEqual(result["status"], "rejected")
        self.assertEqual([item["issue"] for item in result["failure_scope"]["anomalies"]],
                         ["duplicate_result", "unexpected_key", "late_result"])
        self.assertEqual(result["coverage"]["missing_outputs"], 1)
        self.assertEqual(self.call("get", {"batch_id": BATCH})["status"], "not_found")
        self.assertEqual(self.call("history", {"batch_id": BATCH})["records"], [result])

    def test_invalid_rows_and_bad_inputs_do_not_write(self):
        for edit in ({"raw_value": True}, {"raw_value": "NaN"}, {"available_utc": "2025-12-31T21:00:00"},
                     {"provenance_id": ""}, {"reason": []}, {"state": "UNDEFINED"}, {"business_adopted": True}):
            with self.subTest(edit=edit):
                payload = self.keyed()
                payload["evidence"]["result_rows"][0].update(edit)
                with self.assertRaises(ValueError):
                    self.call("register", freeze(payload))
        payload = self.keyed()
        payload["evidence"]["expected_rows"].append(expected("A"))
        with self.assertRaises(ValueError):
            self.call("register", freeze(payload))
        payload = self.keyed()
        payload["evidence"]["result_rows"][1]["raw_value"] = 0
        with self.assertRaises(ValueError):
            self.call("register", freeze(payload))
        payload = self.keyed()
        del payload["evidence"]["sources"]["actions"]
        with self.assertRaises(ValueError):
            self.call("register", freeze(payload))
        with self.assertRaises(ValueError):
            self.call("register", self.keyed(stamp="2026-12-16T00:00:00Z"))
        self.assertEqual(self.call("history", {"batch_id": BATCH})["records"], [])

    def test_parent_plan_uses_own_component_routes(self):
        task = (HEADERS
                + f'{PARENT},,2025-12,month56,monthly,2025-12-31,2025-12-31,1,2,2,price,WAITING,,,\n'
                ).encode("utf-8-sig")
        components = (f"lane,source_id,component,formula_version\nmonth56,{SOURCE},raw,{FORMULA}\n"
                      "month56,OTHER,raw,v1\nfiscal,OTHER_FISCAL,raw,v1\n").encode("utf-8-sig")
        args = {"batch_id": PARENT, "task_table_sha256": digest(task), "component_table": components,
                "component_table_sha256": digest(components)}
        result = registry.read_plan(task, **args)
        self.assertEqual(result["components"], [ROUTE, {"source_id": "OTHER", "component": "raw",
                                                       "formula_version": "v1"}])
        self.assertEqual(self.call("register", {"plan": result, "evidence_at": STAMP,
                                               "evidence": {"kind": "plan"}})["coverage"]["status"], "unknown")
        with self.assertRaises(ValueError):
            registry.read_plan(task + b"changed", **args)
        with self.assertRaises(ValueError):
            registry.read_plan(task, **(args | {"component_table": components + b"changed"}))

    def test_receipt_rejects_bad_artifact_binding_and_invalid_counts(self):
        for edits in ({"checked_result_sha256": digest(b"wrong shard")},
                      {"checked_keys_sha256": digest(b"wrong key file")}, {"input_manifest": b"{}"},
                      {"scope_manifest": b"{}"}):
            with self.subTest(edits=edits), self.assertRaises(ValueError):
                registry.adapt_momentum_receipt(self.plan, **(self.fixture_receipt() | edits))
        for receipt in (self.fixture_receipt(rows=5),
                        self.fixture_receipt(rows=2635, counts={"VALID": 2635}),
                        self.fixture_receipt(rows=1, counts={"UNKNOWN_STATUS": 1})):
            with self.subTest(receipt=receipt), self.assertRaises(ValueError):
                payload = registry.adapt_momentum_receipt(self.plan, **receipt)
                self.call("register", payload)
        self.assertEqual(self.call("history", {"batch_id": BATCH})["records"], [])

    def test_install_and_register_leave_transaction_owner_in_control(self):
        registry.install(self.db)
        self.assertTrue(self.db.in_transaction)
        self.call("register", self.keyed())
        self.db.rollback()
        self.assertIsNone(self.db.execute("""
            SELECT name FROM sqlite_master WHERE name = 'control_batch_registry'
        """).fetchone())


if __name__ == "__main__":
    unittest.main()
