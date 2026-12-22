"""Fixed, offline examples for D09-01 through D09-04."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
from threading import Barrier
import unittest
from unittest.mock import Mock

from domains.data_support.sources import (
    Publication,
    RawRead,
    ReadFailure,
    ReadScope,
    SourceBatches,
    SourceLicense,
    asset_catalog,
    check_source_license,
    source_card,
)


ACQUIRED = "2025-05-03T21:12:00Z"
REVISED = "2025-05-04T21:12:00Z"
EXPIRES = "2025-06-01T00:00:00Z"
ORIGINAL = b"date,close\n2025-04-30,101\n"
CORRECTION = b"date,close\n2025-04-30,102\n"


def fixed_source_example():
    """Return a grant, narrower request and publication for one synthetic row."""
    granted = ReadScope("synthetic", "close", ("date", "close", "volume"),
                        "2025-04-01", "2025-04-30", "daily", ("XNAS", "XNYS"))
    scope = replace(granted, fields=("date", "close"), start_date="2025-04-30",
                    partitions=("XNAS",))
    license = SourceLicense(granted, "fixture-terms-v1", "not_required",
                            "2025-05-01T00:00:00Z", EXPIRES,
                            research=True, retention=True, redistribution=False)
    release = Publication("close-0430", "v1", "2025-05-03T21:04:00Z",
                          "2025-05-03T21:05:00Z")
    return license, scope, release


def raw(body=ORIGINAL, rows=1):
    return RawRead(body, rows, sha256(body).hexdigest())


class SourceSupportTests(unittest.TestCase):
    def setUp(self):
        self.license, self.scope, self.release = fixed_source_example()
        self.locator = "fixture/close.csv"
        self.reader = Mock(return_value=raw())
        self.batches = self.make_batches(self.license)
        self.revision = Publication(
            self.release.document_id, "v2", "2025-05-04T21:04:00Z",
            "2025-05-04T21:05:00Z", previous_version="v1",
        )

    def make_batches(self, *licenses):
        return SourceBatches({self.scope.dataset_key: self.locator}, licenses, self.reader)

    def acquire(self, batch_id="initial", *, publication=None, at=ACQUIRED):
        return self.batches.acquire(batch_id, self.scope, publication or self.release, at=at)

    def test_D09_01_ok(self):
        source = {"asset_id": "data", "kind": "raw_data", "version": "v7",
                  "source_id": "synthetic", "license_ref": "terms-7",
                  "evidence": {"receipt": "receipt-7"}, "coverage": "unverified"}
        description = {"asset_id": "rules", "kind": "document", "path": "/arbitrary/file"}
        probe = Mock(return_value=True)
        report = asset_catalog([source, description], {"data": "trusted/data.csv"}, probe)
        self.assertEqual(report["by_kind"], {"raw_data": ["data"], "document": ["rules"]})
        self.assertEqual(report["gaps"], {"rules": "no_catalog_path"})
        self.assertEqual(report["assets"]["data"], {
            **source, "path": "trusted/data.csv", "status": "available", "reason": None,
        })
        self.assertIsNone(report["assets"]["rules"]["path"])
        probe.assert_called_once_with("trusted/data.csv")
        self.assertEqual(json.loads(json.dumps(report)), report)

    def test_D09_01_error(self):
        report = asset_catalog(
            [{"asset_id": "missing", "kind": "tool", "version": "v1", "coverage": "unverified"},
             {"asset_id": "inaccessible", "kind": "tool"}],
            {"missing": "trusted/removed", "inaccessible": "trusted/private"},
            Mock(side_effect=[FileNotFoundError, PermissionError]),
        )
        self.assertEqual(report["gaps"], {"missing": "missing_path", "inaccessible": "path_check_failed"})
        missing = report["assets"]["missing"]
        self.assertEqual((missing["status"], missing["coverage"], missing["version"]),
                         ("unavailable", "unverified", "v1"))
        self.assertEqual(report["assets"]["inaccessible"]["status"], "unavailable")

    def test_D09_01_acceptance(self):
        report = asset_catalog(
            [{"asset_id": "definitions", "kind": "factor_definitions", "count": 527},
             {"asset_id": "components", "kind": "factor_components", "count": 578},
             {"asset_id": "coverage", "kind": "data_coverage", "coverage": "unverified"}],
            {"definitions": "trusted/definitions", "components": "trusted/components"},
            lambda path: path == "trusted/definitions",
        )
        self.assertEqual(report["by_kind"], {
            "factor_definitions": ["definitions"], "factor_components": ["components"],
            "data_coverage": ["coverage"],
        })
        assets = report["assets"]
        self.assertEqual((assets["definitions"]["status"], assets["definitions"]["count"]),
                         ("available", 527))
        self.assertEqual((assets["components"]["status"], assets["components"]["count"]),
                         ("unavailable", 578))
        self.assertEqual((assets["coverage"]["status"], assets["coverage"]["coverage"]),
                         ("description_only", "unverified"))

    def test_D09_02_ok(self):
        card = source_card(self.license)
        self.assertEqual(card["terms_ref"], "fixture-terms-v1")
        self.assertEqual(card["restrictions"], ["redistribution"])
        self.assertEqual(card["pending"], ["model_use"])
        self.assertTrue(card["retention"])
        statuses = {
            purpose: check_source_license(self.license, self.scope, purpose=purpose,
                                         as_of=ACQUIRED)["status"]
            for purpose in ("research", "retention", "redistribution", "model_use")
        }
        self.assertEqual(statuses, {
            "research": "allowed", "retention": "allowed",
            "redistribution": "purpose_denied", "model_use": "license_unverified",
        })

    def test_D09_02_error(self):
        for grant, status in (
            (SourceLicense(self.license.scope), "license_unverified"),
            (replace(self.license, subscription="inactive"), "subscription_inactive"),
            (replace(self.license, subscription="unknown"), "license_unverified"),
            (replace(self.license, valid_until=None), "license_unverified"),
            (replace(self.license, retention=False), "purpose_denied"),
        ):
            with self.subTest(status=status, grant=grant):
                self.assertEqual(self.make_batches(grant).acquire(
                    "pending", self.scope, self.release, at=ACQUIRED)["status"], status)
        self.assertFalse(check_source_license(
            self.license, self.scope, purpose="research", as_of=EXPIRES)["allowed"])
        self.reader.assert_not_called()

    def test_D09_02_acceptance(self):
        public_scope = replace(self.scope, dataset_id="open_close")
        public_grant = replace(self.license, scope=public_scope, redistribution=True)
        self.batches = SourceBatches(
            {self.scope.dataset_key: self.locator, public_scope.dataset_key: "fixture/open.csv"},
            [self.license, public_grant], self.reader,
        )
        self.assertEqual(self.acquire()["status"], "acquired")
        self.assertEqual(self.batches.acquire(
            "public", public_scope, self.release, at=ACQUIRED)["status"], "acquired")
        self.assertEqual(self.batches.public_report_payloads(["public"], as_of=ACQUIRED),
                         {"public": ORIGINAL})
        with self.assertRaisesRegex(PermissionError, "purpose_denied"):
            self.batches.public_report_payloads(["public", "initial"], as_of=ACQUIRED)
        with self.assertRaisesRegex(PermissionError, "license_unverified"):
            self.batches.read_batch("initial", purpose="model_use", as_of=ACQUIRED)
        self.assertEqual(self.reader.call_count, 2)

    def test_D09_03_ok(self):
        receipt = self.acquire()
        self.reader.assert_called_once_with(self.locator, self.scope)
        self.assertEqual(receipt["status"], "acquired")
        self.assertEqual(receipt["acquired_at"], "2025-05-03T21:12:00.000000+00:00")
        self.assertEqual(receipt["scope"], {
            "source_id": "synthetic", "dataset_id": "close", "fields": ("close", "date"),
            "start_date": "2025-04-30", "end_date": "2025-04-30", "frequency": "daily",
            "partitions": ("XNAS",),
        })
        self.assertEqual((receipt["row_count"], receipt["byte_count"], receipt["sha256"]),
                         (1, len(ORIGINAL), sha256(ORIGINAL).hexdigest()))
        self.assertEqual(receipt["terms_ref"], "fixture-terms-v1")
        self.assertEqual(self.batches.read_batch("initial", purpose="research", as_of=ACQUIRED),
                         ORIGINAL)
        json.dumps(receipt, allow_nan=False)

    def test_D09_03_error(self):
        self.acquire()
        retry = ReadFailure("rate_limited", response_code=429, retry_after_seconds=60)
        self.reader.side_effect = [retry, raw(CORRECTION)]
        result = self.acquire("revised", publication=self.revision, at=REVISED)
        self.assertEqual((result["status"], result["response_code"], result["retry_after_seconds"]),
                         ("rate_limited", 429, 60))
        self.assertEqual(result["batch_id"], "revised")
        self.assertEqual(result["scope"]["dataset_id"], "close")
        self.assertEqual(self.batches.failed_requests(), [result])
        self.assertEqual(self.reader.call_count, 2)
        self.assertEqual(self.batches.read_batch("initial", purpose="research", as_of=REVISED),
                         ORIGINAL)
        self.assertEqual(len(self.batches.revision_history(self.scope, self.release.document_id)), 1)
        self.assertEqual(self.acquire("revised", publication=self.revision, at=REVISED)["status"],
                         "acquired")
        for call in self.reader.call_args_list:
            self.assertEqual(call.args, (self.locator, self.scope))

    def test_D09_03_acceptance(self):
        receipt = self.acquire()
        self.assertEqual(self.acquire(at=REVISED), receipt)
        self.assertEqual(self.reader.call_count, 1)
        faults = (
            ("quota_exhausted", ReadFailure("quota_exhausted", response_code=402)),
            ("authentication_failed", ReadFailure("authentication_failed", response_code=401)),
            ("access_denied", PermissionError()),
            ("corrupt_file", replace(raw(), expected_sha256="0" * 64)),
        )
        for index, (status, outcome) in enumerate(faults):
            self.reader.side_effect = [outcome]
            event = self.acquire(f"fault-{index}")
            self.assertEqual(event["status"], status)
        denied = self.make_batches().acquire("denied", self.scope, self.release, at=ACQUIRED)
        self.assertEqual(denied["status"], "missing_license")
        self.assertEqual(self.reader.call_count, 1 + len(faults))
        self.assertEqual([failure["status"] for failure in self.batches.failed_requests()],
                         [status for status, _ in faults])
        self.assertEqual(self.batches.read_batch("initial", purpose="research", as_of=REVISED),
                         ORIGINAL)

    def test_D09_04_ok(self):
        first = self.acquire()
        self.reader.return_value = raw(CORRECTION)
        second = self.acquire("revised", publication=self.revision, at=REVISED)
        history = self.batches.revision_history(self.scope, self.release.document_id)
        self.assertEqual(history, [first, second])
        self.assertEqual(history[1]["publication"]["previous_version"], "v1")
        self.assertNotEqual(first["sha256"], second["sha256"])
        self.assertEqual(self.batches.read_batch("revised", purpose="research", as_of=REVISED),
                         CORRECTION)

    def test_D09_04_error(self):
        first = self.acquire()
        self.reader.return_value = raw(CORRECTION)
        result = self.acquire("same-version", at=REVISED)
        self.assertEqual(result["status"], "source_drift")
        self.assertEqual(result["expected_sha256"], first["sha256"])
        self.assertEqual(result["observed_sha256"], sha256(CORRECTION).hexdigest())
        self.assertEqual(self.batches.failed_requests(), [result])
        self.assertEqual(self.batches.revision_history(self.scope, self.release.document_id), [first])
        with self.assertRaises(KeyError):
            self.batches.read_batch("same-version", purpose="research", as_of=REVISED)

    def test_D09_04_acceptance(self):
        first = self.acquire()
        self.reader.return_value = raw(CORRECTION)
        second = self.acquire("revised", publication=self.revision, at=REVISED)
        history = self.batches.revision_history
        document = self.release.document_id
        self.assertEqual(history(self.scope, document, available_by="2025-05-03T21:04:59Z"), [])
        self.assertEqual(history(self.scope, document, available_by="2025-05-03T17:05:00-04:00"),
                         [first])
        self.assertEqual(history(self.scope, document, available_by="2025-05-04T21:04:59Z"),
                         [first])
        self.assertEqual(history(self.scope, document, available_by="2025-05-04T21:05:00Z"),
                         [first, second])
        self.assertEqual(self.batches.read_batch("initial", purpose="research", as_of=REVISED),
                         ORIGINAL)
        with self.assertRaisesRegex(PermissionError, "batch_not_yet_acquired"):
            self.batches.read_batch("revised", purpose="research", as_of="2025-05-04T21:05:00Z")

    def test_scope_widening_and_uncataloged_locator_are_denied_before_io(self):
        for changes in (
            {"source_id": "../../other"}, {"dataset_id": "/private/file"},
            {"fields": ("date", "close", "private")}, {"start_date": "2025-03-31"},
            {"end_date": "2025-05-01"}, {"frequency": "minute"},
            {"partitions": ("UNKNOWN",)}, {"partitions": ()},
        ):
            with self.subTest(changes=changes):
                request = replace(self.scope, **changes)
                self.assertIn(self.batches.acquire("bad", request, self.release, at=ACQUIRED)["status"],
                              {"outside_license_scope", "missing_license"})
        registry = SourceBatches({}, [self.license], self.reader)
        self.assertEqual(registry.acquire("bad", self.scope, self.release, at=ACQUIRED)["status"],
                         "source_not_cataloged")
        self.reader.assert_not_called()

    def test_failed_batch_remains_bound_to_original_request(self):
        self.reader.side_effect = FileNotFoundError
        self.assertEqual(self.acquire()["status"], "missing_file")
        different = replace(self.scope, fields=("date", "volume"))
        self.assertEqual(self.batches.acquire(
            "initial", different, self.release, at=ACQUIRED)["status"], "batch_conflict")
        self.reader.assert_called_once()

    def test_expired_license_blocks_cached_acquire_and_payload(self):
        first = self.acquire()
        result = self.acquire(at=EXPIRES)
        self.assertEqual(result["status"], "license_outside_validity")
        self.assertNotIn("sha256", result)
        with self.assertRaisesRegex(PermissionError, "license_outside_validity"):
            self.batches.read_batch("initial", purpose="research", as_of=EXPIRES)
        self.assertEqual(self.batches.revision_history(self.scope, self.release.document_id), [first])
        self.reader.assert_called_once()

    def test_reject_future_publication_naive_times_and_invalid_grants(self):
        result = self.acquire(at="2025-05-03T21:04:59Z")
        self.assertEqual(result["status"], "publication_not_yet_available")
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            self.acquire(at="2025-05-03T21:12:00")
        with self.assertRaisesRegex(ValueError, "Available time"):
            replace(self.release, available_at="2025-05-03T21:03:00Z")
        with self.assertRaisesRegex(ValueError, "Purpose permissions"):
            replace(self.license, redistribution="true")
        self.reader.assert_not_called()

    def test_reject_orphan_fork_and_backdated_revision(self):
        self.assertEqual(self.acquire("orphan", publication=self.revision, at=REVISED)["status"],
                         "revision_conflict")
        first = self.acquire()
        backdated = replace(self.revision, published_at="2025-05-02T21:04:00Z")
        self.assertEqual(self.acquire("backdated", publication=backdated, at=REVISED)["status"],
                         "revision_conflict")
        second = self.acquire("revised", publication=self.revision, at=REVISED)
        fork = replace(self.revision, version="v3")
        self.assertEqual(self.acquire("fork", publication=fork, at=REVISED)["status"],
                         "revision_conflict")
        changed_clock = replace(self.release, available_at="2025-05-03T21:06:00Z")
        self.assertEqual(self.acquire("clock-drift", publication=changed_clock, at=REVISED)["status"],
                         "source_drift")
        self.assertEqual(self.batches.revision_history(self.scope, self.release.document_id),
                         [first, second])
        self.assertEqual(self.reader.call_count, 2)

    def test_repeated_version_and_concurrent_retries_preserve_single_history_entry(self):
        with ThreadPoolExecutor(max_workers=4) as workers:
            receipts = list(workers.map(lambda _: self.acquire(), range(8)))
        self.assertTrue(all(receipt == receipts[0] for receipt in receipts))
        self.reader.assert_called_once()
        found_again = self.acquire("check-version", at=REVISED)
        self.assertEqual(found_again["sha256"], receipts[0]["sha256"])
        self.assertEqual(self.batches.revision_history(self.scope, self.release.document_id),
                         [receipts[0]])
        receipts[0]["publication"]["version"] = "tampered"
        self.assertEqual(self.acquire()["publication"]["version"], "v1")


class PersistentSourceTests(unittest.TestCase):
    def setUp(self):
        self.license, self.scope, self.release = fixed_source_example()
        self.reader = Mock(return_value=raw())
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)

    def registry(self, *, db=None, grant=None):
        return SourceBatches({self.scope.dataset_key: "fixture/close.csv"},
                             [grant or self.license], self.reader,
                             connection=db if db is not None else self.db)

    def acquire(self, registry, key="one", release=None, at=ACQUIRED):
        return registry.acquire(key, self.scope, release or self.release, at=at)

    def test_sqlite_reuse_checks_intent_and_preserves_receipt(self):
        key = "one'; DROP TABLE source_batches; --"
        first = self.acquire(self.registry(), key)
        reopened = self.registry()
        self.assertEqual(self.acquire(reopened, key, at=REVISED), first)
        self.assertEqual(reopened.read_batch(key, purpose="research", as_of=REVISED), ORIGINAL)
        other = replace(self.release, document_id="unrelated")
        self.assertEqual(self.acquire(reopened, key, other)["status"], "batch_conflict")
        self.reader.assert_called_once()


    def test_sqlite_requires_connection_and_respects_caller_rollback(self):
        with self.assertRaises(TypeError):
            self.registry(db="not-a-connection")
        registry = self.registry()
        self.db.execute("BEGIN")
        self.acquire(registry)
        self.acquire(registry, at=EXPIRES)
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(registry.failed_requests(), [])
        self.assertEqual(registry.revision_history(self.scope, self.release.document_id), [])
        with self.assertRaises(KeyError):
            registry.read_batch("one", purpose="research", as_of=ACQUIRED)
        self.assertEqual(self.acquire(registry)["status"], "acquired")
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.reader.call_count, 2)

    def test_sqlite_failed_write_rolls_back_only_this_operation(self):
        registry = self.registry()
        self.db.execute("BEGIN")
        first = self.acquire(registry)
        self.db.execute("""CREATE TRIGGER reject_next BEFORE INSERT ON source_batches
                           BEGIN SELECT RAISE(ABORT, 'write failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "write failed"):
            self.acquire(registry, "two")
        self.assertTrue(self.db.in_transaction)
        self.db.execute("DROP TRIGGER reject_next")
        other = replace(self.release, document_id="different")
        self.assertEqual(self.acquire(registry, "two", other)["status"], "acquired")
        self.db.commit()
        self.assertEqual(self.acquire(self.registry()), first)

    def test_sqlite_rate_limit_retry_and_failed_intent_survive_reload(self):
        self.reader.side_effect = [
            ReadFailure("rate_limited", response_code=429, retry_after_seconds=90),
            ReadFailure("authentication_failed", response_code=401), raw(),
        ]
        limited = self.acquire(self.registry())
        self.assertEqual((limited["status"], limited["response_code"], limited["retry_after_seconds"]),
                         ("rate_limited", 429, 90))
        conflict = self.acquire(self.registry(), release=replace(self.release, version="v2"))
        self.assertEqual(conflict["status"], "batch_conflict")
        failed = self.acquire(self.registry())
        self.assertEqual(failed["status"], "authentication_failed")
        accepted = self.acquire(self.registry(), at=REVISED)
        self.assertEqual(accepted["status"], "acquired")
        self.assertEqual(self.registry().failed_requests(), [limited, conflict, failed])
        self.assertEqual(self.acquire(self.registry(), at=ACQUIRED)["status"], "batch_not_yet_acquired")
        self.assertEqual(self.reader.call_count, 3)

    def test_sqlite_drift_and_revision_history_across_instances(self):
        first = self.acquire(self.registry())
        self.reader.side_effect = [raw(CORRECTION), raw(rows=2), raw(CORRECTION)]
        for key in ("bytes", "count"):
            self.assertEqual(self.acquire(self.registry(), key)["status"], "source_drift")
        revised = replace(self.release, version="v2", previous_version="v1", available_at=REVISED)
        second = self.acquire(self.registry(), "two", revised, REVISED)
        self.assertEqual(second["status"], "acquired")
        fork = replace(revised, version="v3")
        self.assertEqual(self.acquire(self.registry(), "three", fork, REVISED)["status"],
                         "revision_conflict")
        registry = self.registry()
        history = registry.revision_history
        self.assertEqual(history(self.scope, revised.document_id), [first, second])
        self.assertEqual(history(self.scope, revised.document_id, available_by=ACQUIRED), [first])
        self.assertEqual(registry.read_batch("one", purpose="research", as_of=REVISED), ORIGINAL)
        self.assertEqual(registry.read_batch("two", purpose="research", as_of=REVISED), CORRECTION)
        self.assertEqual(self.reader.call_count, 4)

    def test_sqlite_revocation_during_read_and_after_acceptance(self):
        grants = {self.scope.dataset_key: self.license}
        registry = SourceBatches({self.scope.dataset_key: "fixture/close.csv"},
                                 grants.get, self.reader, connection=self.db)

        def revoke(locator, scope):
            grants.clear()
            return raw()

        self.reader.side_effect = revoke
        denied = self.acquire(registry)
        self.assertEqual(denied["status"], "missing_license")
        self.assertEqual(self.registry().failed_requests(), [denied])
        with self.assertRaises(KeyError):
            self.registry().read_batch("one", purpose="research", as_of=ACQUIRED)
        self.reader.side_effect = None
        grants[self.scope.dataset_key] = replace(self.license, redistribution=True)
        self.assertEqual(self.acquire(registry)["status"], "acquired")
        self.assertEqual(registry.public_report_payloads(["one"], as_of=ACQUIRED), {"one": ORIGINAL})
        grants[self.scope.dataset_key] = self.license
        with self.assertRaises(PermissionError):
            registry.public_report_payloads(["one"], as_of=ACQUIRED)
        for field in ("research", "retention"):
            restricted = replace(self.license, **{field: False})
            grants[self.scope.dataset_key] = restricted
            self.assertEqual(self.acquire(registry)["status"], "purpose_denied")
            with self.assertRaises(PermissionError):
                self.registry(grant=restricted).read_batch("one", purpose="research", as_of=REVISED)
        self.assertEqual(self.reader.call_count, 2)

    def test_sqlite_revocation_while_claiming_batch_blocks_cached_and_new_reads(self):
        self.acquire(self.registry())
        grants = {}
        registry = SourceBatches({self.scope.dataset_key: "fixture/close.csv"},
                                 grants.get, self.reader, connection=self.db)
        self.db.create_function("revoke", 0, grants.clear)
        self.db.execute("""CREATE TRIGGER revoke_on_claim BEFORE INSERT ON source_intents
                           BEGIN SELECT revoke(); END""")
        for key in ("one", "new"):
            with self.subTest(key=key):
                grants[self.scope.dataset_key] = self.license
                self.assertEqual(self.acquire(registry, key)["status"], "missing_license")
        self.reader.assert_called_once()

    def test_sqlite_denied_purpose_does_not_load_stored_body(self):
        registry = self.registry()
        self.acquire(registry)

        def deny_body(action, table, column, database, origin):
            if action == sqlite3.SQLITE_READ and table == "source_batches" and column == "body":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        self.db.set_authorizer(deny_body)
        with self.assertRaisesRegex(PermissionError, "purpose_denied"):
            registry.public_report_payloads(["one"], as_of=ACQUIRED)
        with self.assertRaisesRegex(PermissionError, "license_outside_validity"):
            registry.read_batch("one", purpose="research", as_of=EXPIRES)
        self.reader.assert_called_once()

    def test_sqlite_corruption_never_returns_or_refetches_payload(self):
        self.acquire(self.registry())
        for statement, value in (
            ("UPDATE source_batches SET body = ?", CORRECTION),
            ("UPDATE source_batches SET receipt = ?", "{}"),
            ("UPDATE source_batches SET checksum = ?", "0" * 64),
            ("UPDATE source_batches SET chain_key = ?", "unrelated"),
        ):
            with self.subTest(statement=statement):
                self.db.execute(statement, (value,))
                reopened = self.registry()
                with self.assertRaisesRegex(ValueError, "Corrupt"):
                    self.acquire(reopened)
                with self.assertRaisesRegex(ValueError, "Corrupt"):
                    reopened.read_batch("one", purpose="research", as_of=REVISED)
                self.db.rollback()
        self.db.execute("UPDATE source_intents SET intent = 'changed'")
        with self.assertRaisesRegex(ValueError, "Corrupt"):
            self.acquire(self.registry())
        self.db.rollback()
        self.acquire(self.registry(), at=EXPIRES)
        self.db.execute("UPDATE source_failures SET failure = 'changed'")
        with self.assertRaisesRegex(ValueError, "Corrupt"):
            self.registry().failed_requests()
        self.reader.assert_called_once()

    def t7_database(self):
        root = Path("/Volumes/量化研究数据/计算结果/.临时计算")
        if os.environ.get("TMPDIR") != str(root):
            self.skipTest("Run through quant_results_volume.py for T7 integration")
        self.assertEqual(root.resolve(strict=True), root)
        self.assertEqual(root.stat().st_dev, root.parents[1].stat().st_dev)
        self.assertNotEqual(root.stat().st_dev, root.parents[2].stat().st_dev)
        directory = self.enterContext(tempfile.TemporaryDirectory(dir=root, prefix="test-sources-"))
        return Path(directory) / "fixture.sqlite"

    def test_t7_closed_database_reopens_in_fresh_process_without_source(self):
        path = self.t7_database()
        with closing(sqlite3.connect(path)) as db:
            registry = self.registry(db=db)
            first = self.acquire(registry)
            self.reader.side_effect = ReadFailure("rate_limited", response_code=429,
                                                  retry_after_seconds=60)
            limited = self.acquire(registry, "pending")
            self.assertEqual(path.stat().st_dev, path.parent.stat().st_dev)
        child = """
import json, sqlite3, sys
sys.path.insert(0, "tests")
from test_support_sources import fixed_source_example, SourceBatches, REVISED
def forbidden(*args):
    raise AssertionError("unexpected source read")
grant, scope, release = fixed_source_example()
db = sqlite3.connect(sys.argv[1])
registry = SourceBatches({scope.dataset_key: "fixture/close.csv"}, [grant], forbidden, connection=db)
receipt = registry.acquire("one", scope, release, at=REVISED)
payload = registry.read_batch("one", purpose="research", as_of=REVISED)
print(json.dumps([receipt, payload.hex(), registry.failed_requests()]))
db.close()
"""
        result = subprocess.run([sys.executable, "-B", "-c", child, str(path)],
                                cwd=Path(__file__).resolve().parents[1], text=True,
                                capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout), json.loads(json.dumps([first, ORIGINAL.hex(), [limited]])))
        with closing(sqlite3.connect(path)) as db:
            db.execute("UPDATE source_batches SET body = ?", (CORRECTION,))
            db.commit()
        with closing(sqlite3.connect(path)) as db:
            with self.assertRaisesRegex(ValueError, "Corrupt"):
                self.acquire(self.registry(db=db))
        self.assertEqual(self.reader.call_count, 2)

    def test_t7_concurrent_connections_read_once_and_keep_one_revision(self):
        path = self.t7_database()
        ready = Barrier(4, timeout=10)

        def worker(_):
            with closing(sqlite3.connect(path, timeout=10)) as db:
                ready.wait()
                return self.acquire(self.registry(db=db))

        with ThreadPoolExecutor(max_workers=4) as workers:
            receipts = list(workers.map(worker, range(4)))
        self.assertEqual(receipts, [receipts[0]] * 4)
        self.assertEqual(receipts[0]["status"], "acquired")
        with closing(sqlite3.connect(path)) as db:
            registry = self.registry(db=db)
            self.assertEqual(registry.revision_history(self.scope, self.release.document_id), [receipts[0]])
            self.assertEqual(registry.failed_requests(), [])
        self.reader.assert_called_once()


if __name__ == "__main__":
    unittest.main()
