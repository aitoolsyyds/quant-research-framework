"""Synthetic jobs on guarded T7 storage. Never create a worker or open live state."""
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from domains.control import job_review, storage
from domains.research_integrations import store


A, B = "a" * 32, "b" * 32
OP = "knowledge.search"
PRIVATE = "contact.invalid"
RAW = store.canonical({"query": PRIVATE})
CREATED = "2026-01-02T00:00:00+00:00"
START = "2026-01-02T00:00:01+00:00"
END = "2026-01-02T00:02:01+00:00"


class JobReview(unittest.TestCase):
    def setUp(self):
        temp = storage.guard.ROOT / ".临时计算"
        storage.guard.require_external_output(temp)
        self.assertEqual(temp.resolve(), temp)
        self.state = Path(self.enterContext(tempfile.TemporaryDirectory(dir=temp, prefix="review-")))
        store.initialize_jobs(self.state)
        self.jobs = store.JobReader(self.state)
        self.db = self.enterContext(closing(sqlite3.connect(self.jobs.db, isolation_level=None)))
        self.enterContext(patch.object(store.Jobs, "__init__", side_effect=AssertionError("queue opened")))

    def add(self, key=A, status="not_started", error=None, started=None, raw=RAW):
        self.db.execute("INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,NULL,NULL)",
                        (key, OP, raw, status, CREATED, started, END, error))

    def read(self, source=None):
        before = sha256(self.jobs.db.read_bytes()).digest()
        result = job_review.summary(self.state, source_reader=source)
        self.assertEqual(sha256(self.jobs.db.read_bytes()).digest(), before)
        self.assertFalse((self.jobs.root / ".owner.lock").exists())
        self.assertNotIn(PRIVATE, json.dumps(result))
        self.assertNotIn(str(self.state), json.dumps(result))
        self.assertTrue(result["read_only"])
        self.assertTrue(all(j["allow_retry"] is False for j in result["jobs"]))
        return result

    def test_real_submit_digest_and_wrong_encoding(self):
        self.add()
        self.add(B)
        good = store.digest([A, OP, RAW])
        decoded = store.digest([B, OP, json.loads(RAW)])
        self.db.executemany("INSERT INTO job_bindings VALUES (?,?)", [(A, good), (B, decoded)])
        self.assertIsNone(store.Jobs._input_error(self.db, A, OP, RAW))
        self.assertEqual(store.Jobs._input_error(self.db, B, OP, RAW), "UNVERIFIED_OR_CHANGED_INPUT")
        result = self.read({A: {"id": A, "input_sha256": good}}.get)
        self.assertEqual((result["total"], result["matched"], result["mismatch"]), (2, 1, 1))
        first, second = result["jobs"]
        self.assertEqual((first["binding"], first["source"], first["checks"]), ("matched", "matched", []))
        self.assertEqual((second["binding"], second["source"]), ("mismatch", "unverified"))
        self.assertNotIn(good, json.dumps(result))

    def test_timeout_and_other_success_cannot_close_original(self):
        self.add(A, "failed", "INTEGRATION_JOB_TIMEOUT", START)
        self.add(B, "succeeded", started=START)
        self.db.execute("UPDATE jobs SET artifact=?,artifact_sha256=? WHERE id=?", (PRIVATE, PRIVATE, B))
        (self.jobs.root / "work" / A).mkdir(parents=True)
        result = self.read()
        self.assertEqual((result["missing"], result["unknown_outcomes"]), (2, 1))
        original = result["jobs"][0]
        self.assertEqual((original["id"], original["reason"], original["elapsed_seconds"]), (A, "执行超时", 120))
        self.assertEqual((original["artifact"], original["work"], original["other_successes"]), (False, "present", 1))
        self.assertIsNone(original["effect"])
        proof = dict(id=A, input_sha256=store.digest([A, OP, RAW]), created_at=CREATED,
                     started_at=START, effect="observed")
        row = self.read({A: proof}.get)["jobs"][0]
        self.assertEqual((row["binding"], row["source"], row["effect"]), ("missing", "matched", "observed"))
        self.assertTrue(row["outcome_unknown"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM job_bindings").fetchone()[0], 0)
        for changes in (dict(id=B), dict(input_sha256=store.digest([B, OP, RAW])),
                        dict(started_at=END), dict(created_at=START), dict(effect="retry"), dict(approved=True)):
            with self.subTest(changes=changes):
                row = self.read({A: proof | changes}.get)["jobs"][0]
                self.assertEqual((row["source"], row["effect"]), ("conflict", None))

    def test_unknown_peer_disabled_and_work_block_recovery(self):
        self.add(A, "cancelled", PRIVATE, START)
        self.add(B)
        self.db.execute("INSERT INTO disabled VALUES (?,?)", ("knowledge", CREATED))
        (self.jobs.root / "work").symlink_to(self.state)
        def offline(key):
            raise RuntimeError(PRIVATE)
        result = self.read(offline)
        self.assertEqual(result["unknown_outcomes"], 1)
        row = result["jobs"][1]
        self.assertEqual((row["source"], row["work"]), ("unavailable", "unsafe"))
        for part in ("路径疑点", "工具停用", "同输入"):
            self.assertIn(part, "".join(row["checks"]))

    def test_empty_full_history_and_invalid_inputs(self):
        empty = self.read()
        self.assertEqual((empty["status"], empty["total"]), ("ok", 0))
        self.add(raw="{")
        self.add(B, raw='{"query":"x","query":"y"}')
        for i in range(101):
            self.add(f"{i:032x}", "interrupted")
        result = self.read()
        self.assertEqual((result["total"], result["unknown_outcomes"]), (103, 101))
        self.assertEqual(sum(not r["input_valid"] for r in result["jobs"]), 2)

    def test_missing_schema_or_bad_identifier_fails_closed(self):
        self.add(PRIVATE)
        self.assertEqual(self.read()["status"], "unavailable")
        self.db.execute("DELETE FROM jobs")
        self.db.execute("DROP TABLE job_bindings")
        result = self.read()
        self.assertEqual((result["status"], result["total"], result["jobs"]), ("unavailable", None, []))

    def put(self, payload):
        pin = store.digest(payload)
        (self.state / f"portal-{pin}.json").write_text(store.canonical(payload), encoding="utf-8")
        return pin

    def host(self):
        # Exercise the real storage guards and _artifact on an isolated registered link.
        link = self.state / "fixture-entry"
        link.symlink_to(self.state)
        self.enterContext(patch.object(storage, "ENTRY", link))
        self.enterContext(patch.object(storage, "STATE", self.state))
        self.enterContext(patch.dict(os.environ, {}))
        os.environ.pop(job_review.HOST_PIN, None)

    def pin(self, original, **changes):
        manifest = dict(schema="portal-job-source-v1", scope="audit_only", status="active",
                        as_of="2026-01-03T00:00:00Z", expires_at="2099-01-01T00:00:00Z",
                        pins={A: self.put(original)})
        os.environ[job_review.HOST_PIN] = self.put(manifest | changes)

    def test_registered_host_original_and_withdrawal(self):
        self.add(A, "failed", "INTEGRATION_JOB_TIMEOUT", START)
        original = dict(id=A, operation=OP, params=json.loads(RAW), created_at=CREATED, status="active",
                        started_at=START, effect="observed", observed_at=END)
        self.host()
        fake = {A: dict(id=A, input_sha256=store.digest([A, OP, RAW]))}.get
        self.assertEqual(self.read(fake)["jobs"][0]["source"], "unverified")
        self.pin(original)
        result = self.read()
        self.assertEqual(result["manifest"], "verified")
        row = result["jobs"][0]
        self.assertEqual((row["source"], row["effect"], row["binding"]), ("matched", "observed", "missing"))
        self.assertTrue(row["outcome_unknown"])
        real = job_review._artifact
        def withdraw(state, key):
            value = real(state, key)
            if key == store.digest(original):
                os.environ.pop(job_review.HOST_PIN)
            return value
        with patch.object(job_review, "_artifact", side_effect=withdraw):
            result = self.read()
        self.assertEqual((result["manifest"], result["jobs"][0]["effect"]), ("invalid", None))
        self.assertEqual(self.read()["manifest"], "missing_host_digest")
        self.pin(original)

        def remove_original(state, key):
            value = real(state, key)
            if key == store.digest(original):
                (state / f"portal-{key}.json").unlink()
            return value

        with patch.object(job_review, "_artifact", side_effect=remove_original):
            withdrawn = self.read()
        self.assertEqual((withdrawn["manifest"], withdrawn["jobs"][0]["effect"]), ("invalid", None))
        for change in (dict(status="revoked"), dict(status="rejected"), dict(id=B),
                       dict(params={"query": "edited"}), dict(observed_at=START),
                       dict(started_at=CREATED), dict(effect="retry"), dict(approved=True)):
            with self.subTest(change=change):
                self.pin(original | change)
                item = self.read()["jobs"][0]
                self.assertNotEqual(item["source"], "matched")
                self.assertIsNone(item["effect"])

    def test_expiry_denial_scope_tamper_and_no_isolated_discovery(self):
        self.add()
        original = dict(id=A, operation=OP, params=json.loads(RAW), created_at=CREATED, status="active")
        with patch.dict(os.environ, {}):
            self.pin(original)
            self.assertEqual(self.read()["jobs"][0]["source"], "unverified")
        self.host()
        for change in (dict(status="revoked"), dict(status="rejected"), dict(scope="execute"),
                       dict(as_of="2098-01-01T00:00:00Z"), dict(expires_at=END),
                       dict(pins={A: "../bad"}), dict(pins={A: self.put(original), B: self.put(original)})):
            with self.subTest(change=change):
                self.pin(original, **change)
                result = self.read()
                self.assertEqual((result["manifest"], result["jobs"][0]["source"]), ("invalid", "unverified"))
        self.pin(original)
        self.assertEqual(self.read()["jobs"][0]["source"], "matched")
        path = self.state / f"portal-{store.digest(original)}.json"
        path.write_text("{}", encoding="utf-8")
        self.assertEqual(self.read()["jobs"][0]["source"], "unavailable")
        path.unlink()
        path.symlink_to(self.jobs.db)
        self.assertEqual(self.read()["jobs"][0]["source"], "unavailable")
