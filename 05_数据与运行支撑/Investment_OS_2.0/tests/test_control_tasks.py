from datetime import datetime, timedelta, timezone
import sqlite3
import unittest

from domains.control import tasks


INPUT = "a" * 64
ARTIFACT = "b" * 64
ACTION = "c" * 64
ORIGIN = datetime(2026, 12, 13, 5, tzinfo=timezone.utc)
EVIDENCE = {"source": "fixture-log", "evidence_ref": "fixture:receipt-1"}


def stamp(second=0):
    return (ORIGIN + timedelta(seconds=second)).isoformat(timespec="microseconds")


def configure(db):
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys = ON")
    return db


class TasksTest(unittest.TestCase):
    def setUp(self):
        self.db = configure(sqlite3.connect(":memory:"))
        self.addCleanup(self.db.close)
        self.db.execute("BEGIN IMMEDIATE")
        tasks.install(self.db)
        self.db.commit()

    def call(self, action, payload, second=0, db=None):
        db = self.db if db is None else db
        db.execute("BEGIN IMMEDIATE" if action in tasks.WRITE_ACTIONS else "BEGIN")
        with db:
            return tasks.handle(db, action, payload, now=stamp(second))

    def binding(self, task="first", **changes):
        return {"task_id": task, "config_version": "fixture-config-v1", "input_sha256": INPUT, **changes}

    def submission(self, task="first", **changes):
        return {**self.binding(task), "category": "research", "business_key": task, "goal": "validate sample",
                "scope": "isolated fixtures", "input_refs": ["fixture:input-1"], **changes}

    def submit(self, task="first", **changes):
        return self.call("submit", self.submission(task, **changes))

    def claim(self, task="first", second=1, worker="worker-a", seconds=10):
        return self.call("claim", self.binding(task, worker_id=worker, lease_seconds=seconds), second)

    def lease(self, task="first", worker="worker-a", fence=1):
        return {"task_id": task, "worker_id": worker, "fence": fence}

    def status(self, task="first", second=0, db=None):
        return self.call("status", {"task_id": task}, second, db)

    def finish(self, lease=None, second=2, outcome="succeeded", **extra):
        lease = self.lease() if lease is None else lease
        return self.call("finish", {**lease, **EVIDENCE, "outcome": outcome, **extra}, second)

    def checkpoint(self, second=2, **extra):
        return self.call("checkpoint", {**self.lease(), **EVIDENCE, "cursor": {"shard": 3},
                                        "artifact_sha256": ARTIFACT, **extra}, second)

    def expect(self, cycle, due, *, second=0, trigger="close_data_ready", **extra):
        payload = {"task_id": "first", "cycle_id": cycle, "due_at": stamp(due), "trigger": trigger,
                   "source": "fixture-policy", "evidence_ref": "fixture:expectation", **extra}
        return self.call("expect", payload, second)

    def observation(self, event="item-1", kind="receipt", result="succeeded", observed=0, second=0, **extra):
        payload = {"task_id": "first", "event_id": event, "kind": kind, "result": result,
                   "observed_at": stamp(observed), **EVIDENCE, **extra}
        return self.call("observe", payload, second)

    def test_D00_01_ok(self):
        self.assertEqual(self.submit()["status"], "queued")
        self.assertEqual(self.submit("dependent", dependencies=["first"])["reason"], "dependency_incomplete")
        self.assertEqual(self.submit("paused", paused=True)["status"], "paused")
        self.assertEqual(self.submit("scheduled", not_before=stamp(5))["status"], "waiting_condition")
        self.assertEqual(self.status("scheduled", 5)["status"], "queued")
        proof = self.binding("paused", recovery_token=self.status("paused")["recovery_token"])
        self.assertEqual(self.call("resume", proof, 1)["status"], "queued")
        self.assertTrue(self.claim()["claimed"])
        self.finish()
        self.assertEqual(self.status("dependent", 2)["status"], "queued")
        self.assertTrue(self.claim("dependent", 2)["claimed"])

    def test_D00_01_error(self):
        self.submit()
        self.submit("dependent", dependencies=["first"])
        self.submit("independent")
        self.submit("scheduled", not_before=stamp(100))
        self.assertEqual(self.status("independent")["health"]["status"], "unknown")
        self.assertTrue(self.claim()["claimed"])
        self.finish(outcome="failed")
        blocked = self.claim("dependent", 3)
        self.assertEqual((blocked["status"], blocked["reason"], blocked["claimed"]),
                         ("waiting_condition", "dependency_failed", False))
        self.assertEqual(self.claim("scheduled", 3)["reason"], "not_before")
        self.assertTrue(self.claim("independent", 3)["claimed"])
        self.assertIsNone(self.status("dependent", 3)["health"]["last_success"])

    def test_D00_01_acceptance(self):
        original = self.submit(params={"b": 2, "a": 1})
        duplicate = self.call("submit", self.submission(params={"a": 1, "b": 2}), 1)
        self.assertTrue(duplicate["replayed"])
        self.assertEqual(duplicate["receipt"], original["receipt"])
        alias = {**self.submission("retry-id", params={"a": 1, "b": 2}), "business_key": "first"}
        self.claim(second=2)
        retry = self.call("submit", alias, 3)
        self.assertEqual(retry["status"], "running")
        self.assertEqual(retry["receipt"], original["receipt"])
        self.assertEqual(self.call("submit", self.submission("retry-id"), 3)["status"], "conflict")
        self.assertEqual(self.call("submit", self.submission(params={"a": 1, "b": 3}), 3)["status"], "conflict")
        self.assertEqual(self.db.execute("SELECT count(*) FROM control_tasks").fetchone()[0], 1)
        self.assertEqual(self.status(second=3)["definition"]["params"], {"a": 1, "b": 2})

    def test_missing_prerequisite_and_immutable_edges_prevent_cycles(self):
        with self.assertRaisesRegex(ValueError, "cyclic"):
            self.submit("self", dependencies=["self"])
        with self.assertRaisesRegex(ValueError, "unknown task_id"):
            self.submit("first", dependencies=["second"])
        self.submit("first")
        self.submit("second", dependencies=["first"])
        self.assertEqual(self.submit("first", dependencies=["second"])["status"], "conflict")
        self.assertEqual(self.status("first")["definition"]["dependencies"], [])
        self.assertEqual(self.status("second")["definition"]["dependencies"], ["first"])

    def test_D00_02_ok(self):
        self.submit()
        lease = self.claim()["lease"]
        self.assertEqual((lease["worker_id"], lease["fence"], lease["expires_at"]), ("worker-a", 1, stamp(11)))
        checkpoint = self.checkpoint()
        self.assertEqual(checkpoint["checkpoint"]["cursor"], {"shard": 3})
        self.assertEqual(checkpoint["checkpoint"]["artifact_sha256"], ARTIFACT)
        self.assertEqual(self.status(second=2)["checkpoint_at"], stamp(2))
        paused = self.call("pause", {"task_id": "first", "reason": "fixture manual pause"}, 3)
        self.assertEqual(paused["status"], "paused")
        proof = self.binding(checkpoint_sha256=checkpoint["checkpoint_sha256"],
                             recovery_ref="fixture:verify-shard-3", recovery_token=paused["recovery_token"])
        self.assertEqual(self.call("resume", proof, 4)["status"], "queued")
        newer = self.claim(second=5, worker="worker-b")
        self.assertEqual(newer["lease"]["fence"], 2)
        self.assertEqual(newer["checkpoint"], checkpoint["checkpoint"])
        done = self.finish(self.lease(worker="worker-b", fence=2), 6)
        self.assertEqual(done["status"], "succeeded")
        view = self.status(second=6)
        self.assertIsNone(view["lease"])
        self.assertEqual(view["last_interrupted_at"], stamp(3))
        self.assertEqual(view["last_execution"]["worker_id"], "worker-b")

    def test_D00_02_error(self):
        self.submit()
        self.claim()
        self.assertFalse(self.claim(second=2, worker="worker-b")["claimed"])
        queued = self.submit("other")
        self.assertEqual(queued["status"], "queued")
        at_expiry = self.status(second=11)
        self.assertEqual((at_expiry["status"], at_expiry["reason"]), ("interrupted", "lease_expired"))
        self.assertEqual(at_expiry["last_interrupted_at"], stamp(11))
        self.assertEqual(self.status("other", 11)["status"], "queued")
        self.assertIsNone(self.status("other", 11)["last_execution"])
        for operation, data in (
            ("finish", {**self.lease(), **EVIDENCE, "outcome": "succeeded"}),
            ("renew", {**self.lease(), "lease_seconds": 10}),
            ("begin_action", {**self.lease(), "action_key": "save", "action_sha256": ACTION}),
        ):
            with self.subTest(operation=operation), self.assertRaises(PermissionError):
                self.call(operation, data, 11)
        self.assertFalse(self.claim(second=11, worker="worker-b")["claimed"])
        self.call("resume", self.binding(recovery_ref="fixture:verified-stop",
                                         recovery_token=self.status(second=11)["recovery_token"]), 12)
        self.assertEqual(self.claim(second=13, worker="worker-a")["lease"]["fence"], 2)
        with self.assertRaises(PermissionError):
            self.finish(second=14)
        self.assertEqual(self.status(second=14)["status"], "running")

    def test_D00_02_acceptance(self):
        self.submit()
        self.claim()
        effects = []
        first = {**self.lease(), "action_key": "record-fixed-artifact", "action_sha256": ACTION}
        grant = self.call("begin_action", first, 2)
        self.assertEqual(grant["status"], "authorized")
        effects.append(first["action_key"])  # fixed fixture side effect; local receipt was lost
        self.assertEqual(self.call("begin_action", first, 3)["status"], "needs_reconciliation")
        self.assertEqual(self.call("begin_action", {**first, "action_key": "alternate"}, 3)["status"],
                         "needs_reconciliation")
        self.assertEqual(self.finish(second=3)["status"], "needs_reconciliation")
        reconciliation = {"task_id": "first", "fence": 1, "action_key": first["action_key"],
                          "source": "fixture-sink", "evidence_ref": "fixture:original-receipt",
                          "outcome": "applied"}
        with self.assertRaises(PermissionError):
            self.call("reconcile", reconciliation, 4)
        proof = self.binding(recovery_ref="fixture:verified-recovery")
        self.assertEqual(self.call("resume", proof, 11)["status"], "needs_reconciliation")
        self.assertEqual(self.call("reconcile", reconciliation, 12)["status"], "applied")
        proof["recovery_token"] = self.status(second=12)["recovery_token"]
        self.assertEqual(self.call("resume", proof, 13)["status"], "queued")
        self.claim(second=14)
        retry = self.call("begin_action", {**first, "fence": 2}, 15)
        self.assertEqual(retry["status"], "already_applied")
        self.assertEqual(retry["action"]["evidence_ref"], "fixture:original-receipt")
        self.assertEqual(effects, ["record-fixed-artifact"])
        self.assertEqual(self.finish(self.lease(fence=2), 16)["status"], "succeeded")

    def test_old_resume_cannot_release_a_new_manual_hold(self):
        self.submit()
        self.claim()
        checkpoint = self.checkpoint()["checkpoint_sha256"]
        self.call("interrupt", {**self.lease(), "reason": "stopped"}, 3)
        proof = self.binding(checkpoint_sha256=checkpoint, recovery_ref="fixture:verified-1")
        proof["recovery_token"] = self.status(second=3)["recovery_token"]
        self.assertEqual(self.call("resume", proof, 4)["status"], "queued")
        self.assertEqual(self.claim(second=5)["lease"]["fence"], 2)
        self.call("pause", {"task_id": "first", "reason": "manual hold"}, 6)
        token = self.status(second=6)["recovery_token"]
        self.assertNotEqual(token, proof["recovery_token"])
        for stale in (proof, {**proof, "recovery_ref": "fixture:verified-2"},
                      {**proof, "recovery_token": token}):
            with self.subTest(stale=stale), self.assertRaises(PermissionError):
                self.call("resume", stale, 7)
        self.assertFalse(self.claim(second=7)["claimed"])
        self.assertEqual(self.status(second=7)["reason"], "manual hold")
        fresh = {**proof, "recovery_token": token, "recovery_ref": "fixture:verified-2"}
        self.assertEqual(self.call("resume", fresh, 8)["status"], "queued")
        self.assertEqual(self.claim(second=9)["lease"]["fence"], 3)

    def test_repeated_pause_same_timestamp_requires_new_token_even_without_lease(self):
        self.submit()
        pause = {"task_id": "first", "reason": "hold"}
        first = self.call("pause", pause, 1)
        proof = self.binding(recovery_token=first["recovery_token"])
        self.call("resume", proof, 1)
        second = self.call("pause", pause, 1)
        self.assertNotEqual(first["recovery_token"], second["recovery_token"])
        with self.assertRaises(PermissionError):
            self.call("resume", proof, 1)
        self.assertEqual(self.status(second=1)["status"], "paused")

    def test_expired_lease_recovery_and_proof_roll_back_together(self):
        self.submit()
        self.claim()
        token = self.status(second=11)["recovery_token"]
        proof = self.binding(recovery_ref="fixture:verified-expiry")
        with self.assertRaises(PermissionError):
            self.call("resume", proof, 11)
        proof["recovery_token"] = token
        self.db.execute("BEGIN IMMEDIATE")
        result = tasks.handle(self.db, "resume", proof, now=stamp(12))
        self.assertEqual(result["status"], "queued")
        self.db.rollback()
        view = self.status(second=13)
        self.assertEqual(view["recovery_token"], token)
        self.assertIsNone(view["recovery_ref"])
        self.assertEqual(self.call("resume", proof, 13)["status"], "queued")
        self.assertEqual(self.claim(second=14)["lease"]["fence"], 2)

    def test_recorded_health_prevents_clock_rollback_after_restart(self):
        self.submit()
        self.claim()
        self.assertEqual(self.status(second=11)["status"], "interrupted")
        self.observation(kind="query", result="failed", observed=7, second=12, valid_for_seconds=5)
        restored = configure(sqlite3.connect(":memory:"))
        self.addCleanup(restored.close)
        self.db.backup(restored)
        for action, data in (
            ("finish", {**self.lease(), **EVIDENCE, "outcome": "succeeded"}),
            ("renew", {**self.lease(), "lease_seconds": 10}),
            ("begin_action", {**self.lease(), "action_key": "save", "action_sha256": ACTION}),
            ("claim", self.binding(worker_id="other", lease_seconds=10)),
            ("submit", self.submission()),
            ("status", {"task_id": "first"}),
        ):
            with self.subTest(action=action), self.assertRaisesRegex(ValueError, "clock"):
                self.call(action, data, 8, db=restored)
        view = self.status(second=12, db=restored)
        self.assertEqual(view["status"], "interrupted")
        self.assertIsNone(view["pending_action"])
        self.assertIsNone(view["health"]["last_success"])
        self.assertEqual(view["updated_at"], stamp(1))
        self.assertEqual(view["health"]["evidence"]["recorded_at"], stamp(12))

    def test_renewal_and_pause_keep_same_fence_until_new_claim(self):
        self.submit()
        self.claim(seconds=4)
        renewed = self.call("renew", {**self.lease(), "lease_seconds": 10}, 4)
        self.assertEqual(renewed["lease"]["fence"], 1)
        self.assertEqual(renewed["lease"]["expires_at"], stamp(14))
        self.assertFalse(self.claim(second=5, worker="worker-b")["claimed"])
        with self.assertRaises(PermissionError):
            self.finish(self.lease(worker="worker-b"), 5)
        self.call("pause", {"task_id": "first", "reason": "fixture pause"}, 6)
        with self.assertRaises(PermissionError):
            self.checkpoint(second=7)
        with self.assertRaises(PermissionError):
            self.call("resume", self.binding(), 7)
        self.assertEqual(self.status(second=7)["status"], "paused")

    def test_known_unapplied_may_retry_under_new_fence_and_confirm(self):
        self.submit()
        self.claim()
        action = {**self.lease(), "action_key": "commit", "action_sha256": ACTION}
        self.assertEqual(self.call("begin_action", action, 2)["status"], "authorized")
        self.call("interrupt", {**self.lease(), "reason": "worker stopped"}, 3)
        result = self.call("reconcile", {"task_id": "first", "fence": 1, "action_key": "commit",
                                        "outcome": "not_applied", **EVIDENCE}, 4)
        self.assertEqual(result["status"], "not_applied")
        self.call("resume", self.binding(recovery_ref="fixture:writer-stop-attested",
                                         recovery_token=self.status(second=4)["recovery_token"]), 5)
        self.claim(second=6)
        self.assertEqual(self.call("begin_action", {**action, "fence": 2, "action_sha256": INPUT}, 7)["status"],
                         "conflict")
        self.assertEqual(self.call("begin_action", {**action, "fence": 2}, 7)["status"], "authorized")
        completed = {**self.lease(fence=2), "action_key": "commit", **EVIDENCE}
        self.assertEqual(self.call("complete_action", completed, 8)["status"], "applied")
        self.assertEqual(self.call("complete_action", completed, 9)["action"]["resolved_at"], stamp(8))
        self.assertEqual(self.call("begin_action", {**action, "fence": 2}, 9)["status"], "already_applied")

    def test_checkpoint_compare_and_swap_and_corruption(self):
        self.submit()
        self.claim()
        original = self.checkpoint()
        self.assertEqual(self.checkpoint(second=3)["checkpoint_sha256"], original["checkpoint_sha256"])
        self.assertEqual(self.checkpoint(second=3, cursor={"shard": 4})["status"], "conflict")
        latest = self.checkpoint(second=4, cursor={"shard": 4},
                                 previous_checkpoint_sha256=original["checkpoint_sha256"])
        self.assertEqual(self.checkpoint(second=5, previous_checkpoint_sha256=original["checkpoint_sha256"])["status"],
                         "conflict")
        self.call("pause", {"task_id": "first", "reason": "fixture pause"}, 6)
        token = self.status(second=6)["recovery_token"]
        for proof in (
            self.binding(recovery_ref="fixture:verified"),
            self.binding(checkpoint_sha256=original["checkpoint_sha256"], recovery_ref="fixture:verified"),
            self.binding(config_version="v2", checkpoint_sha256=latest["checkpoint_sha256"],
                         recovery_ref="fixture:verified"),
        ):
            with self.subTest(proof=proof), self.assertRaises(PermissionError):
                self.call("resume", {**proof, "recovery_token": token}, 7)
        with self.db:
            self.db.execute("UPDATE control_tasks SET checkpoint = '{}'")
        with self.assertRaisesRegex(ValueError, "stored task digest mismatch"):
            self.call("resume", self.binding(checkpoint_sha256=latest["checkpoint_sha256"],
                                             recovery_ref="fixture:verified", recovery_token=token), 7)

    def test_D00_03_ok(self):
        self.submit()
        self.expect("close-1", due=5)
        self.claim()
        evidence = self.finish(second=4, cycle_id="close-1")["receipt"]
        view = self.status(second=5)
        self.assertEqual(view["health"]["status"], "succeeded")
        self.assertEqual(view["health"]["cycle_receipt"], evidence)
        self.assertEqual(view["health"]["last_success"]["source"], "fixture-log")
        self.assertEqual(view["health"]["last_success"]["observed_at"], stamp(4))
        self.assertEqual(view["updated_at"], stamp(4))
        self.assertEqual(view["reported_at"], stamp(5))

    def test_D00_03_error(self):
        self.submit()
        self.expect("weekend-1", due=8, trigger="weekend")
        self.assertEqual(self.status()["health"]["status"], "waiting")
        self.assertEqual(self.status(second=8)["health"]["status"], "needs_check")
        self.observation(kind="heartbeat", result="healthy", observed=9, second=9, valid_for_seconds=5)
        self.assertEqual(self.status(second=10)["health"]["status"], "needs_check")
        self.assertIsNone(self.status(second=10)["health"]["last_success"])

    def test_D00_03_acceptance(self):
        self.submit()
        self.expect("close-1", due=3)
        self.expect("event-2", due=6, second=1, trigger="material_event")
        original = self.observation(event="verification", cycle_id="close-1", observed=3, second=4)["evidence"]
        self.assertEqual(self.status(second=5)["health"]["status"], "succeeded")
        self.observation(event="notification", kind="notification", observed=6, second=6)
        self.observation(event="refresh", kind="refresh", observed=6, second=6)
        # A late receipt with an old cycle ID may not satisfy the due event.
        self.observation(event="late-older-cycle", cycle_id="close-1", observed=2, second=7)
        before = self.db.total_changes
        health = self.status(second=7)["health"]
        self.assertEqual(health["status"], "stale")
        self.assertEqual(health["last_success"], original)
        self.assertEqual(health["notification"]["observed_at"], stamp(6))
        self.assertEqual(health["refresh"]["observed_at"], stamp(6))
        self.assertIsNone(health["cycle_receipt"])
        self.assertEqual(self.db.total_changes, before)
        self.observation(event="event-evidence", cycle_id="event-2", result="failed", observed=8, second=9)
        current = self.status(second=9)["health"]
        self.assertEqual(current["status"], "failed")
        self.assertEqual(current["last_success"], original)

    def test_receipt_window_and_liveness_cannot_hide_a_failed_cycle(self):
        self.submit()
        self.expect("current", due=8, second=5, earliest_at=stamp(4))
        with self.assertRaisesRegex(ValueError, "precedes the cycle window"):
            self.observation(cycle_id="current", observed=3, second=8)
        self.observation(cycle_id="current", observed=4, second=8, result="failed")
        self.observation(event="alive", kind="heartbeat", observed=9, second=9,
                         result="healthy", valid_for_seconds=5)
        self.db.execute("PRAGMA query_only = ON")
        health = self.status(second=10)["health"]
        self.assertEqual(health["status"], "failed")
        self.assertEqual(health["evidence"]["observed_at"], stamp(4))
        self.assertEqual(health["evidence"]["recorded_at"], stamp(8))
        self.assertEqual(health["liveness"]["result"], "healthy")
        self.assertEqual(health["due"]["due_at"], stamp(8))

    def test_live_evidence_has_hard_expiry_and_refresh_keeps_original_time(self):
        self.submit()
        original = self.observation(kind="query", result="healthy", observed=1, second=2, valid_for_seconds=4)
        replay = self.observation(kind="query", result="healthy", observed=1, second=4, valid_for_seconds=4)
        self.assertEqual(replay, original)
        self.assertEqual(self.status(second=4)["health"]["status"], "healthy")
        self.assertEqual(self.status(second=5)["health"]["status"], "stale")
        self.assertEqual(self.observation(kind="query", result="healthy", observed=2, second=5,
                                          valid_for_seconds=4)["status"], "conflict")

    def test_strict_input_and_rollback(self):
        self.submit()
        for action, payload, second in (
            ("submit", self.submission("nan", params={"invalid": float("nan")}), 0),
            ("submit", self.submission("tuple", params={"invalid": ("a", "b")}), 0),
            ("submit", self.submission("wrong", input_refs=[1]), 0),
            ("claim", self.binding(worker_id="worker", lease_seconds=True), 0),
            ("claim", self.binding(worker_id="worker", lease_seconds=10, role="admin"), 0),
            ("observe", {"task_id": "first", "event_id": "obs", "kind": "receipt",
                         "result": "succeeded", "observed_at": stamp(2), **EVIDENCE}, 1),
            ("status", {"task_id": ["first"]}, 0),
        ):
            with self.subTest(action=action, payload=payload), self.assertRaises(ValueError):
                self.call(action, payload, second)
        with self.assertRaises(ValueError):
            tasks.handle(self.db, "status", {"task_id": "first"}, now="2026-12-13T05:00:00")
        with self.assertRaises(ValueError):
            tasks.handle(self.db, "status", {"task_id": "first"}, now="2026-12-13T05:00:00+01:00")
        with self.assertRaisesRegex(ValueError, "caller-owned transaction"):
            tasks.handle(self.db, "submit", self.submission("no-transaction"), now=stamp())
        self.db.execute("BEGIN IMMEDIATE")
        tasks.handle(self.db, "submit", self.submission("discard"), now=stamp())
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "unknown task_id"):
            self.status("discard")
        self.assertEqual(self.status()["status"], "queued")

    def test_install_and_reload_respect_transaction_and_persist_state(self):
        clean = configure(sqlite3.connect(":memory:"))
        self.addCleanup(clean.close)
        clean.execute("BEGIN IMMEDIATE")
        tasks.install(clean)
        clean.rollback()
        self.assertIsNone(clean.execute("SELECT 1 FROM sqlite_schema WHERE name='control_tasks'").fetchone())
        self.submit()
        self.submit("queued")
        self.claim()
        self.checkpoint(second=2)
        self.db.backup(clean)
        self.assertEqual(self.status("queued", 11, db=clean)["status"], "queued")
        interrupted = self.status(second=11, db=clean)
        self.assertEqual(interrupted["status"], "interrupted")
        self.assertEqual(interrupted["checkpoint"]["cursor"], {"shard": 3})

    def test_independent_connections_serialize_claims(self):
        uri = "file:fixed-control-tasks?mode=memory&cache=shared"
        first = configure(sqlite3.connect(uri, uri=True, timeout=0))
        second = configure(sqlite3.connect(uri, uri=True, timeout=0))
        self.addCleanup(first.close)
        self.addCleanup(second.close)
        tasks.install(first)
        self.call("submit", self.submission(), db=first)
        first.execute("BEGIN IMMEDIATE")
        won = tasks.handle(first, "claim", self.binding(worker_id="worker-a", lease_seconds=8), now=stamp(1))
        self.assertTrue(won["claimed"])
        with self.assertRaises(sqlite3.OperationalError) as locked:
            second.execute("BEGIN IMMEDIATE")
        self.assertEqual(locked.exception.sqlite_errorcode & 255, sqlite3.SQLITE_LOCKED)
        first.commit()
        denied = self.call("claim", self.binding(worker_id="worker-b", lease_seconds=8), second=1, db=second)
        self.assertFalse(denied["claimed"])
        self.assertEqual(self.status(second=1, db=second)["lease"], won["lease"])


if __name__ == "__main__":
    unittest.main()
