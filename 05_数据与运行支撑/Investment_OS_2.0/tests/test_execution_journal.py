"""X13–14. Run via quant_results_volume.py. Synthetic records, private T7 directories."""
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import select
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from domains.data_support import storage
from domains.execution import journal
from domains.execution.journal import IsolatedJournal
from domains.execution.ledger import replay
from test_execution_ledger import A, action, at, correction, event, lot, opening


def trial(row):
    return dict(row, mode="trial", account_id="test-journal", run_id="test-run")


def deposit(amount=100, seq=1):
    return dict(trial(event(seq, "deposit", amount_cents=amount)), event_id=f"cash-{amount}")


def _worker(path, reference, operation, lease=None, amount=100):
    """A new interpreter gets only a reference, never an inherited connection or opening."""
    with closing(IsolatedJournal.reopen(path, **reference)) as book:
        if operation == "read":
            print(json.dumps(book.history()))
            return
        version = book.snapshot()["account_version"]
        if operation == "race":
            print(version, flush=True)
            if input() != "commit":
                raise RuntimeError("missing commit signal")
        if operation == "before":
            def stop(*args, **kwargs):
                print("staged", flush=True)
                if input() != "exit":
                    raise RuntimeError("missing exit signal")
                os._exit(71)

            with patch.object(os, "replace", stop):
                book.append(deposit(), lease=lease, expected_version=version, now=at(1))
        try:
            if operation == "takeover":
                result = book.acquire("second", now=at(8), until=at(15))
            else:
                result = book.append(deposit(amount), lease=lease, expected_version=version, now=at(1))
            if operation == "after":
                os._exit(72)
            print(json.dumps(result))
        except ValueError as error:
            print(json.dumps(str(error)))


class JournalTests(unittest.TestCase):
    def private(self):
        root = storage.TEMP
        for name in ("TMPDIR", "TMP", "TEMP"):
            self.assertEqual(os.environ.get(name), str(root))
        self.assertEqual(root.resolve(strict=True), root)
        storage.guard.require_external_output(root)
        self.assertEqual(root.stat().st_dev, storage.guard.MOUNT.stat().st_dev)
        tmp = tempfile.TemporaryDirectory(dir=root, prefix=journal.PREFIX)
        path = Path(tmp.name)
        self.addCleanup(lambda: self.assertFalse(os.path.lexists(path)))
        self.addCleanup(tmp.cleanup)
        return path

    def setUp(self):
        self.path = self.private()
        self.file = self.path / journal._FILE
        self.start = trial(opening(lot(4, 4000)))
        self.book = self.enterContext(closing(IsolatedJournal.create(self.path, self.start)))
        self.ref = self.book.reference
        self.assertEqual(self.file.stat().st_dev, storage.guard.MOUNT.stat().st_dev)

    def reopen(self):
        return self.enterContext(closing(IsolatedJournal.reopen(self.path, **self.ref)))

    def writer(self):
        return self.book.acquire("first", now=at(0), until=at(8))

    def child(self, operation, *args):
        code = ("import json, sys; sys.path.insert(0, 'tests'); "
                "from test_execution_journal import _worker; _worker(*json.loads(sys.argv[1]))")
        command = [sys.executable, "-B", "-c", code, json.dumps([str(self.path), self.ref, operation, *args])]
        process = subprocess.Popen(command, cwd=Path(__file__).resolve().parents[1], text=True,
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        def finish():
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=10)

        self.addCleanup(finish)
        return process

    def receive(self, process, expected=0):
        output, error = process.communicate(timeout=20)
        self.assertEqual(process.returncode, expected, error)
        if expected == 0:
            return json.loads(output)

    def ready(self, process, signal):
        self.assertTrue(select.select([process.stdout], [], [], 20)[0], "child did not reach barrier")
        line = process.stdout.readline()
        self.assertEqual(line.strip(), signal, process.stderr.read() if not line else line)

    def race(self, lease, amounts):
        children = [self.child("race", lease, amount) for amount in amounts]
        for process in children:
            self.ready(process, "1")
        for process in children:
            process.stdin.write("commit\n")
            process.stdin.flush()
        return [self.receive(p) for p in children]

    def test_X13_two_processes_read_v1_only_one_commit(self):
        lease = self.writer()
        outcomes = self.race(lease, (100, 200))
        self.assertEqual(outcomes.count("VERSION_CONFLICT"), 1, outcomes)
        current = self.reopen().snapshot()
        self.assertIn(current, outcomes)
        self.assertEqual(current["account_version"], 2)
        self.assertIn(current["cash_cents"], (100100, 100200))
        next_cut = self.book.append(deposit(100300 - current["cash_cents"], seq=2), lease=lease,
                                    expected_version=current["account_version"], now=at(2))
        self.assertEqual((next_cut["account_version"], next_cut["cash_cents"]), (3, 100300))

    def test_X13_simultaneous_identical_requests_share_one_receipt(self):
        outcomes = self.race(self.writer(), (100, 100))
        saved = self.reopen().history()
        self.assertEqual(saved["events"], [deposit()])
        self.assertEqual(outcomes, [saved["snapshot"], saved["snapshot"]])
        self.assertEqual(saved["snapshot"]["account_version"], 2)

    def test_X13_renewal_expiry_and_process_takeover(self):
        old = self.writer()
        second = self.reopen()
        with self.assertRaisesRegex(ValueError, "WRITER_BUSY"):
            second.acquire("second", now=at(1), until=at(9))
        renewed = second.acquire("first", now=at(1), until=at(8))
        self.assertEqual(renewed["fence"], old["fence"] + 1)
        for lease, minute in [(old, 1), (renewed, 8)]:
            with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
                self.book.append(deposit(), lease=lease, expected_version=1, now=at(minute))
        latest = self.receive(self.child("takeover"))
        self.assertEqual(latest["fence"], renewed["fence"] + 1)
        with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
            self.book.append(deposit(), lease=renewed, expected_version=1, now=at(2))
        self.book.append(deposit(), lease=latest, expected_version=1, now=at(8))
        with self.assertRaisesRegex(ValueError, "CLOCK_REGRESSION"):
            self.reopen().acquire("second", now=at(7), until=at(12))

    def test_X13_wrong_ledger_account_and_same_scope_other_instance(self):
        lease = self.writer()
        before = self.file.read_bytes()
        for key in self.ref:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "IDENTITY_MISMATCH"):
                IsolatedJournal.reopen(self.path, **dict(self.ref, **{key: "other"}))
        with closing(IsolatedJournal.create(self.private(), self.start)) as other:
            foreign = other.acquire("first", now=at(0), until=at(8))
            self.assertEqual(foreign["ledger_id"], lease["ledger_id"])
            self.assertNotEqual(foreign["journal_id"], lease["journal_id"])
            for invalid in (foreign, dict(lease, ledger_id="other"), dict(lease, writer_id="other")):
                with self.assertRaisesRegex(ValueError, "LEASE_LOST"):
                    self.book.append(deposit(), lease=invalid, expected_version=1, now=at(1))
        with self.assertRaisesRegex(ValueError, "SCOPE_MISMATCH"):
            self.book.append(dict(deposit(), account_id="other"), lease=lease, expected_version=1, now=at(1))
        self.assertEqual(self.file.read_bytes(), before)

    def test_X14_reopen_replays_corrections_and_retains_original_cut(self):
        lease = self.writer()
        records = [trial(action(numerator=2, denominator=1)), trial(event(2, "fee", amount_cents=100)),
                   trial(correction(3, 2, 2, amount_cents=50))]
        for seq, row in enumerate(records, 1):
            self.book.append(row, lease=lease, expected_version=seq, now=at(seq))
        self.book.close()
        with self.assertRaisesRegex(ValueError, "JOURNAL_CLOSED"):
            self.book.snapshot()
        before = self.file.stat()
        independent = self.receive(self.child("read"))
        reopened = self.reopen()
        self.assertEqual(reopened.history(), independent)
        self.assertEqual(independent["events"], records)
        final = independent["snapshot"]
        self.assertEqual(final, replay(self.start, records, event_upper_seq=3, as_of=at(3)))
        self.assertEqual((final["cash_cents"], final["positions"][A]["qty"]), (99950, 8))
        self.assertFalse(final["execution_eligible"])
        self.assertEqual(final["corrections"][0]["replaces_id"], "event2")
        self.assertEqual(reopened.snapshot(3)["cash_cents"], 99900)
        self.assertEqual(reopened.history(3)["events"], records[:2])
        independent["events"].clear()
        self.assertEqual(reopened.history()["events"], records)
        self.assertEqual((before.st_ino, before.st_mtime_ns), (self.file.stat().st_ino, self.file.stat().st_mtime_ns))

    def test_X14_event_retry_after_later_commit_never_republishes(self):
        lease = self.writer()
        receipt = self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
        latest = self.book.append(deposit(200, 2), lease=lease, expected_version=2, now=at(2))
        other = self.reopen()
        with patch.object(os, "replace", side_effect=AssertionError("unexpected write")):
            self.assertEqual(other.append(deposit(), lease=lease, expected_version=1, now=at(3)), receipt)
            with self.assertRaisesRegex(ValueError, "EVENT_ID_CONFLICT"):
                other.append(dict(deposit(), payload=dict(amount_cents=500)), lease=lease,
                             expected_version=3, now=at(3))
        self.assertEqual(self.reopen().snapshot(), latest)

    def test_X14_gap_and_stale_correction_leave_no_commit(self):
        lease = self.writer()
        self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
        before = self.file.read_bytes()
        for invalid in (deposit(200, 3), trial(correction(2, 1, 2, amount_cents=500))):
            with self.assertRaises(ValueError):
                self.book.append(invalid, lease=lease, expected_version=2, now=at(4))
        self.assertEqual(self.file.read_bytes(), before)
        self.assertEqual(self.reopen().history()["events"], [deposit()])

    def test_crash_holding_lock_before_replace_and_lost_reply_after_commit(self):
        lease = self.writer()
        before = self.file.read_bytes()
        child = self.child("before", lease)
        self.ready(child, "staged")
        with storage._directory(self.path) as fd, self.assertRaises(BlockingIOError):
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        child.stdin.write("exit\n")
        child.stdin.flush()
        self.receive(child, 71)
        self.assertEqual(self.file.read_bytes(), before)
        self.assertEqual(self.reopen().history()["events"], [])
        self.receive(self.child("after", lease), 72)
        recovered = self.reopen()
        self.assertEqual(recovered.history()["events"], [deposit()])
        self.assertEqual(recovered.append(deposit(), lease=lease, expected_version=1, now=at(2)),
                         recovered.snapshot(2))
        self.assertEqual(self.book.snapshot()["account_version"], 2)
        self.assertEqual(list(self.path.iterdir()), [self.file])

    def test_io_failure_preserves_previous_cut_and_no_local_fallback(self):
        lease = self.writer()
        before = self.file.read_bytes()
        for fault in ("fsync", "replace"):
            with patch.object(os, fault, side_effect=OSError("interrupted")), self.assertRaises(OSError):
                self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
            self.assertEqual(list(self.path.iterdir()), [self.file])
        with patch.object(storage.guard, "require_external_output", side_effect=RuntimeError("offline")):
            with self.assertRaisesRegex(RuntimeError, "offline"):
                self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
            with self.assertRaisesRegex(RuntimeError, "offline"):
                self.book.snapshot()
        self.assertEqual(self.file.read_bytes(), before)
        self.assertEqual(self.reopen().snapshot()["account_version"], 1)

    def test_volume_rejected_after_stage_before_publication(self):
        lease = self.writer()
        before = self.file.read_bytes()
        verify = storage.guard.require_external_output

        def disconnect(*paths):
            if (self.path / journal._STAGE).exists():
                raise RuntimeError("volume changed")
            return verify(*paths)

        with patch.object(storage.guard, "require_external_output", disconnect):
            with self.assertRaisesRegex(RuntimeError, "volume changed"):
                self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
        self.assertEqual(list(self.path.iterdir()), [self.file])
        self.assertEqual(self.file.read_bytes(), before)
        self.assertEqual(self.reopen().history()["events"], [])

    def test_old_file_contents_cannot_reactivate_superseded_fence(self):
        old = self.writer()
        stale = self.file.read_bytes()
        self.book.acquire("first", now=at(1), until=at(12))
        self.file.write_bytes(stale)
        with self.assertRaisesRegex(ValueError, "INVALID_TEST_JOURNAL"):
            self.book.append(deposit(), lease=old, expected_version=1, now=at(2))
        self.assertEqual(self.file.read_bytes(), stale)

    def test_truncation_corruption_and_reordered_events_fail_closed(self):
        lease = self.writer()
        self.book.append(deposit(), lease=lease, expected_version=1, now=at(1))
        self.book.append(deposit(200, 2), lease=lease, expected_version=2, now=at(2))
        raw = self.file.read_bytes()
        data, _ = json.loads(raw)
        data["steps"][1:] = reversed(data["steps"][1:])
        for broken in (raw[:-1], raw.replace(b"cash-100", b"cash-999"), journal._encode(data)):
            self.file.write_bytes(broken)
            with self.assertRaises(ValueError):
                self.reopen()
            with self.assertRaises(ValueError):
                self.book.acquire("first", now=at(4), until=at(10))
            self.assertEqual(self.file.read_bytes(), broken)
        self.file.unlink()
        with self.assertRaises(FileNotFoundError):
            self.reopen()
        self.assertFalse(self.file.exists())

    def test_host_root_only_fresh_private_trial_directory(self):
        with self.assertRaisesRegex(ValueError, "DIRECTORY_NOT_EMPTY"):
            IsolatedJournal.create(self.path, self.start)
        for path in (Path("."), storage.TEMP, self.path / "nested", self.path / ".." / self.path.name,
                     storage.TEMP / "other"):
            with self.assertRaisesRegex(ValueError, "HOST_TEST_DIRECTORY"):
                IsolatedJournal.create(path, self.start)
        for mode in ("actual_planning", "paper_simulation", "live"):
            with self.assertRaisesRegex(ValueError, "TEST_OPENING"):
                IsolatedJournal.create(self.path, dict(self.start, mode=mode))
        with patch.dict(os.environ, TMPDIR=""), self.assertRaisesRegex(ValueError, "HOST_TEST_DIRECTORY"):
            self.book.snapshot()

    def test_directory_and_file_link_rejection(self):
        alias = self.private()
        alias.rmdir()
        alias.symlink_to(self.path, target_is_directory=True)
        try:
            with self.assertRaisesRegex(ValueError, "DIRECT_DIRECTORY"):
                IsolatedJournal.reopen(alias, **self.ref)
        finally:
            alias.unlink()
        other = self.private() / "untouched"
        self.file.rename(other)
        before = other.read_bytes()
        for link in (self.file.symlink_to, self.file.hardlink_to):
            link(other)
            with self.assertRaisesRegex(ValueError, "UNSAFE_JOURNAL"):
                self.writer()
            self.file.unlink()
        other.rename(self.file)
        (self.path / journal._STAGE).symlink_to(self.file)
        with self.assertRaisesRegex(ValueError, "UNSAFE_JOURNAL"):
            self.writer()
        self.assertEqual(self.file.read_bytes(), before)

    def test_device_mismatch_detected_on_existing_handle(self):
        target = self.path.stat()
        original = os.fstat

        def changed(fd):
            info = original(fd)
            if os.path.samestat(info, target):
                fields = list(info)
                fields[stat.ST_DEV] += 1
                return os.stat_result(fields)
            return info

        with patch.object(os, "fstat", changed), self.assertRaisesRegex(RuntimeError, "device"):
            self.writer()
        self.assertEqual(self.writer()["fence"], 1)
