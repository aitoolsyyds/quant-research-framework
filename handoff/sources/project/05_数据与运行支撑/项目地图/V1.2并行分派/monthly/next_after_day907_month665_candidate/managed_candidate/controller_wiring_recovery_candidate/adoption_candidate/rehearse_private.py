"""Run the unchanged two-book event transaction on private copies of the three actual books."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import proof as P
import transaction as T
from contract import DAY, MONTH, REAL_LOCK, need, pin, read, read_pin
from fiscal_gate import CONTROL
from recovery_custody import known_recovery

JOB = "day05-month29-after-cross064-072-retry002"


def guard(root):
    def restrict(event, args):
        if event.startswith("socket."):
            raise PermissionError("PRIVATE_JOURNAL_NO_NETWORK")
        if event in {"os.rename", "os.remove", "os.rmdir", "os.mkdir", "os.link", "os.symlink"}:
            touched = args[:2] if event in {"os.rename", "os.link", "os.symlink"} else args[:1]
            for value in touched:
                path = Path(os.fsdecode(value))
                need(not path.is_absolute() or path.resolve().is_relative_to(root), "PRIVATE_MUTATION_ONLY")
        if event != "open" or isinstance(args[0], int):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        flags = args[2]
        need(path != REAL_LOCK and (path.suffix != ".lock" or path.is_relative_to(root)), "PRIVATE_NO_SHARED_LEASE")
        need(path.suffix.lower() not in {".gz", ".parquet", ".zip", ".zst", ".npz", ".npy", ".arrow", ".feather"},
             "PRIVATE_NO_NUMERIC_BODY")
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            need(path.is_relative_to(root), "THREE_BOOK_WRITES_REQUIRE_PRIVATE_ROOT")
    sys.addaudithook(restrict)


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return pin(path)


def refuse(fn, reason):
    try:
        fn()
    except (AssertionError, ValueError) as error:
        need(reason in str(error), "WRONG_REHEARSAL_REFUSAL:" + str(error))
        return str(error)
    raise AssertionError("PRIVATE_TRANSACTION_DID_NOT_REFUSE:" + reason)


def case_from_real_receipts(case, raw, evidence, pair):
    books = case / "control"
    books.mkdir(parents=True)
    for name, body in raw.items():
        (books / name).write_bytes(body)
    own = pair.journal_module().original
    terminal = read_pin(evidence["native_readback"])
    result = read_pin(terminal["original_result"])
    month_result = read_pin(result["business"]["month"]["result"])
    day = {"task_id": DAY, "keys": T.KEYS[DAY], "samples": T.SAMPLES[DAY],
           "provenance_route": own.DAY_ROUTE, "private_transaction_model": True,
           "calculate_only": True, "effects": False, "efficacy_authorized": False, "all_keys_independent_arithmetic": False,
           "actual_native_B": result["business"]["daily"]["receipt"]}
    month = {"scope": MONTH, "formal_keys": T.KEYS[MONTH], "independent_samples": T.SAMPLES[MONTH],
             "acceptance": result["business"]["month"]["receipt"], "receipt": result["business"]["month"]["receipt"],
             "full_key_sha256": month_result["full_key_sha256"], "sample_key_sha256": month_result["sample_key_sha256"],
             "private_transaction_model": True, "effects": False, "all_keys_independent_arithmetic": False}
    P.validate_records(month, day)
    model_day = save(case / "PRIVATE_TRANSACTION_DAY.json", day)
    bundle = {"fixture_only": True, "records": [month, model_day],
              "evidence": evidence | {"formal_three_books_before": T.bytes_pins(raw, books)}}
    save(case / "PRIVATE_TRANSACTION_INPUT.json", bundle)
    return books, case / "journal", bundle


def worker(path, boundary):
    need(path.parent.parent == HERE and path.parent.name.startswith("private-joint-retry002-"), "PRIVATE_WORKER_ROOT")
    guard(path)
    pair = T.journal_module()
    month, day = pair.writers()
    info = read(path / "PRIVATE_TRANSACTION_INPUT.json")
    need(info["fixture_only"] is True and boundary in (month.L.EVENTS, month.L.PROGRESS), "PRIVATE_WORKER_BOUNDARY")

    def cut(name):
        if name == boundary:
            save(path / "PRIVATE_STOPPED.json", {"before_replace": name, "pid": os.getpid()})
            os.kill(os.getpid(), signal.SIGKILL)

    with month.L.writer(path / "journal"):
        T.changes_and_readback(pair, month, day, path / "control", path / "journal",
                               info["records"], info["evidence"], before_replace=cut)
    raise AssertionError("Actual journal SIGKILL probe did not stop")


def rehearsal():
    _, evidence = P.actual(JOB)
    pair = T.journal_module()
    month, day = pair.writers()
    ledger = month.L
    snapshot = month.shared.snapshot(CONTROL)
    raw = snapshot["raw"]
    need(T.bytes_pins(raw, CONTROL) == evidence["formal_three_books_before"]
         and pair.original.totals(snapshot, ledger, T.MONTH_AXIS, T.DAY_AXIS) == T.BEFORE,
         "ACTUAL_BASELINE_NO_LONGER_907_665")
    outcomes = {}
    with TemporaryDirectory(prefix="private-joint-retry002-", dir=HERE) as temporary:
        root = Path(temporary)
        guard(root)
        for label, point in (("before_events", ledger.EVENTS), ("before_progress", ledger.PROGRESS),
                             ("foreign_hash", ledger.PROGRESS), ("normal", None)):
            case = root / label
            ctl, work, info = case_from_real_receipts(case, raw, evidence, T)
            recovered = point is not None
            if recovered:
                child = subprocess.run([sys.executable, "-I", "-B", str(Path(__file__).resolve()),
                                        "interrupt", str(case), point],
                                       capture_output=True, text=True, check=False, timeout=45)
                need(child.returncode == -signal.SIGKILL and (case / "PRIVATE_STOPPED.json").is_file(),
                     "ACTUAL_PRIVATE_WRITER_NOT_INTERRUPTED:" + child.stderr)
                need(known_recovery(ctl, work, info["evidence"]["formal_three_books_before"]),
                     "EXACT_RETRY002_PRIVATE_JOURNAL_WAS_NOT_RECOVERABLE")
            with ledger.writer(work):
                if label == "foreign_hash":
                    progress = ctl / ledger.PROGRESS
                    progress.write_bytes(progress.read_bytes() + b" ")
                    torn = month.shared.snapshot(ctl)
                    pending = read(work / "active.json")
                    reason = refuse(lambda: T.changes_and_readback(pair, month, day, ctl, work, info["records"], info["evidence"]),
                                    "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                    need(month.shared.snapshot(ctl) == torn and read(work / "active.json") == pending,
                         "FOREIGN_HASH_FAILURE_NOT_PRESERVED")
                    outcomes[label] = {"actual_writer_exit": child.returncode, "reason": reason, "preserved": True}
                    continue
                result = T.changes_and_readback(pair, month, day, ctl, work, info["records"], info["evidence"])
                settled = month.shared.snapshot(ctl)
                repeated = T.changes_and_readback(pair, month, day, ctl, work, info["records"], info["evidence"])
            need(result["counts"] == T.AFTER and repeated["added"] == repeated["recovered"] == []
                 and month.shared.snapshot(ctl) == settled and settled["raw"][ledger.INDEX] == raw[ledger.INDEX]
                 and settled["raw"][ledger.EVENTS].startswith(raw[ledger.EVENTS])
                 and [event["slots"] for event in result["events"]] == [[MONTH], [DAY]]
                 and (result["added"], result["recovered"]) == (([], T.ORDER) if recovered else (T.ORDER, [])),
                 "PRIVATE_ONE_TIME_PAIR_TRANSACTION_NOT_PRESERVED")
            outcomes[label] = {"actual_writer_exit": child.returncode if recovered else None,
                               "added": result["added"], "recovered": result["recovered"],
                               "repeat_additions": [], "projected_counts": result["counts"], "index_byte_identical": True}
    end = month.shared.snapshot(CONTROL)
    return {"status": "ORIGINAL_RETRY002_JOURNAL_REHEARSED_FROM_REAL_NATIVE_RECEIPTS",
            "native_readback": evidence["native_readback"], "baseline_books": evidence["formal_three_books_before"],
            "actual_released_same_inode": evidence["same_inode_release"], "cases": outcomes,
            "private_candidate_records_only": True, "official_commit_attempted": False,
            "shared_books_equal_during_rehearsal": end == snapshot, "production_lock_opened": False}


if __name__ == "__main__":
    need(sys.flags.isolated and sys.flags.dont_write_bytecode and __debug__, "ISOLATED_REHEARSAL_REQUIRED")
    if sys.argv[1:2] == ["interrupt"]:
        worker(Path(sys.argv[2]).resolve(), sys.argv[3])
    else:
        print(json.dumps(rehearsal(), ensure_ascii=False, indent=2))
