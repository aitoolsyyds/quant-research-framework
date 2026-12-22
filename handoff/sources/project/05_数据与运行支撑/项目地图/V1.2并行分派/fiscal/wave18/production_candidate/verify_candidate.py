"""Read real candidate evidence and exercise rejections and original private-journal recovery."""
from copy import deepcopy
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import FunctionType
from unittest.mock import patch
import fcntl
import json
import os
import sys

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
HEAVY = HERE.parents[2] / "v12-heavy.lock"

def audited_path(path, dir_fd=-1):
    candidate = Path(os.fsdecode(path))
    if not candidate.is_absolute() and dir_fd >= 0:
        if sys.platform == "darwin":
            # F_GETPATH resolves the directory owned by shutil's descriptor-relative cleanup.
            raw = fcntl.fcntl(dir_fd, getattr(fcntl, "F_GETPATH", 50), bytes(1024))
            directory = Path(os.fsdecode(raw.split(b"\0", 1)[0]))
        else:
            directory = (Path("/proc/self/fd") / str(dir_fd)).resolve(strict=True)
        candidate = directory / candidate
    return candidate.resolve()


# The guarded process is never allowed to open the original lock or write outside this candidate.
def audit(event, args):
    if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
        path = audited_path(args[0])
        assert path != HEAVY, "VERIFICATION_OPENED_PRODUCTION_LOCK"
        if args[2] & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
            assert path.is_relative_to(HERE), "VERIFICATION_WRITE_OUTSIDE_CANDIDATE"
    if event == "os.rename":
        source, target, source_fd, target_fd = args
        assert audited_path(source, source_fd).is_relative_to(HERE)
        assert audited_path(target, target_fd).is_relative_to(HERE)
    if event in {"os.remove", "os.rmdir", "os.mkdir"}:
        assert audited_path(args[0], args[-1]).is_relative_to(HERE)
    assert event not in {"os.kill", "os.killpg"}, "VERIFICATION_SIGNAL_NOT_ALLOWED"


sys.addaudithook(audit)
import wave18_run as run


def refuses(call, reason):
    try:
        call()
    except (ValueError, AssertionError) as error:
        assert str(error) == reason, repr(error)
        return reason
    raise AssertionError("EXPECTED_REJECTION:" + reason)


class Interrupted(Exception):
    pass


def journal_checks():
    """Exercise the original writer and recovery with the actual monthly append on copies."""
    a, source, ledger = run.A, run.source, run.source.previous.L
    baseline = run.books.verified_prefix(source)
    month_receipt = source.bound(baseline["month36_formal"])
    month_record = source.bound(month_receipt["actual_evidence"])
    event = source.bound(baseline["month36_event_readback"])["event"]
    publisher = run.load("_wave18_private_original_month", a.checked(baseline["month_original_transaction"]),
                         run.books.MONTH_PUBLISHER_SHA)
    before_dir = Path(baseline["month36_formal"]["path"]).parent / "baseline_exact"
    before = {name: (before_dir / name).read_bytes() for name in ledger.NAMES}
    assert run.books.hashes(before) == baseline["before"]

    def changes(control, snapshot, records):
        from types import SimpleNamespace
        clock = SimpleNamespace(INDEX=ledger.INDEX, EVENTS=ledger.EVENTS, PROGRESS=ledger.PROGRESS,
                                wire=ledger.wire, now=lambda: event["at"])
        original = FunctionType(publisher.changes.__code__, publisher.changes.__globals__ | {"L": clock})
        return original(control, snapshot, records, verify_prior=publisher.shared.verify)

    transaction = FunctionType(ledger.commit.__code__, ledger.commit.__globals__ | {"changes": changes})
    results = []
    for control_name, diverge in ((ledger.EVENTS, False), (ledger.PROGRESS, False), (ledger.PROGRESS, True)):
        with TemporaryDirectory(prefix="private-journal-", dir=HERE) as folder:
            control, work = Path(folder) / "control", Path(folder) / "journal"
            control.mkdir()
            for name, raw in before.items():
                ledger.durable(control / name, raw)

            def stop(name):
                if name == control_name:
                    raise Interrupted(name)

            with ledger.writer(work):
                try:
                    transaction(control, work, {"raw": before}, [month_record], before_replace=stop)
                except Interrupted as error:
                    assert str(error) == control_name
                else:
                    raise AssertionError("PRIVATE_BOUNDARY_NOT_REACHED")
                assert (work / "active.json").is_file()
                partial = {name: ledger.read(control / name) for name in ledger.NAMES}
                assert partial[ledger.INDEX] == before[ledger.INDEX] and partial[ledger.PROGRESS] == before[ledger.PROGRESS]
                assert (partial[ledger.EVENTS] == before[ledger.EVENTS]) == (control_name == ledger.EVENTS)
                if diverge:
                    (control / ledger.PROGRESS).write_bytes(b'{"foreign_private_value":true}\n')
                    state = {name: ledger.read(control / name) for name in ledger.NAMES}
                    refusal = refuses(lambda: ledger.recover(control, work), "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                    assert state == {name: ledger.read(control / name) for name in ledger.NAMES}
                    results.append({"interrupted_before": control_name, "foreign_hash_rejected": refusal,
                                    "all_three_books_preserved_after_rejection": True})
                else:
                    recovered = ledger.recover(control, work)
                    settled = {"raw": {name: ledger.read(control / name) for name in ledger.NAMES}}
                    repeat = transaction(control, work, settled, [month_record], before_replace=lambda _name: None)
                    assert recovered == [run.books.MONTH_SCOPE] and repeat == []
                    assert run.books.hashes(settled["raw"]) == baseline["after_month36"]
                    assert not (work / "active.json").exists()
                    results.append({"interrupted_before": control_name, "recovered": recovered,
                                    "repeat_added": repeat, "exact_original_after_hashes": True})
    return results


def main():
    a, source = run.A, run.source
    staged_ref = a.pin(run.STAGING)
    saved, ref = run.verify_stage(staged_ref["sha256"])
    past = datetime.fromisoformat(saved["predecessors"]["cross_release_at"])
    current = past + timedelta(minutes=2)
    # Exercise authorization predicates with a dictionary only. Never publish a receipt.
    fixture = run.order_binding(saved, ref) | {"issuer_chat": run.predecessor.ISSUER,
        "status": "RELEASED_FOR_THIS_SCOPE", "start_at": (past + timedelta(minutes=1)).isoformat(),
        "end_at": (past + timedelta(minutes=3)).isoformat()}
    run.check_order(fixture, saved, ref, now=current.isoformat())
    tests = {}

    def order_rejection(label, change, expected, observed=current):
        tests[label] = refuses(lambda: run.check_order(fixture | change, saved, ref, now=observed.isoformat()), expected)

    order_rejection("unreleased_slot", {"status": "PREVIEW_ONLY"}, "CONTROLLER_ORDER_NOT_AUTHORIZED")
    order_rejection("wrong_issuer", {"issuer_chat": "private-test"}, "CONTROLLER_ORDER_NOT_AUTHORIZED")
    order_rejection("future_slot", {}, "CONTROLLER_WINDOW_NOT_CURRENT", past)
    order_rejection("expired_slot", {}, "CONTROLLER_WINDOW_NOT_CURRENT", past + timedelta(minutes=4))
    order_rejection("slot_before_real_cross_release", {"start_at": (past - timedelta(minutes=1)).isoformat()},
                    "CONTROLLER_WINDOW_NOT_CURRENT")
    order_rejection("wrong_scope", {"scope": "fiscal162.201901.201902"}, "WRONG_ORDER_SCOPE")
    order_rejection("wrong_predecessor_order", {"queue_order": list(reversed(fixture["queue_order"]))},
                    "WRONG_ORDER_PREDECESSOR")
    impostor = fixture["predecessors"] | {"cross_parent_wait": fixture["predecessors"]["joint_parent_wait"]}
    order_rejection("wrong_actual_predecessor_receipt", {"predecessors": impostor}, "WRONG_ORDER_PREDECESSOR")
    order_rejection("wrong_ledger_pins", {"formal_files": {}}, "ORDER_THREE_BOOK_BASELINE_DRIFT")
    tests["native_unsigned_run"] = refuses(lambda: run.main(["run", ref["sha256"]]),
                                           "CONTROLLER_ORDER_REQUIRED_NO_LOCK_ATTEMPT")
    tests["native_unsigned_dispatch"] = refuses(lambda: run.main(["dispatch", ref["sha256"]]),
                                                "CONTROLLER_ORDER_REQUIRED_NO_LOCK_ATTEMPT")
    tests["actual_parent_wait_required"] = refuses(run.terminal_readback, "ACTUAL_WAVE18_PARENT_WAIT_REQUIRED")
    tests["release_before_actual_parent_wait"] = refuses(run.controller_release, "ACTUAL_WAVE18_PARENT_WAIT_REQUIRED")
    tests["wrong_stage"] = refuses(lambda: run.verify_stage("0" * 64), "STAGING_SHA_MISMATCH")

    actual_resource_observation = run.resources()
    historical = a.read(run.WAVE / "PREFLIGHT.json")["observed_runtime_resources"]
    assert historical["shared_lock"] == actual_resource_observation["shared_lock"] and historical["open_descriptor_pids"]
    with patch.object(run, "read_order", return_value=(fixture, None)), patch.object(run.A, "now", return_value=current.isoformat()), \
         patch.object(run, "resources", return_value=historical), patch.object(run, "verify_stage", side_effect=AssertionError):
        tests["original_lock_busy_using_actual_prior_observer"] = refuses(
            lambda: run.pre_admission(ref["sha256"], "0" * 64), "ORIGINAL_LOCK_IN_USE")
    with patch.object(source, "predecessors", return_value={
        "controller": run.predecessor.ISSUER, "observed_chain": run.predecessor.CHAIN[:-1],
        "cross26": {"current_native": {"actual_terminal_verified_by_this_preflight": False}},
    }):
        tests["cross_launch_without_real_terminals"] = refuses(
            lambda: run.predecessor.terminal(source, actual_resource_observation),
            "CROSS096_V3_ACTUAL_TERMINALS_REQUIRED")

    live, raw, replay = run.baseline()
    for name in run.GUARD.NAMES:
        changed = raw | {name: raw[name] + b"\n"}
        tests["changed_book:" + name] = refuses(lambda: run.books.verify(source, live, changed), "LEDGER_HASH_OR_PATH_CHANGED")
    drifted = deepcopy(live)
    drifted["fiscal_transaction_files"][run.GUARD.PROGRESS]["sha256"] = "0" * 64
    tests["drift_after_stage"] = refuses(lambda: run.compare_baseline(saved, drifted, replay),
                                       "STAGED_THREE_BOOK_BASELINE_DRIFT")

    before_day_month = run.books.hashes(raw)
    recoveries = journal_checks()
    after, after_raw, _ = run.baseline()
    assert live == after and raw == after_raw and before_day_month == replay["after_daily59"]
    assert not run.ORDER.exists() and not run.RUN.exists() and not run.BOARD.exists()
    assert (run.HOME / "SOURCE_PREFLIGHT.stderr").stat().st_size == 0
    assert a.pin(run.STAGING) == staged_ref
    print(json.dumps({
        "status": "PASS_WAVE18_READ_ONLY_PRODUCTION_CANDIDATE", "scope": run.SCOPE,
        "staging": staged_ref, "source_preflight": saved["source_preflight"], "real_predecessors": saved["predecessors"],
        "official_fiscal": {"months": live["official_months"], "keys": live["official_keys"], "three_books": live["fiscal_transaction_files"]},
        "expected_keys": saved["expected_keys"], "expected_samples": saved["expected_samples"],
        "known_official_appends": replay, "rejections": tests, "private_original_journal": recoveries,
        "lock_observation": actual_resource_observation, "authorized_slot_signed": False,
        "production_lock_opened": False, "production_started": False, "official_books_unchanged": True,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    if sys.argv[1:] == ["--private-journal-only"]:
        print(json.dumps({"status": "PASS_ORIGINAL_PRIVATE_JOURNAL_FROM_PROJECT_ROOT", "cwd": str(Path.cwd()),
                          "private_original_journal": journal_checks(),
                          "production_lock_opened": False, "official_write": False}, ensure_ascii=False, indent=2))
    else:
        assert not sys.argv[1:], "USE_WITHOUT_ARGUMENTS_OR_WITH_PRIVATE_JOURNAL_ONLY"
        main()
