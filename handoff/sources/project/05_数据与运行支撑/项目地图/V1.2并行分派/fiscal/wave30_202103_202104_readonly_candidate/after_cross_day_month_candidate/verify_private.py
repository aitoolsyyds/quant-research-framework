"""Run the exact read-only original journal changes and attack private ancestry fixtures."""
from base64 import b64decode
from copy import deepcopy
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import sys
from tempfile import mkdtemp
from zlib import decompress

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import preflight as P

SNAPSHOT_SHA = "b03b76a2aecdc4ea3de40abeadc55836527a43a100e2aa88870219f6e5572437"


def guard(root):
    def audit(event, args):
        if event.startswith(("socket.", "subprocess.", "fcntl.", "os.exec")):
            raise PermissionError("PRIVATE_FIXTURE_NO_LOCK_OR_PROCESS")
        if event != "open" or not isinstance(args[0], (str, bytes, os.PathLike)):
            return
        path = Path(os.fsdecode(args[0])).resolve()
        P.need(path.suffix not in {".lock", ".parquet", ".gz", ".zip", ".npy", ".npz", ".zst", ".feather"},
               "PRIVATE_FIXTURE_NO_PAYLOAD_OR_LOCK")
        if (args[2] or 0) & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC):
            P.need(path.is_relative_to(root), "PRIVATE_FIXTURE_NO_SHARED_WRITE")
    sys.addaudithook(audit)


def hashes(raw, root):
    return {name: P.signature(root / name, body) for name, body in raw.items()}


def emit_event(item):
    return (json.dumps(item, ensure_ascii=False, sort_keys=True) + "\n").encode()


def refused(fn):
    try:
        fn()
    except ValueError as error:
        return str(error)
    raise AssertionError("PRIVATE_BAD_CHAIN_WAS_ACCEPTED")


def main():
    root = Path(mkdtemp(prefix="private-append-", dir=HERE)).resolve()
    guard(root)
    runtime = P.original_joint()
    transaction, pair, month, daily = runtime[:4]
    snapshot = P.pin(HERE / "WAVE29_134_CONTROL_SNAPSHOT.json", SNAPSHOT_SHA)
    source = P.exact(snapshot)
    upstream = source["actual_predecessor"]
    formal = P.exact(upstream["final"], P.W29 / "adoption_candidate/FINAL_READBACK.json")
    stable = formal["formal_books"]
    assert stable == source["formal_books"] and source["prepared_or_market_payloads_copied"] == 0
    before = {name: decompress(b64decode(source["compressed_control_bytes_only"][name], validate=True))
              for name in P.NAMES}
    assert hashes(before, P.CONTROL) == stable
    books_at_start = {name: P.pin(P.CONTROL / name) for name in P.NAMES}
    P.require_fiscal(json.loads(before[P.PROGRESS]))
    admitted, admitted_pin = P.admitted_ancestor(upstream, formal)
    old_index = json.loads(before[P.INDEX])
    ancestry = hashes(before, root)
    monthly_record = {"scope": P.MONTH, "formal_keys": 25010, "independent_samples": 1464,
                      "acceptance": {"path": str(root / "private-monthly-fixture.json")}, "private_fixture": True}
    daily_fixture = {"task_id": P.DAY, "keys": 61818, "samples": 72, "private_fixture": True,
                     "provenance_route": "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"}
    daily_path = root / "private-day-fixture.json"
    daily_path.write_text(json.dumps(daily_fixture, ensure_ascii=False))
    daily_ref = P.pin(daily_path)
    changes = pair.transaction(month, daily, daily_ref).__globals__["changes"]
    private_append_at = datetime.fromisoformat(formal["at"]) + timedelta(minutes=3)
    event_times = iter((private_append_at.isoformat(), (private_append_at + timedelta(seconds=1)).isoformat()))
    current_clock = month.L.now
    try:
        month.L.now = lambda: next(event_times)
        order, verified_after = changes(root, {"raw": before}, [monthly_record, daily_ref])
    finally:
        month.L.now = current_clock
    _, events = transaction.scope_events(verified_after, month.L)
    assert order == P.ORDER and len(events) == 2
    real_pair_shape = {"formal_books": hashes(verified_after, root), "formal_events": events}

    def check(live, *, declared=None):
        receipt = real_pair_shape | {"formal_books": hashes(live, root)}
        if declared is not None:
            receipt["formal_events"] = declared
        return P.journal_ancestry(live, admitted, ancestry, receipt, monthly_record, daily_ref, runtime, root)

    good = check(verified_after)
    assert good["ancestor_books"] == ancestry and good["current_books"] == hashes(verified_after, root)
    assert good["fiscal_months"] == 134 and good["fiscal_keys"] == 51_782_490
    extra_event = emit_event({"event": "PRIVATE_UNRELATED_APPEND", "slots": ["unrelated"], "effects": False})
    old_prefix = before[P.EVENTS]
    marker = P.SCOPES[0].encode()
    at = old_prefix.rindex(marker)
    changed_prefix = old_prefix[:at] + marker[:-1] + b"9" + old_prefix[at + len(marker):] + verified_after[P.EVENTS][len(old_prefix):]
    assert len(changed_prefix) == len(verified_after[P.EVENTS]) and changed_prefix != verified_after[P.EVENTS]
    progress = json.loads(verified_after[P.PROGRESS])
    changed_fiscal = deepcopy(progress)
    changed_fiscal[P.FISCAL]["scope"] = "PRIVATE_CHANGED_FISCAL_DESC_SAME_COUNTS"
    changed_unrelated = deepcopy(progress)
    changed_unrelated["measurement"] = "PRIVATE_CHANGED_UNRELATED_SECTION"
    changed_day_axis = deepcopy(progress)
    changed_day_axis[transaction.DAY_AXIS]["receipt"] = "private edited pointer with unchanged counts"
    changed_index = deepcopy(old_index)
    changed_index["private_unrelated_index_write"] = True
    reversed_events = list(reversed(events))
    duplicate = verified_after[P.EVENTS] + emit_event(events[-1])
    variants = {
        "unrelated_third_event": refused(lambda: check(verified_after | {P.EVENTS: verified_after[P.EVENTS] + extra_event})),
        "same_length_prefix_rewrite": refused(lambda: check(verified_after | {P.EVENTS: changed_prefix})),
        "unrelated_progress_with_matching_rehashed_post": refused(
            lambda: check(verified_after | {P.PROGRESS: month.L.wire(changed_unrelated)})),
        "fiscal_axis_rewrite_with_134_and_same_keys": refused(
            lambda: check(verified_after | {P.PROGRESS: month.L.wire(changed_fiscal)})),
        "day_axis_metadata_rewrite_with_same_pair_counters": refused(
            lambda: check(verified_after | {P.PROGRESS: month.L.wire(changed_day_axis)})),
        "fiscal_index_rewrite": refused(lambda: check(verified_after | {P.INDEX: month.L.wire(changed_index)})),
        "duplicate_pair_event": refused(lambda: check(verified_after | {P.EVENTS: duplicate})),
        "opposite_order_with_rehashed_matching_post": refused(lambda: check(
            verified_after | {P.EVENTS: before[P.EVENTS] + b"".join(map(emit_event, reversed_events))},
            declared=reversed_events)),
    }
    expected = {
        "unrelated_third_event": "NOT_EXACT_TWO_APPENDED_EVENT_BYTES",
        "same_length_prefix_rewrite": "WAVE29_EVENT_PREFIX_REWRITTEN",
        "unrelated_progress_with_matching_rehashed_post": "ANCESTOR_PROGRESS_OR_UNRELATED_AXIS_REWRITTEN",
        "fiscal_axis_rewrite_with_134_and_same_keys": "ANCESTOR_PROGRESS_OR_UNRELATED_AXIS_REWRITTEN",
        "day_axis_metadata_rewrite_with_same_pair_counters": "ORIGINAL_JOURNAL_REPLAY_BYTES_DIFFER",
        "fiscal_index_rewrite": "FISCAL_INDEX_REWRITTEN",
        "duplicate_pair_event": "NOT_EXACT_TWO_APPENDED_EVENT_BYTES",
        "opposite_order_with_rehashed_matching_post": "EXACT_TWO_ORDERED_ORIGINAL_EVENTS_REQUIRED",
    }
    assert all(expected[key] in message for key, message in variants.items()), variants
    assert {name: P.pin(P.CONTROL / name) for name in P.NAMES} == books_at_start
    return {"status": "PASS_PRIVATE_ACTUAL_JOINT_REDUCER_EXACT_134_ANCESTRY", "observed_official_baseline_read_only": stable,
            "actual_Wave29_formal_ancestor": upstream["final"], "actual_Wave29_admitted_progress": admitted_pin,
            "private_checksum_verified_134_archive": snapshot, "live_books_during_private_check_unchanged": books_at_start,
            "positive_fixture": good, "refused": variants, "synthetic_day04_month43_only": True,
            "original_reducer_from": runtime[4], "commit_executed": False, "production_lock_opened": False,
            "formal_written": False}


if __name__ == "__main__":
    print(json.dumps(main(), ensure_ascii=False, indent=2))
