"""Use the patched collector with real receipts and an isolated ledger and SQLite."""
from contextlib import closing, redirect_stdout
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from types import ModuleType
from unittest.mock import patch

import fiscal201708_mixed as mixed
import queue_hold as hold_queue
import pipeline
import state

W = Path(__file__).resolve().parent
FIX = None
REAL_ORDINARY = "fiscal162.201702.201703"


def assert_refused(action, message):
    try:
        action()
    except (ValueError, AssertionError) as exc:
        assert message in str(exc), str(exc)
    else:
        raise AssertionError(f"Expected rejection: {message}")


def collector():
    source = W / "patch_test/post.py"
    original = hold_queue.GOAL / "fiscal_future56_post_candidate_v1/post.py"
    module = ModuleType("_wave3_patched_original_collector")
    # Preserve the original __file__ resolution for its real sibling modules.
    # Only our staged, patch-applied bytes execute.
    module.__file__ = str(original)
    exec(compile(source.read_bytes(), str(source), "exec"), vars(module))
    return module


def write_copy(post, original, copy_to):
    """Construct a ledger fixture with one genuine ordinary result ready to re-add."""
    copy_to.mkdir()
    for name in post.L.NAMES:
        (copy_to / name).write_bytes(original["raw"][name])
    index = deepcopy(original["index"])
    former = index["pairs"].pop(REAL_ORDINARY)
    progress = deepcopy(original["progress"])
    p = progress[post.L.AXIS]
    p["accepted_keys"] -= former["structure_keys"]
    p["accepted_periods"] = [month for month in p["accepted_periods"] if month not in former["months"]]
    (copy_to / post.L.INDEX).write_bytes(post.L.wire(index))
    (copy_to / post.L.PROGRESS).write_bytes(post.L.wire(progress))
    lines = original["raw"][post.L.EVENTS].splitlines(keepends=True)
    def targets_ordinary(line):
        event = json.loads(line)
        return event.get("event") == post.L.EVENT and event.get("task_id") == REAL_ORDINARY
    assert sum(targets_ordinary(line) for line in lines) == 1
    (copy_to / post.L.EVENTS).write_bytes(b"".join(line for line in lines if not targets_ordinary(line)))
    return former


def collector_case(post, context, adopted, record):
    base = context["base"]
    fixture = FIX / "collector_ledger"
    formerly = write_copy(post, adopted, fixture)
    from_fixture = lambda: mixed.read_ledger(post.T, fixture, base)
    with patch.object(post.T.lc, "load", lambda: (context, from_fixture())), \
            patch.object(post, "read_ledger", lambda _base: from_fixture()):
        found = post.collect([REAL_ORDINARY])
    assert found["new"] == [formerly]
    assert found["prior"][mixed.TASK] == record
    assert found["routes"][mixed.TASK] == mixed.ROUTE
    assert set(found["prior"]) == set(adopted["index"]["pairs"]) - {REAL_ORDINARY}
    assert len(found["prior"]) == 35
    changes = post.N["changes_for"](found["orphan"])
    added, after = changes(fixture, deepcopy(found["official"]), found["new"])
    post.compare(found["official"], after, added, found["new"])
    assert added == [REAL_ORDINARY]
    assert json.loads(after[post.L.INDEX])["pairs"] == adopted["index"]["pairs"]
    assert mixed.TASK not in post.eligible(found["binding"], found["rows"], found["prior"])
    # Eligibility alone cannot accept a fabricated alternate scheduler receipt.
    conflicting = deepcopy(adopted)
    conflicting["index"]["pairs"][mixed.TASK]["recovery"]["native"]["check"]["pid"] += 1
    assert_refused(lambda: mixed.accepted_record(post.T, base, conflicting), "MIXED_OFFICIAL_RECORD_DRIFT")
    bad_event = deepcopy(adopted)
    valid = bad_event["raw"][post.L.EVENTS]
    lines = [json.loads(line) for line in valid.splitlines()]
    event, = [line for line in lines if line.get("event") == post.L.EVENT and line.get("task_id") == mixed.TASK]
    event["standalone_recovery"]["native"]["check"]["pid"] += 1
    bad_event["raw"][post.L.EVENTS] = b"".join(
        (json.dumps(line, ensure_ascii=False) + "\n").encode() for line in lines
    )
    assert_refused(lambda: mixed.accepted_record(post.T, base, bad_event), "MIXED_INDEX_EVENT_PROOF_DRIFT")
    return dict(mixed_route=found["routes"][mixed.TASK], genuine_ordinary_task_reverified=REAL_ORDINARY,
                ordinary_result_identity=formerly["sqlite_result_identity"],
                legacy_routes_verified=len(found["prior"]) - 1,
                duplicate_mixed_credit=0, wrong_record_rejected=True, wrong_event_rejected=True)


def queue_case(post, base, record):
    real_root, plan = hold_queue.load_queue(base["core"])
    root = FIX / "sqlite"
    root.mkdir()
    tx_work = FIX / "lease"
    task = mixed.TASK
    next_task = "fiscal162.201710.201711"
    _root, policy, _plan, versions = base["core"].load_plan(
        hold_queue.QUEUE / "config.json", hold_queue.QUEUE / "registry.json"
    )
    selected = {task: plan[task], next_task: plan[next_task]}
    with closing(state.connect(root, create=True)) as db:
        state.register(db, selected)
        with closing(hold_queue.readonly_database(real_root)) as live:
            observed = hold_queue.slot(live, plan[task], mixed.exclusion_reason(record))
            # Bring the actual pre-run diagnostic into the fixture using the original transition.
            state.update(db, task, "pending", observed["reason"], previous="pending")
        assert_refused(lambda: hold_queue.hold_slot(db, plan[task], record), "MIXED_NATIVE_QUEUE_MUST_BE_PAUSED")
        state.set_pause(db, True)
        assert_refused(lambda: hold_queue.hold_slot(db, plan[task], None), "MIXED_FORMAL_ACCEPTANCE_REQUIRED")
        assert state.records(db)[task] == observed

    with patch.object(hold_queue, "current", lambda _target: (root, plan, record)), \
            patch.object(post.T.v1.previous, "WORK", tx_work):
        with state.owner(root):
            assert_refused(lambda: hold_queue.hold(post.T, mixed.CANDIDATE_SHA),
                           "SCHEDULER_OR_OWNED_WORKER_ALREADY_HOLDS_LOCK")
        first = hold_queue.hold(post.T, mixed.CANDIDATE_SHA)
        again = hold_queue.hold(post.T, mixed.CANDIDATE_SHA)
    assert first["state_write"] is True and again["state_write"] is False
    assert first["before"] == observed
    with closing(state.connect(root)) as db:
        paused_generation = state.pause_generation(db)
        history = [dict(r) for r in db.execute("SELECT * FROM transitions WHERE id=?", (task,))]
        assert [r["state"] for r in history] == ["pending", "blocked"]
        assert history[0]["reason"] == observed["reason"]
        assert first["after"]["reason"] == history[1]["reason"]
        # Original scheduler startup leaves the exact excluded row intact.
        pipeline.initial_state(db, selected, root, True, paused_generation)
        assert state.records(db)[task] == first["after"]
        assert state.claim(db, task, "compute", "fresh", "test") is None
        assert state.claim(db, next_task, "compute", "fresh", "test") is not None
    # Execute the original no-worker loop on a fixture containing only the held task.
    held_root = FIX / "held_only"
    held_root.mkdir()
    with closing(state.connect(held_root, create=True)) as db:
        state.register(db, {task: plan[task]})
        state.set_pause(db, True)
        hold_queue.hold_slot(db, plan[task], record)
        report = StringIO()
        with state.owner(held_root) as fd, redirect_stdout(report), \
                patch.object(pipeline, "spawn", side_effect=AssertionError("No production may start")) as spawn:
            rc = pipeline.execute(db, held_root, policy, {task: plan[task]}, fd, True, versions,
                                  state.pause_generation(db))
        spawn.assert_not_called()
        persisted = state.records(db)[task]
        snapshot = json.loads(report.getvalue())
        assert rc == 1 and snapshot["counts"]["blocked"] == 1 and snapshot["counts"]["passed"] == 0
        assert persisted["compute_attempts"] == persisted["check_attempts"] == 0
        assert persisted["receipt"] is persisted["result_identity"] is None
    return dict(before=first["before"], after=first["after"], later_claim_suppressed=True,
                unrelated_claim_unaffected=True, repeated_hold_changes=0, resume_pass_created=False,
                native_execute_return=rc, no_worker_spawned=True, competing_owner_rejected=True,
                missing_formal_record_rejected=True, unpaused_maintenance_rejected=True)


def main():
    global FIX
    assert __debug__
    FIX = Path(mkdtemp(prefix="regression-", dir=W))
    post = collector()
    context, live = post.T.lc.load()
    base = context["base"]
    assert mixed.TASK not in live["index"]["pairs"]
    assert mixed.accepted_record(post.T, base, live) is None
    adopted_path = W.parent / "wave2/proof_final/ledger_copy"
    adopted = mixed.read_ledger(post.T, adopted_path, base)
    record = mixed.accepted_record(post.T, base, adopted)
    assert record is not None
    a = collector_case(post, context, adopted, record)
    b = queue_case(post, base, record)
    new_context, new_live = post.T.lc.load()
    assert new_context["base"]["root"] == base["root"] and new_live["raw"] == live["raw"]
    with closing(hold_queue.readonly_database(base["root"])) as db:
        assert hold_queue.slot(db, base["nodes"][mixed.TASK], None) == b["before"]
    report = dict(
        status="PASS", run_directory=str(FIX), collector=a, queue=b,
        actual_formula_calls=0, live_ledger_unchanged=True, live_slot_unchanged=True,
        live_index_has_target=False, input_candidate_sha256=mixed.CANDIDATE_SHA,
    )
    (FIX / "verification.json").write_bytes(post.L.wire(report))
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
