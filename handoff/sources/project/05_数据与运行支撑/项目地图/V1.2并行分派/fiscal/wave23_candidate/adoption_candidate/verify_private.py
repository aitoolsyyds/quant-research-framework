"""Run the accepted native ledger transaction on a Wave22 private 120-month snapshot."""
from copy import deepcopy
from pathlib import Path
import json
import os
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

import adopt

HERE = adopt.HERE
ENTRY = Path(__file__).resolve()


def guard(folder):
    def audit(event, args):
        if event.startswith("socket."):
            raise ValueError("WAVE23_PRIVATE_NETWORK_FORBIDDEN")
        if event == "open" and isinstance(args[0], (str, bytes, os.PathLike)):
            path = Path(os.fsdecode(args[0])).resolve()
            if path == adopt.LOCK:
                raise ValueError("WAVE23_PRIVATE_PRODUCTION_LOCK_OPEN_FORBIDDEN")
            if args[2] & adopt.native.staged_source.WRITE and not path.is_relative_to(folder) and path != Path(os.devnull):
                raise ValueError("WAVE23_PRIVATE_WRITE_OUTSIDE_FIXTURE:" + str(path))
        if event == "subprocess.Popen":
            argv = args[1]
            readonly_os = Path(argv[0]).name in {"ps", "lsof"} or argv in (
                ["/usr/sbin/sysctl", "-n", "hw.memsize"], ["/usr/bin/memory_pressure", "-Q"])
            permitted_child = (argv[:4] == [sys.executable, "-B", str(ENTRY), "crash"]
                               and Path(argv[4]).is_relative_to(folder))
            adopt.need(readonly_os or permitted_child, "WAVE23_PRIVATE_WRONG_CHILD:" + str(argv))
        if event in {"os.mkdir", "os.remove", "os.rmdir", "os.rename"}:
            elements = args[:2] if event == "os.rename" else args[:1]
            for path in elements:
                p = Path(os.fsdecode(path))
                if p.is_absolute():
                    adopt.need(p.resolve().is_relative_to(folder), "WAVE23_PRIVATE_FOREIGN_PATH_MUTATION")
    sys.addaudithook(audit)


def ledger_context():
    engine, _ = adopt.previous_engine()
    base = engine["load_context"]()["base"]
    return engine, base


def released120(engine, base):
    review_path = adopt.W22_DIR / "INDEPENDENT_REVIEW.json"
    formal = adopt.read(adopt.W22_DIR / "FORMAL_ACCEPTANCE.json")
    review = adopt.exact(review_path, formal["original_journal_review"])
    trial, *_ = review["private_trials"]
    child_wait = Path(trial["private_child_wait"]["path"])
    saved = adopt.exact(child_wait, trial["private_child_wait"])
    adopt.need(saved["returncode"] == -signal.SIGKILL and trial["totals"] == list(adopt.BEFORE),
               "WAVE22_PRIVATE_ACTUAL_RECOVERY_120_REQUIRED")
    ctl = child_wait.parent / "control"
    state = engine["T"].N["read_ledger"](ctl, base)
    adopt.need(engine["book_hashes"](state["raw"]) == trial["after_sha256"]
               and engine["prior"].shared.totals(state) == adopt.BEFORE,
               "WAVE22_PRIVATE_COPY_120_CHANGED")
    return state["raw"], trial["private_child_wait"]


def fixture_record(base):
    identity = base["nodes"][adopt.SCOPE]["identity"]
    adopt.need(identity == adopt.native.staged_source.OWNER_ID, "ORIGINAL_WAVE23_IDENTITY_DRIFT")
    return {"task_id": adopt.SCOPE, "identity": identity,
            "months": {p: {"keys": k, "commits": list(range(64)), "prespecified_numeric_cases": 2916}
                       for p, k in adopt.PERIOD_KEYS.items()},
            "structure_keys": sum(adopt.PERIOD_KEYS.values()), "prespecified_numeric_cases": adopt.SAMPLES,
            "sqlite_result_identity": None, "result_origin": "PRIVATE_TRANSACTION_FIXTURE_ONLY", "effects": False}


def commit(folder, engine, record):
    from types import FunctionType
    L, T = engine["L"], engine["T"]

    def changes(ctl, state, records):
        adopt.need(ctl.resolve() == folder / "control" and records == [record], "PRIVATE_EXACT_FIXTURE_ONLY")
        existing = state["index"]["pairs"].get(adopt.SCOPE)
        adopt.need(existing is None or existing == record, "PRIVATE_CONFLICTING_REPEAT")
        if existing is None:
            adopt.need(engine["prior"].shared.totals(state) == adopt.BEFORE, "PRIVATE_FISCAL120_BASELINE_DRIFT")
        return T.v1.changes(ctl, deepcopy(state), records)

    return FunctionType(L.commit.__code__, L.commit.__globals__ | {"changes": changes})


def crash(folder, boundary):
    adopt.need(folder.resolve() == folder and folder.is_relative_to(HERE)
               and folder.parent.name.startswith("wave23-private-"), "WAVE23_PRIVATE_CHILD_SCOPE")
    guard(folder)
    engine, base = ledger_context()
    L, T = engine["L"], engine["T"]
    ctl, journal = folder / "control", folder / "journal"
    record = fixture_record(base)
    state = T.N["read_ledger"](ctl, base)
    adopt.need(boundary in {L.EVENTS, L.PROGRESS} and os.getpid() == os.getpgid(0), "WAVE23_PRIVATE_CRASH_BOUNDARY")
    with L.writer(journal):
        def cut(name):
            if name == boundary:
                L.durable(folder / "CUT.json", L.wire({"pid": os.getpid(), "boundary": boundary}))
                os.kill(os.getpid(), signal.SIGKILL)
        commit(folder, engine, record)(ctl, journal, state, [record], before_replace=cut)
    raise ValueError("WAVE23_PRIVATE_CRASH_NOT_REACHED")


def tests(folder, engine, base, raw):
    L, T = engine["L"], engine["T"]
    record = fixture_record(base)
    tests = {}
    for label, boundary in (("event", L.EVENTS), ("progress", L.PROGRESS), ("foreign", L.PROGRESS)):
        location = folder / label
        ctl, journal = location / "control", location / "journal"
        ctl.mkdir(parents=True)
        for name, data in raw.items():
            L.durable(ctl / name, data)
        child = subprocess.Popen([sys.executable, "-B", str(ENTRY), "crash", str(location), boundary],
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True)
        out, err = child.communicate(timeout=45)
        adopt.need(child.returncode == -signal.SIGKILL and adopt.read(location / "CUT.json")
                   == {"pid": child.pid, "boundary": boundary}, f"PRIVATE_CHILD_CRASH_FAILED:{out!r}:{err!r}")
        active = journal / "active.json"
        marker = adopt.read(active)
        books = engine["raw_book"](ctl)
        expected = marker["before"] | {name: marker["after"][name] for name in L.NAMES[:L.NAMES.index(boundary)]}
        adopt.need(marker["tasks"] == [adopt.SCOPE] and engine["book_hashes"](books) == expected
                   and marker["before"] == engine["book_hashes"](raw), "PRIVATE_PARTIAL_REPLACEMENT_DRIFT")
        with L.writer(journal):
            if label == "foreign":
                changed = ctl / L.PROGRESS
                next_file = ctl / "private-foreign"
                L.durable(next_file, L.read(changed) + b" ")
                os.replace(next_file, changed)
                before = engine["raw_book"](ctl)
                try:
                    L.recover(ctl, journal)
                except (ValueError, AssertionError) as err:
                    adopt.need(str(err) == "OFFICIAL_EXPORT_RECOVERY_CONFLICT", "PRIVATE_WRONG_RECOVERY_FAILURE")
                else:
                    raise ValueError("PRIVATE_FOREIGN_JOURNAL_CHANGED")
                adopt.need(engine["raw_book"](ctl) == before and adopt.read(active) == marker,
                           "PRIVATE_FOREIGN_CONFLICT_MODIFIED_FILES")
                tests[label] = {"exit": child.returncode, "recovered": False, "foreign_hash_preserved": True}
                continue
            after_tasks = L.recover(ctl, journal)
            after = T.N["read_ledger"](ctl, base)
            txn = commit(location, engine, record)
            again = txn(ctl, journal, after, [record], before_replace=lambda _: None)
            adopt.need(after_tasks == [adopt.SCOPE] and again == [] and not active.exists()
                       and after["raw"] == engine["raw_book"](ctl), "PRIVATE_REPEATED_TRANSACTION_CHANGED_BOOKS")
            adopt.need(engine["prior"].shared.totals(after) == adopt.AFTER
                       and after["index"]["pairs"][adopt.SCOPE] == record, "PRIVATE_WAVE23_POST_TOTAL_DRIFT")
            events = [json.loads(line) for line in after["raw"][L.EVENTS][len(raw[L.EVENTS]):].splitlines()]
            adopt.need(len(events) == 1 and events[0]["task_id"] == adopt.SCOPE
                       and (events[0]["added_keys"], events[0]["accepted_keys"], events[0]["prespecified_numeric_cases"])
                       == (sum(adopt.PERIOD_KEYS.values()), adopt.AFTER[1], adopt.SAMPLES),
                       "PRIVATE_EVENT_APPEND_COUNT_DRIFT")
            for field, value in json.loads(raw[L.PROGRESS]).items():
                if field not in (L.AXIS, "at"):
                    adopt.need(value == json.loads(after["raw"][L.PROGRESS])[field],
                               "PRIVATE_UNRELATED_AXIS_CHANGED:" + field)
            tests[label] = {"exit": child.returncode, "pid": child.pid, "boundary": boundary,
                            "recovered": after_tasks, "repeat_added": len(again), "totals": list(adopt.AFTER),
                            "new_fiscal_events": len(events), "other_axes_preserved": True}
    return tests


def run():
    with TemporaryDirectory(dir=HERE, prefix="wave23-private-") as tmp:
        path = Path(tmp)
        guard(path)
        accepted, base = ledger_context()
        source = adopt.adapted_source(adopt.source_engine())
        compile(source, str(adopt.DRIVER), "exec")
        raw, wave22 = released120(accepted, base)
        result = tests(path, accepted, base, raw)
    return dict(status="PASS_WAVE23_PRIVATE_THREE_BOOK_RECOVERY", source_120_private_actual_wait=wave22,
                input_months=adopt.PERIOD_KEYS, expected_totals=list(adopt.AFTER), recovery=result,
                no_production_lock=True, formal_write=False)


if __name__ == "__main__":
    if sys.argv[1:2] == ["crash"]:
        crash(Path(sys.argv[2]), sys.argv[3])
    else:
        print(json.dumps(run(), ensure_ascii=False, indent=2))
