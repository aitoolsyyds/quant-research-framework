"""Independently verify the real Daily56 output and rehearse the original three-file posting."""
import argparse
import importlib.util
import inspect
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import launch56 as native

P, S, W, R = native.P, native.S, native.W, native.R
H, TASK, BOARD = P.H, P.TASK, P.BOARD
KEYS, SAMPLES, L = P.KEYS, P.SAMPLES, H.L
CTL, WORK = H.LEDGER.S.CTL, H.LEDGER.S.WORK
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
CANDIDATE = HERE / "CANDIDATE_56_2023.json"
REVIEW = HERE / "COPY_RECOVERY.json"
COORD = S.PARALLEL / "monthly/wave25/controller_runs/mp36_dp56_20261208_recovered_v3"
DAY55_CODE = HERE.parents[1] / "wave13/acceptance55/verify55.py"
DAY55_PIN = "852befad25750e074cfb8ab9554befe55e2d9b7d6368831bdd61b6bb47edc75c"
assert S.pin(DAY55_CODE)["sha256"] == DAY55_PIN
spec = importlib.util.spec_from_file_location("_original_daily55_readback", DAY55_CODE)
prior = importlib.util.module_from_spec(spec)
spec.loader.exec_module(prior)


def adapted(func, bindings, substitutions=None):
    """Reuse the pinned readback logic with exact scope constants swapped."""
    environment = func.__globals__ | bindings
    if not substitutions:
        bound = FunctionType(func.__code__, environment, func.__name__, func.__defaults__, func.__closure__)
        bound.__kwdefaults__ = func.__kwdefaults__
        return bound
    source = inspect.getsource(func)
    for before, after in substitutions:
        assert source.count(before) == 1, before
        source = source.replace(before, after)
    exec(compile(source, str(DAY55_CODE) + ":daily56_scope_only", "exec"), environment)
    return environment[func.__name__]


publish = adapted(prior.publish, {"HERE": HERE})
qualification = adapted(prior.qualification_axis, {}, (
    ("ids % 64 == 55", "ids % 64 == 56"), ("== 11906", "== 11006"), ("342 * 250", "329 * 250"),
))
read_control = adapted(prior.read_control, {"COORD": COORD, "native": native, "TASK": TASK, "BOARD": BOARD},
                       (('"month61.33.2015"', '"month61.36.2015"'),))
read_products = adapted(prior.verify_products, {"native": native, "P": P, "TASK": TASK, "KEYS": KEYS,
    "SAMPLES": SAMPLES, "BOARD": BOARD, "qualification_axis": qualification},
    (('(55, "2023")', '(56, "2023")'), ('== 51 and', '== 46 and')))


def collect():
    formal = P.official_position()
    result_ref, result, prepared, identity, exits, pair, openers = read_control()
    joint = W.checked(pair["joint_slot"])
    request = W.checked(joint["request"])
    assert joint["request"] == S.pin(COORD / "REQUEST.json")
    assert request["pid"] == joint["controller_pid"] and request["identity"] == joint["controller_identity"]
    assert request["release"] == joint["release"] and request["contract"] == joint["contract"]
    S.verify_pins([joint["release"], joint["contract"]])
    assert joint["issuer_chat"] == native.D.COORDINATOR
    assert {p["scope"] for p in joint["predecessors"]} == {
        P.PRIOR, "price265_std5_v3_2010_03_192707", "fiscal162.201806.201807"}
    assert W.checked(result["admission"])["predecessors"] == joint["predecessors"]
    for predecessor in joint["predecessors"]:
        S.match(predecessor["verified_terminal_and_release"])
    summary, samples, inputs = read_products(result, identity, exits)
    independent = publish(HERE / "INDEPENDENT_PRODUCT_READBACK.json", dict(task=TASK, result=result_ref,
        structure=summary, comparisons=samples, snapshots=inputs, all_keys_independent_arithmetic=False,
        actual_vendor_timestamps_known=False, effects=False))
    candidate = publish(CANDIDATE, dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION",
        provenance_route=ROUTE, task_id=TASK, keys=KEYS, samples=SAMPLES, calculate_only=True, effects=False,
        all_keys_independent_arithmetic=False, efficacy_authorized=False, identity=identity,
        canonical_key_sha256=summary["digest"], states=summary["states"], columns=summary["columns"],
        result=result_ref, outer_wait=pair["waits"]["daily"], pair=pair["result"], native_exits=exits,
        B_receipt=result["receipt"], manifest=result["ready"], partitions=result["partitions"],
        frozen=S.pin(S.FROZEN / "ALL_SCOPE_READY.json"), scheduler_exit=result["scheduler_exit"], prepared=prepared,
        pair_terminal=pair, native_controller_v3={k: joint[k] for k in ("request", "release", "contract")},
        independent_product_readback=independent, prior_formal_event=formal["formal_55"],
        frozen_queue=formal["frozen_queue"]))
    return candidate, pair, openers


def transaction(ref):
    binder = S.load("day56_shared_existing_binder", HERE.parents[1] / "wave2/adopt49.py")
    change = adapted(binder.changes_for, dict(TASK=TASK, KEYS=KEYS, SAMPLES=SAMPLES, CANDIDATE=CANDIDATE, ROUTE=ROUTE))
    changes = change(L, ref)
    commit = adapted(L.commit, {"changes": changes})
    sources = dict(writer=S.pin(Path(L.__file__)), daily_post=S.pin(S.ORIGINAL_POST),
                   binder=S.pin(Path(binder.__file__)), previous_readback=S.pin(DAY55_CODE))
    return changes, commit, sources


def fork_point(point):
    return {"events": L.EVENTS, "progress": L.PROGRESS}[point]


def child_interrupt(folder, digest, point):
    root = Path(folder)
    assert root.resolve() == root and root.parent == HERE and root.name.startswith("copy-crash-")
    ctl, journal = root / "control", root / "journal"
    assert ctl.resolve() == ctl and journal.resolve() == journal and ctl.is_dir() and not journal.exists()
    ref = S.pin(CANDIDATE)
    assert ref["sha256"] == digest
    _, commit, _ = transaction(ref)
    stop = fork_point(point)

    def pause_before(name):
        if name == stop:
            print(json.dumps(dict(pid=os.getpid(), before=name, journal=S.pin(journal / "active.json"))), flush=True)
            signal.pause()
            raise RuntimeError("Expected SIGKILL before private ledger replacement")

    with L.writer(journal):
        commit(ctl, journal, H.LEDGER.S.snapshot(ctl), [ref], before_replace=pause_before)
    raise RuntimeError("The interrupt fixture did not stop")


def delta(before, after, ref):
    raw, final = before["raw"], after["raw"]
    assert final[L.INDEX] == raw[L.INDEX] and final[L.EVENTS].startswith(raw[L.EVENTS])
    appended, = final[L.EVENTS][len(raw[L.EVENTS]):].splitlines()
    evt = json.loads(appended)
    assert (evt["event"], evt["task_id"], evt["slots"], evt["keys"], evt["samples"], evt["evidence"],
            evt["provenance_route"], evt["effects"]) == (S.EVENT, TASK, [TASK], KEYS, SAMPLES, ref, ROUTE, False)
    prior, post = map(json.loads, (raw[L.PROGRESS], final[L.PROGRESS]))
    axis_before, axis_after = prior.pop(S.AXIS), post.pop(S.AXIS)
    assert prior == post
    assert {k for k in axis_before if axis_before[k] != axis_after[k]} == {
        "accepted_keys", "accepted_bucket_years", "percent", "receipt"}
    assert axis_after["accepted_keys"] == axis_before["accepted_keys"] + KEYS
    assert axis_after["accepted_bucket_years"] == axis_before["accepted_bucket_years"] + 1
    return evt, axis_after


def verify_rejections(changes, ctl, after, ref, event):
    raw = after["raw"]
    lines = raw[L.EVENTS].splitlines(keepends=True)
    conflict = (json.dumps(event | {"evidence": S.pin(native.RESULT)}, ensure_ascii=False) + "\n").encode()
    trials = [(raw[L.EVENTS], ref | {"sha256": "0" * 64}, "APPROVED_CANDIDATE_PIN_MISMATCH"),
              (b"".join(lines[:-1]) + conflict, ref, "BUCKET_YEAR_ALREADY_CLAIMED_BY_ANOTHER_RECEIPT"),
              (raw[L.EVENTS] + lines[-1], ref, "DAILY6_LEDGER_INDEX_MISMATCH")]
    for events, candidate, code in trials:
        try:
            changes(ctl, {"raw": raw | {L.EVENTS: events}}, [candidate])
        except ValueError as error:
            assert str(error) == code
        else:
            raise AssertionError(f"Fixture should reject {code}")
    return [code for _, _, code in trials]


def rehearse():
    before = H.raw_formal()
    ref, pair, openers = collect()
    assert H.raw_formal() == before
    changes, commit, sources = transaction(ref)
    trial_results = []
    for point in ("events", "progress"):
        root = Path(mkdtemp(prefix="copy-crash-", dir=HERE))
        ctl, journal = root / "control", root / "journal"
        ctl.mkdir()
        for name, contents in before["raw"].items():
            L.durable(ctl / name, contents)
        args = [R.PYTHON, "-B", "-u", str(Path(__file__)), "interrupt-copy", str(root), ref["sha256"], point]
        with (root / "child.stderr").open("xb") as err:
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=err, text=True) as worker:
                try:
                    assert select.select([worker.stdout], [], [], 20)[0], "Copy process did not reach the durable journal"
                    marker = json.loads(worker.stdout.readline())
                    assert marker["pid"] == worker.pid and marker["before"] == fork_point(point)
                    assert S.pin(journal / "active.json") == marker["journal"]
                finally:
                    if worker.poll() is None:
                        worker.kill()
                    rc = worker.wait(timeout=10)
        assert rc == -signal.SIGKILL
        stopped = H.LEDGER.S.snapshot(ctl)["raw"]
        original = before["raw"]
        assert stopped[L.PROGRESS] == original[L.PROGRESS] and stopped[L.INDEX] == original[L.INDEX]
        assert (stopped[L.EVENTS] != original[L.EVENTS]) == (point == "progress")
        durable = publish(root / "journal_after_sigkill.json", W.checked(marker["journal"]))
        crash = publish(root / "SIGKILL.json", dict(marker=marker, native_return_code=rc, argv=args,
                        files_after_death={name:L.sha(blob) for name, blob in stopped.items()}))
        with L.writer(journal):
            assert L.recover(ctl, journal) == [TASK]
            after = H.LEDGER.S.snapshot(ctl)
            assert commit(ctl, journal, after, [ref]) == []
            assert H.LEDGER.S.snapshot(ctl) == after and not (journal / "active.json").exists()
        evt, projected = delta(before, after, ref)
        refusals = verify_rejections(changes, ctl, after, ref, evt)
        trial_results.append(dict(before_replace=fork_point(point), durable_journal_after_death=durable, native_death=crash,
            recovered=[TASK], recovered_keys=KEYS, repeat_added=0, event=evt, projected=projected, rejected=refusals,
            copied_control={name:S.pin(ctl / name) for name in L.NAMES}, untouched_copy_index=True,
            untouched_other_axes=True, untouched_event_prefix=True))
    current = H.raw_formal()
    assert before == current, "Formal ledger moved during copy rehearsal"
    report = publish(REVIEW, dict(status="PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY", scope=TASK,
        candidate=ref, shared_transaction_version=sources, pair_terminal=pair, current_lock_observation=openers,
        canonical_shared_writer=str(WORK), candidate_argv_prefix=[R.PYTHON,"-B","-u",str(Path(__file__))],
        official_baseline={name:L.sha(blob) for name,blob in before["raw"].items()},
        official_unchanged=True, formal_writes=0, acquisition_attempted=False, production_rerun=False,
        trials=trial_results, at=R.now()))
    print(json.dumps(report, ensure_ascii=False))


def formal_gate(candidate_sha, review_sha):
    ref, review_ref = S.pin(CANDIDATE), S.pin(REVIEW)
    assert (ref["sha256"], review_ref["sha256"]) == (candidate_sha, review_sha)
    body, review = map(W.checked, (ref, review_ref))
    assert (body["task_id"], body["keys"], body["samples"], body["provenance_route"]) == (TASK, KEYS, SAMPLES, ROUTE)
    assert body["status"] == "CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION"
    assert not body["effects"] and body["calculate_only"] and not body["efficacy_authorized"]
    assert review["status"] == "PASS_DAILY56_ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY" and review["candidate"] == ref
    assert review["scope"] == TASK and review["official_unchanged"] and review["formal_writes"] == 0
    assert review["canonical_shared_writer"] == str(WORK)
    changes, commit, sources = transaction(ref)
    assert sources == review["shared_transaction_version"]
    for trial in review["trials"]:
        assert trial["recovered"] == [TASK] and trial["repeat_added"] == 0 and trial["recovered_keys"] == KEYS
        assert W.checked(trial["native_death"])["native_return_code"] == -signal.SIGKILL
    assert {trial["before_replace"] for trial in review["trials"]} == {L.EVENTS, L.PROGRESS}
    S.verify_pins([body[k] for k in ("result", "outer_wait", "pair", "B_receipt", "manifest", "frozen",
        "scheduler_exit", "prepared", "independent_product_readback", "frozen_queue")])
    S.verify_pins([*body["partitions"], *body["native_exits"]])
    check = W.checked(body["B_receipt"])
    assert check["status"] == "passed" and check["task_id"] == TASK and check["task_identity"] == body["identity"]
    assert W.checked(body["pair"])["shared_fd_closed"]
    return ref, body, changes, commit


def check_or_post(candidate_sha, review_sha, *, write):
    ref, body, changes, commit = formal_gate(candidate_sha, review_sha)

    def check_snapshot(current):
        added, proposed = changes(CTL, current, [ref])
        if added:
            assert added == [TASK] and P.official_position()["formal_55"] == body["prior_formal_event"]
        else:
            assert not proposed
        return added

    if not write:
        current = H.raw_formal()
        return dict(status="PASS_FORMAL_COMMAND_READONLY", candidate=ref, preview_add=check_snapshot(current))
    # Only the root controller invokes this mode after reconciling its shared writer queue.
    with L.writer(WORK):
        L.recover(CTL, WORK)
        before = H.LEDGER.S.snapshot(CTL)
        expected = check_snapshot(before)
        added = commit(CTL, WORK, before, [ref])
        assert added == expected
        after = H.LEDGER.S.snapshot(CTL)
        if added:
            event, _ = delta(before, after, ref)
        else:
            assert before == after
            event, = [e for e in map(json.loads, after["raw"][L.EVENTS].splitlines())
                      if e.get("event") == S.EVENT and e.get("task_id") == TASK]
        assert commit(CTL, WORK, after, [ref]) == [] and H.LEDGER.S.snapshot(CTL) == after
    return dict(status="PASS_DAILY_56_2023_FORMAL", candidate=ref, rehearsal=S.pin(REVIEW), added=added, event=event,
                repeat_added=[], progress=json.loads(after["raw"][L.PROGRESS])[S.AXIS],
                other_axes_and_fiscal_index_unchanged=True, at=R.now())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_subparsers(dest="mode", required=True)
    mode.add_parser("rehearse")
    child = mode.add_parser("interrupt-copy")
    child.add_argument("folder")
    child.add_argument("digest")
    child.add_argument("point", choices=("events", "progress"))
    for action in ("formal-check", "apply-official"):
        command = mode.add_parser(action)
        command.add_argument("--candidate-sha256", required=True)
        command.add_argument("--review-sha256", required=True)
    options = parser.parse_args()
    if options.mode == "rehearse":
        rehearse()
    elif options.mode == "interrupt-copy":
        child_interrupt(options.folder, options.digest, options.point)
    else:
        result = check_or_post(options.candidate_sha256, options.review_sha256, write=options.mode == "apply-official")
        print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
