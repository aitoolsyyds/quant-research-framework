"""Read the 51/2023 handoff and preflight only the next frozen daily6 bucket."""
import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.with_name("wave6")))
import verify51 as previous

W, S, R = previous.W, previous.S, previous.R
LEDGER = S.load("daily52_original_daily_post", S.ORIGINAL_POST)
L = LEDGER.L
TASK = "other39-daily6.52.2023"
QUEUE = S.GOAL / "daily6_future318_continuation_v2"
FROZEN = S.FROZEN / TASK / "execution_v1"
BOARD_OWNER = S.BOARD / "V1.2全量验收/daily6_wave7_52_2023_run_001"
EFFECTIVE_EXPERIENCE = "7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919"


def write(path, body):
    assert path.resolve() == path and (path.is_relative_to(HERE) or path.is_relative_to(BOARD_OWNER))
    with path.open("x") as handle:
        json.dump(body, handle, ensure_ascii=False, indent=2)
        handle.write("\n")


def raw_formal():
    before = LEDGER.S.snapshot(S.CTL)
    assert LEDGER.S.snapshot(S.CTL) == before, "SHARED_FORMAL_FILES_CHANGED_DURING_READ_RETRY"
    return before


def frozen_matrix():
    return {row["task"]: row for row in S.read(S.FROZEN / "ALL_SCOPE_READY.json")["records"]}


def assess(snapshot, candidate):
    """Use the original event and historical queue to find the first unbooked bucket."""
    raw = snapshot["raw"]
    axis = json.loads(raw[L.PROGRESS])[S.AXIS]
    matrix = frozen_matrix()
    events = [json.loads(line) for line in raw[L.EVENTS].splitlines()]
    booked = {}
    for event in events:
        task = event.get("task_id")
        if event.get("event") != S.EVENT:
            assert task not in matrix and set(event.get("slots") or []).isdisjoint(matrix), "COMPETING_DAILY6_SLOT_EVENT"
            continue
        assert task not in booked and task in matrix and event["slots"] == [task], "DUPLICATE_OR_FOREIGN_DAILY6_SLOT"
        assert (event["keys"], event["samples"]) == (matrix[task]["keys"], matrix[task].get("samples", 72))
        booked[task] = event
    assert (len(matrix), sum(row["keys"] for row in matrix.values())) == (axis["planned_bucket_years"], axis["planned_keys"])
    assert (len(booked), sum(row["keys"] for row in booked.values())) == (
        axis["accepted_bucket_years"], axis["accepted_keys"]
    ), "INCOMPLETE_FORMAL_TRANSACTION_OR_FORMAL_AXIS_DRIFT"
    assert axis["receipt"] == next(reversed(booked.values()))["evidence"]["path"]
    S.match(next(reversed(booked.values()))["evidence"])
    fifty = S.read(HERE.parent / "wave4/FORMAL_ACCEPTANCE_50_2023.json")
    assert booked[S.FOLLOW] == fifty["event"]
    queue = S.read(QUEUE / "QUEUE.json")["tasks"]
    paused_progress = S.read(QUEUE / "PROGRESS.json")
    assert queue[:len(paused_progress)] == [row["task"] for row in paused_progress]
    pos = queue.index(W.TASK)
    assert queue[pos-1:pos+2] == [S.FOLLOW, W.TASK, TASK]
    misses = [task for task in queue if task not in booked]
    assert len(misses) == len(set(misses)) and set(misses) == matrix.keys() - booked.keys()
    official_51 = booked.get(W.TASK)
    if official_51:
        assert official_51["evidence"] == candidate and official_51["provenance_route"] == W.ROUTE
        assert not official_51["effects"], "INEXACT_FORMAL_DAILY51_ACCEPTANCE"
        assert not misses or W.TASK not in misses
    else:
        assert misses and misses[0] == W.TASK, "DAILY51_MISSING_ORIGINAL_QUEUE_PREDECESSOR"
    assert TASK in booked or misses[0] == (TASK if official_51 else W.TASK)
    state = ("NEXT_ALREADY_FORMALLY_ACCEPTED" if TASK in booked else
             "FORMAL_CONTINUATION_READY" if official_51 else "WAIT_FOR_FORMAL_DAILY51_ACCEPTANCE")
    return dict(state=state, current_earliest=misses[0] if misses else None, next_after_51=TASK,
                axis=axis, formal_51=official_51, formal_52=booked.get(TASK),
                missing_bucket_years=len(misses), missing_keys=sum(matrix[t]["keys"] for t in misses))


def previous_terminal():
    # This function is the prior worker's read-only verification, without its replay or writer entry point.
    verified = previous.verify()
    supplied = S.read(W.HERE / "DAILY51_FINAL_READBACK.json")
    assert supplied["candidate"] == verified["candidate"]
    assert supplied["canonical_key_sha256"] == verified["canonical_key_sha256"]
    proof = dict(candidate=verified["candidate"], final_readback=S.pin(W.HERE / "DAILY51_FINAL_READBACK.json"),
                 native=verified["original_native"], released=verified["lease_release"],
                 continuation_exit=S.pin(W.HERE / "cutover-board-recovered.exit"))
    return proof


def frozen_input():
    row = frozen_matrix()[TASK]
    assert (row["bucket"], row["year"], row["keys"], row["samples"]) == (52, "2023", 71598, 72)
    ready_path = FROZEN / "READY.json"
    ready = S.read(ready_path)
    scope, plan, samples = (W.checked(ref) for ref in (row["scope"], ready["first_bucket_plan"], ready["sample_plan"]))
    assert not row["special_open_input_required"] and ready["scope"] == plan["scope"]
    assert ready["full_keys"] == scope["keys"] == plan["output_keys"] == row["keys"]
    assert scope["samples"] == samples["samples"] and samples["sample_count"] == 72
    keys = [tuple(sample["key"]) for sample in samples["samples"]]
    assert len(set(keys)) == 72 and Counter(key[2] for key in keys) == {source: 12 for source in S.SOURCES}
    projection_path = FROZEN / "PROJECTION_SCOPE.json"
    projection = S.read(projection_path)
    assert (projection["plan"], projection["samples"]) == (ready["first_bucket_plan"], ready["sample_plan"])
    oracle = S.load("daily52_original_frozen_oracle", S.FROZEN / "oracle_job.py")
    materializer, _ = oracle.bind(FROZEN)
    _, _, sample_readback, frames = materializer.preflight()
    frame_count = sum(len(frame["windows"]) for frame in frames["observations"].values())
    assert sample_readback == samples and frame_count == plan["exact_candidate_frame_count"] == 1423
    assert len(plan["parts"]) == 12 and not plan["execution_enabled"] and plan["projected_raw_archive_bytes"] == 0
    permissions = S.validate_input(row | {"plan": ready["first_bucket_plan"]}, hash_cache=True)
    refs = [S.pin(ready_path), S.pin(projection_path), row["scope"], ready["first_bucket_plan"],
            ready["sample_plan"], ready["targets"]]
    S.verify_pins([*refs, *projection["code"].values()])
    return dict(task=TASK, keys=row["keys"], samples=len(keys), scope=plan["scope"],
                source_samples=dict(Counter(key[2] for key in keys)), frame_count=frame_count,
                cache=plan["parts"], permissions=permissions, frozen_references=refs,
                source_programs={name: S.pin(S.FROZEN / name) for name in (
                    "oracle_job.py", "build_ordinary_production_v1.py", "recover_ordinary_v1.py")},
                controls_only=True)


def find_products():
    files = subprocess.run(["rg", "--files", "--hidden", "--no-ignore", "-g", "RESULT_READY.json",
                            "-g", "SEGMENT_READY.json", "-g", "!**/.venv*/**",
                            str(S.BOARD), str(S.PARALLEL)], check=True, capture_output=True, text=True)
    found = []
    for line in files.stdout.splitlines():
        path = Path(line)
        body = S.read(path)
        if any(TASK == body.get(name) for name in ("task", "task_id", "scope_id")):
            found.append(S.pin(path))
            continue
        if body.get("version") == "OTHER39_SINGLE_SECURITY_DAILY6_FROZEN_KERNEL_V1" and body.get("origin") == "REAL":
            sc = body["scope"]
            if (sc["bucket"], sc["year"]) == (52, "2023"):
                found.append(S.pin(path))
    owner = S.owned_native(TASK)
    frozen_generated = [name for name in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "EXPECTED_READY.json")
                        if (FROZEN / name).exists()]
    return dict(found=found, historical_owner_exists=owner.exists(), proposed_board_exists=BOARD_OWNER.exists(),
                frozen_generated=frozen_generated, ready_or_segment_metadata_checked=len(files.stdout.splitlines()))


def preflight_control(owner, frozen, *, isolated):
    """Use the released scheduler and unchanged registry compiler, in plan mode."""
    runner = S.load("daily52_scoped_original_board_runner", HERE.parent / "wave3/run50.py")
    assert owner == BOARD_OWNER or (isolated and owner.is_relative_to(HERE))
    assert owner.resolve() == owner
    owner.mkdir()
    runner.RUN, runner.OUTPUT, runner.TASK, runner.KEYS = owner, owner / "outputs/real_first", TASK, frozen["keys"]
    runner.write = write
    ready = S.read(FROZEN / "READY.json")
    entry = owner / "entry.py"
    with entry.open("x") as stream:
        stream.write(runner.exact_entry(ready["first_bucket_plan"]))
    policy, config = owner / "policy.json", owner / "config.control-plan.json"
    write(policy, runner.make_registry())
    write(config, runner.configure(frozen["frozen_references"]))
    routes = {}
    for label, registry, expected in (("legacy_registry", runner.TEMPLATE / "policy.json", 2), ("exact_registry", policy, 0)):
        code, log, exit_path = runner.native_phase(label, runner.command(config, registry, "plan"), timeout=45)
        body = S.read(log)
        assert code == expected, body
        routes[label] = dict(native_exit=code, exit=S.pin(exit_path), log=S.pin(log), body=body)
    assert routes["legacy_registry"]["body"]["status"] == "REJECTED"
    exact = routes["exact_registry"]["body"]
    task, = exact["tasks"]
    assert exact["dry_run"] and task["id"] == TASK and task["resume_policy"] == "fresh_only"
    assert not (owner / "state").exists() and not runner.OUTPUT.exists()
    return dict(state="ORIGINAL_CONTROL_PLAN_PASSED", owner=str(owner), isolated=isolated,
                entry=S.pin(entry), exact_policy=S.pin(policy), config=S.pin(config), dry_runs=routes,
                production_preflight_run=False, market_projection_run=False, native_production_launched=False)


def copy_rehearsal(before, candidate):
    legacy, changes = W.changes_for(candidate)
    copy_root = Path(mkdtemp(prefix="daily52-private-ledger-", dir=HERE))
    control, journal = copy_root / "control", copy_root / "journal"
    assert control.resolve().is_relative_to(HERE)
    control.mkdir()
    for name, blob in before["raw"].items():
        legacy.durable(control / name, blob)
    first = assess(LEDGER.S.snapshot(control), candidate)
    assert first["state"] == "WAIT_FOR_FORMAL_DAILY51_ACCEPTANCE"
    commit = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": changes})

    class Interrupted(Exception):
        pass

    def interrupt(name):
        if name == legacy.PROGRESS:
            raise Interrupted(name)

    with legacy.writer(journal):
        try:
            commit(control, journal, LEDGER.S.snapshot(control), [candidate], before_replace=interrupt)
        except Interrupted:
            partial = LEDGER.S.snapshot(control)
        else:
            raise AssertionError("EXPECTED_PRIVATE_TRANSACTION_INTERRUPTION")
    assert partial["raw"][legacy.EVENTS] != before["raw"][legacy.EVENTS]
    assert partial["raw"][legacy.PROGRESS] == before["raw"][legacy.PROGRESS]
    try:
        assess(partial, candidate)
    except AssertionError as error:
        assert str(error) == "INCOMPLETE_FORMAL_TRANSACTION_OR_FORMAL_AXIS_DRIFT"
        blocked = str(error)
    else:
        raise AssertionError("TORN_COPY_MUST_BE_REFUSED")
    with legacy.writer(journal):
        assert legacy.recover(control, journal) == [W.TASK]
        after = LEDGER.S.snapshot(control)
        assert commit(control, journal, after, [candidate], before_replace=lambda _: None) == []
        assert LEDGER.S.snapshot(control) == after
    recovered = assess(after, candidate)
    assert recovered["state"] == "FORMAL_CONTINUATION_READY" and recovered["current_earliest"] == TASK
    assert recovered["missing_bucket_years"] == first["missing_bucket_years"] - 1
    assert recovered["missing_keys"] == first["missing_keys"] - W.KEYS
    return dict(before=first, torn_copy_refused=blocked, recovered=recovered, repeat_added=0,
                copied_controls={name: S.pin(control / name) for name in legacy.NAMES})


def before_51_snapshot(live_snapshot, candidate):
    if assess(live_snapshot, candidate)["state"] == "WAIT_FOR_FORMAL_DAILY51_ACCEPTANCE":
        return live_snapshot, "LIVE_SNAPSHOT_BEFORE_CONTROLLER_POST"
    prior = S.read(W.HERE / "DAILY51_FINAL_READBACK.json")["private_transaction"]
    S.verify_pins(prior["copy"].values())
    raw = {name: Path(ref["path"]).read_bytes() for name, ref in prior["copy"].items()}
    prefix, final = raw[L.EVENTS].rstrip(b"\n").rsplit(b"\n", 1)
    assert json.loads(final) == prior["event"] and prior["event"]["evidence"] == candidate
    progress = json.loads(raw[L.PROGRESS])
    assert progress[S.AXIS] == prior["projected_axis"]
    progress[S.AXIS] = prior["formal_axis"]
    raw[L.EVENTS] = prefix + b"\n"
    raw[L.PROGRESS] = L.wire(progress)
    assert assess({"raw": raw}, candidate)["state"] == "WAIT_FOR_FORMAL_DAILY51_ACCEPTANCE"
    return {"raw": raw}, "RECONSTRUCTED_PRE_51_FROM_PINNED_WAVE6_COPY_AND_SAVED_PRIOR_AXIS"


def observe_queue():
    shared = R.LOCK.stat()
    case = S.PARALLEL
    sources = {"technical": case / "technical/wave8/RESULT.json",
               "cross26": case / "cross26/wave6/RESULT.json",
               "monthly": case / "monthly/wave10/RESULT.json",
               "fiscal": case / "fiscal/wave11/DAILY6_FISCAL_TERMINAL.json"}
    bodies = {name: S.read(path) for name, path in sources.items()}
    assert bodies["fiscal"]["scope"] == "fiscal162.201712.201801" and bodies["fiscal"]["exit_code"] == 0
    assert W.same_ident(bodies["fiscal"]["shared_lock"], shared)
    refs = {name: S.pin(path) for name, path in sources.items()}
    controls = {
        "technical": bodies["technical"]["ready_for_future_production"]["reserved_predecessors"],
        "cross26": bodies["cross26"]["slot_contract"]["ordered_predecessors"],
        "monthly": bodies["monthly"]["operational_state"],
    }
    rows = W.process_list()
    live = [row for row in rows if any(marker in row["command"] for marker in (
        "technical/wave8/", "cross26/wave6/", "monthly/wave10/", "monthly/wave14/", "daily6/wave6/"))]
    return dict(shared_lock=dict(path=str(R.LOCK), device=shared.st_dev, inode=shared.st_ino, **R.process_snapshot()),
                observed_processes=live, owner_refs=refs, registered_predecessors=controls,
                production_start_requires_controller_order=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("resume-check", "rehearse", "prepare-board"))
    action = parser.parse_args().action
    prior = previous_terminal()
    before = raw_formal()
    formal = assess(before, prior["candidate"])
    queue = observe_queue()
    if action == "resume-check":
        print(json.dumps(dict(at=R.now(), formal=formal, verified_previous_terminal=prior,
                              queue=queue, native_started=False, production_ready=False), ensure_ascii=False, indent=2))
        return 0 if formal["state"] == "FORMAL_CONTINUATION_READY" else 75
    if action == "prepare-board":
        if formal["state"] != "FORMAL_CONTINUATION_READY":
            print(json.dumps(dict(at=R.now(), formal=formal, board_created=False), ensure_ascii=False, indent=2))
            return 75
        existing = HERE / "BOARD_CONTROL_REGISTRATION.json"
        if existing.is_file():
            record = S.read(existing)
            proof = record["proof"]
            assert record["formal"]["formal_51"] == formal["formal_51"] and record["frozen"]["task"] == TASK
            assert proof["owner"] == str(BOARD_OWNER) and not record["production_ready"]
            for ref in (proof["entry"], proof["exact_policy"], proof["config"],
                        *(route["exit"] for route in proof["dry_runs"].values())):
                S.match(ref)
            print(json.dumps(S.pin(existing), ensure_ascii=False))
            return 0
        found = find_products()
        assert not any(found[name] for name in ("found", "historical_owner_exists", "proposed_board_exists",
                                                "frozen_generated")), "EXISTING_RESULT_OR_OWNER_REVIEW_REQUIRED"
        frozen = frozen_input()
        proof = preflight_control(BOARD_OWNER, frozen, isolated=False)
        write(HERE / "BOARD_CONTROL_REGISTRATION.json", dict(at=R.now(), previous=prior, formal=formal,
              frozen=frozen, queue=queue, proof=proof, production_ready=False))
        print(json.dumps(S.pin(existing), ensure_ascii=False))
        return 0
    frozen = frozen_input()
    products = find_products()
    assert not products["found"] and not products["historical_owner_exists"] and not products["frozen_generated"]
    sandbox = Path(mkdtemp(prefix="daily52-control-", dir=HERE)) / "owner"
    policy = preflight_control(sandbox, frozen, isolated=True)
    assert assess(raw_formal(), prior["candidate"]) == formal, "FORMAL_DAILY_AXIS_CHANGED_DURING_REHEARSAL"
    original_copy, origin = before_51_snapshot(before, prior["candidate"])
    copy = copy_rehearsal(original_copy, prior["candidate"])
    copy["source"] = origin
    live_after = assess(raw_formal(), prior["candidate"])
    assert live_after == formal
    result = HERE / "WAVE7_PREFLIGHT.json"
    if result.exists():
        result = sandbox.parent / result.name
    write(result, dict(at=R.now(), status="DAILY52_EXACT_INPUT_AND_OFFICIAL_HANDOFF_REHEARSAL_PASSED", previous=prior,
                       formal=formal, frozen=frozen, products=products, queue=queue, native_control=policy,
                       isolated_ledger=copy, experience_release=EFFECTIVE_EXPERIENCE, experience_revision=1,
                       experience_entries=["BASE-RESPONSE-STYLE"], board_created_in_rehearsal=False,
                       production_started=False, formal_ledger_writes=0))
    print(json.dumps(S.pin(result), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
