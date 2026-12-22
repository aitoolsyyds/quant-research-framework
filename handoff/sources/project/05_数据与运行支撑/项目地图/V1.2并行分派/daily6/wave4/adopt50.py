"""Build the exact 50/2023 adoption record and test the original writer on copies."""
import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType
from zoneinfo import ZoneInfo

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
WAVE3 = HERE.parent / "wave3"
sys.path.insert(0, str(HERE.parent / "wave2"))
import adopt49 as P

S = P.S
TASK, KEYS, SAMPLES = S.FOLLOW, 72444, 72
CANDIDATE = HERE / "CANDIDATE_50_2023.json"
ROUTE = "OTHER39_DAILY6_V12_BOARD_NATIVE_SCHEDULER_V1"
FIRST = WAVE3 / "run_001"
RUN = S.BOARD / "V1.2全量验收/daily6_wave3_50_2023_run_002"
PREP = S.FROZEN / TASK / "execution_v1"
PYTHON = str(S.PROJECT / ".venv-qlib/bin/python")
PREDECESSOR = HERE.parent / "wave2/FORMAL_ACCEPTANCE_49_2023.json"
require = P.require


def output(path, body):
    require(path.resolve().is_relative_to(HERE), "PRIVATE_ADOPTION_OUTPUT_REQUIRED")
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def check_native_terminal(phase, run, config, result, attempt):
    owned = attempt / f"{phase}-001"
    path = owned / "exit.json"
    terminal = S.read(path)
    evidence = result["native"][phase]
    require(evidence["exit"] == S.pin(path) and terminal["phase"] == phase and terminal["mode"] == "fresh"
            and terminal["native_exit"] == terminal["supervisor_exit"] == 0 and terminal["reason"] is None
            and not terminal["reconciled_orphan"] and terminal["pid"] == terminal["adapter_pid"] != terminal["supervisor_pid"],
            f"{phase} original native terminal mismatch")
    markers = terminal["proofs"]
    require(markers == evidence["proofs"] and set(markers) == {"worker_launched", "adapter_launched", "worker_completed"},
            f"{phase} original marker set mismatch")
    argv = config["command" if phase == "compute" else "check_command"]
    singleton = S.load("wave4_original_scheduler_contracts", S.PIPE / "scheduler_v2/contracts.py")
    argv_sha = singleton.digest(argv)
    for name, ref in markers.items():
        mark = owned / f"{name}.json"
        require(ref == S.pin(mark), f"{phase} {name} digest mismatch")
        obj = S.read(mark)
        require(obj["pid"] == obj["pgid"] == terminal["supervisor_pid"]
                and obj["claim_token"] == terminal["claim_token"] and obj["argv_sha256"] == argv_sha
                and obj["start_identity"] == terminal["supervisor_start_identity"], f"{phase} {name} claim mismatch")
        if name != "worker_launched":
            require(obj["adapter_pid"] == terminal["adapter_pid"], f"{phase} adapter mismatch")
        if name == "worker_completed":
            require(obj["native_exit"] == 0, f"{phase} adapter completion is nonzero")
    require(evidence["worker_log"] == S.pin(owned / "worker.log")
            and run["native_exits"][phase]["pid"] == terminal["pid"]
            and run["native_exits"][phase]["proof"] == evidence["exit"], f"{phase} frozen independent readback mismatch")
    return evidence | {"adapter_pid": terminal["adapter_pid"], "supervisor_pid": terminal["supervisor_pid"],
                       "argv_sha256": argv_sha, "native_exit": 0, "supervisor_exit": 0}


def source_proof():
    source = S.read(WAVE3 / "FINAL_READBACK.json")
    result_path = WAVE3 / "RESULT.json"
    run = S.read(result_path)
    require(source["status"] == run["status"] == "PASS" and source["scope"] == run["scope_id"] == TASK
            and source["result"] == S.pin(result_path), "WAVE3_NATIVE_RESULT_IDENTITY")
    matrix = S.pin(S.FROZEN / "ALL_SCOPE_READY.json")
    scope_record, = [r for r in S.read(matrix["path"])["records"] if r["task"] == TASK]
    frozen_scope = scope_record["scope"]
    ready_scope = S.read(PREP / "READY.json")
    plan = ready_scope["first_bucket_plan"]
    sample_plan = ready_scope["sample_plan"]
    S.verify_pins([frozen_scope, plan, sample_plan, run["document"], run["config"], run["policy"], run["receipt"],
                   run["ready"], run["admission"], run["calculation_status"], run["scheduler_exit"], *run["oracle"]])
    producer_plan = S.read(plan["path"])
    scope = S.read(frozen_scope["path"])
    require(scope["bucket"] == 50 and scope["year"] == "2023" and scope["keys"] == KEYS
            and producer_plan["output_keys"] == KEYS and scope["eligible_security_days"] * 6 == KEYS,
            "EXACT_50_2023_FROZEN_SCOPE")
    config_path, policy_path = RUN / "config.json", RUN / "policy.json"
    config, = S.read(config_path)["tasks"]
    require(config["id"] == TASK and config["cwd"] == str(RUN)
            and config["outputs"] == [str(RUN / "outputs/real_first")]
            and run["config"] == S.pin(config_path) and run["policy"] == S.pin(policy_path),
            "EXACT_BOARD_SCHEDULER_CONFIG")
    S.verify_pins(config["inputs"])
    for entry in S.read(policy_path)["entries"]:
        S.verify_pins(entry["pins"])

    terminal = S.read(run["scheduler_exit"]["path"])
    scheduler_log, scheduler_launch = terminal["log"], terminal["launch"]
    S.verify_pins([scheduler_log, scheduler_launch])
    invocation = S.read(scheduler_launch["path"])
    require(terminal["native_wait"] and terminal["native_exit"] == 0 and terminal["reason"] is None
            and terminal["pid"] == invocation["pid"] == source["native_exits"]["scheduler"]["pid"]
            and invocation["argv"] == [PYTHON, "-B", "-u", str(S.PIPE / "scheduler_v2/pipeline.py"),
                                       "--config", str(config_path), "--policy", str(policy_path), "run"],
            "ACTUAL_SCHEDULER_TERMINAL_AND_ARGV")
    status = S.read(run["calculation_status"]["path"])
    native_plan_path = RUN / "native/production_plan.log"
    native_plan = S.read(native_plan_path)
    node, = native_plan["tasks"]
    require(status["counts"]["total"] == status["counts"]["passed"] == status["counts"]["check_passed"] == 1
            and not status["active_tasks"] and not status["paused"] and node["id"] == TASK
            and status["versions"] == native_plan["versions"] and native_plan["dry_run"],
            "FINAL_NATIVE_SCHEDULER_AND_DRY_RUN_STATE_MISMATCH")

    attempt = RUN / "state/attempts" / TASK
    native = {phase: check_native_terminal(phase, source, config, run, attempt) for phase in ("compute", "check")}
    receipt = S.read(run["receipt"]["path"])
    manifest = S.read(run["ready"]["path"])
    counts = dict(structure=dict(mode="full", checked=KEYS, expected=KEYS, differences=0),
                  numeric=dict(mode="prespecified_sample", checked=SAMPLES, expected=SAMPLES, differences=0))
    observed = receipt["observed"]
    require(run["receipt"] == S.pin(attempt / "check-001/receipt.json") and receipt["task_id"] == TASK
            and receipt["task_identity"] == node["identity"] and receipt["status"] == "passed" and receipt["complete"]
            and receipt["scope"]["serial"] == producer_plan["scope"] == manifest["scope"]
            and receipt["scope"]["origin"] == manifest["origin"] == "REAL"
            and receipt["stage"] == "calculation_correctness_only" and receipt["efficacy_authorized"] is False
            and not receipt["effects"] and observed["counts"] == counts
            and receipt["comparison"] == dict(abs=1e-12, rel=1e-12, mode="tolerance", passed=True)
            and receipt["artifacts"] == [{k: run["ready"][k] for k in ("path", "sha256")}],
            "ORIGINAL_B_SCOPE_OR_RESULT_MISMATCH")
    require(run["ready"] == S.pin(RUN / "outputs/real_first/RESULT_READY.json")
            and manifest["pid"] == native["compute"]["adapter_pid"]
            and manifest["keys"] == sum(r["keys"] for r in manifest["partitions"]) == KEYS
            and manifest["canonical_key_sha256"] == source["key_sha256"]
            and [r["pin"] for r in manifest["partitions"]] == run["partitions"]
            and len({r["native"] for r in manifest["partitions"]}) == source["partition_count"] == 55
            and manifest["states"] == observed["states"] == source["states"]
            and observed["literal_finite"] == source["arithmetic"] == {"exact": 46, "tolerance": 23},
            "ORIGINAL_MANIFEST_COUNT_KEYS_OR_B_SAMPLE_MISMATCH")
    S.verify_pins(observed["pins"] + run["partitions"])
    expected = S.read(RUN / "EXPECTED_READY.json")
    registration = S.read(run["document"]["path"])
    S.verify_pins([registration["retained_projection"], registration["retained_expected"]])
    require(expected["candidate"] == registration["retained_expected"]
            and expected["input_projection"] == registration["retained_projection"], "RETAINED_ORACLE_ARTIFACT_BINDING")
    keys = {tuple(r["key"]) for r in expected["values"]}
    fixed = S.read(sample_plan["path"])
    require(len(keys) == SAMPLES == fixed["sample_count"]
            and keys == {tuple(r["key"]) for r in fixed["samples"]}
            and sum(r["state"] == "FINITE" for r in expected["values"]) == 69
            and sum(r["state"] == "SOURCE_NULL" for r in expected["values"]) == 3,
            "FROZEN_72_SCOPE_OR_STATES")
    require(S.pin(RUN / "EXPECTED_READY.json")["sha256"] == S.pin(FIRST / "EXPECTED_READY.json")["sha256"]
            and not run["oracle_recomputed"], "FIRST_ORACLE_REUSE_MISMATCH")
    failure = FIRST / "native/producer_preflight.exit.json"
    refused = S.read(failure)
    S.verify_pins([refused["log"], refused["launch"]])
    require(S.pin(failure) == source["original_failing_preflight"] and refused["native_exit"] == 1
            and "pin_path_or_budget" in Path(refused["log"]["path"]).read_text()
            and str(FIRST / "REQUEST.json") in Path(refused["log"]["path"]).read_text()
            and not (FIRST / "state").exists() and not (FIRST / "outputs/real_first").exists(),
            "FIRST_RUN_REJECTION_DRIFT")
    p49 = S.read(PREDECESSOR)
    p49_candidate = S.read(p49["candidate"]["path"])
    old = p49_candidate["original_scheduler_check"]
    db_refs = p49_candidate["isolated_v12_validation"]["frozen_historical_database"]
    old_status = p49_candidate["original_queue_wrapper"]["scheduler_status_snapshot"]
    S.verify_pins([p49["candidate"], old_status, *db_refs, old["worker_launch"], old["adapter_launch"], old["worker_log"]])
    old_attempt = Path(old["worker_launch"]["path"]).parent
    require(old["native_exit"] is None and old["receipt"] is None
            and not (old_attempt / "exit.json").exists() and not (old_attempt / "receipt.json").exists(),
            "HISTORICAL_SCHEDULER_ATTEMPT_ADVANCED")
    return dict(status="CANDIDATE_AWAITING_FORMAL_CONTROLLER_ADOPTION", provenance_route=ROUTE, task_id=TASK,
                keys=KEYS, samples=SAMPLES, identity=node["identity"], scope=frozen_scope, frozen_plan=plan,
                fixed_sample_plan=sample_plan, frozen_matrix=matrix, calculation_only=True, all_keys_independent_arithmetic=False,
                efficacy_authorized=False, effects=False, canonical_key_sha256=manifest["canonical_key_sha256"],
                production=dict(manifest=run["ready"], version=manifest["version"], states=manifest["states"],
                                partitions=run["partitions"], **native["compute"]),
                independent_B=dict(receipt=run["receipt"], counts=counts, finite_comparisons=observed["literal_finite"],
                                   missing_source_samples=3, **native["check"]),
                native_scheduler=dict(exit=run["scheduler_exit"], launch=scheduler_launch, log=scheduler_log,
                                      status=run["calculation_status"], dry_run=S.pin(native_plan_path),
                                      pid=terminal["pid"], native_exit=0),
                authority=dict(board_registration=run["document"], scheduler_admission=run["admission"],
                               config=run["config"], policy=run["policy"]),
                preserved=dict(run_001_rejection=run["original_path_refusal"], native_oracles=run["oracle"],
                               original_oracle_projection=registration["retained_projection"],
                               original_independent_expectation=registration["retained_expected"],
                               old_scheduler_49_status=old_status, old_scheduler_49_database=db_refs,
                               old_scheduler_49_check=old, previous_formal_acceptance=S.pin(PREDECESSOR)),
                independent_readback=S.pin(WAVE3 / "FINAL_READBACK.json"), native_run=S.pin(result_path))


def transaction(candidate_pin):
    original = P.ledger_tools()
    legacy = original.L
    require(S.pin(CANDIDATE) == candidate_pin, "EXACT_CANDIDATE_PIN_REQUIRED")
    S.match(S.read(CANDIDATE)["frozen_matrix"])
    scope_changes = FunctionType(P.changes_for.__code__, P.changes_for.__globals__ | {
        "TASK": TASK, "KEYS": KEYS, "SAMPLES": SAMPLES, "CANDIDATE": CANDIDATE, "ROUTE": ROUTE})
    change = scope_changes(legacy, candidate_pin)
    commit = FunctionType(legacy.commit.__code__, legacy.commit.__globals__ | {"changes": change})
    return original, change, commit


def child_interrupt(folder, expected_sha, stop_key):
    folder = Path(folder)
    require(folder.parent == HERE and folder.name.startswith("private-rehearsal-")
            and folder.resolve() == folder, "COPY_DIRECTORY_REQUIRED")
    control, journal = folder / "control", folder / "journal"
    require(control.resolve() == control and journal.resolve() == journal
            and control.is_dir() and not journal.exists(), "FRESH_PRIVATE_JOURNAL_REQUIRED")
    ref = S.pin(CANDIDATE)
    require(ref["sha256"] == expected_sha, "PRIVATE_CANDIDATE_DIGEST_CHANGED")
    original, _, commit = transaction(ref)
    legacy = original.L
    stop_at = {"events": legacy.EVENTS, "progress": legacy.PROGRESS}[stop_key]
    def pause_before(name):
        if name == stop_at:
            print(json.dumps(dict(pid=os.getpid(), before=name,
                                  journal=S.pin(journal / "active.json"))), flush=True)
            signal.pause()
            raise RuntimeError("Rehearsal process was interrupted by an unexpected signal")
    snapshot = original.S.snapshot(control)
    with legacy.writer(journal):
        commit(control, journal, snapshot, [ref], before_replace=pause_before)
    raise RuntimeError("Rehearsal process reached commit completion")


def rehearse(candidate_pin):
    original, change, commit = transaction(candidate_pin)
    legacy = original.L
    before = original.S.snapshot(S.CTL)
    raw = before["raw"]
    require(original.S.snapshot(S.CTL) == before, "CANONICAL_SNAPSHOT_NOT_STABLE")
    events = [json.loads(line) for line in raw[legacy.EVENTS].splitlines()]
    accepted49 = S.read(PREDECESSOR)["event"]
    require([r for r in events if r.get("task_id") == S.PRIMARY and r.get("event") == S.EVENT] == [accepted49],
            "FORMAL_PREDECESSOR_49_EVENT_CHANGED")
    eligible, proposed = change(S.CTL, before, [candidate_pin])
    require(eligible == [TASK], "50_2023_ALREADY_PRESENT_OR_NOT_ELIGIBLE")
    expected = json.loads(proposed[legacy.PROGRESS])
    previous = json.loads(raw[legacy.PROGRESS])
    axis = expected.pop(S.AXIS)
    previous_axis = previous.pop(S.AXIS)
    require(previous == expected and axis["accepted_bucket_years"] == previous_axis["accepted_bucket_years"] + 1
            and axis["accepted_keys"] == previous_axis["accepted_keys"] + KEYS, "OTHER_AXIS_OR_DELTA_DRIFT")
    trials = []
    for stop in ("events", "progress"):
        root = Path(mkdtemp(prefix="private-rehearsal-", dir=HERE))
        control, journal = root / "control", root / "journal"
        control.mkdir()
        for key, blob in raw.items():
            legacy.durable(control / key, blob)
        args = [PYTHON, "-B", "-u", str(Path(__file__).resolve()), "interrupt-copy",
                str(root), candidate_pin["sha256"], stop]
        with (root / "child.stderr").open("xb") as err:
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=err, text=True) as worker:
                try:
                    readable, _, _ = select.select([worker.stdout], [], [], 20)
                    require(bool(readable), "CHILD_DID_NOT_READY_PRIVATE_JOURNAL")
                    msg = json.loads(worker.stdout.readline())
                    require(msg["pid"] == worker.pid and msg["journal"] == S.pin(journal / "active.json")
                            and msg["before"] == {"events": legacy.EVENTS, "progress": legacy.PROGRESS}[stop],
                            "COPY_CRASH_MARKER_MISMATCH")
                finally:
                    if worker.poll() is None:
                        worker.kill()
                    rc = worker.wait(timeout=10)
        require(rc == -signal.SIGKILL, "EXPECTED_TRUE_SIGKILL_EXIT")
        stopped = original.S.snapshot(control)["raw"]
        journal_before = S.read(journal / "active.json")
        require(stopped[legacy.INDEX] == raw[legacy.INDEX] and stopped[legacy.PROGRESS] == raw[legacy.PROGRESS]
                and (stopped[legacy.EVENTS] != raw[legacy.EVENTS]) == (stop == "progress"),
                "CRASH_BOUNDARY_BYTES_MISMATCH")
        output(root / "journal_after_process_death.json", journal_before)
        output(root / "crash.json", msg | {"native_return_code": rc, "signal": "SIGKILL",
                                         "snapshot_after_death": {k: legacy.sha(v) for k,v in stopped.items()}})
        with legacy.writer(journal):
            require(legacy.recover(control, journal) == [TASK], "ORIGINAL_RECOVERY_FAILED")
            after = original.S.snapshot(control)
            require(commit(control, journal, after, [candidate_pin], before_replace=lambda _: None) == [],
                    "REPEATED_ADOPTION_ADDED_A_SLOT")
            require(original.S.snapshot(control) == after, "REPEATED_ADOPTION_CHANGED_BYTES")
        final = after["raw"]
        require(not (journal / "active.json").exists() and final[legacy.INDEX] == raw[legacy.INDEX]
                and final[legacy.PROGRESS] == proposed[legacy.PROGRESS]
                and final[legacy.EVENTS].startswith(raw[legacy.EVENTS]), "COPY_RECOVERED_STATE_DRIFT")
        appended, = final[legacy.EVENTS][len(raw[legacy.EVENTS]):].splitlines()
        event = json.loads(appended)
        require(event["event"] == S.EVENT and event["task_id"] == TASK and event["slots"] == [TASK]
                and event["keys"] == KEYS and event["samples"] == SAMPLES and event["evidence"] == candidate_pin
                and event["provenance_route"] == ROUTE, "COPY_ADOPTION_EVENT_MISMATCH")
        trials.append(dict(crash=S.pin(root / "crash.json"), durable_journal=S.pin(root / "journal_after_process_death.json"),
                           recovered=[TASK], duplicate_added=0, event=event,
                           copied_control={name: S.pin(control / name) for name in legacy.NAMES}))
    current = original.S.snapshot(S.CTL)
    require(json.loads(current["raw"][legacy.PROGRESS])[S.AXIS] == previous_axis
            and not any(r.get("task_id") == TASK for r in map(json.loads, current["raw"][legacy.EVENTS].splitlines())),
            "OFFICIAL_DAILY6_AXIS_CHANGED_DURING_REHEARSAL")
    ps = subprocess.run(["ps", "-p", "60892,70201", "-o", "pid=,ppid=,stat=,lstart="],
                        capture_output=True, text=True)
    return dict(status="ORIGINAL_THREE_FILE_COPY_SIGKILL_RECOVERY_PASS",
                at=datetime.now(ZoneInfo("Australia/Melbourne")).isoformat(), scope_id=TASK, candidate=candidate_pin,
                original_shared_writer=S.pin(Path(legacy.__file__)), shared_binding_source=S.pin(Path(P.__file__)),
                transaction_binding=S.pin(Path(__file__)),
                formal_progress=previous_axis, projected_copy_progress=axis, trials=trials,
                official_before={k: legacy.sha(v) for k,v in raw.items()},
                official_after={k: legacy.sha(v) for k,v in current["raw"].items()},
                other_axes_and_fiscal_index_unchanged_in_copy=True,
                old_scheduler_processes=ps.stdout.splitlines(), official_writes=0, production_rerun=False,
                heavy_lock_requested=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("collect", "rehearse", "interrupt-copy"))
    parser.add_argument("operands", nargs="*")
    args = parser.parse_args()
    if args.mode == "interrupt-copy":
        child_interrupt(*args.operands)
        return
    require(not args.operands, "UNEXPECTED_ARGS")
    record = source_proof()
    if not CANDIDATE.exists():
        output(CANDIDATE, record)
    require(S.read(CANDIDATE) == record, "CANDIDATE_CONTENT_DRIFT")
    ref = S.pin(CANDIDATE)
    if args.mode == "collect":
        print(json.dumps(ref, ensure_ascii=False))
    else:
        result = HERE / "RESULT.json"
        if result.exists():
            result = Path(mkdtemp(prefix="replay-", dir=HERE)) / result.name
        output(result, rehearse(ref))
        print(json.dumps(S.pin(result), ensure_ascii=False))


if __name__ == "__main__":
    main()
