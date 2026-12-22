"""Prepare only the exact Board-scoped daily6 51/2023 scheduler registration."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
from inventory import HERE, NEXT, R, S, read_from_ledger

BOARD_RUN = S.BOARD / "V1.2全量验收/daily6_wave5_51_2023_run_001"
FROZEN = S.FROZEN / NEXT / "execution_v1"
FISCAL = S.PARALLEL / "fiscal/wave11"
CROSS = S.PARALLEL / "cross26/wave3"
TECH = S.PARALLEL / "technical/wave7"


def put(path, data):
    assert path.resolve() == path
    assert path.is_relative_to(HERE) or path.is_relative_to(BOARD_RUN)
    with path.open("x") as stream:
        json.dump(data, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def refs(paths):
    return {str(p.relative_to(S.PARALLEL)): S.pin(p) if p.is_file() else None for p in paths}


def predecessors():
    lock = R.LOCK.stat()
    opens = R.process_snapshot()
    technical_events = [json.loads(line) for line in (TECH / "TRIALS.jsonl").read_bytes().splitlines()]
    acquired, = [r for r in technical_events if r["event"] == "LOCK_ACQUIRED"]
    assert (acquired["device"], acquired["inode"]) == (lock.st_dev, lock.st_ino)
    queue = S.read(FISCAL / "queue.initial.json")
    assert acquired["pid"] == queue["technical_owner"]
    assert queue["cross_reserved_scope"] == "cross26.00.2016.segment.016_024"
    fiscal = S.read(FISCAL / "STAGING.json")
    assert fiscal["scope"] == "fiscal162.201712.201801"
    details = dict(
        technical=dict(scope="PRICE265 wave7 / 2010-03 / native 186819 and 188803",
                       acquired=acquired, completion_observed=any(
                           r["event"] == "ALL_READ_BACK" for r in technical_events),
                       lease_release_observed=any(r["event"] == "LEAVING_LOCK_CONTEXT" for r in technical_events),
                       observed_error=any(r["event"] == "ERROR" for r in technical_events),
                       evidence=refs([TECH / "TRIALS.jsonl", TECH / "STARTUP.json", TECH / "RESULT.json"])),
        cross=dict(scope=queue["cross_reserved_scope"], original_queue_pid=queue["cross_owner"],
                   terminal_report_exists=(CROSS / "RESULT.json").is_file(),
                   evidence=refs([CROSS / "SEGMENT_PREFLIGHT.json", CROSS / "ACTIVITY.jsonl",
                                  CROSS / "LOCK_ACQUIRED.json", CROSS / "RESULT.json"])),
        fiscal=dict(scope=fiscal["scope"], original_predecessor_queue=queue,
                    exit_0_observed=(FISCAL / "queue_wait.exit").is_file() and
                    (FISCAL / "queue_wait.exit").read_text().strip() == "0",
                    evidence=refs([FISCAL / "STAGING.json", FISCAL / "queue.initial.json", FISCAL / "queue_wait.log",
                                   FISCAL / "run-001/admission.json", FISCAL / "run-001/compute.exit.json",
                                   FISCAL / "run-001/check.exit.json", FISCAL / "queue_wait.exit",
                                   FISCAL / "VERIFICATION.json"])))
    return dict(at=R.now(), lock=str(R.LOCK), device=lock.st_dev, inode=lock.st_ino,
                ordered_predecessors=["technical wave7", queue["cross_reserved_scope"], fiscal["scope"]],
                held_or_waiting=opens, stage_observation=details,  # An open descriptor can also be a waiter.
                daily6_acquire_attempted=False, daily6_waiter_started=False)


def stage():
    inv = S.read(HERE / "INVENTORY.json")
    current, _, _, _, sources = read_from_ledger()
    assert current == inv["formal"] and inv["status"] == "NO_REUSABLE_UNBOOKED_DAILY6_PRODUCTION_OR_B"
    task = inv["selected"]
    assert task["task"] == NEXT and task["bucket"] == 51 and task["year"] == "2023" and task["keys"] == 63930
    ready = S.read(FROZEN / "READY.json")
    plan_pin = ready["first_bucket_plan"]
    plan = S.read(plan_pin["path"])
    assert plan["existing_cache_reused"] and plan["projected_raw_archive_bytes"] == 0
    assert plan["exact_candidate_frame_count"] == 1275 and len(plan["parts"]) == 11
    project = S.load("wave5_original_oracle_binding", S.FROZEN / "oracle_job.py")
    b, _ = project.bind(FROZEN)
    _, _, samples, filtered = b.preflight()
    assert samples["sample_count"] == 72
    assert sum(len(r["windows"]) for r in filtered["observations"].values()) == 1275
    assert not any((FROZEN / n).exists() for n in ("PROJECTION.json", "EXPECTED_CANDIDATE.json", "EXPECTED_READY.json"))
    input_proof = S.validate_input(dict(plan=plan_pin, scope=task["scope"], bucket=51, keys=task["keys"]), hash_cache=True)

    assert not BOARD_RUN.exists() and BOARD_RUN.parent.resolve() == BOARD_RUN.parent
    assert BOARD_RUN.parent.is_relative_to(S.BOARD)
    BOARD_RUN.mkdir()
    R.RUN, R.OUTPUT, R.TASK, R.KEYS = BOARD_RUN, BOARD_RUN / "outputs/real_first", NEXT, task["keys"]
    R.write = put
    entry = BOARD_RUN / "entry.py"
    with entry.open("x") as output:
        output.write(R.exact_entry(plan_pin))
    policy = BOARD_RUN / "policy.json"
    put(policy, R.make_registry())
    config = BOARD_RUN / "config.control-plan.json"
    prepared_refs = [S.pin(FROZEN / "READY.json"), S.pin(FROZEN / "PROJECTION_SCOPE.json"),
                     task["scope"], plan_pin, ready["sample_plan"], ready["targets"]]
    put(config, R.configure(prepared_refs))
    original = R.TEMPLATE / "policy.json"
    native = {}
    for label, allow, expected in (("51_policy_old", original, 2), ("51_policy_exact", policy, 0)):
        code, log, receipt = R.native_phase(label, R.command(config, allow, "plan"), timeout=45)
        assert code == expected, S.read(log)
        native[label] = dict(exit=S.pin(receipt), log=S.pin(log), body=S.read(log))
    assert native["51_policy_old"]["body"]["status"] == "REJECTED"
    permitted = native["51_policy_exact"]["body"]
    assert permitted["dry_run"] and len(permitted["tasks"]) == 1 and permitted["tasks"][0]["id"] == NEXT
    assert not (BOARD_RUN / "state").exists() and not R.OUTPUT.exists()
    lock = predecessors()
    put(HERE / "REGISTRATION.json", dict(
        at=R.now(), scope=NEXT, expected_B_samples=72, expected_structural_keys=task["keys"], status="CONTROL_PLAN_ONLY",
        frozen_candidate=task, input_admission=input_proof, evidence_refs=prepared_refs, prepared_cache_refs=plan["parts"],
        board_root=str(BOARD_RUN), entry=S.pin(entry), policy=S.pin(policy), provisional_config=S.pin(config),
        dry_runs=native, prior_formal=sources["formally_accepted_predecessor"], source_index=sources,
        upstream_B_registry=dict(frozen_sample_spec=ready["sample_plan"], producer_result=None,
                                 native_projection=None, independent_expected=None, original_comparison_receipt=None),
        predecessors=lock, scheduler_state_created=False, market_projection_run=False,
        production_started=False, B_started=False, waiting_or_lock_claimed=False,
        original_programs=[S.pin(S.FROZEN / name) for name in (
            "oracle_job.py", "build_ordinary_production_v1.py", "recover_ordinary_v1.py")]
        + [S.pin(R.SCHEDULER), S.pin(R.SCHEDULER.with_name("contracts.py")),
           S.pin(HERE.parent / "wave3/run50.py"), S.pin(HERE.parent / "wave3/recover50.py")]))
    print(json.dumps(S.pin(HERE / "REGISTRATION.json"), ensure_ascii=False))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("stage", "observe"))
    if cli.parse_args().action == "stage":
        stage()
    else:
        print(json.dumps(predecessors(), ensure_ascii=False))


if __name__ == "__main__":
    main()
