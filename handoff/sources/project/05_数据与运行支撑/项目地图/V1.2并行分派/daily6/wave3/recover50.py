"""Reuse settled oracle phases inside the producer's original board path boundary."""
import argparse
from pathlib import Path
import json
import sys
import time

sys.dont_write_bytecode = True
import run50 as R

S = R.S
EVIDENCE = R.HERE
FIRST = R.RUN
OWNED = S.BOARD / "V1.2全量验收/daily6_wave3_50_2023_run_002"
ORACLE_PHASES = ("projection", "expected")
REG = EVIDENCE / "BOARD_REGISTRATION.json"
write_wave = R.write
original_finished = R.finished_phase


def write_owned(path, body):
    if path.resolve().is_relative_to(EVIDENCE):
        return write_wave(path, body)
    R.require(OWNED.resolve() == OWNED and path.resolve().is_relative_to(OWNED),
              "EXACT_ISOLATED_BOARD_DESTINATION_REQUIRED")
    with path.open("x") as stream:
        json.dump(body, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def bind_owned_root():
    R.RUN = OWNED
    R.OUTPUT = OWNED / "outputs/real_first"
    R.write = write_owned


def original_oracle(phase):
    R.require(phase in ORACLE_PHASES, "UNKNOWN_ORIGINAL_ORACLE_PHASE")
    end = FIRST / "native" / f"{phase}.exit.json"
    launch = FIRST / "native" / f"{phase}.launch.json"
    report = S.read(end)
    origin = S.read(launch)
    R.require(report["native_exit"] == 0 and report["reason"] is None and report["native_wait"]
              and report["launch"] == S.pin(launch) and report["pid"] == origin["pid"]
              and origin["shared_lease_fd"] == S.read(FIRST / "HEAVY_ADMISSION.json")["descriptor"],
              "RETAINED_ORACLE_NATIVE_TERMINAL_DRIFT")
    S.verify_pins([report["launch"], report["log"]])
    return [S.pin(launch), S.pin(end)]


def stage():
    baseline = R.formal_readback()
    old_failure = FIRST / "native/producer_preflight.exit.json"
    refused = S.read(old_failure)
    R.require(refused["native_exit"] == 1 and "pin_path_or_budget" in Path(refused["log"]["path"]).read_text()
              and not (FIRST / "state").exists() and not (FIRST / "outputs/real_first").exists(),
              "FIRST_RUN_NOT_A_READ_ONLY_PATH_REJECTION")
    oracle = [reference for phase in ORACLE_PHASES for reference in original_oracle(phase)]
    S.verify_pins([refused["launch"], refused["log"], *oracle])
    old_expected = S.read(FIRST / "EXPECTED_READY.json")
    frozen = S.read(R.PREP / "READY.json")
    frozen_plan = frozen["first_bucket_plan"]
    reviewed = S.read(FIRST / "ORACLE_ROOT_ACCEPTANCE.json")
    R.require(reviewed["native"] == oracle and old_expected["plan"] == frozen_plan
              and old_expected["native_parent_review"] == S.pin(FIRST / "ORACLE_ROOT_ACCEPTANCE.json")
              and old_expected["values"] == S.read(reviewed["candidate"]["path"])["values"]
              and len(old_expected["values"]) == R.SAMPLES, "RETAINED_EXPECTATION_DRIFT")
    S.verify_pins([reviewed["candidate"], reviewed["projection"], old_expected["release"]])
    R.require(not OWNED.exists() and OWNED.parent.is_dir() and not OWNED.parent.is_symlink()
              and OWNED.parent.resolve().is_relative_to(S.BOARD), "NEW_ORIGINAL_BOARD_SCOPE_REQUIRED")
    bind_owned_root()
    OWNED.mkdir()
    for name in ("ORACLE_ROOT_ACCEPTANCE.json", "EXPECTED_READY.json"):
        with (OWNED / name).open("xb") as target:
            target.write((FIRST / name).read_bytes())
        R.require(S.pin(OWNED / name)["sha256"] == S.pin(FIRST / name)["sha256"], "RETAINED_CONTROL_COPY_DRIFT")
    with (OWNED / "entry.py").open("x") as entry:
        entry.write(R.exact_entry(frozen_plan))
    adoption = S.read(FIRST / "ADOPTION.json")
    adoption["independent_ready"] = S.pin(OWNED / "EXPECTED_READY.json")
    write_owned(OWNED / "ADOPTION.json", adoption)
    request = S.read(FIRST / "REQUEST.json")
    request.update(output=str(R.OUTPUT), adoption=S.pin(OWNED / "ADOPTION.json"),
                   independent_ready=adoption["independent_ready"])
    write_owned(OWNED / "REQUEST.json", request)
    release = S.read(FIRST / "RELEASE.json")
    rebound = [S.pin(OWNED / Path(r["path"]).name) if Path(r["path"]).parent == FIRST else r
               for r in release["pins"]]
    S.verify_pins(rebound)
    write_owned(OWNED / "RELEASE.json", release | {"pins": rebound})
    policy = OWNED / "policy.json"
    write_owned(policy, R.make_registry())
    config = OWNED / "config.json"
    runtime_refs = [S.pin(OWNED / n) for n in ("REQUEST.json", "EXPECTED_READY.json", "ADOPTION.json",
                    "ORACLE_ROOT_ACCEPTANCE.json", "RELEASE.json", "policy.json")] + [frozen_plan]
    write_owned(config, R.configure(runtime_refs))
    cmd = [R.PYTHON, "-B", str(OWNED / "entry.py"), "preflight"]
    rc, log, preflight = R.native_phase("producer_preflight", cmd, timeout=60)
    R.require(rc == 0 and log.read_text().strip() == "ORIGINAL_REAL_REQUEST_METADATA_BOUND_NO_FORMULA",
              "ORIGINAL_BOARD_PRODUCER_PREFLIGHT_FAILED")
    rc, log, denied = R.native_phase("unchanged_old_policy", R.command(config, R.TEMPLATE / "policy.json", "plan"),
                                     timeout=60)
    R.require(rc == 2 and S.read(log)["status"] == "REJECTED", "EXPECTED_OLD_POLICY_DENIAL")
    rc, log, plan = R.native_phase("production_plan", R.command(config, policy, "plan"), timeout=60)
    R.require(rc == 0 and S.read(log)["dry_run"] and S.read(log)["tasks"][0]["id"] == R.TASK
              and not (OWNED / "state").exists() and not R.OUTPUT.exists(), "ORIGINAL_BOARD_DRY_RUN_FAILED")
    write_wave(REG, dict(at=R.now(), scope=R.TASK, baseline=baseline, board_runtime=str(OWNED),
               produced_policy=S.pin(policy), original_board_plan=S.pin(log), original_board_plan_exit=S.pin(plan),
               original_board_producer_preflight=S.pin(preflight), original_board_old_policy_denial=S.pin(denied),
               old_path_refusal=rownative(old_failure), retained_oracle=oracle,
               retained_projection=reviewed["projection"], retained_expected=reviewed["candidate"],
               source_registration=S.pin(R.REGISTRATION), new_config=S.pin(config), runtime_refs=runtime_refs,
               prepared_parts=S.read(R.REGISTRATION)["prepared_part_refs"],
               original_path_validation_changed=False, historical_path_written=False,
               process_launcher=S.pin(Path(__file__)), scope_operator=S.pin(Path(R.__file__))))
    R.event("EXACT_BOARD_REGISTRATION_PASSED", task=R.TASK, board=S.pin(REG), retained_native_oracles=2)
    print(json.dumps(S.pin(REG), ensure_ascii=False))


def rownative(path):
    data = S.read(path)
    return dict(exit=S.pin(path), log=data["log"], reason="Original support.consume path must be inside BOARD")


def execute():
    original = S.read(REG)
    R.require(original["board_runtime"] == str(OWNED), "BOARD_REGISTRATION_PATH_CHANGED")
    for ref in (original["runtime_refs"] + original["prepared_parts"] + [
            original["process_launcher"], original["scope_operator"], original["produced_policy"],
            original["original_board_plan"], original["original_board_plan_exit"],
            original["original_board_producer_preflight"]]):
        S.match(ref)
    for phase in ORACLE_PHASES:
        original_oracle(phase)
    bind_owned_root()
    deadline = time.monotonic() + 1200
    while time.monotonic() < deadline:
        state = R.gate()
        if not state["ready"]:
            time.sleep(20)
            continue
        with R.LOCK.open("rb") as lease:
            try:
                lock_id = R.same_lock(lease.fileno())
            except BlockingIOError:
                time.sleep(20)
                continue
            R.require(R.gate()["ready"], "BOARD_RETRY_QUEUE_PRIORITY_CHANGED")
            R.require(not (OWNED / "state").exists() and not R.OUTPUT.exists(), "BOARD_ATTEMPT_ALREADY_STARTED")
            baseline = R.formal_readback()
            admission = OWNED / "HEAVY_ADMISSION.json"
            write_owned(admission, dict(at=R.now(), task=R.TASK, pid=R.os.getpid(), predecessor=state,
                        registry=S.pin(REG), retained_oracle=original["retained_oracle"], formal=baseline, **lock_id))
            R.event("SHARED_HEAVY_REACQUIRED_FOR_BOARD_SCOPE", scope=R.TASK, receipt=S.pin(admission))
            config, policy = OWNED / "config.json", OWNED / "policy.json"
            rc, _, terminal = R.native_phase("scheduler", R.command(config, policy, "run"),
                                             lease=lease.fileno())
            R.require(rc == 0, "ORIGINAL_BOARD_SCHEDULER_NONZERO")
            R.finished_phase = original_oracle
            report = R.verified_result(config, terminal, admission)
            write_wave(EVIDENCE / "RESULT.json", report | {
                "document": S.pin(REG), "original_path_refusal": original["old_path_refusal"],
                "oracle_recomputed": False, "same_predecessor_order": True})
            R.event("NATIVE_COMPUTE_AND_FIXED_COMPARISON_PASSED", result=S.pin(EVIDENCE / "RESULT.json"))
            print(json.dumps(S.pin(EVIDENCE / "RESULT.json"), ensure_ascii=False))
            return 0
    return 75


def main():
    R.require(__debug__, "PRODUCTION_CONTRACT_REQUIRES_ASSERTIONS")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("stage", "run"))
    action = parser.parse_args().action
    if action == "stage":
        stage()
        return 0
    with (EVIDENCE / "queue-owner.lock").open("a+b") as guard:
        R.fcntl.flock(guard, R.fcntl.LOCK_EX | R.fcntl.LOCK_NB)
        return execute()


if __name__ == "__main__":
    raise SystemExit(main())
