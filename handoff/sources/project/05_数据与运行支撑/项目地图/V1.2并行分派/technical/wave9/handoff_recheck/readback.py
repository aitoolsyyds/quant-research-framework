"""Read actual predecessor outcomes and publish a handoff readiness receipt."""
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prepare as p

OUT = Path(__file__).resolve().parent


def cross_terminal():
    path = p.CROSS/"NATIVE_RESULT.json"
    doc = p.prior.read(path)
    assert doc["task"] == p.CROSS_TASK
    assert (doc["status"],doc["checked_keys"],doc["fixed_state_samples"]) == (
        "BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATES_PASSED",15808,21)
    result = {}
    for phase in ("compute","check"):
        ref = doc[f"{phase}_exit"]
        row = p.reference.checked(ref)
        assert row["native_exit"] == 0 and row["reason"] is None and row["source"] == "OWN_SUBPROCESS_WAIT"
        assert p.prior.process_identity(row["pid"]) != tuple(row["identity"])
        result[phase] = dict(pid=row["pid"],exit_code=row["native_exit"],exit_receipt=ref)
    lock = p.reference.checked(doc["acquisition"])
    released = p.reference.checked(doc["leaving"])
    assert lock["pid"] == released["pid"] and p.prior.process_identity(lock["pid"]) != tuple(lock["identity"])
    assert (lock["device"],lock["inode"]) == (released["device"],released["inode"]) == (16777232,103179891)
    comparison = p.reference.checked(doc["comparison"])
    assert comparison["independent_samples"] == 21 and comparison["differences"] == 0
    return dict(terminal=p.prior.pin(path),native=result,release=doc["leaving"],released=True)


def native_pass(ref):
    body = p.reference.checked(ref)
    assert body["native_exit"] == body["supervisor_exit"] == 0 and body["reason"] is None
    return ref


def accepted_pair():
    month_path = p.PARALLEL/"monthly/moderator_33_2013/FORMAL_ACCEPTANCE.json"
    month = p.prior.read(month_path)
    assert month["status"] == "PASS_MONTH61_33_2013_OFFICIAL" and month["repeat_added"] == 0
    assert month["event"]["slots"] == ["month61.33.2013"]
    evidence = month["event"]["evidence"]
    assert (evidence["formal_keys"],evidence["independent_samples"]) == (31598,1464)
    m_exits = {phase:native_pass(evidence["native"][phase]["exit"]) for phase in ("compute","check")}

    day_path = p.PARALLEL/"daily6/moderator_52_acceptance/FORMAL_ACCEPTANCE_52_2023.json"
    day = p.prior.read(day_path)
    assert day["status"] == "PASS_DAILY6_52_2023_OFFICIAL" and day["repeat_added"] == 0
    event = day["event"]
    assert (event["slots"],event["keys"],event["samples"]) == (["other39-daily6.52.2023"],71598,72)
    candidate = p.reference.checked(event["evidence"])
    assert (candidate["task_id"],candidate["keys"],candidate["samples"]) == (event["task_id"],71598,72)
    return dict(monthly=dict(receipt=p.prior.pin(month_path),keys=31598,prespecified=1464,native=m_exits),
                daily=dict(receipt=p.prior.pin(day_path),keys=71598,prespecified=72,candidate=event["evidence"]))


def fiscal_state():
    home = p.PARALLEL/"fiscal/wave12"
    owner = home/"run-001"
    admission = p.prior.read(owner/"admission.json")
    plan = p.prior.read(home/"RESULT.json")
    assert plan["scope"] == "fiscal162.201802.201803"
    lock = p.reference.lock_state()
    assert (lock["device"],lock["inode"]) == (admission["lock_device"],admission["lock_inode"])
    native = {}
    for phase in ("compute","check"):
        identity = owner/f"{phase}.identity.json"
        terminal = owner/f"{phase}.exit.json"
        if identity.is_file():
            observed = p.prior.read(identity)
            pid = observed["pid"]
            active = p.prior.process_identity(pid) == (observed["pgid"],observed["start_identity"])
            if active:
                assert pid in lock["openers"] and observed["ppid"] in lock["openers"]
            native[phase] = dict(pid=pid, identity=p.prior.pin(identity), active=active,
                                 supervisor_pid=observed["ppid"], exit=p.prior.pin(terminal) if terminal.is_file() else None)
    return dict(scope=plan["scope"],admission=p.prior.pin(owner/"admission.json"),lock=lock,native=native)


def readback():
    frozen = p.prior.read(OUT/"FROZEN_READBACK.json")
    assert frozen["status"] == "READ_ONLY_PREFLIGHT_REPLAYED" and frozen["keys"] == 79632
    assert frozen["stage"] == p.prior.pin(p.RESULT) and len(frozen["audited_data_body_paths"]) == 14
    stage = p.prior.read(p.RESULT)
    verify = p.old_outputs()
    assert stage["native"] == 192707 and stage["original_numeric_samples"] == 0
    assert verify["reusable_2010_blocks"] == 0 and not p.SLOT.exists()
    assert not any((p.RUN/name).exists() for name in ("native","runs","READBACK.json"))
    assert not (p.WORK/"TRIALS.jsonl").exists()
    arithmetic = p.prior.read(OUT/"ARITHMETIC_SELFTEST.json")
    assert arithmetic["status"] == "PASS_SYNTHETIC" and arithmetic["synthetic_comparisons"] == 5292
    assert len(arithmetic["anomaly_probes"]) == 7 and arithmetic["candidate_real_comparisons"] == 0

    paths = [OUT/n for n in ("FROZEN_READBACK.json","FROZEN_READBACK.stderr","ARITHMETIC_SELFTEST.json",
                            "ARITHMETIC_SELFTEST.stderr","arithmetic_diagnostics.py","readback.py")]
    evidence = dict(status="PASS_READ_ONLY_RECHECK_AWAITING_COORDINATOR_SLOT", at=p.wave.now(), native=p.NATIVE,
                    scope_id=p.prior.SCOPE_ID, original_wave9=p.prior.pin(p.RESULT),
                    eligibility_keys=79632, original_prespecified_samples=0, reusable_outputs=verify,
                    fresh_frozen_readback=p.prior.pin(OUT/"FROZEN_READBACK.json"),
                    cross=cross_terminal(), earlier_formal_pair=accepted_pair(), fiscal=fiscal_state(),
                    coordinator_slot_exists=False, production_started=False, actual_wave9_lock_attempts=0,
                    new_real_keys=0, new_formal_keys=0, shared_ledgers_written=False, api_used=False,
                    arithmetic=dict(synthetic=5292,real=0,fault_probes=7,expected_future=5292,
                        sequence=[
                            p.argv("handoff_recheck/arithmetic_diagnostics.py","verify-sealed-source"),
                            stage["commands"]["future_independent_arithmetic"]],
                        disposition_on_source_issues="Record affected dependency dates and statuses. Keep all structurally valid outputs. Leave affected numerical comparisons unaccepted for moderator review."),
                    next_step=dict(state="WAIT_FISCAL_REAL_TERMINAL_AND_RELEASE_THEN_COORDINATOR_SLOT",
                        command=stage["commands"]["future_only"],expected_slot=str(p.SLOT),
                        prerequisites=["Actual clean fiscal compute and independent check exits and lease release",
                                       "Any other recorded reservation ahead of this security in the controller slot", 
                                       "Hash-matched current slot for the exact Wave 9 owner and plan"]),
                    executed=list(sys.orig_argv),
                    prior_commands_exit_codes=dict(frozen_readback=0,arithmetic_selftest=0),
                    artifacts=[p.prior.pin(path) for path in paths])
    dest = OUT/"RESULT.json"
    p.prior.write(dest,evidence)
    return dict(receipt=p.prior.pin(dest),fiscal_native=evidence["fiscal"]["native"],
                observed_lock_pids=evidence["fiscal"]["lock"]["openers"])


if __name__ == "__main__":
    print(json.dumps(readback(),ensure_ascii=False))
