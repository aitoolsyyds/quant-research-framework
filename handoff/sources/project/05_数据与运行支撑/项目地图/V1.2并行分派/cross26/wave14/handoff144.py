"""Check the exact Fiscal116 and Technical Wave19 handoff without opening the lease."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys

from prepare144 import board128, doc, need, pin, prior


FISCAL = prior.PARALLEL / "fiscal/wave20"
TECH = prior.PARALLEL / "technical/wave19_next_coverage"
FISCAL_SCOPE = "fiscal162.201906.201907"
TECH_IDS = [195587, 195971]
ORDER = [FISCAL_SCOPE, [f"price265_std5_v3_2010_03_{native}" for native in TECH_IDS]]
stamp, exact = board128.clock, board128.exact


def fiscal_shape(official):
    need(official["scope"] == FISCAL_SCOPE and official["periods"] == ["201906", "201907"]
         and (official["keys"], official["fixed_samples"]) == (778086, 5832)
         and (official["official_periods"], official["official_keys"]) == (116, 44623548),
         "FISCAL116_EXACT_SCOPE_OR_COVERAGE_REQUIRED")


def technology_ids(native, supplemental):
    need([row["native"] for row in native] == [row["native"] for row in supplemental] == TECH_IDS,
         "TECH_WAVE19_EXACT_TWO_ORIGINAL_AND_SUPPLEMENTAL_IDENTITIES_REQUIRED")


def issued_gate(runner):
    slot_ref = pin(TECH / "COORDINATOR_SLOT.json")
    slot = doc(slot_ref)
    arrival = doc(pin(TECH / "NATIVE_LAUNCH.json"))
    need(arrival["slot_sha256"] == slot_ref["sha256"]
         and arrival["argv"][-4:] == [str(TECH / "run.py"), "run", "--slot-sha256", slot_ref["sha256"]]
         and stamp(slot["start_at"]) <= stamp(arrival["at"]) < stamp(slot["end_at"])
         and slot["schema"] == "WAVE19_TECH265_COORDINATOR_SLOT_V1"
         and slot["decision"] == "RUN_FROZEN_195587_195971_AFTER_FISCAL201906_201907"
         and slot["issuer_chat"] == prior.COORDINATOR and slot["candidate_order"] == TECH_IDS,
         "TECH_WAVE19_ISSUED_SLOT_OR_NATIVE_LAUNCH_DRIFT")
    future = slot["future_compute"]
    need(future["launcher"] == runner and future["scope"] == "tech265.03.2010",
         "TECH_WAVE19_ISSUED_RUNNER_OR_SCOPE_DRIFT")
    need(future["prepare"] == pin(TECH / "prepare.py") and future["adapter"] == pin(TECH / "launch.py"),
         "TECH_WAVE19_ISSUED_PREPARE_OR_ADAPTER_DRIFT")
    staged = ref_identity(future["staging"], TECH / "NATIVE_STAGING.json")
    need(staged["candidates"] == future["candidates"]
         and [row["native"] for row in future["candidates"]] == TECH_IDS,
         "TECH_WAVE19_ISSUED_FROZEN_CANDIDATES_DRIFT")
    for row in future["candidates"]:
        ref_identity(row["manifest"], TECH / f"2010_03_{row['native']}" / "PREFLIGHT.json")
    expected_runtime = {str(TECH.parent / name) for name in
                        ("wave18_next_coverage/run.py", "wave7/run_wave7.py", "wave5/run_wave5.py")}
    need(set(slot["runtime"]) == expected_runtime, "TECH_WAVE19_ISSUED_RUNTIME_SET_DRIFT")
    for path, reference in slot["runtime"].items():
        need(reference == pin(Path(path)), "TECH_WAVE19_ISSUED_RUNTIME_HASH_DRIFT")
    fiscal = slot["fiscal"]
    fiscal_shape(fiscal)
    formal = ref_identity(fiscal["formal"], FISCAL / "adoption_candidate/FORMAL_ACCEPTANCE.json")
    terminal = ref_identity(fiscal["native_terminal"], FISCAL / "adoption_candidate/NATIVE_TERMINAL_READBACK.json")
    release = ref_identity(fiscal["release"], FISCAL / "production_candidate/controller_launch/SAME_INODE_RELEASE.json")
    need(formal["status"] == "PASS_FISCAL_201906_201907_OFFICIAL"
         and formal["scope"] == FISCAL_SCOPE and formal["official_months"] == 116
         and formal["official_keys"] == 44623548 and formal["at"] == fiscal["formal_at"]
         and formal["actual_native_terminal"] == fiscal["native_terminal"]
         and formal["formal_index"] == fiscal["formal_index"] == pin(Path(fiscal["formal_index"]["path"]))
         and terminal["parent_exit_code"] == 0 and terminal["release"] == fiscal["release"]
         and release["acquired"] and release["closed"]
         and fiscal["same_inode"] == {key: release[key] for key in ("path", "device", "inode")},
         "TECH_WAVE19_ISSUED_FISCAL116_PROOF_DRIFT")
    return {key: value for key, value in slot.items() if key not in ("start_at", "end_at")}


def read_gate():
    entry = TECH / "run.py"
    runner = pin(entry)
    if (TECH / "NATIVE_LAUNCH.json").is_file():
        # The issued slot records the pre-compute cohort. A later reporting refresh may
        # already count these two outputs and cannot reconstruct the earlier cohort.
        return issued_gate(runner)
    invoked = subprocess.run([sys.executable, "-B", str(entry), "preflight"], capture_output=True,
                             text=True, timeout=45, check=False)
    need(pin(entry) == runner, "TECH_WAVE19_ORIGINAL_RUNNER_DRIFT")
    detail = json.loads(invoked.stdout) if invoked.stdout else {"reason": invoked.stderr.strip()}
    if invoked.returncode == 75:
        raise prior.NotReady(detail["reason"])
    need(invoked.returncode == 0 and detail["status"] == "FISCAL_HANDOFF_VERIFIED_NO_COMPUTE"
         and detail["production_lock_opened"] is False and detail["slot_written"] is False,
         "TECH_WAVE19_ORIGINAL_PREFLIGHT_REJECTED: " + detail.get("reason", "unexpected native result"))
    binding = detail["binding"]
    fiscal_shape(binding["fiscal"])
    need(binding["candidate_order"] == TECH_IDS and binding["future_compute"]["launcher"] == runner
         and binding["issuer_chat"] == prior.COORDINATOR
         and binding["fiscal"]["formal"] == pin(FISCAL / "adoption_candidate/FORMAL_ACCEPTANCE.json"),
         "TECH_WAVE19_OR_FISCAL116_PIN_MISMATCH")
    return binding


def ref_identity(ref, path):
    need(ref == pin(path), "RECEIPT_PATH_OR_HASH_DRIFT: " + path.name)
    return doc(ref)


def original_wait(terminal, expected_path, live):
    row = ref_identity(terminal, expected_path)
    need(row["source"] == "OWN_SUBPROCESS_WAIT" and row["native_exit"] == 0 and row["reason"] is None
         and row["pid"] not in live["observed_open_pids"], "TECH_WAVE19_NATIVE_PHASE_FAILED_OR_STILL_OPEN")
    return row


def technique_terminal(binding, live):
    paths = [TECH / name for name in ("NATIVE_WAIT.json", "NATIVE_RESULT.json", "SUPPLEMENT_RESULT.json")]
    missing = [path.name for path in paths if not path.is_file()]
    if missing:
        raise prior.NotReady("WAITING_FOR_TECH_WAVE19: " + ", ".join(missing))
    wait_ref, native_ref, supplement_ref = map(pin, paths)
    wait, native, supplement = map(doc, (wait_ref, native_ref, supplement_ref))
    launch = ref_identity(wait["launch"], TECH / "NATIVE_LAUNCH.json")
    slot = ref_identity(native["slot"], TECH / "COORDINATOR_SLOT.json")
    technology_ids(native["completed"], supplement["checks"])
    need({k: v for k, v in slot.items() if k not in ("start_at", "end_at")} == binding
         and launch["slot_sha256"] == native["slot"]["sha256"]
         and launch["argv"][-4:] == [str(TECH / "run.py"), "run", "--slot-sha256", launch["slot_sha256"]]
         and launch["pid"] == wait["pid"] and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0
         and native["status"] == "PASS_NATIVE_STRUCTURE_AND_ORIGINAL_CHECKS" and native["scope"] == "tech265.03.2010"
         and native["fiscal"] == binding["fiscal"] and native["own_descriptor_closed"] is True
         and native["original_fixed_samples"] == native["formal_credit"] == 0
         and supplement["status"] == "PASS_BOTH_SUPPLEMENTS" and supplement["native_exit"] == 0
         and supplement["native_wait"] == wait_ref and supplement["native_result"] == native_ref
         and supplement["formal_credit_delta"] == 0 and wait["pid"] not in live["observed_open_pids"]
         and stamp(wait["at"]) <= stamp(supplement["at_started"]) <= stamp(supplement["at_finished"]),
         "TECH_WAVE19_ACTUAL_PARENT_SUPPLEMENT_OR_SLOT_DRIFT")
    journal = TECH / "TRIALS.jsonl"
    raw = journal.read_bytes()
    need(native["trial_journal"] == pin(journal) and sha256(raw).hexdigest() == native["trial_journal"]["sha256"],
         "TECH_WAVE19_BOUNDED_JOURNAL_DRIFT")
    rows = [json.loads(line) for line in raw.splitlines()]
    acquisitions = [row for row in rows if row["event"] == "LOCK_ACQUIRED"]
    need(len(acquisitions) == 1 and [row["event"] for row in rows[-2:]] ==
         ["ALL_NATIVE_READBACKS_CONFIRMED", "LOCK_CLOSING"], "TECH_WAVE19_ACTUAL_CLOSE_JOURNAL_REQUIRED")
    acquired = acquisitions[0]
    shared = {key: live[key] for key in ("path", "device", "inode")}
    need(acquired["predecessor"] == binding["fiscal"] and acquired["slot"] == native["slot"]
         and acquired["pid"] == wait["pid"] and wait["pid"] not in native["post_close_openers"]
         and shared == native["same_inode"] == binding["fiscal"]["same_inode"] == {k: acquired[k] for k in shared}
         and stamp(binding["fiscal"]["formal_at"]) <= stamp(slot["start_at"]) <= stamp(launch["at"])
         <= stamp(acquired["at"]) < stamp(slot["end_at"])
         and stamp(acquired["at"]) <= stamp(rows[-1]["at"]) <= stamp(wait["at"]),
         "TECH_WAVE19_SAME_INODE_CUSTODY_OR_ORDER_DRIFT")
    validated = []
    for job, supplement_check in zip(native["completed"], supplement["checks"], strict=True):
        identity = job["native"]
        owner = TECH / f"2010_03_{identity}"
        manifest = doc(pin(owner / "PREFLIGHT.json"))
        readback = ref_identity(job["readback"], owner / "READBACK.json")
        native_check_path = owner / "native" / f"{identity}_isolated_check/check.exit.json"
        original_wait(job["native_check_exit"], native_check_path, live)
        compute = [row for row in rows if row["event"] == "COMPUTE_COMPLETE" and row.get("native") == identity]
        need([row["published"] for row in compute] == [12, 12, 12, 12, 12, 3]
             and [row["opened_prepared"] for row in compute] == [12, 0, 0, 0, 0, 0]
             and len({row["task"] for row in compute}) == 6, "TECH_WAVE19_ACTUAL_SIX_PHASE_GRID_DRIFT")
        for row in compute:
            need(row["task"].startswith(f"{identity}_segment") and Path(row["task"]).name == row["task"],
                 "TECH_WAVE19_PHASE_OWNER_DRIFT")
            original_wait(row["exit"], owner / "native" / row["task"] / "compute.exit.json", live)
        record = readback["record"]
        need(record["native"] == manifest["native"] == identity and manifest["component_keys"] == record["keys"] == 79632
             and len(manifest["target_days"]) == 252 and record["samples"] == 0
             and readback["structure_differences"] == readback["numeric_differences"] == readback["formal_credit"] == 0,
             "TECH_WAVE19_NATIVE_READBACK_SCOPE_OR_B_DRIFT")
        ref_identity(record["ready"], owner / "runs" / str(identity) / "READY.json")
        exact(readback["source_frame"])
        arithmetic = owner / "independent_arithmetic"
        checked = ref_identity(supplement_check["summary"], arithmetic / "SUMMARY.json")
        need(supplement_check["exit"] == 0 and supplement_check["passed"] is True
             and checked["status"] == "PASS_INDEPENDENT_SUPPLEMENT" and checked["native"] == identity
             and checked["target_comparisons"] == 5292 and not checked["failures"]
             and checked["readback"] == job["readback"] and checked["formal_credit_delta"] == 0
             and checked["results"] == [pin(arithmetic / filename) for filename in
                                        ("VERIFICATION.json", "ROLLING_VERIFICATION.json")],
             "TECH_WAVE19_SUPPLEMENTAL_ARITHMETIC_DRIFT")
        validated.append({"native": identity, "compute": [row["exit"] for row in compute], "readback": job["readback"],
                          "original_B": job["native_check_exit"], "supplement": supplement_check["summary"]})
    return {"parent_wait": wait_ref, "native_result": native_ref, "supplement_result": supplement_ref,
            "same_inode": shared, "technology_closed_at": rows[-1]["at"], "supplement_at": supplement["at_finished"],
            "checks": validated}


def prerequisites(allow_self=False):
    binding = read_gate()
    live = prior.lock_state()
    technical = technique_terminal(binding, live)
    fiscal = binding["fiscal"]
    cross = doc(pin(FISCAL / "CROSS128_ACTUAL_RELEASE.json"))
    fiscal_launch = doc(pin(FISCAL / "production_candidate/controller_launch/LAUNCH.json"))
    order = doc(pin(FISCAL / "CONTROLLER_ORDER.json"))
    need(order["scope"] == FISCAL_SCOPE and order["shared_lock"] == technical["same_inode"]
         and stamp(cross["closed_at"]) <= stamp(fiscal_launch["at"]) <= stamp(fiscal["formal_at"]),
         "WAVE13_TO_FISCAL116_ACTUAL_SEQUENCE_DRIFT")
    if set(live["observed_open_pids"]) - ({os.getpid()} if allow_self else set()):
        raise prior.NotReady("WAITING_FOR_SHARED_PRODUCTION_DESCRIPTOR_CLOSE")
    return {"fiscal": fiscal, "technical": technical, "coordinator_start_after": technical["supplement_at"]}, live
