"""Prove actual Cross, repaired production daily/monthly and TECH265 priority release."""
from datetime import datetime
import json
from pathlib import Path
import sys

ISSUER = "REF_REDACTED"
TECH_SCOPE = "tech265.44.2012.195372"
PATH = Path(__file__).resolve()
FISCAL = PATH.parents[2]
LANES = FISCAL.parent
TECH = LANES / ("technical/history_throughput_reuse/verified_prefix_replay_candidate/"
               "resumable_sidecar_v1_candidate/195372_2012_original_witness_candidate")
PRIOR = TECH / "after_actual_repaired_day_month_readback_recovered_candidate"
PROOF = PRIOR / "predecessor.py"
ENTRY = PRIOR / "controller.py"
PREDECESSOR_SHA = "59c9ca97052e29b04002814cd4150e330766025cde0b354cae9dbc557eaf1338"
ENTRY_SHA = "7780abdbd8e880628260537742a5eff11ab48062e9a93a040409307cee032933"
TECH_NATIVE_SHA = "efa39f35e8147508981b2d9c1c87ebee91417b65684c1e0e0e98b04be16dbe06"
PINNED = (PROOF, ENTRY, TECH / "future.py")
FISCAL_ROOT = FISCAL / "wave27_next_frozen_candidate/adoption_candidate"
FISCAL_PINS = (FISCAL_ROOT / "FINAL_READBACK.json", FISCAL_ROOT / "FORMAL_ACCEPTANCE.json")


def time_of(label):
    stamp = datetime.fromisoformat(label)
    if stamp.utcoffset() is None:
        raise ValueError("WAVE28_PREDECESSOR_TIMEZONE_REQUIRED")
    return stamp


def ordered(M, *labels):
    values = list(map(time_of, labels))
    M.need(values == sorted(values), "WAVE28_PREDECESSOR_REAL_CLOCK_ORDER_DRIFT")


def zero(rc):
    return type(rc) is int and rc == 0


def tech_terminal(M, chain, tech=TECH):
    scope = TECH_SCOPE
    attempt = tech / "attempt-001"
    board, owner = attempt / "controller_launch", attempt / "2012-195372"
    final = board / "FINAL_READBACK.json"
    if not final.is_file():
        wait_path = board / "WAIT.json"
        if wait_path.is_file():
            wait = M.P.read(wait_path)
            M.need(wait["source"] == "ACTUAL_PARENT_WAIT" and wait["scope"] == scope
                   and zero(wait["native_exit"]), "WAVE28_PRIORITY_TECH195372_NATIVE_FAILED_PRESERVE")
        raise M.readiness.Waiting("WAIT_PRIORITY_TECH195372_ORIGINAL_A_B_AND_SAME_INODE_RELEASE")
    pin, exact = M.P.pin, M.P.exact
    final_ref = pin(final)
    terminal = exact(final, final_ref)
    slot = exact(attempt / "SLOT.json", terminal["slot"])
    wait = exact(board / "WAIT.json", terminal["actual_195372_parent"])
    launch = exact(board / "LAUNCH.json", wait["launch"])
    result = exact(board / "RESULT.json", terminal["native_result"])
    release = exact(board / "SAME_INODE_RELEASE.json", terminal["same_inode_release"])
    lease = chain["shared_inode"]
    signed = slot["predecessor"]
    M.need(terminal["status"] == "ACTUAL_195372_PARENT_AND_ORIGINAL_AB_SAME_INODE_CLOSED"
           and terminal["scope"] == slot["scope"] == launch["scope"] == wait["scope"] == result["scope"] == scope
           and slot["issuer"] == ISSUER and slot["attempt"] == attempt.name
           and slot["entry"] == pin(ENTRY) and slot["predecessor_verifier"] == pin(PROOF)
           and slot["native_lane"] == pin(TECH / "future.py")
           and all(signed[key] == chain[key] for key in ("shared_inode", "wave27", "cross016_024", "repaired_day_controller_adoption"))
           and slot["formal_credit"] == terminal["formal_credit"] == result["formal_credit"] == 0
           and all(zero(value) for value in (terminal["actual_parent_exit"], wait["native_exit"]))
           and launch["pid"] == wait["pid"] and type(wait["pid"]) is int and wait["pid"] > 1
           and type(launch["dispatcher_pid"]) is int and launch["dispatcher_pid"] > 1
           and launch["dispatcher_pid"] != wait["pid"]
           and launch["source"] == "ACTUAL_CHILD_LAUNCH" and wait["source"] == "ACTUAL_PARENT_WAIT"
           and launch["slot"] == terminal["slot"] == result["slot"]
           and launch["inherited_lease"] == result["lease"] == lease
           and launch["cwd"] == str(M.P.ROOT) and wait["stdout"] == pin(board / "native.stdout")
           and wait["stderr"] == pin(board / "native.stderr")
           and json.loads((board / "native.stdout").read_bytes()) == result
           and result["status"] == "ORIGINAL_195372_A_AND_B_COMPLETED",
           "WAVE28_EXACT_ORIGINAL_TECH195372_PRIORITY_TERMINAL_REQUIRED")
    argv = launch["argv"]
    M.need(argv[:-1] == [str(M.runtime()["A"].PYTHON), "-I", "-B", "-u", str(ENTRY), "native-child",
                         "--slot-sha256", terminal["slot"]["sha256"], "--lease-fd"]
           and argv[-1].isdigit() and int(argv[-1]) >= 3, "WAVE28_TECH195372_NATIVE_ARGV_DRIFT")
    M.need(release["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
           and release["acquired"] is release["closed"] is True
           and {key: release[key] for key in lease} == lease
           and release["parent_actual_wait"] == terminal["actual_195372_parent"]
           and release["pair_result"] == terminal["native_result"], "WAVE28_TECH195372_REAL_SAME_INODE_RELEASE_REQUIRED")
    ordered(M, chain["minimum_new_slot_start"], slot["start_at"], launch["at"], wait["at"],
            release["acquired_at"], release["closed_at"])
    M.need(time_of(launch["at"]) < time_of(slot["end_at"]), "WAVE28_TECH195372_STARTED_OUTSIDE_ORDER")
    lane = exact(owner / "LANE_RESULT.json", result["lane_result"])
    actual = terminal["native_original_AB"]
    M.need(lane["actual"] == actual and len(actual) == 2
           and lane["status"] == "ACTUAL_ORIGINAL_A_AND_B_PASSED"
           and (lane["keys"], lane["frozen_numeric_samples"]) == (79000, 0)
           and (terminal["native_scope_keys"], terminal["new_keys"], terminal["original_numeric_samples"]) == (79000, 2528, 0),
           "WAVE28_WRONG_TECH195372_NATIVE_OUTPUT_COUNTS")
    aliases = {name: sys.modules.get(name) for name in ("preflight",)}
    try:
        native = M.load_source("_wave28_pinned_original_technical_195372", TECH / "future.py", TECH_NATIVE_SHA)
    finally:
        for name, module in aliases.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module
    contract, plan = native.expected_contract("2012")
    native.check_state(plan, complete=True)
    checked = [native.validate_wait(owner, role, phase, plan, expected_parent=wait["pid"])
               for role, phase in (("compute", "A-001"), ("check", "B-001"))]
    acceleration = exact(owner / "SIDECAR_READBACK_A.json", terminal["sidecar_A_readback"])
    M.need(checked == actual and slot["binding"] == contract
           and acceleration["authority"] == contract["sidecar_authority"] and acceleration["formal_credit"] == 0,
           "WAVE28_TECH195372_INDEPENDENT_NATIVE_AB_OR_COLD_RECOVERY_DRIFT")
    return {"terminal": final_ref, "native_wait": terminal["actual_195372_parent"], "release": terminal["same_inode_release"],
            "original_A_B": actual, "closed_at": release["closed_at"], "keys": 79000, "priority_satisfied": True}


def ready(M, state, resources):
    reader = M.load_source("_wave28_exact_day_and_cross_recovery", PROOF, PREDECESSOR_SHA)
    try:
        chain = reader.predecessor()
    except reader.Pending as issue:
        raise M.readiness.Waiting(str(issue)) from issue
    ref = state["previous_actual_formal"]
    prior = M.P.exact(FISCAL_PINS[0], ref)
    official = M.P.exact(FISCAL_PINS[1], prior["formal_receipt"])
    cross, daily, lock = chain["cross016_024"], chain["repaired_day_controller_adoption"], chain["shared_inode"]
    M.need(resources["lock_acquisition_attempted"] is False and resources["shared_lock"] == lock
           and chain["wave27"]["formal"] == ref and chain["current_books"] == state["formal_books"]
           and prior["same_inode_release"] == chain["wave27"]["same_inode_release"]
           and (official["official_months"], official["official_keys"]) == M.BASELINE
           and M.P.pin(ENTRY)["sha256"] == ENTRY_SHA, "WAVE28_EXACT_FISCAL130_CROSS_DAY_AND_INODE_REQUIRED")
    tech = tech_terminal(M, chain)
    if resources["open_descriptor_pids"]:
        raise M.readiness.Waiting("WAIT_WAVE28_PRODUCTION_INODE_UNUSED")
    caps = M.bound(M.bound(state["approved_source_anchor"])["frozen_anchor"])["caps"]
    if resources["available_memory_bytes"] < caps["rss_bytes"] or resources["available_disk_bytes"] < caps["disk_reserve_bytes"] + caps["output_bytes"]:
        raise M.readiness.Waiting("WAIT_WAVE28_ORIGINAL_RESOURCE_FLOOR")
    return {"fiscal130": {"final": ref, "official": prior["formal_receipt"],
                          "formal_native": official["actual_native_terminal"], "release": prior["same_inode_release"]},
            "cross26": cross, "daily_month": daily, "tech265": tech, "same_inode": lock,
            "cross_release_at": tech["closed_at"], "queue": state["queue"],
            "current_bookkeeping": {"books": state["formal_books"]}}
