"""Read exact native terminal, release and official-export receipts in queue order."""

from datetime import datetime
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

import wave20_run as previous


A, R = previous.A, previous.R
HOME = Path(__file__).resolve().parent
LANES = HOME.parents[2]
CROSS = LANES / "cross26/wave14"
MONTH = LANES / "monthly/wave31"
PAIR_FORMAL = MONTH / "accepted_native_pair/FORMAL_POST.json"
TECH = LANES / "technical/wave19_next_coverage"
REFS = HOME / "HANDOFF_REFS.json"
FISCAL = previous.WAVE / "adoption_candidate/FORMAL_ACCEPTANCE.json"
CROSS_SCOPE = "cross26.00.2016.segment.144_152"
DAILY_SCOPE, MONTH_SCOPE = "other39-daily6.62.2023", "month61.33.2017"
SCOPES = {"daily": (DAILY_SCOPE, 67032, 72), "month": (MONTH_SCOPE, 23973, 1464)}
CHAIN = [previous.SCOPE, ["price265_std5_v3_2010_03_195587", "price265_std5_v3_2010_03_195971"],
         CROSS_SCOPE, [DAILY_SCOPE, MONTH_SCOPE], "fiscal162.201908.201909"]


def need(condition, reason):
    if not condition:
        raise ValueError(reason)


def clock(value):
    stamp = datetime.fromisoformat(value)
    need(stamp.utcoffset() is not None, "AWARE_NATIVE_CLOCK_REQUIRED")
    return stamp


def bounded(ref, *, path=None, within=(), names=()):
    location = Path(ref["path"])
    need(location.is_absolute() and location.resolve() == location and (
        location == path if path is not None else
        any(location.is_relative_to(root) for root in within) and location.name in names
    ), "EXACT_HANDOFF_RECEIPT_PATH_REQUIRED")
    need(A.pin(location) == ref, "HANDOFF_RECEIPT_PIN_DRIFT")
    return A.read(location)


def release(ref, roots, allowed_names, shared, wait_ref, result_ref, wait_time, pair=False):
    row = bounded(ref, within=roots, names=allowed_names)
    wait_field = "parent_actual_wait" if pair else "native_parent_wait"
    result_field = "pair_result" if pair else "verification"
    need(row[wait_field] == wait_ref and row[result_field] == result_ref
         and row["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE"
         and row["acquired"] is row["closed"] is True
         and {key: row[key] for key in shared} == shared
         and clock(wait_time) <= clock(row["acquired_at"]) <= clock(row["closed_at"]),
         "EXACT_SAME_INODE_RELEASE_REQUIRED")
    return row


def cross_terminal(ref, live):
    shared = live["shared_lock"]
    cross_gate_source = MONTH / "pair_controller_candidate/handoff.py"
    spec = spec_from_file_location("_wave31_cross_readback_gate", cross_gate_source)
    gate = module_from_spec(spec)
    spec.loader.exec_module(gate)
    observed = gate.cross_gate(shared, A.pin(FISCAL))
    need(observed["same_inode_release"] == ref and observed["scope"] == CROSS_SCOPE,
         "EXACT_CROSS144_RELEASE_REFERENCE_REQUIRED")
    wait = bounded(observed["parent_actual_wait"], path=CROSS / "continuation_wait/WAIT.json")
    need(wait["pid"] not in live["open_descriptor_pids"], "CROSS144_PARENT_STILL_OWNS_PRODUCTION_LEASE")
    launch = bounded(wait["launch"], path=CROSS / "continuation_wait/LAUNCH.json")
    slot = bounded(launch["slot"], path=CROSS / "COORDINATOR_SLOT.json")
    tech_slot = bounded(A.pin(TECH / "COORDINATOR_SLOT.json"), path=TECH / "COORDINATOR_SLOT.json")
    # Re-read the original Cross14 verification of all Wave19 phases and supplements.
    sys.path.insert(0, str(CROSS))
    try:
        import handoff144
    finally:
        sys.path.remove(str(CROSS))
    need(Path(handoff144.__file__).resolve() == CROSS / "handoff144.py", "EXACT_CROSS14_TECH_VALIDATOR_REQUIRED")
    binding = {key: value for key, value in tech_slot.items() if key not in {"start_at", "end_at"}}
    tech = handoff144.technique_terminal(binding, {**shared, "observed_open_pids": live["open_descriptor_pids"]})
    need(slot["prerequisites"]["technical"] == tech and slot["prerequisites"]["fiscal"] == binding["fiscal"]
         and binding["fiscal"]["formal"] == A.pin(FISCAL),
         "TECH_WAVE19_CROSS144_SEQUENCE_REQUIRED")
    return dict(technical=tech, cross_result=observed["native_result"], cross_parent_wait=observed["parent_actual_wait"],
                cross_exclusive_release=ref, cross_release_at=observed["cross_closed_at"])


def pair_terminal(refs, shared, cross_closed):
    wait_ref, result_ref = refs["pair_wait"], refs["pair_result"]
    wait = bounded(wait_ref, within=(MONTH,), names=("WAIT.json",))
    pair = bounded(result_ref, path=Path(wait_ref["path"]).with_name("RESULT.json"))
    root = Path(wait_ref["path"]).parent
    started = bounded(wait["launch"], path=root / "LAUNCH.json")
    controller_paths = [Path(arg) for arg in started["argv"] if str(arg).endswith(".py")]
    need(any(path.resolve() == path and path.is_relative_to(MONTH) for path in controller_paths),
         "EXACT_WAVE31_CONTROLLER_REQUIRED")
    acquired = bounded(pair["acquisition"], within=(MONTH,), names=("LOCK_ACQUIRED.json",))
    need(wait["source"] == "ACTUAL_PARENT_WAIT" and type(wait["native_exit"]) is int and wait["native_exit"] == 0
         and wait["controller_result"] == result_ref and wait["pid"] == started["pid"] == acquired["pid"]
         and pair["status"] == "PASS_PAIR" and pair["production"] is True and not pair["problems"]
         and pair["shared_fd_closed"] is True and pair["explicit_unlock"] is False and pair["formal_write"] is False
         and pair["drain"]["all_other_openers_gone"] is True and not pair["drain"]["other_openers"]
         and acquired["lock"] == shared["path"] and
             {key: acquired[key] for key in ("device", "inode")} == {key: shared[key] for key in ("device", "inode")}
         and set(pair["waits"]) == set(pair["business"]) == set(SCOPES)
         and clock(cross_closed) <= clock(acquired["at"]) <= clock(pair["drain"]["at"]) <= clock(wait["at"]),
         "WAVE31_EXACT_PARENT_CLOSURE_AND_CROSS_SEQUENCE_REQUIRED")
    for role, (scope, keys, samples) in SCOPES.items():
        actual = bounded(A.pin(root / f"{role}.exit.json"), path=root / f"{role}.exit.json")
        entered = A.read(A.checked(actual["launch"]))
        business = pair["business"][role]
        receipt = A.read(A.checked(business["receipt"]))
        need(actual == pair["waits"][role] and actual["source"] == "OWN_SUBPROCESS_WAIT"
             and type(actual["native_exit"]) is int and actual["native_exit"] == 0 and not actual["interruption"]
             and entered["pid"] == actual["pid"] and entered["parent"] == wait["pid"]
             and entered["inherited_fd"] == acquired["fd"]
             and clock(acquired["at"]) <= clock(actual["at"]) <= clock(pair["drain"]["at"])
             and receipt["task_id"] == scope and receipt["status"] == "passed" and receipt["complete"]
             and receipt["comparison"]["passed"] and business["coverage"] == {
                 "structure": dict(mode="full", checked=keys, expected=keys, differences=0),
                 "numeric": dict(mode="prespecified_sample", checked=samples, expected=samples, differences=0)},
             "WAVE31_EXACT_DAILY_MONTHLY_SCOPE_AND_A_B_REQUIRED")
        for phase, reference in zip(("compute", "check"), business["exits"], strict=True):
            phase_wait = A.read(A.checked(reference))
            need(phase_wait["phase"] == phase and phase_wait["native_exit"] == phase_wait["supervisor_exit"] == 0
                 and phase_wait["reason"] is None and not phase_wait["reconciled_orphan"],
                 "WAVE31_ORIGINAL_ACTUAL_A_B_REQUIRED")
    released = release(refs["pair_release"], (MONTH,), ("SAME_INODE_RELEASE.json",), shared,
                       wait_ref, result_ref, wait["at"], pair=True)
    formal = bounded(refs["pair_formal"], path=PAIR_FORMAL)
    events = formal["events"]
    need(formal["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and formal["pair"] == result_ref
         and formal["repeat_added"] == 0 and [(e["event"], e["slots"]) for e in events] == [
             ("MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", [MONTH_SCOPE]),
             ("OTHER39_DAILY6_REAL_BUCKETYEAR_ACCEPTED_V1", [DAILY_SCOPE])]
         and all(clock(released["closed_at"]) <= clock(event["at"]) for event in events),
         "EXACT_WAVE31_OFFICIAL_PAIR_EXPORT_REQUIRED")
    month, daily = events[0]["evidence"], A.read(A.checked(events[1]["evidence"]))
    need(month["receipt"] == pair["business"]["month"]["receipt"] and month["scope"] == MONTH_SCOPE
         and month["formal_keys"] == SCOPES["month"][1] and month["independent_samples"] == SCOPES["month"][2]
         and daily["receipt"] == pair["business"]["daily"]["receipt"] and daily["task_id"] == DAILY_SCOPE
         and (daily["keys"], daily["samples"]) == SCOPES["daily"][1:]
         and daily["pair"] == result_ref and daily["lock_release"] == refs["pair_release"],
         "WAVE31_OFFICIAL_RECEIPT_MUST_MATCH_ORIGINAL_DAILY_AND_MONTHLY_OUTPUT")
    return dict(pair_formal=refs["pair_formal"], pair_result=result_ref, pair_wait=wait_ref,
                pair_exclusive_release=refs["pair_release"], pair_release_at=released["closed_at"],
                ready_at=events[-1]["at"])


def predecessor(live):
    need(REFS.is_file(), "WAITING_FOR_EXACT_WAVE19_CROSS144_AND_WAVE31_TERMINALS")
    refs = A.read(REFS)
    need(set(refs) == {"cross_release", "pair_wait", "pair_result", "pair_release", "pair_formal"},
         "EXACT_HANDOFF_REF_FIELDS_REQUIRED")
    # Reject substituted or stale pair paths before reading any of the real producer receipts.
    for name, basename in (("pair_wait", "WAIT.json"), ("pair_result", "RESULT.json"),
                           ("pair_release", "SAME_INODE_RELEASE.json"), ("pair_formal", "FORMAL_POST.json")):
        path = Path(refs[name]["path"])
        need(path.is_relative_to(MONTH) and path.name == basename, "STALE_OR_FOREIGN_DAILY_MONTHLY_PREDECESSOR")
    need(Path(refs["cross_release"]["path"]) == CROSS / "continuation_wait/SAME_INODE_RELEASE.json",
         "STALE_OR_FOREIGN_CROSS144_PREDECESSOR")
    need(Path(refs["pair_formal"]["path"]) == PAIR_FORMAL, "EXACT_WAVE31_FORMAL_OUTPUT_PATH_REQUIRED")
    cross = cross_terminal(refs["cross_release"], live)
    pair = pair_terminal(refs, live["shared_lock"], cross["cross_release_at"])
    return dict(chain=CHAIN, previous_fiscal_formal=A.pin(FISCAL), original_inode=live["shared_lock"],
                cross=cross, pair=pair, pair_formal=pair["pair_formal"], cross_result=cross["cross_result"],
                cross_exclusive_release=cross["cross_exclusive_release"],
                # Original controller uses this time to reject a premature window.
                cross_release_at=pair["ready_at"])
