"""Accept only the observed Day09/Month36 pair and the original release receipt."""
from hashlib import sha256
import json
from pathlib import Path

import transaction as T
from contract import (CLAIM, HERE as MANAGED, ISSUER, PAIR, PY, ROOT, contract, need, pin,
                      pinned, preview_inputs, read_pin)
from controller import DECISION, open_job
import fiscal_gate as F
import release as R


CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
WORK = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
JOB = "day09-month36-after-cross112-120"
PID = 14423
CONTRACT_SHA = 'ec38c2b6ef1a4d733bce33e823cb5a962b1a69e4e880fe72ef7cdf8ff8584fb2'
STAGE_SHA = '0cb68d1bb0ab3ab33ba3fcda061140aa95d3b04744bb30dcb5c2a26f30f573d7'
SLOT_SHA = 'bab1e8cb7dfb234672834d972fe462cf6e2b5f00fe67dfc5d7111c5b9edaba3f'
LAUNCH_SHA = 'f66fd3da7922406ce6a82779f4cd9016644e45a68072530e7f8ab6c2482922e2'
REQUEST_SHA = 'f11823eb2d0aed4e068a9e86db33ccf66a656551b2e34458c3858351aff241ee'
ACQUISITION_SHA = '5609429310b49c7c33e33e97c631558b6dce0c1a530d069daa0cf484ae9bcf9f'
CLAIM_SHA = '9156a704041ff8ff296021f6e7cd5d6a8476d268e80b56f875f522110555a1f5'
FISCAL_SHA = 'a9a42e69387c17fdc6ad89f0f1217e8e10f0fea6072ff406aa31bfc3c0324121'
PIDS = {'daily': 14539, 'month': 14563}
PHASE_SHA = {'daily': '49eb4bd9444807c625d923cbafe6889bd604bcd099b0820c99a8dde1b841cf17', 'month': 'c171fc83592bddb3820cfdd27777697657dd92644d146074e27fae1ba70e9284'}


def approved_previews():
    stage = read_pin(pinned(MANAGED / "PREDECESSORS.json", STAGE_SHA))
    values = preview_inputs(Path(stage["queue_directory"]))
    need(values[0] == stage["previews"] and values[3]["formal_three_books"] == stage["queue_baseline_books"],
         "EXACT_FISCAL142_QUEUE_AND_FROZEN_PREVIEWS_REQUIRED")
    return values


def known_recovery(control, work, before):
    """Check the unchanged Day06 journal header and exactly two allowed staged appends."""
    active = work / "active.json"
    if not active.is_file():
        return False
    ledger = T.journal_module().writers()[0].L
    header = read_pin(pin(active))
    names = set(before)
    need(header["tasks"] == T.ORDER and header["schema_version"] == 1 and header["ctl"] == str(control)
         and set(header["files"]) == set(header["before"]) == set(header["after"]) == names
         and header["before"] == {name: item["sha256"] for name, item in before.items()}
         and header["before"][ledger.INDEX] == header["after"][ledger.INDEX], "EXACT_PAIR_RECOVERY_BASELINE_DRIFT")
    observed = {name: pin(control / name)["sha256"] for name in names}
    need(all(val in (header["before"][name], header["after"][name]) for name, val in observed.items()),
         "OFFICIAL_EXPORT_RECOVERY_CONFLICT")
    staged = {name: (work / "staging" / name).read_bytes() for name in names}
    need({name: sha256(raw).hexdigest() for name, raw in staged.items()} == header["after"],
         "EXACT_PAIR_BROKEN_STAGED_EXPORT")
    before_events = before[ledger.EVENTS]
    prefix, suffix = staged[ledger.EVENTS][:before_events["bytes"]], staged[ledger.EVENTS][before_events["bytes"]:]
    events = [json.loads(line) for line in suffix.splitlines()]
    need(sha256(prefix).hexdigest() == before_events["sha256"]
         and [(row["event"], row["slots"]) for row in events] ==
         list(zip(T.EVENTS, ([k] for k in T.ORDER), strict=True))
         and all(row["effects"] is False for row in events), "EXACT_PAIR_WRONG_RECOVERY_EVENT_SUFFIX")
    return True


def signed_controls(name):
    job = open_job(name)
    slot_ref = pinned(job / "JOINT_SLOT.json", SLOT_SHA)
    req_ref = pinned(job / "REQUEST.json", REQUEST_SHA)
    launch_ref = pinned(job / "LAUNCH.json", LAUNCH_SHA)
    claim_ref = pinned(CLAIM, CLAIM_SHA)
    lease_ref = pinned(job / "LOCK_ACQUIRED.json", ACQUISITION_SHA)
    slot, request, launch, claim, lease = map(read_pin, (slot_ref, req_ref, launch_ref, claim_ref, lease_ref))
    c, digest, inputs, *_, queue = contract()
    stage_ref = pinned(MANAGED / "PREDECESSORS.json", STAGE_SHA)
    stage = read_pin(stage_ref)
    fiscal_ref = stage["fiscal"]["final"]
    need(fiscal_ref == queue["fiscal142"] == slot["fiscal_formal"] and fiscal_ref["sha256"] == FISCAL_SHA
         and inputs["custody"] == stage_ref and queue["formal_three_books"] == stage["books"]
         and slot["request"] == req_ref == claim["request"] and slot_ref == claim["slot"]
         and (slot["controller_pid"], request["pid"], launch["pid"], lease["pid"]) == (PID,) * 4
         and slot["controller_identity"] == request["identity"]
         and (slot["pair"], request["pair"], claim["pair"], c["pair"]) == (PAIR,) * 4
         and slot["contract_sha256"] == request["contract_sha256"] == digest == CONTRACT_SHA
         and slot["shared_lock"] == c["shared_lock"] == stage["shared_lock"]
         and (lease["lock"], lease["device"], lease["inode"]) ==
         tuple(slot["shared_lock"][k] for k in ("path", "device", "inode"))
         and slot["issuer_chat"] == ISSUER and slot["decision"] == DECISION
         and claim["actual_acquisition"] == lease_ref and (job / "JOINT_SLOT.sha256").read_text().strip() == SLOT_SHA
         and launch["argv"] == [str(PY), "-I", "-B", "-u", str(MANAGED / "controller.py"), "parent", "--job", JOB,
                                "--formal", fiscal_ref["path"], "--formal-sha256", FISCAL_SHA,
                                "--contract-sha256", CONTRACT_SHA, "--wait-seconds", "180"],
         "EXACT_REAL_DAY09_MONTH36_PARENT_SLOT_AND_CONTRACT_REQUIRED")
    children = {}
    for role, child in PIDS.items():
        phase_ref = pinned(job / f"{role}.launch.json", PHASE_SHA[role])
        phase = read_pin(phase_ref)
        ticket_ref = pin(job / f"{role.upper()}_DISPATCH.json")
        ticket = read_pin(ticket_ref)
        need(phase["pid"] == child and phase["parent"] == PID and phase["inherited_fd"] == ticket["fd"] == lease["fd"]
             and ticket["claim"] == claim_ref and ticket["slot"] == slot_ref
             and ticket["acquisition"] == claim["actual_acquisition"]
             and phase["argv"] == [str(PY), "-I", "-B", "-u", str(MANAGED / "native.py"), role, str(job), ticket_ref["sha256"]],
             "EXACT_DAY09_MONTH36_ISOLATED_CHILD_TAIL_REQUIRED:" + role)
        exit_path = job / f"{role}.exit.json"
        exit_ref = pin(exit_path) if exit_path.is_file() else None
        if exit_ref:
            exit_ = read_pin(exit_ref)
            need(exit_["launch"] == phase_ref and exit_["pid"] == child and F.zero(exit_["native_exit"]),
                 "PRESERVE_ACTUAL_DAY09_MONTH36_CHILD_FAILURE:" + role)
        children[role] = {"launch": phase_ref, "ticket": ticket_ref, "exit": exit_ref, "pid": child}
    fiscal = F.fiscal_gate(c["shared_lock"], fiscal_ref, sealed=True)
    need(fiscal == slot["wave33_handoff"] == claim["fiscal"]["wave33_handoff"]
         and fiscal["cross_if_preceded"] == stage["cross_if_preceded"]
         and all([queue[key]["axis"]["accepted_bucket_years"], queue[key]["axis"]["accepted_keys"]] == T.BEFORE[axis]
                 for key, axis in (("daily", T.DAY_AXIS), ("monthly", T.MONTH_AXIS)))
         and F.timestamp(stage["last_predecessor_released_at"]) <= F.timestamp(slot["start_at"]) <=
         F.timestamp(lease["at"]) < F.timestamp(slot["end_at"]), "ACTUAL_FISCAL142_CROSS112_AND_910_668_BASELINE_REQUIRED")
    refs = {"native_launch": launch_ref, "request": req_ref, "slot": slot_ref, "claim": claim_ref,
            "contract": CONTRACT_SHA, "stage": stage_ref, "acquisition": lease_ref, "children": children,
            "fiscal142": fiscal, "formal_three_books_before": queue["formal_three_books"]}
    return job, c, queue, lease, claim, refs


def actual(name):
    job, c, queue, lease, claim, refs = signed_controls(name)
    wait_path = job / "WAIT.json"
    if not wait_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY09_MONTH36_PARENT_WAIT")
    wait = read_pin(pin(wait_path))
    need(wait["pid"] == PID and wait["source"] == "ACTUAL_PARENT_WAIT" and F.zero(wait["native_exit"]),
         "PRESERVE_ACTUAL_DAY09_MONTH36_PARENT_FAILURE")
    terminal = job / "NATIVE_TERMINAL_READBACK.json"
    if not terminal.is_file() or not (job / "SAME_INODE_RELEASE.json").is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY09_MONTH36_SAME_INODE_RELEASE_AND_READBACK")
    native_ref = pinned(terminal, '7c57606bff90e178beedc154456b7d4cb6af98f661d71c2e4ecb226af727ac20')
    result = read_pin(native_ref)
    parent, pair, acquired, phases = R.actual(job)
    release_ref = result["same_inode_release"]
    released = R.exact(release_ref, job / "SAME_INODE_RELEASE.json")
    need(result["status"] == "ACTUAL_PAIR_DAY09_MONTH36_RELEASED" and result["pair"] == PAIR
         and result["formal_write"] is False and (result["actual_parent_wait"], result["original_result"],
                                                  result["original_A_B_phases"]) == (parent, pair, phases)
         and released["parent_actual_wait"] == parent and released["pair_result"] == pair
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and released["acquired"] is released["closed"] is True
         and {key: released[key] for key in ("path", "device", "inode")} == c["shared_lock"]
         and acquired == lease and F.timestamp(wait["at"]) <= F.timestamp(released["acquired_at"]) <= F.timestamp(released["closed_at"]),
         "EXACT_DAY09_MONTH36_SAME_INODE_NATIVE_TERMINAL_REQUIRED")
    if (WORK / "active.json").is_file():
        known_recovery(CONTROL, WORK, refs["formal_three_books_before"])
    from baseline import check
    check(CONTROL, WORK, refs["formal_three_books_before"], refs["fiscal142"])
    business = read_pin(pair)["business"]
    T.validate_pair_coverage(business)
    day = read_pin(business["daily"]["result"])
    expected = {"previous_event": queue["daily"]["previous_event"], "queue": queue["daily"]["original_queue"],
                "current_earliest": c["daily"]["scope"], "axis": queue["daily"]["axis"], "formal_books": claim["fiscal"]}
    need(day["formal_readback"] == expected and all(expected["formal_books"][key] ==
         queue["formal_three_books"][Path(expected["formal_books"][key]["path"]).name] for key in ("index", "progress", "events")),
         "NATIVE_DAY09_ORIGINAL_BOOKS_DO_NOT_MATCH_APPROVED_STAGE")
    return job, {"native_readback": native_ref, "pair": pair, "parent_wait": parent,
                 "same_inode_release": release_ref, "claim": refs["claim"], "fiscal142": refs["fiscal142"],
                 "formal_three_books_before": refs["formal_three_books_before"], "previous_daily_event": queue["daily"]["previous_event"],
                 "daily_queue": queue["daily"]["original_queue"], "projected_counts": T.AFTER}
