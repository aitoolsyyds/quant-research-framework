"""Read actual day11/month46 terminal provenance without acquiring a shared lock."""
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path

import transaction as T
from contract import (CLAIM, HERE as MANAGED, ISSUER, PAIR, PY, ROOT, contract, need, pin,
                      preview_inputs, read_pin)
from controller import DECISION, open_job
from baseline import FISCAL, check, signed_books
import fiscal_gate as F
import release as R


CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
WORK = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
JOB = "day11-month46-after-cross144-152"
CROSS_RUN = ROOT / (
    "05_数据与运行支撑/项目地图/V1.2并行分派/cross26/"
    "after_fiscal146_next_frozen_candidate/managed_candidate/attempt-001"
)


def approved_previews():
    stage = read_pin(pin(F.STAGE))
    values = preview_inputs(Path(stage["queue_directory"]))
    need(values[0] == stage["previews"] and values[3]["formal_three_books"] == stage["queue_baseline_books"],
         "EXACT_FISCAL146_QUEUE_AND_FROZEN_PREVIEWS_REQUIRED")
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


def original_children(job, pid, lease, claim_ref, slot_ref, lease_ref, pair):
    children = {}
    for role in ("daily", "month"):
        phase_ref = pin(job / f"{role}.launch.json")
        phase = read_pin(phase_ref)
        ticket_ref = pin(job / f"{role.upper()}_DISPATCH.json")
        ticket = read_pin(ticket_ref)
        exit_ref = pin(job / f"{role}.exit.json")
        exit_ = read_pin(exit_ref)
        need(phase["parent"] == pid and phase["inherited_fd"] == ticket["fd"] == lease["fd"]
             and ticket["claim"] == claim_ref and ticket["slot"] == slot_ref and ticket["acquisition"] == lease_ref
             and phase["argv"] == [str(PY), "-I", "-B", "-u", str(MANAGED / "native.py"), role, str(job), ticket_ref["sha256"]]
             and exit_["launch"] == phase_ref and exit_["pid"] == phase["pid"]
             and pair["waits"][role] == exit_ and F.zero(exit_["native_exit"]),
             "EXACT_DAY11_MONTH46_ISOLATED_CHILD_TAIL_REQUIRED:" + role)
        children[role] = {"launch": phase_ref, "ticket": ticket_ref, "exit": exit_ref, "pid": phase["pid"]}
    need(len({pid, *(item["pid"] for item in children.values())}) == 3, "EXACT_NONREUSED_PAIR_PROCESS_IDS_REQUIRED")
    return children


def original_slot(job, stage_ref, queue, c, digest, parent, acquired, claim_ref):
    stage = read_pin(stage_ref)
    previous_ref, fiscal_ref = signed_books()
    slot_ref, req_ref, launch_ref, lease_ref = (
        pin(job / file) for file in ("JOINT_SLOT.json", "REQUEST.json", "LAUNCH.json", "LOCK_ACQUIRED.json")
    )
    slot, request, launch, lease, claim = map(read_pin, (slot_ref, req_ref, launch_ref, lease_ref, claim_ref))
    pid = parent["pid"]
    expected_argv = [str(PY), "-I", "-B", "-u", str(MANAGED / "controller.py"), "parent", "--job", JOB,
                     "--formal", fiscal_ref["path"], "--formal-sha256", fiscal_ref["sha256"],
                     "--contract-sha256", digest, "--wait-seconds"]
    start, end = map(F.timestamp, (slot["start_at"], slot["end_at"]))
    need(stage["previous_pair"] == previous_ref and stage["fiscal"]["final"] == queue["fiscal146"] == fiscal_ref
         and stage["books"] == queue["formal_three_books"] and fiscal_ref == slot["fiscal_formal"]
         and slot["request"] == req_ref == claim["request"] and slot_ref == claim["slot"]
         and lease_ref == claim["actual_acquisition"] and lease == acquired
         and parent["launch"] == launch_ref
         and type(launch["dispatcher_pid"]) is int and launch["dispatcher_pid"] > 1 and launch["dispatcher_pid"] != pid
         and (slot["controller_pid"], request["pid"], launch["pid"], lease["pid"]) == (pid,) * 4
         and slot["controller_identity"] == request["identity"]
         and (slot["pair"], request["pair"], claim["pair"], c["pair"]) == (PAIR,) * 4
         and slot["contract_sha256"] == request["contract_sha256"] == digest
         and slot["shared_lock"] == c["shared_lock"] == stage["shared_lock"]
         and (lease["lock"], lease["device"], lease["inode"]) ==
         tuple(slot["shared_lock"][k] for k in ("path", "device", "inode"))
         and slot["issuer_chat"] == ISSUER and slot["decision"] == DECISION
         and (job / "JOINT_SLOT.sha256").read_text().strip() == slot_ref["sha256"]
         and launch["argv"][:-1] == expected_argv and 1 <= int(launch["argv"][-1]) <= 900
         and max(F.timestamp(stage[key]) for key in ("closed_at", "posted_at", "last_predecessor_released_at")) <= start
         <= F.timestamp(lease["at"]) < end and end - start <= timedelta(minutes=25)
         and F.timestamp(launch["at"]) <= F.timestamp(request["at"]) <= F.timestamp(lease["at"]),
         "EXACT_REAL_DAY11_MONTH46_PARENT_SLOT_AND_CONTRACT_REQUIRED")
    fiscal = F.fiscal_gate(c["shared_lock"], fiscal_ref, sealed=True)
    need(fiscal == slot["wave35_handoff"] == claim["fiscal"]["wave35_handoff"]
         and fiscal["cross_if_preceded"] == stage["cross_if_preceded"]
         and all([queue[key]["axis"]["accepted_bucket_years"], queue[key]["axis"]["accepted_keys"]] == T.BEFORE[axis]
                 for key, axis in (("daily", T.DAY_AXIS), ("monthly", T.MONTH_AXIS))),
         "ACTUAL_FISCAL146_CROSS144_AND_912_670_BASELINE_REQUIRED")
    return fiscal, {"stage": stage_ref, "slot": slot_ref, "request": req_ref, "launch": launch_ref,
                    "claim": claim_ref, "acquisition": lease_ref, "contract_sha256": digest, "pid": pid}


def actual(name):
    job = open_job(name)
    if not FISCAL.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_FISCAL146_FORMAL_READBACK")
    cross_wait = CROSS_RUN / "WAIT.json"
    if cross_wait.is_file():
        observed = read_pin(pin(cross_wait))
        need(observed["source"] == "ACTUAL_PARENT_WAIT" and F.zero(observed["native_exit"]),
             "PRESERVE_ACTUAL_CROSS144_152_NONZERO_PARENT")
    if not all((CROSS_RUN / name).is_file() for name in ("WAIT.json", "NATIVE_TERMINAL_READBACK.json", "SAME_INODE_RELEASE.json")):
        raise F.Pending("WAITING_FOR_ACTUAL_CROSS144_152_PARENT_AB_AND_SAME_INODE_RELEASE")
    if not F.STAGE.is_file():
        raise F.Pending("WAITING_FOR_ORIGINAL_CROSS144_152_INDEPENDENT_READBACK_AND_JOINT_STAGE")
    wait_path = job / "WAIT.json"
    if not wait_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY11_MONTH46_PARENT_WAIT")
    parent = read_pin(pin(wait_path))
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and F.zero(parent["native_exit"]),
         "PRESERVE_ACTUAL_DAY11_MONTH46_PARENT_FAILURE")
    terminal, release_path = (job / file for file in ("NATIVE_TERMINAL_READBACK.json", "SAME_INODE_RELEASE.json"))
    if not terminal.is_file() or not release_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY11_MONTH46_SAME_INODE_RELEASE_AND_READBACK")
    parent_ref, pair_ref, acquired, phases = R.actual(job)
    pair = read_pin(pair_ref)
    native_ref = pin(terminal)
    readback = read_pin(native_ref)
    release_ref = readback["same_inode_release"]
    released = R.exact(release_ref, release_path)
    c, digest, inputs, *_, queue = contract()
    need(inputs["custody"] == pin(F.STAGE), "EXACT_ORIGINAL_CUSTODY_STAGE_CHANGED")
    claim_ref = pin(CLAIM)
    fiscal, source_pins = original_slot(job, inputs["custody"], queue, c, digest, parent, acquired, claim_ref)
    source_pins["children"] = original_children(job, parent["pid"], acquired, claim_ref,
                                               source_pins["slot"], source_pins["acquisition"], pair)
    need(readback["status"] == "ACTUAL_PAIR_DAY11_MONTH46_RELEASED" and readback["pair"] == PAIR
         and readback["formal_write"] is False and (readback["actual_parent_wait"], readback["original_result"],
                                                   readback["original_A_B_phases"]) == (parent_ref, pair_ref, phases)
         and released["parent_actual_wait"] == parent_ref and released["pair_result"] == pair_ref
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and released["acquired"] is released["closed"] is True
         and {key: released[key] for key in ("path", "device", "inode")} == c["shared_lock"]
         and F.timestamp(parent["at"]) <= F.timestamp(released["acquired_at"]) <= F.timestamp(released["closed_at"]),
         "EXACT_DAY11_MONTH46_SAME_INODE_NATIVE_TERMINAL_REQUIRED")
    books = queue["formal_three_books"]
    if (WORK / "active.json").is_file():
        known_recovery(CONTROL, WORK, books)
    baseline = check(CONTROL, WORK, books)
    business = pair["business"]
    T.validate_pair_coverage(business)
    day = read_pin(business["daily"]["result"])
    expected = {"previous_event": queue["daily"]["previous_event"], "queue": queue["daily"]["original_queue"],
                "current_earliest": c["daily"]["scope"], "axis": queue["daily"]["axis"],
                "formal_books": read_pin(claim_ref)["fiscal"]}
    need(day["formal_readback"] == expected and all(expected["formal_books"][key] ==
         books[Path(expected["formal_books"][key]["path"]).name] for key in ("index", "progress", "events")),
         "NATIVE_DAY11_ORIGINAL_BOOKS_DO_NOT_MATCH_APPROVED_STAGE")
    return job, {"native_readback": native_ref, "pair": pair_ref, "parent_wait": parent_ref,
                 "same_inode_release": release_ref, "claim": claim_ref, "fiscal146": fiscal,
                 "formal_three_books_before": books, "previous_daily_event": queue["daily"]["previous_event"],
                 "daily_queue": queue["daily"]["original_queue"], "projected_counts": T.AFTER,
                 "original_source_pins": source_pins, "baseline_fiscal_event": baseline}
