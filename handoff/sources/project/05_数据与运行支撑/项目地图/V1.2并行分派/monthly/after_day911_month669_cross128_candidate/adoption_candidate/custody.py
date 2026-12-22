"""Read actual day10/month43 terminal provenance without acquiring a shared lock."""
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path

import transaction as T
from contract import (CLAIM, HERE as MANAGED, ISSUER, PAIR, PY, ROOT, contract, need, pin, pinned,
                      preview_inputs, read_pin)
from controller import DECISION, open_job
from baseline import check, signed_books
import fiscal_gate as F
import release as R


CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
WORK = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
JOB = "day10-month43-after-cross128-136"
ORIGINAL_SHA = {
    "REQUEST.json": "e78ba895aa4ddf1c009054a611ef6b6709ddeb2ff33f6c375bf559cfce0cb202",
    "LAUNCH.json": "6707f12089f8a4d70f58210c2b82a27b48ac66b3725197615088ef9c3bd01304",
    "JOINT_SLOT.json": "9ea6887dfdb580b89df455de33a73a728c69ae2bb1b41fca72d9ec756c3fe4a9",
    "LOCK_ACQUIRED.json": "c63fb3f9f3110316b80b2bd6c4c0cf92b2e40641a7f570eb060378f1cd9fc87d",
    "daily.launch.json": "4297710d347d1782f9e3c4fc21f75666506a3045c65162063c86f0ae2a04c466",
    "month.launch.json": "18f23f4245818da6abdeca47fc622eecaa8d4b1ba1d707e84881f6d245b95813",
    "PAIR_ISSUED.json": "f97fdc2f2244da0237d3a0c87fa7f988e28d5b4decefe4a5c746bfdd3eaca86e",
    "PREDECESSORS.json": "31a1c9fe12c4ed96892770c2cb9e23145b439658f54e298e19f04afac9982780",
}
LIVE_ID_SHA = "e993fa8c49bc07e45f1ee8d110de313f4af48e4ecbc4ca2014aad053ec6bfdcc"
LIVE_GROUP_SHA = "92f1691084b5e897b4d1df4d7bcd8519f3c4f304d381cc0d7f97be36b32150a0"


def original(path):
    return pinned(path, ORIGINAL_SHA[path.name])


def observed_parent(pid, dispatcher, identity):
    identity_ref = pinned(T.HERE / "ACTUAL_LIVE_ORIGINAL_IDENTITY_001.json", LIVE_ID_SHA)
    groups_path = T.HERE / "ACTUAL_LIVE_PROCESS_GROUP_001.txt"
    groups_ref = pinned(groups_path, LIVE_GROUP_SHA)
    rows = {int(pid): (int(ppid), int(pgid)) for pid, ppid, pgid, _ in
            (line.split() for line in groups_path.read_text().splitlines())}
    need(read_pin(identity_ref) == {"requested_pid": pid, "identity": identity}
         and rows[pid] == (dispatcher, identity[0]) and rows[dispatcher][1] == identity[0],
         "LIVE_PARENT_DISPATCHER_AND_PROCESS_GROUP_IDENTITY_DRIFT")
    return {"live_controller_identity": identity_ref, "live_kernel_process_group": groups_ref}


def approved_previews():
    stage = read_pin(pin(F.STAGE))
    values = preview_inputs(Path(stage["queue_directory"]))
    need(values[0] == stage["previews"] and values[3]["formal_three_books"] == stage["queue_baseline_books"],
         "EXACT_FISCAL144_QUEUE_AND_FROZEN_PREVIEWS_REQUIRED")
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
        phase_ref = original(job / f"{role}.launch.json")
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
             "EXACT_DAY10_MONTH43_ISOLATED_CHILD_TAIL_REQUIRED:" + role)
        children[role] = {"launch": phase_ref, "ticket": ticket_ref, "exit": exit_ref, "pid": phase["pid"]}
    need(len({pid, *(item["pid"] for item in children.values())}) == 3, "EXACT_NONREUSED_PAIR_PROCESS_IDS_REQUIRED")
    return children


def original_slot(job, stage_ref, queue, c, digest, parent, acquired, claim_ref):
    stage = read_pin(stage_ref)
    previous_ref, fiscal_ref = signed_books()
    slot_ref, req_ref, launch_ref, lease_ref = (
        original(job / file) for file in ("JOINT_SLOT.json", "REQUEST.json", "LAUNCH.json", "LOCK_ACQUIRED.json")
    )
    slot, request, launch, lease, claim = map(read_pin, (slot_ref, req_ref, launch_ref, lease_ref, claim_ref))
    pid = parent["pid"]
    observed = observed_parent(pid, launch["dispatcher_pid"], request["identity"])
    expected_argv = [str(PY), "-I", "-B", "-u", str(MANAGED / "controller.py"), "parent", "--job", JOB,
                     "--formal", fiscal_ref["path"], "--formal-sha256", fiscal_ref["sha256"],
                     "--contract-sha256", digest, "--wait-seconds"]
    start, end = map(F.timestamp, (slot["start_at"], slot["end_at"]))
    need(stage["previous_pair"] == previous_ref and stage["fiscal"]["final"] == queue["fiscal144"] == fiscal_ref
         and stage["books"] == queue["formal_three_books"] and fiscal_ref == slot["fiscal_formal"]
         and slot["request"] == req_ref == claim["request"] and slot_ref == claim["slot"]
         and lease_ref == claim["actual_acquisition"] and lease == acquired
         and parent["launch"] == launch_ref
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
         "EXACT_REAL_DAY10_MONTH43_PARENT_SLOT_AND_CONTRACT_REQUIRED")
    fiscal = F.fiscal_gate(c["shared_lock"], fiscal_ref, sealed=True)
    need(fiscal == slot["wave34_handoff"] == claim["fiscal"]["wave34_handoff"]
         and fiscal["cross_if_preceded"] == stage["cross_if_preceded"]
         and all([queue[key]["axis"]["accepted_bucket_years"], queue[key]["axis"]["accepted_keys"]] == T.BEFORE[axis]
                 for key, axis in (("daily", T.DAY_AXIS), ("monthly", T.MONTH_AXIS))),
         "ACTUAL_FISCAL144_CROSS128_AND_911_669_BASELINE_REQUIRED")
    return fiscal, {"stage": stage_ref, "slot": slot_ref, "request": req_ref, "launch": launch_ref,
                    "claim": claim_ref, "acquisition": lease_ref, "contract_sha256": digest, "pid": pid} | observed


def actual(name):
    job = open_job(name)
    if not F.STAGE.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_CROSS128_RELEASE_AND_ORIGINAL_PREDECESSOR_STAGE")
    wait_path = job / "WAIT.json"
    if not wait_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY10_MONTH43_PARENT_WAIT")
    parent = read_pin(pin(wait_path))
    need(parent["source"] == "ACTUAL_PARENT_WAIT" and F.zero(parent["native_exit"]),
         "PRESERVE_ACTUAL_DAY10_MONTH43_PARENT_FAILURE")
    terminal, release_path = (job / file for file in ("NATIVE_TERMINAL_READBACK.json", "SAME_INODE_RELEASE.json"))
    if not terminal.is_file() or not release_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY10_MONTH43_SAME_INODE_RELEASE_AND_READBACK")
    parent_ref, pair_ref, acquired, phases = R.actual(job)
    pair = read_pin(pair_ref)
    native_ref = pin(terminal)
    readback = read_pin(native_ref)
    release_ref = readback["same_inode_release"]
    released = R.exact(release_ref, release_path)
    c, digest, inputs, *_, queue = contract()
    need(inputs["custody"] == original(F.STAGE), "EXACT_ORIGINAL_CUSTODY_STAGE_CHANGED")
    claim_ref = original(CLAIM)
    fiscal, source_pins = original_slot(job, inputs["custody"], queue, c, digest, parent, acquired, claim_ref)
    source_pins["children"] = original_children(job, parent["pid"], acquired, claim_ref,
                                               source_pins["slot"], source_pins["acquisition"], pair)
    need(readback["status"] == "ACTUAL_PAIR_DAY10_MONTH43_RELEASED" and readback["pair"] == PAIR
         and readback["formal_write"] is False and (readback["actual_parent_wait"], readback["original_result"],
                                                   readback["original_A_B_phases"]) == (parent_ref, pair_ref, phases)
         and released["parent_actual_wait"] == parent_ref and released["pair_result"] == pair_ref
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and released["acquired"] is released["closed"] is True
         and {key: released[key] for key in ("path", "device", "inode")} == c["shared_lock"]
         and F.timestamp(parent["at"]) <= F.timestamp(released["acquired_at"]) <= F.timestamp(released["closed_at"]),
         "EXACT_DAY10_MONTH43_SAME_INODE_NATIVE_TERMINAL_REQUIRED")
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
         "NATIVE_DAY10_ORIGINAL_BOOKS_DO_NOT_MATCH_APPROVED_STAGE")
    return job, {"native_readback": native_ref, "pair": pair_ref, "parent_wait": parent_ref,
                 "same_inode_release": release_ref, "claim": claim_ref, "fiscal144": fiscal,
                 "formal_three_books_before": books, "previous_daily_event": queue["daily"]["previous_event"],
                 "daily_queue": queue["daily"]["original_queue"], "projected_counts": T.AFTER,
                 "original_source_pins": source_pins, "baseline_fiscal_event": baseline}
