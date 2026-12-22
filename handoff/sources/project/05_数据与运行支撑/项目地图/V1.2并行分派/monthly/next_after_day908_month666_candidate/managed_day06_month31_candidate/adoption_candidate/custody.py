"""Require the known true Day06/Month31 launch, A/B closure and independent Cross custody."""
from hashlib import sha256
import json
from pathlib import Path

import transaction as T
from contract import (CLAIM, HERE as MANAGED, ISSUER, PAIR, PY, ROOT, contract, need, pin, pinned, read, read_pin)
from controller import DECISION, open_job
import fiscal_gate as F
import release as R

CONTROL = ROOT / "因子研究与量化选股/中控/新中控接手_2026-12-01"
WORK = ROOT / "因子研究与量化选股/本地自动流水线_2026-12-03/validation/automatic_stage_acceptance_v1/export_work"
JOB = "day06-month31-after-cross080-088"
PID = 85778
SLOT_SHA = "b1714ea2e7651dbf68a79a8b2d1a9a5eb6dc77ca4e5c2fa1fd428ac2411388d0"
LAUNCH_SHA = "e8cf3b79c4771eefa98c4fd2bfc99dda5c515889b6cd7416b790b23bc09d2ea7"
REQUEST_SHA = "cc0b98e7c52b89e40934eb3e81e269e99aca19f31f7f4186aa8b37e4da199b38"
PIDS = {"daily": 85854, "month": 85870}
PHASE_SHA = {"daily": "95736c1cddf17657d63349415d6f7180e299f2d07a81d2246beac8fbc2c47aed",
             "month": "0295e4b35c4590b1d937ba554189c065da0da410eb6afe123925658cdb4ae885"}


def known_recovery(control, work, before):
    active = work / "active.json"
    if not active.is_file():
        return False
    context = T.journal_module()
    ledger = context.writers()[0].L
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
         and [(row["event"], row["slots"]) for row in events] == list(zip(T.EVENTS, ([k] for k in T.ORDER), strict=True))
         and all(row["effects"] is False for row in events), "EXACT_PAIR_WRONG_RECOVERY_EVENT_SUFFIX")
    return True


def signed_controls(job):
    slot_ref = pinned(job / "JOINT_SLOT.json", SLOT_SHA)
    req_ref = pinned(job / "REQUEST.json", REQUEST_SHA)
    launch = read_pin(pinned(job / "LAUNCH.json", LAUNCH_SHA))
    slot, req = read_pin(slot_ref), read_pin(req_ref)
    claim = read_pin(pinned(CLAIM, "964b3216fd1bebbce736050d05f581aef024bf2cf75e315e013c3157685b5fea"))
    lease = read_pin(pinned(job / "LOCK_ACQUIRED.json", "25c44528dc501b9f07f59c82095c546113939a2d8379d4c91cb65f4fbcfa37ea"))
    c, digest, inputs, *_, queue = contract()
    stage = read_pin(inputs["custody"])
    need(slot["request"] == req_ref == claim["request"] and slot_ref == claim["slot"]
         and (slot["controller_pid"], req["pid"], launch["pid"], lease["pid"]) == (PID,) * 4
         and slot["controller_identity"] == req["identity"]
         and (slot["pair"], req["pair"], claim["pair"], c["pair"]) == (PAIR,) * 4
         and slot["contract_sha256"] == req["contract_sha256"] == digest
         and slot["shared_lock"] == c["shared_lock"] == stage["shared_lock"]
         and (lease["lock"], lease["device"], lease["inode"]) ==
         tuple(slot["shared_lock"][k] for k in ("path", "device", "inode"))
         and slot["issuer_chat"] == ISSUER and slot["decision"] == DECISION
         and claim["actual_acquisition"] == pin(job / "LOCK_ACQUIRED.json")
         and launch["argv"][:8] == [str(PY), "-I", "-B", "-u", str(MANAGED / "controller.py"), "parent", "--job", JOB]
         and queue["fiscal138"] == slot["fiscal_formal"] == stage["fiscal"]["final"]
         and queue["formal_three_books"] == stage["books"], "EXACT_REAL_DAY06_MONTH31_PARENT_SLOT_AND_CONTRACT_REQUIRED")
    for role, child in PIDS.items():
        phase = read_pin(pinned(job / f"{role}.launch.json", PHASE_SHA[role]))
        ticket_ref = pin(job / f"{role.upper()}_DISPATCH.json")
        ticket = read_pin(ticket_ref)
        need(phase["pid"] == child and phase["parent"] == PID and phase["inherited_fd"] == ticket["fd"] == lease["fd"]
             and ticket["claim"] == pin(CLAIM) and ticket["slot"] == slot_ref
             and ticket["acquisition"] == claim["actual_acquisition"]
             and phase["argv"] == [str(PY), "-I", "-B", "-u", str(MANAGED / "native.py"), role, str(job), ticket_ref["sha256"]],
             "EXACT_DAY06_MONTH31_ISOLATED_CHILD_TAIL_REQUIRED:" + role)
    need(F.timestamp(stage["last_predecessor_released_at"]) <= F.timestamp(slot["start_at"]) <=
         F.timestamp(lease["at"]) < F.timestamp(slot["end_at"]), "REAL_SLOT_PRECEDES_CROSS080_RELEASE")
    return c, stage, queue, slot, claim, lease


def actual(name):
    job = open_job(name)
    c, stage, queue, slot, claim, lease = signed_controls(job)
    wait_path, terminal_path = job / "WAIT.json", job / "NATIVE_TERMINAL_READBACK.json"
    if not wait_path.is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY06_MONTH31_PARENT_WAIT")
    wait = read_pin(pin(wait_path))
    need(wait["pid"] == PID and wait["source"] == "ACTUAL_PARENT_WAIT" and F.zero(wait["native_exit"]),
         "PRESERVE_ACTUAL_DAY06_MONTH31_PARENT_FAILURE")
    if not terminal_path.is_file() or not (job / "SAME_INODE_RELEASE.json").is_file():
        raise F.Pending("WAITING_FOR_ACTUAL_DAY06_MONTH31_SAME_INODE_RELEASE_AND_READBACK")
    ref = pin(terminal_path)
    result = read_pin(ref)
    parent, pair, acquired, phases = R.actual(job)
    release_ref = result["same_inode_release"]
    released = R.exact(release_ref, job / "SAME_INODE_RELEASE.json")
    need(result["status"] == "ACTUAL_PAIR_DAY06_MONTH31_RELEASED" and result["pair"] == PAIR
         and result["formal_write"] is False and (result["actual_parent_wait"], result["original_result"],
                                                  result["original_A_B_phases"]) == (parent, pair, phases)
         and released["parent_actual_wait"] == parent and released["pair_result"] == pair
         and released["source"] == "EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE" and released["acquired"] is released["closed"] is True
         and {key: released[key] for key in ("path", "device", "inode")} == c["shared_lock"]
         and acquired == lease and F.timestamp(wait["at"]) <= F.timestamp(released["acquired_at"]) <= F.timestamp(released["closed_at"]),
         "EXACT_DAY06_MONTH31_SAME_INODE_NATIVE_TERMINAL_REQUIRED")
    if (WORK / "active.json").is_file():
        known_recovery(CONTROL, WORK, stage["books"])
    fiscal = F.fiscal_gate(c["shared_lock"], slot["fiscal_formal"], sealed=True)
    need(fiscal == slot["wave31_handoff"] == claim["fiscal"]["wave31_handoff"]
         and all([queue[k]["axis"]["accepted_bucket_years"], queue[k]["axis"]["accepted_keys"]] == T.BEFORE[axis]
                 for k, axis in (("daily", T.DAY_AXIS), ("monthly", T.MONTH_AXIS))), "FISCAL138_AND_DAY908_MONTH666_BASELINE_DRIFT")
    business = read_pin(pair)["business"]
    T.validate_pair_coverage(business)
    day = read_pin(business["daily"]["result"])
    expected = {"previous_event": queue["daily"]["previous_event"], "queue": queue["daily"]["original_queue"],
                "current_earliest": c["daily"]["scope"], "axis": queue["daily"]["axis"], "formal_books": claim["fiscal"]}
    need(day["formal_readback"] == expected and all(expected["formal_books"][key] ==
         queue["formal_three_books"][Path(expected["formal_books"][key]["path"]).name] for key in ("index", "progress", "events")),
         "NATIVE_DAY06_ORIGINAL_BOOKS_DO_NOT_MATCH_APPROVED_STAGE")
    return job, {"native_readback": ref, "pair": pair, "parent_wait": parent,
                 "same_inode_release": release_ref, "claim": pin(CLAIM), "fiscal138": fiscal,
                 "formal_three_books_before": queue["formal_three_books"], "previous_daily_event": queue["daily"]["previous_event"],
                 "daily_queue": queue["daily"]["original_queue"], "projected_counts": T.AFTER}
