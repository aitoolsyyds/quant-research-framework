"""Reconcile the original frozen queues after Fiscal116 and prepare paired inputs."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys

from handoff import (CROSS, DAY, DAY_OWNER, FISCAL, HERE, ISSUER, MONTH, MONTH_OWNER, PREVIOUS, WAVE,
                     checked, exact, fiscal_receipt, fresh_owners, load, lock_identity, need, no_shared_access, pin, read)
OLD_SHA = "e21757f519737279af11ce49b04a69e236a9f3b614308472ad4c49ec20651096"
FRESH = HERE / "QUEUE_SCAN.json"
INPUTS = HERE / "PAIR_INPUTS.json"


def previous_pair(snapshot, original, shared):
    directory = PREVIOUS / "accepted_native_pair"
    summary = read(directory / "FORMAL_POST.json")
    need(summary["status"] == "NATIVE_PAIR_FORMAL_READBACK_PASSED" and summary["repeat_added"] == 0,
         "ORIGINAL_WAVE30_NOT_FORMALLY_CLOSED")
    events = [json.loads(line) for line in snapshot["raw"][original.H.L.EVENTS].splitlines()]
    progress = json.loads(snapshot["raw"][original.H.L.PROGRESS])
    need([row["slots"] for row in summary["events"]] == [["month61.31.2017"], ["other39-daily6.61.2023"]] and
         all(events.count(row) == 1 for row in summary["events"]), "WAVE30_FORMAL_EVENT_DRIFT")
    for axis, counts in summary["counts"].items():
        need(counts == [progress[axis]["accepted_bucket_years"], progress[axis]["accepted_keys"]], "WAVE30_PAIR_AXIS_DRIFT")
    daily_ref, month_ref = [pin(directory / f"{role}_CANDIDATE.json") for role in ("DAILY", "MONTH")]
    day, month = [read(checked(ref)) for ref in (daily_ref, month_ref)]
    need(daily_ref == summary["events"][1]["evidence"] and
         month["acceptance"] == summary["events"][0]["evidence"]["acceptance"],
         "WAVE30_ORIGINAL_CANDIDATE_DRIFT")
    release = exact(day["lock_release"], directory / "SAME_INODE_RELEASE.json")
    pair = read(checked(summary["pair"]))
    wait = exact(release["parent_actual_wait"], Path(summary["pair"]["path"]).with_name("WAIT.json"))
    need(pair["status"] == "PASS_PAIR" and pair["shared_fd_closed"] and pair["drain"]["all_other_openers_gone"] and
         set(pair["waits"]) == {"daily", "month"} and wait["source"] == "ACTUAL_PARENT_WAIT" and wait["native_exit"] == 0 and
         release["pair_result"] == wait["controller_result"] == summary["pair"] == day["pair"] and
         release["acquired"] is release["closed"] is True and lock_identity(release) == shared and
         all(row["source"] == "OWN_SUBPROCESS_WAIT" and row["native_exit"] == 0 for row in pair["waits"].values()),
         "WAVE30_PRIOR_SAME_INODE_PARENT_DRIFT")
    for candidate in (day, month):
        for phase, evidence in candidate["native"].items():
            exit_ = read(checked(evidence["exit"]))
            need(exit_["phase"] == phase and exit_["native_exit"] == exit_["supervisor_exit"] == 0, "WAVE30_CHILD_DRIFT")
    return summary, day, month


def frozen_order(queue, daily_order, month_order):
    need(queue["daily"]["first_unposted"] == daily_order[0] == DAY and
         queue["daily"]["pending"][0]["scope"] == DAY and
         queue["daily"]["pending"][0]["state"] == "NO_FOUND_OWNER_CONTROL_OR_WORKER" and
         queue["monthly"]["unowned_in_frozen_order"] == month_order and month_order[0] == MONTH and
         not queue["monthly"]["retained"]["read_only_adoption_candidates"], "EXACT_LIVE_FROZEN_ORDER_OR_OWNER")


def prepare(write=False):
    older = pin(WAVE / "QUEUE_SCAN.json")
    need(older["sha256"] == OLD_SHA, "ORIGINAL_BEFORE_FISCAL_QUEUE_SEAL_DRIFT")
    old_queue = read(checked(older))
    formal_ref, fiscal = fiscal_receipt()
    native_home = FISCAL / "production_candidate"
    refs = {key: pin(native_home / path) for key, path in {
        "admission": "run-001/admission.json", "parent": "controller_launch/LAUNCH.json",
        "compute": "run-001/compute.launch.json", "staging": "STAGING.json",
    }.items()}
    stage, parent, admission, compute = (read(checked(refs[k])) for k in ("staging", "parent", "admission", "compute"))
    shared = stage["shared_lock"]
    need(stage["scope"] == parent["scope"] == fiscal["scope"] and parent["pid"] == admission["pid"] and
         parent["staged"] == admission["staged"] == refs["staging"] and
         (compute["heavy_lock_device"], compute["heavy_lock_inode"]) == (shared["device"], shared["inode"]),
         "ACTUAL_FISCAL_NATIVE_STAGE_OR_LEASE_DRIFT")

    original_entry = load("_wave31_native_queue_preflight", WAVE / "preflight.py")
    original = original_entry.load_original()
    original.HERE = HERE
    original.verify_pair = lambda raw: previous_pair(raw, original, shared)
    snapshot = original.H.raw_formal()
    current = original.formal_pins(snapshot)
    need(current != old_queue["formal_three_books"] and current[original.H.L.INDEX] == fiscal["formal_index"],
         "EXACT_AFTER_FISCAL116_RESEAL_VIEW")
    old_event_pin = old_queue["formal_three_books"][original.H.L.EVENTS]
    log = snapshot["raw"][original.H.L.EVENTS]
    need(sha256(log[:old_event_pin["bytes"]]).hexdigest() == old_event_pin["sha256"],
         "ORIGINAL_QUEUE_EVENT_PREFIX_DRIFT")
    extra = [json.loads(line) for line in log[old_event_pin["bytes"]:].splitlines()]
    need(len(extra) == 1 and extra[0]["event"] == "AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1" and
         extra[0]["task_id"] == fiscal["scope"], "SOLE_EXPECTED_FISCAL116_FORMAL_CHANGE")
    processes = original.processes()
    matrix, pending, daily_queue = original.day_queue(snapshot, processes)
    day_rows, coverage = original.daily_retention(matrix, pending, processes)
    month_rows, retained, month_queue = original.month_queue(processes)
    month_order = [row["scope"] for row in month_rows if row["status"] == "FROZEN_RELEASED_UNOWNED"]
    daily_queue.update(pending=day_rows, coverage=coverage, first_unposted=pending[0],
                       original_first_ordinal=read(checked(daily_queue["original_queue"]))["tasks"].index(DAY) + 1)
    month_queue.update(pending=month_rows, retained=retained, unowned_in_frozen_order=month_order)
    queue = {"previous_queue": older, "formal_three_books": current, "fiscal116": formal_ref,
             "daily": daily_queue, "monthly": month_queue}
    frozen_order(queue, pending, month_order)
    need(old_queue["daily"]["original_queue"] == daily_queue["original_queue"] and
         old_queue["daily"]["original_first_ordinal"] == daily_queue["original_first_ordinal"] and
         old_queue["monthly"]["frozen_release_audit"] == month_queue["frozen_release_audit"] and
         old_queue["daily"]["axis"] == daily_queue["axis"] and old_queue["monthly"]["axis"] == month_queue["axis"],
         "FROZEN_SCOPE_OR_NONFISCAL_FORMAL_AXIS_DRIFT")

    daily_ref, month_ref = (pin(WAVE / f"{name}_PREFLIGHT.json") for name in ("DAILY", "MONTH"))
    day, month = (read(checked(ref)) for ref in (daily_ref, month_ref))
    control = read(checked(month["control"]))
    node = read(checked(control["month"]["node"]))["task"]
    month_readset = read(checked(control["month"]["year_readset"]))
    need((day["scope"], month["scope"]) == (DAY, MONTH) and day["queue"] == month["queue"] == older and
         day["frozen"]["keys"] == 67032 and day["frozen"]["samples"] == 72 and day["frozen"]["frame_count"] == 1175 and
         control["month"]["keys"] == 23973 and control["month"]["samples"] == 1464 and
         control["installed"] == day["original_plan"]["installed"] and
         not any(row[key] for row in (day, month) for key in ("production_started", "production_lock_opened")),
         "ORIGINAL_NATIVE_PREVIEWS_OR_COUNTS_DRIFT")
    prior = read(PREVIOUS / "PAIR_INPUTS.json")
    resources = prior["resources"]
    private_lock = Path(control["month"]["private_lock"])
    info = private_lock.lstat()
    need((info.st_dev, info.st_ino) != (shared["device"], shared["inode"]) and
         shutil.disk_usage(HERE).free >= resources["disk_reserve"] + resources["output_bytes"],
         "PRIVATE_RESOURCE_OR_LEASE_CONFLICT")
    inputs = day["frozen"]["input_refs"]
    month_inputs = month_readset["prepared_payloads"] + month_readset["public_references"] + month_readset["B_payloads"]
    need({r["path"] for r in day["frozen"]["cache"]}.isdisjoint(r["path"] for r in month_readset["prepared_payloads"]) and
         (node["id"], node["resume_policy"], node["max_attempts"]) == (MONTH, "checkpoint", 1),
         "FROZEN_MONTH_NODE_OR_DAILY_CACHE_OVERLAP")
    for ref in inputs + month_inputs:
        checked(ref)
    need(original.H.raw_formal() == snapshot, "BOOKS_CHANGED_DURING_PRIVATE_RESEAL")
    fresh_owners()
    if write and not FRESH.is_file():
        original.seal(FRESH, queue)
    need(FRESH.is_file(), "SEALED_FRESH_QUEUE_REQUIRED")
    sealed_queue = read(FRESH)
    frozen_order(sealed_queue, pending, month_order)
    stable = ("previous_queue", "formal_three_books", "fiscal116")
    daily_stable = ("frozen_matrix", "original_queue", "original_paused_progress", "original_first_ordinal", "previous_event", "axis")
    month_stable = ("inventory", "frozen_release_audit", "original_native_registry", "previous_event", "axis")
    need(all(sealed_queue[k] == queue[k] for k in stable) and
         all(sealed_queue["daily"][k] == queue["daily"][k] for k in daily_stable) and
         all(sealed_queue["monthly"][k] == queue["monthly"][k] for k in month_stable),
         "SEALED_FRESH_QUEUE_ORIGINAL_PINS_DRIFT")
    result = {
        "status": "EXACT_FROZEN_DAILY_MONTH_FISCAL116_INPUTS_PINNED_AWAITING_CROSS14",
        "pair": [DAY, MONTH], "source_controller": ISSUER, "daily": daily_ref, "monthly": month_ref,
        "queue_scan": pin(FRESH), "original_queue_scan": older, "original_pair_release": prior["original_pair_release"],
        "previous_pair_formal": pin(PREVIOUS / "accepted_native_pair/FORMAL_POST.json"),
        "daily_owner": str(DAY_OWNER), "monthly_owner": str(MONTH_OWNER), "month_private_lock": str(private_lock),
        "resources": resources, "fiscal": {"scope": fiscal["scope"], "refs": refs, "shared_lock": shared,
                                           "formal": formal_ref, "parent_pid": parent["pid"], "compute_pid": compute["pid"]},
        "cross_launcher": pin(CROSS / "board144.py"), "input_hashes_checked": [len(inputs), len(month_inputs)],
        "production_lock_opened": False, "production_started": False, "formal_write": False,
    }
    if write and not INPUTS.is_file():
        original.seal(INPUTS, result)
    need(INPUTS.is_file() and read(INPUTS) == result, "SEALED_PRIVATE_INPUTS_DRIFT")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stage", "verify"))
    args = parser.parse_args()
    no_shared_access()
    print(json.dumps(prepare(write=args.mode == "stage"), ensure_ascii=False))
