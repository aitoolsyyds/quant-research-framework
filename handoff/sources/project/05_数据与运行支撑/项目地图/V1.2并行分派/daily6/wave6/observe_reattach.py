"""Read both original and reattached prerequisite waiters, without claiming a lock."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
import continue51 as W

R, S = W.R, W.S
C, F = W.CROSS, W.FISCAL
CROSS_TASK = "cross26.00.2016.segment.016_024"
FISCAL_TASK = "fiscal162.201712.201801"
CROSS_BOARD = S.BOARD / "V1.2全量验收/cross26_wave3_2016_00_offsets016_024_run_002"
CROSS_BOARD_RUN = C.parent / "wave4"
sys.path.insert(0, str(R.SCHEDULER.parent))
pid_tools = S.load("daily6_original_process_identity", R.SCHEDULER.with_name("processes.py"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_if(path):
    return S.read(path) if path.is_file() else None


def exit_if(path):
    return int(path.read_text().strip()) if path.is_file() and path.read_text().strip() else None


def receipt(path):
    return S.pin(path) if path.is_file() else None


def exact_pid(pid, identity):
    return pid_tools.process_identity(pid) == tuple(identity)


def predecessors():
    daily = W.formal_baseline()
    events = [json.loads(x) for x in (S.CTL / "验收记录.jsonl").read_bytes().splitlines()]
    month, = [e for e in events if "month61.43.2013" in (e.get("slots") or [])]
    require(month["event"] == "MONTH61_INDEPENDENT_ANNUAL_ACCEPTED_V2", "MONTH61_43_2013_FORMAL_EVENT_TYPE")
    return dict(formal_daily50=daily["formal_50"], formal_month43=month)


def board_owned(path):
    path = Path(path)
    require(path.resolve() == path and path.is_relative_to(CROSS_BOARD), "CROSS26_NEW_BOARD_OWNED_PATH")
    return path


def compare_board_plan(preflight, wrapped_plan):
    wrapper = board_owned(wrapped_plan)
    new_ref = S.read(wrapper)
    board_owned(new_ref["path"])
    old, new = W.checked(preflight["plan"]), W.checked(new_ref)
    old_invocation, new_invocation = old["execution_invocation"], new["execution_invocation"]
    target = board_owned(new_invocation["target"])
    allowed = {"plan_ref_file": str(wrapper), "target": str(target)}
    for field in ("expected_segment_argv", "expected_runtime_argv"):
        allowed[field] = old_invocation[field][:-2] + [str(wrapper), str(target)]
    require(new_invocation == old_invocation | allowed and new == old | {"execution_invocation": new_invocation}
            and len(new["source_pins"]) == preflight["source_pin_count"] == 204
            and new["offsets"] == [16, 24] and new["expected_keys"] == 15808
            and len(new["prespecified_sample_keys"]) == preflight["fixed_samples"] == 16,
            "CROSS26_NEW_BOARD_SAME_204_PINS_AND_ORIGINAL_ENTRY")
    return dict(wrapper=receipt(wrapper), plan=new_ref, target=str(target), source_pins=204,
                native_argv=allowed["expected_runtime_argv"], original_program=old_invocation["program"])


def board_cross_terminal(handoff, plan, acquisition, phases, st, openers):
    result_path = CROSS_BOARD_RUN / "RESULT.json"
    result = S.read(result_path)
    release = W.checked(result["released"])
    controller = acquisition["controller_pid"]
    require(result["status"] == "ISOLATED_BOARD_SEGMENT_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"
            and result["task"] == CROSS_TASK and result["scope"] == "cross26.00.2016"
            and Path(result["owner"]) == CROSS_BOARD and result["board_plan"] == plan["plan"]
            and result["old_rejected_provenance"] == handoff["prior_cross_failed_check_result"]
            and result["source_pins_count"] == 204
            and result["checked_keys"] == 15808 and result["checked_state_samples"] == 16
            and result["differences"] == 0 and result["states"] == {"HELD": 15808}
            and result["both_native_exit_codes"] == [0, 0]
            and not result["whole_year_complete"] and result["formal_ledger_writes"] == 0,
            "CROSS26_BOARD_RESULT_EXACT_SCOPE")
    require(result["released"] == receipt(CROSS_BOARD_RUN / "LOCK_RELEASING.json")
            and result["acquisition"] == release["lease_evidence"] == receipt(CROSS_BOARD_RUN / "LOCK_ACQUIRED.json")
            and release["pid"] == controller and release["inode"] == st.st_ino
            and W.same_ident(result["lock_after"], st)
            and datetime.fromisoformat(acquisition["at"]) <= datetime.fromisoformat(release["at"])
            <= datetime.fromisoformat(result["at"]), "CROSS26_BOARD_TERMINAL_LOCK_RELEASE")
    expected_pids = {controller, phases["compute"]["pid"], phases["check"]["pid"]}
    require(len(expected_pids) == 3 and not expected_pids.intersection(openers)
            and not expected_pids.intersection(result["lock_after"]["observed_open_pids"])
            and not exact_pid(controller, acquisition["controller_identity"]), "CROSS26_BOARD_NATIVE_PROCESSES_GONE")
    for phase, field in (("compute", "producer"), ("check", "checker")):
        native = phases[phase]
        require(native["code"] == 0 and not native["process_current"]
                and result[f"{field}_pid"] == native["pid"] and result[f"{field}_exit"] == native["exit"],
                "CROSS26_BOARD_NATIVE_EXIT_BINDING")
    checks = result["checks"]
    ready = W.checked(result["native_ready"])
    partial = W.checked(result["check_report"])
    proof = W.checked(checks["proof"])
    validation = W.checked(checks["validation_plan"])
    completion = W.checked(result["completion"])
    for ref in (result["native_ready"], result["check_report"], checks["proof"],
                checks["validation_plan"], result["completion"], *result["payload"]):
        board_owned(ref["path"])
        S.match(ref)
    frozen = W.checked(plan["plan"])
    check_argv = W.checked(checks["check_launch"])["argv"]
    require(checks["check_launch"] == phases["check"]["launch"] and checks["check_exit"] == phases["check"]["exit"]
            and check_argv == checks["expected_validation_argv"] == validation["validation_invocation"]["expected_validation_argv"]
            and Path(check_argv[3]) == Path(plan["original_program"]["path"]).with_name("pair_validation.py")
            and validation["launch"] == phases["compute"]["launch"] and validation["exit"] == phases["compute"]["exit"]
            and validation["request"] == frozen["request"] == proof["request"] == ready["request"]
            and validation["gold"] == frozen["gold"] == proof["gold"]
            and ready["offsets"] == validation["offsets"] == proof["offsets"] == [16, 24]
            and ready["key_sha256"] == result["frozen_key_sha256"]
            and ready["native_pid"] == result["producer_pid"]
            and ready["files"] == result["payload"] and len(ready["files"]) == 4
            and proof["partial_check"] == result["check_report"]
            and partial["full_keys"] == 15808 and partial["independent_samples"] == 16
            and partial["differences"] == 0 and partial["complete"] is False
            and completion["validated_group"] == checks and completion["formal_credit"] == 0,
            "CROSS26_BOARD_ORIGINAL_B_AND_OUTPUT_CLOSURE")
    return receipt(result_path)


def board_predecessor(rows, st, openers):
    handoff_path = F / "BOARD_OWNER_WAIT_PLAN.json"
    handoff = read_if(handoff_path)
    if not handoff:
        return None
    old_result, old_staging = C / "RESULT.json", F / "STAGING.json"
    require(handoff["status"] == "WAIT_FOR_ACTUAL_AUTHORIZED_BOARD_OWNER"
            and handoff["fiscal_scope"] == FISCAL_TASK and handoff["cross_scope"] == CROSS_TASK
            and Path(handoff["approved_exact_board_owner"]) == CROSS_BOARD
            and Path(handoff["approved_original_lock"]) == R.LOCK
            and W.same_ident(handoff, st, "lock_device", "lock_inode")
            and handoff["prior_cross_original_preflight"] == receipt(C / "SEGMENT_PREFLIGHT.json")
            and handoff["prior_cross_failed_check_result"] == receipt(old_result)
            and handoff["prior_fiscal_exit"] == receipt(F / "queue_recovery.exit")
            and handoff["fiscal_staging"] == receipt(old_staging)
            and handoff["required_source_pins"] == 204 and handoff["expected_cross_keys"] == 15808
            and handoff["expected_cross_check_case_count"] == 16
            and handoff["require_new_live_identity_before_queue_attach"], "CROSS26_BOARD_FISCAL_RESERVATION_SCOPE")
    previous = W.checked(handoff["prior_cross_failed_check_result"])
    require(previous["task"] == CROSS_TASK and previous["native_check_exit_code"] == 1
            and previous["failure"]["message"] == "bounded_owned_pin" and previous["formal_ledger_writes"] == 0,
            "CROSS26_BOARD_PRIOR_FAILED_RESULT")
    previous_fiscal = W.checked(handoff["prior_fiscal_result"])
    require(previous_fiscal["scope"] == FISCAL_TASK and previous_fiscal["exit_code"] == 75
            and previous_fiscal["exit_receipt"] == handoff["prior_fiscal_exit"], "CROSS26_BOARD_PRIOR_FISCAL_EXIT")
    S.match(handoff["prior_governance_proof"])
    state = "AWAITING_AUTHORIZED_CROSS26_BOARD_OWNER"
    active, plan, evidence = [], None, {}
    if CROSS_BOARD.is_dir():
        board_owned(CROSS_BOARD)
        wrappers = list(CROSS_BOARD.glob("PLAN_REF.json")) + list(CROSS_BOARD.glob("*/PLAN_REF.json"))
        require(len(wrappers) <= 1, "CROSS26_BOARD_MULTIPLE_EXACT_PLANS")
        state = "CROSS26_BOARD_DIRECTORY_OBSERVED_AWAITING_FROZEN_PLAN"
        if wrappers:
            plan = compare_board_plan(W.checked(handoff["prior_cross_original_preflight"]), wrappers[0])
            state = "CROSS26_BOARD_FROZEN_PLAN_VERIFIED_WAITING_FOR_NATIVE"
            command = " ".join(plan["native_argv"])
            active = [row for row in rows if row["command"] == command]
            if active:
                require(len(active) == 1, "CROSS26_BOARD_MULTIPLE_NATIVE_PRODUCERS")
                active[0]["identity"] = pid_tools.process_identity(active[0]["pid"])
                active[0]["both_parent_and_child_open_same_lock"] = {active[0]["pid"], active[0]["ppid"]}.issubset(openers)
                state = "CROSS26_BOARD_ACTUAL_PRODUCER_OBSERVED"
    preflight_path = CROSS_BOARD_RUN / "PREFLIGHT.json"
    acquire_path = CROSS_BOARD_RUN / "LOCK_ACQUIRED.json"
    started = read_if(acquire_path)
    if started:
        preflight = S.read(preflight_path)
        original = W.checked(handoff["prior_cross_original_preflight"])
        require(plan and preflight["plan"] == plan["plan"] and preflight["owner"] == str(CROSS_BOARD)
                and preflight["task"] == started["task"] == CROSS_TASK and preflight["exact_source_pins"] == 204
                and preflight["board_plan_native_read_passed"] and preflight["board_output_not_yet_created"]
                and preflight["frozen_source_set_sha256"] == original["plan"]["sha256"]
                and preflight["old_compute_preserved"] == handoff["prior_cross_failed_check_result"]
                and started["source_preflight"] == receipt(preflight_path)
                and Path(started["lock"]) == R.LOCK and W.same_ident(started, st),
                "CROSS26_BOARD_PREFLIGHT_AND_PHYSICAL_FLOCK")
        S.match(started["launcher"])
        parent = started["controller_pid"]
        parent_active = exact_pid(parent, started["controller_identity"])
        parent_rows = W.selected(rows, "cross26/wave4", "board_run.py")
        if parent_active and parent_rows:
            require(len(parent_rows) == 1 and parent_rows[0]["pid"] == parent
                    and parent_rows[0]["command"] == " ".join(started["actual_launcher_argv"]),
                    "CROSS26_BOARD_ACTUAL_OWNER_ARGV")
            active += parent_rows
        phases = cross_retry_phases(CROSS_BOARD_RUN)
        for child in active:
            if child["pid"] == parent:
                continue
            require(child["ppid"] == parent and child["pid"] == phases["compute"]["pid"],
                    "CROSS26_BOARD_ACTUAL_PRODUCER_PARENT")
        result_path = CROSS_BOARD_RUN / "RESULT.json"
        live_path = CROSS_BOARD_RUN / "LIVE_NATIVE_LOCK.json"
        live = read_if(live_path)
        if live:
            require(live["parent"] == parent and live["producer"] == phases["compute"]["pid"]
                    and live["actual_parent"] == receipt(acquire_path) and live["actual_child"] == phases["compute"]["launch"]
                    and W.same_ident(live, st, "shared_device", "shared_inode"), "CROSS26_BOARD_INHERITED_LOCK_PROOF")
        evidence.update(preflight=receipt(preflight_path), acquisition=receipt(acquire_path), phases=phases,
                        live_lock=receipt(live_path), controller_pid=parent, result=receipt(result_path))
        if parent_active and "check" in phases:
            state = "CROSS26_BOARD_NATIVE_B_ACTIVE"
        elif not parent_active and result_path.is_file():
            evidence["verified_terminal"] = board_cross_terminal(handoff, plan, started, phases, st, openers)
            state = "CROSS26_BOARD_NATIVE_AND_B_TERMINAL_ZERO"
        elif not parent_active and (CROSS_BOARD_RUN / "FAILURE.json").is_file():
            evidence["failure"] = receipt(CROSS_BOARD_RUN / "FAILURE.json")
            state = "CROSS26_BOARD_FAILED_AWAIT_OWNER"
        elif not parent_active:
            state = "CROSS26_BOARD_OWNER_GONE_AWAIT_TERMINAL"
    return dict(owner_plan=receipt(handoff_path), board=str(CROSS_BOARD), state=state,
                plan=plan, active=active, previous_failed_result=handoff["prior_cross_failed_check_result"],
                previous_fiscal_exit=handoff["prior_fiscal_exit"], evidence=evidence,
                ready=bool(evidence.get("verified_terminal")))


def cross_retry_phases(root):
    phases = {}
    for phase in ("compute", "check"):
        base = root / "native" / CROSS_TASK
        launch_path, exit_path = base / f"{phase}.launch.json", base / f"{phase}.exit.json"
        if not launch_path.is_file():
            continue
        launch, terminal = S.read(launch_path), read_if(exit_path)
        phases[phase] = dict(pid=launch["pid"], process_current=exact_pid(launch["pid"], launch["identity"]),
                             launch=receipt(launch_path), exit=receipt(exit_path))
        if terminal:
            require(terminal["pid"] == launch["pid"] and terminal["identity"] == launch["identity"]
                    and terminal["source"] == "OWN_SUBPROCESS_WAIT", "CROSS26_RETRY_NATIVE_TERMINAL_IDENTITY")
            phases[phase]["code"] = terminal["native_exit"]
            log = base / f"{phase}.log"
            if terminal["native_exit"] != 0:
                phases[phase]["log"] = receipt(log)
                phases[phase]["error"] = log.read_text().splitlines()[-1]
    return phases


def cross_generation(rows, st, technical, openers):
    first_path = C / "WAIT001_OBSERVED.json"
    old_terminal_path = C / "WAIT001_TERMINAL.json"
    first, first_terminal = read_if(first_path), read_if(old_terminal_path)
    old = W.selected(rows, "cross26/wave3", "run_segment.py")
    new = W.selected(rows, "cross26/wave3", "resume_wait.py")
    retry = W.selected(rows, "cross26/wave3", "recover_pre_spawn.py")
    retry_root = C / "retry_001"
    retry_started_path = retry_root / "STARTED.json"
    retry_terminal_path = retry_root / "TERMINAL.json"
    retry_failed_before_spawn = C / "WAIT002_PRE_SPAWN_FAILURE.json"
    blocker = C / "QUEUE_BLOCKER.json"
    start = C / "WAIT002_STARTED.json"
    finish = C / "WAIT002_TERMINAL.json"
    result = C / "RESULT.json"
    held = C / "LOCK_ACQUIRED.json"
    cross_activity = C / "ACTIVITY.jsonl"
    first_pid = first["pid"] if first else None
    if first:
        require(first["task"] == CROSS_TASK and first["observer_wait_limit_seconds"] == 2400,
                "CROSS26_ORIGINAL_SCOPE_MISMATCH")
        S.match(first["waiter_script"])
        require(not old or (len(old) == 1 and old[0]["pid"] == first_pid and exact_pid(first_pid, first["identity"])),
                "CROSS26_ORIGINAL_PID_IDENTITY")
    if first_terminal:
        require(first is not None and first_terminal["task"] == CROSS_TASK
                and first_terminal["first_wait_pid"] == first_pid
                and first_terminal["first_actual_wait_exit"] == 75 and first_terminal["exact_first_pid_gone"]
                and first_terminal["first_lock_attempts"] == first_terminal["first_cross26_native_launches"] == 0
                and first_terminal["first_observed"] == receipt(first_path)
                and first_terminal["first_timeout"] == receipt(blocker)
                and not exact_pid(first_pid, first["identity"]), "CROSS26_WAIT_ONLY_EXIT_CHAIN")
    began, ended = read_if(start), read_if(finish)
    active = old + new + retry
    acquired = read_if(held)
    current_pid = first_pid
    resolved = False
    records = {}
    state = "ORIGINAL_WAIT_ACTIVE" if old else "AWAIT_ORIGINAL_OR_REATTACH_RECORD"
    if blocker.is_file() and not old:
        state = "ORIGINAL_WAIT_TIMED_OUT_SCOPE_RETAINED"
    if new:
        state = "REATTACH_STARTING_AWAIT_IDENTITY_RECEIPT"
    if began:
        current_pid = began["new_waiter_pid"]
        require(first_terminal is not None and began["same_cross26_task"] == CROSS_TASK
                and began["prior_native_waiter"] == receipt(old_terminal_path)
                and began["producer_preflight"] == receipt(C / "SEGMENT_PREFLIGHT.json")
                and began["runner"] == first["waiter_script"]
                and (began["same_lock_device"], began["same_lock_inode"]) == (st.st_dev, st.st_ino),
                "CROSS26_REATTACH_SOURCE_SCOPE_LOCK_CHAIN")
        S.match(began["helper"])
        require(not new or (len(new) == 1 and new[0]["pid"] == current_pid
                            and exact_pid(current_pid, began["new_waiter_identity"])),
                "CROSS26_REATTACH_PID_IDENTITY")
        state = "REATTACHED_WAIT_ACTIVE" if new else "REATTACH_WITHOUT_OBSERVED_TERMINAL"
        if ended:
            require(ended["started"] == receipt(start), "CROSS26_REATTACH_TERMINAL_PID")
            if exact_pid(current_pid, began["new_waiter_identity"]):
                state = "REATTACH_TERMINAL_PUBLISHED_WAITING_FOR_PROCESS_EXIT"
            else:
                state = "REATTACH_TERMINAL_ZERO" if ended["actual_return_code"] == 0 else "REATTACH_EXIT_WITHOUT_PASS"
    retry_started = read_if(retry_started_path)
    retry_terminal = read_if(retry_terminal_path)
    retry_compute = None
    retry_during_launch = None
    retry_phases = {}
    if retry_started:
        pre_spawn = W.checked(retry_started["prior_pre_spawn_failure"])
        require(retry_started["prior_pre_spawn_failure"] == receipt(retry_failed_before_spawn)
                and pre_spawn["task"] == retry_started["task"] == CROSS_TASK
                and pre_spawn["actual_previous_exit"] == 1 and pre_spawn["prior_native_launches"] == 0
                and pre_spawn["prior_native_exit"] is None and pre_spawn["prior_product_members"] == 0
                and pre_spawn["prior_lease_released"]
                and pre_spawn["previous_waiter"] == receipt(start)
                and pre_spawn["prior_lock_acquired"] == receipt(held)
                and pre_spawn["isolated_preflight"] == receipt(C/"SEGMENT_PREFLIGHT.json"),
                "CROSS26_RETRY_PREVIOUS_PRE_SPAWN_FAILURE_BINDING")
        S.match(pre_spawn["failed_log"])
        S.match(retry_started["helper"])
        S.match(retry_started["runner"])
        S.match(retry_started["reused_frozen_plan"])
        smoke = W.checked(retry_started["supervision_smoke"])
        require(smoke["runner_executed"] and smoke["inherited_fd_verified"]
                and not smoke["shared_lock_attempted"]
                and W.checked(smoke["actual_exit"])["native_exit"] == 0, "CROSS26_RETRY_SUPERVISION_SMOKE")
        current_pid = retry_started["pid"]
        expected_tail = " ".join(retry_started["actual_helper_argv"][-3:])
        require(not retry or (len(retry) == 1 and retry[0]["pid"] == current_pid
                              and retry[0]["command"].endswith(expected_tail)
                              and exact_pid(current_pid, retry_started["identity"])), "CROSS26_RETRY_ACTUAL_PID_AND_ARGV")
        retry_lock = retry_root/"LOCK_ACQUIRED.json"
        if retry_lock.is_file():
            held = retry_lock
            acquired = S.read(held)
            require(same_cross_lock(acquired, st, current_pid), "CROSS26_RETRY_EXACT_LOCK")
        retry_phases = cross_retry_phases(retry_root)
        actual_live = C / "LIVE_NATIVE_LOCK.json"
        retry_compute = receipt(actual_live)
        if retry_compute:
            retry_during_launch = W.checked(retry_compute)
            launch = retry_during_launch["producer_launch"]
            child = W.checked(launch)
            pid = child["pid"]
            require(Path(launch["path"]) == retry_root / "native" / CROSS_TASK / "compute.launch.json"
                    and retry_during_launch["supervisor"] == receipt(held)
                    and retry_during_launch["supervisor_pid"] == current_pid
                    and retry_during_launch["producer_pid"] == pid
                    and child["argv"][5] == str(C / CROSS_TASK / "PLAN_REF.json")
                    and not child["effects"]
                    and W.same_ident(retry_during_launch, st, "original_flock_device", "original_flock_inode"),
                    "CROSS26_RETRY_NATIVE_LAUNCH_SCOPE_AND_LOCK")
            child_row = next((row for row in rows if row["pid"] == pid), None)
            if child_row and exact_pid(pid, child["identity"]):
                require(child_row["ppid"] == current_pid, "CROSS26_RETRY_LIVE_NATIVE_PARENT")
                # A process can exit between ps and lsof. Only report a live inherited lease when both agree.
                retry_during_launch["currently_inherits_lock"] = {pid, current_pid}.issubset(openers)
        state = "CROSS26_RETRY_NATIVE_ACTIVE" if retry and retry_compute else (
            "CROSS26_RETRY_WAIT_ACTIVE" if retry else "CROSS26_RETRY_AWAIT_TERMINAL")
        if retry_terminal:
            require(retry_terminal["started"] == receipt(retry_started_path)
                    and retry_terminal["lock_reacquired"] == receipt(held),
                    "CROSS26_RETRY_TERMINAL_BOUNDARY")
            if not retry:
                state = "CROSS26_RETRY_TERMINAL_ZERO" if retry_terminal["actual_return_code"] == 0 else "CROSS26_RETRY_TERMINAL_NONZERO"
    if result.is_file() and not active:
        body = S.read(result)
        if retry_started:
            proof_route = bool(retry_terminal and retry_terminal["actual_return_code"] == 0
                               and retry_terminal["result"] == receipt(result))
        else:
            proof_route = bool(not began or (ended and ended["actual_return_code"] == 0 and ended["result"] == receipt(result)))
        if proof_route:
            require(technical["ready"] and body["task"] == CROSS_TASK
                    and body["status"] == "ISOLATED_NATIVE_COMPUTE_AND_ORIGINAL_FIXED_STATE_CHECK_PASSED"
                    and body["evidence"]["new_keys"] == 15808 and body["evidence"]["new_samples"] == 16
                    and acquired is not None and acquired["pid"] == current_pid
                    and W.same_ident(acquired, st), "CROSS26_ORIGINAL_RESULT_SCOPE_AND_LOCK")
            if retry_started:
                require(body["evidence"]["admission"] == receipt(held)
                        and W.same_ident(body["shared_lease_released"], st)
                        and current_pid not in openers and not exact_pid(current_pid, retry_started["identity"])
                        and datetime.fromisoformat(acquired["at"]) <= datetime.fromisoformat(body["at"])
                        <= datetime.fromisoformat(retry_terminal["at"]), "CROSS26_RETRY_RESULT_AND_RELEASE")
                for phase in ("compute", "check"):
                    actual, refs = retry_phases[phase], body["evidence"]["native"][phase]
                    require(actual["exit"] == refs["exit"] and actual["launch"] == refs["launch"]
                            and not actual["process_current"] and actual["code"] == 0, "CROSS26_RETRY_NATIVE_TERMINAL")
            records = {p: body["evidence"]["native"][p]["exit"] for p in ("compute", "check")}
            require(all(W.checked(r)["native_exit"] == 0 for r in records.values()), "CROSS26_NATIVE_ZERO_REQUIRED")
            resolved, state = True, "CROSS26_ORIGINAL_NATIVE_AND_B_TERMINAL_ZERO"
    activity = W.lines(cross_activity)
    failures = [r for r in activity if r.get("event") == "ISOLATED_ATTEMPT_FAILED"]
    released = [r for r in activity if r.get("event") == "LEAVING_SHARED_LEASE" and r.get("pid") == current_pid]
    if not resolved and not active and failures and acquired is not None and released:
        require(same_cross_lock(acquired, st, current_pid), "CROSS26_FAILED_ATTEMPT_IDENTITY")
        failed_retry = [v for v in retry_phases.values() if v.get("code") not in (None, 0)]
        if not retry_started:
            state = "CROSS26_ATTEMPT_FAILED_AND_RELEASED"
        elif failed_retry and not exact_pid(current_pid, retry_started["identity"]) and current_pid not in openers:
            state = "CROSS26_RETRY_NATIVE_NONZERO_AND_RELEASED"
    return dict(ready=resolved, state=state, scope=CROSS_TASK, old_active=old, new_active=new,
                actual_attempt_failures=failures, actual_release_markers=released, activity=receipt(cross_activity),
                retry_active=retry, retry_start=receipt(retry_started_path), retry_terminal=receipt(retry_terminal_path),
                retry_pre_spawn_failure=receipt(retry_failed_before_spawn), retry_real_compute_observation=retry_compute,
                retry_spawn_observed=retry_during_launch, retry_native_phases=retry_phases,
                old_pid=first_pid, current_pid=current_pid, acquired=receipt(held),
                sources=dict(old_observed=receipt(first_path), old_timeout=receipt(blocker),
                             old_exit=receipt(old_terminal_path), reattach_start=receipt(start),
                             reattach_exit=receipt(finish), result=receipt(result)), native=records)


def same_cross_lock(acquired, st, pid):
    return acquired["pid"] == pid and W.same_ident(acquired, st)


def fiscal_exit_route(root, reattachment_present, recovery_present=False):
    if recovery_present:
        return root / "queue_recovery.exit"
    return root / ("queue_reattach.exit" if reattachment_present else "queue_wait.exit")


def fiscal_recovery(rows, st, cross, staging, next_exit_path):
    binding_path = F / "CROSS_RETRY_BINDING.json"
    expected_terminal = F / "DAILY6_FISCAL_TERMINAL.json"
    handoff_path = F / "DAILY6_RECOVERY_HANDOFF.json"
    blocked_path = F / "DAILY6_FISCAL_RECOVERY_BLOCKED.json"
    active = W.selected(rows, "fiscal/wave11", "follow_cross_retry.py")
    binding = read_if(binding_path)
    if not binding:
        return dict(active=active, binding=None, terminal=receipt(expected_terminal))
    recorded = binding["fiscal_waiter"]
    old_ident = S.read(F / "QUEUE_REATTACH_NATIVE_READBACK.json")["fiscal_native_waiter"]
    old_roles = S.read(F / "PROCESS_IDENTITY_ROLES.json")
    prior_cross = W.checked(cross["sources"]["reattach_start"])
    cross_live = cross["retry_spawn_observed"]
    require(binding["scope"] == FISCAL_TASK and binding["fiscal_stage"] == staging
            and binding["status"] == "CROSS_RETRY_GENERATION_BOUND_BEFORE_FISCAL_START"
            and binding["previous_fiscal_exit"] == receipt(next_exit_path) and exit_if(next_exit_path) == 75
            and set(binding["replaced_waiters_exited"]) == {old_ident["pid"], old_roles["shell_wrapper"]["pid"],
                                                           prior_cross["new_waiter_pid"]}
            and not exact_pid(old_ident["pid"], old_ident["identity"])
            and not exact_pid(prior_cross["new_waiter_pid"], prior_cross["new_waiter_identity"])
            and not binding["fiscal_output_before_reattach"], "FISCAL_RECOVERY_SCOPE_AND_PRIOR_NATIVE_EXITS")
    previous = W.checked(binding["previous_fiscal_blocked_result"])
    require(previous["status"] == "BLOCKED" and previous["scope"] == FISCAL_TASK, "FISCAL_RECOVERY_PRIOR_BLOCKED_RESULT")
    require(cross_live and binding["cross_retry_started"] == cross["retry_start"]
            and binding["cross_retry_flock"] == cross["acquired"]
            and binding["cross_live_lease"] == cross["retry_real_compute_observation"]
            and binding["cross_previous_real_failure"] == cross["retry_pre_spawn_failure"]
            and binding["cross_retry_owner_pid"] == cross["current_pid"]
            and binding["cross_retry_producer_pid"] == cross_live["producer_pid"]
            and binding["cross_producer_launch"] == cross_live["producer_launch"]
            and Path(binding["cross_result_expected_path"]) == C / "RESULT.json"
            and Path(binding["cross_retry_terminal_expected_path"]) == C / "retry_001/TERMINAL.json"
            and Path(binding["daily_terminal_expected_path"]) == expected_terminal
            and Path(binding["heavy_lock_path"]) == R.LOCK and binding["heavy_lock_inode"] == st.st_ino,
            "FISCAL_RECOVERY_EXACT_CROSS_RETRY_AND_LOCK")
    owner = recorded["pid"]
    identity = (recorded["pgid"], recorded["start_identity_sha256"])
    if active:
        require(len(active) == 1 and active[0]["pid"] == owner and active[0]["ppid"] == recorded["ppid"]
                and active[0]["command"].endswith(f"follow_cross_retry.py {staging['sha256']}")
                and exact_pid(owner, identity), "FISCAL_RECOVERY_ACTUAL_PID_AND_ARGV")
    handoff = read_if(handoff_path)
    if handoff:
        terminal = handoff["single_success_terminal"]
        contract_fields = terminal["requires"]
        require(handoff["scope"] == FISCAL_TASK and handoff["next_daily_scope"] == W.TASK
                and handoff["current_fiscal_waiter"] == recorded
                and handoff["current_generation_binding"] == receipt(binding_path)
                and handoff["preserved_previous_exit_75"] == binding["previous_fiscal_exit"]
                and handoff["prior_blocked_result"] == binding["previous_fiscal_blocked_result"]
                and handoff["cross_retry_terminal"] == binding["cross_retry_terminal_expected_path"]
                and handoff["cross_reserved_result"] == binding["cross_result_expected_path"]
                and Path(terminal["path"]) == expected_terminal
                and terminal["required_status"] == "PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL"
                and contract_fields["current_queue_own_exit"] == "queue_recovery.exit = 0"
                and contract_fields["fiscal_verification"] == str(F / "VERIFICATION.json")
                and list(map(Path, contract_fields["separate_native_wait_exits"])) ==
                [F / "run-001" / f"{phase}.exit.json" for phase in ("compute", "check")]
                and contract_fields["sample_differences"] == 0
                and contract_fields["fiscal_original_flock_released"]
                and contract_fields["fiscal_owner_and_child_processes_gone"], "FISCAL_RECOVERY_SUPPORTED_HANDOFF")
    blocked = read_if(blocked_path)
    if blocked:
        current_exit = F / "queue_recovery.exit"
        require(blocked["scope"] == FISCAL_TASK and blocked["daily_scope"] == W.TASK
                and blocked["status"] == "FISCAL_PREDECESSOR_FAILED_NO_DAILY_SUCCESS"
                and Path(blocked["sole_success_terminal_path"]) == expected_terminal
                and blocked["actual_current_financial_exit"] == receipt(current_exit)
                and blocked["actual_current_financial_code"] == exit_if(current_exit) != 0,
                "FISCAL_RECOVERY_BLOCKER_BINDS_CURRENT_EXIT")
        S.match(blocked["bound_failure"])
    return dict(active=active, binding=receipt(binding_path), handoff=receipt(handoff_path),
                blocked=receipt(blocked_path),
                terminal=receipt(expected_terminal),
                waiter=recorded, live=exact_pid(owner, identity), script=receipt(F / "follow_cross_retry.py"))


def fiscal_scope_result(verification, cross):
    require(cross["ready"] and verification.get("task_id") == FISCAL_TASK
            and verification.get("status") == "PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK"
            and verification.get("prespecified_samples") == 5832 and verification.get("prespecified_differences") == 0,
            "FISCAL_TERMINAL_SCOPE_AND_SAMPLES")
    return verification


def verified_fiscal_terminal(recovery, code_path, cross_links, verification, st, openers):
    terminal = W.checked(recovery["terminal"])
    require(terminal["status"] == "PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL"
            and terminal["scope"] == FISCAL_TASK
            and terminal["queue_exit"] == receipt(code_path) and terminal["exit_code"] == exit_if(code_path) == 0
            and terminal["fiscal_waiter"] == recovery["waiter"] and terminal["fiscal_waiter_exited"]
            and not recovery["live"] and not recovery["active"]
            and terminal["verification"] == receipt(F / "VERIFICATION.json")
            and terminal["admission"] == receipt(F / "run-001/admission.json")
            and all(terminal[field] == pin for field, pin in cross_links.items())
            and terminal["verified_under_common_flock"] and terminal["shared_lock_released"]
            and terminal["shared_lock"] == verification["shared_lock"] and W.same_ident(terminal["shared_lock"], st)
            and terminal["native"] == verification["native"]
            and terminal["structure_keys"] == verification["keys"] == 753462
            and terminal["prespecified_samples"] == 5832 and terminal["prespecified_differences"] == 0
            and terminal["verified_parquets"] == len(verification["payload_pins"]) == 896
            and not terminal["formal_ledger_written"]
            and datetime.fromisoformat(verification["at"]) <= datetime.fromisoformat(terminal["at"]),
            "FISCAL_RECOVERY_VERIFIED_TERMINAL_ENVELOPE")
    owner = recovery["waiter"]
    phase_pids = {row["pid"] for row in terminal["native"].values()}
    possible_openers = {owner["pid"], owner["ppid"]} | phase_pids
    require(len(phase_pids) == 2 and not possible_openers.intersection(openers)
            and not possible_openers.intersection(terminal["current_lock_openers"])
            and pid_tools.process_identity(owner["ppid"]) is None
            and all(not exact_pid(row["pid"], (row["pgid"], row["start_identity"])) for row in terminal["native"].values()),
            "FISCAL_RECOVERY_OWNER_AND_CHILD_RELEASE")


def board_fiscal_wait(rows, st, board, openers):
    """Read the waiter for the exact authorized Board result and its own queue exit."""
    if board is None:
        return None
    binding_path = F / "CROSS_BOARD_OWNER_BINDING.json"
    handoff_path = F / "DAILY6_BOARD_OWNER_HANDOFF.json"
    exit_path = F / "queue_board_owner.exit"
    terminal_path = F / "DAILY6_FISCAL_TERMINAL.json"
    active = W.selected(rows, "fiscal/wave11", "follow_cross_board.py")
    binding = read_if(binding_path)
    prior_dir = F / "board-wait-attempt1"
    prior_code = exit_if(prior_dir / exit_path.name)
    prior_log = receipt(prior_dir / "queue_board_owner.log")
    if prior_code is not None:
        prior = S.read(prior_dir / binding_path.name)
        prior_owner = prior["fiscal_waiter"]
        prior_identity = (prior_owner["pgid"], prior_owner["start_identity_sha256"])
        require(prior["scope"] == FISCAL_TASK and prior["wait_plan"] == board["owner_plan"]
                and prior_code == 1 and not exact_pid(prior_owner["pid"], prior_identity)
                and "NameError: name 'queue_wait' is not defined" in Path(prior_log["path"]).read_text(),
                "FISCAL_BOARD_PRESERVED_PRE_QUEUE_EXCEPTION")
    status = dict(ready=False, active=active, prior_exit=receipt(prior_dir / exit_path.name),
                  prior_code=prior_code, prior_log=prior_log, state="AWAITING_FISCAL_BOARD_BINDING")
    if not binding:
        return status
    waiter, upstream = binding["fiscal_waiter"], board["evidence"]
    wait_plan = W.checked(board["owner_plan"])
    require(binding["status"] == "NEW_CROSS_BOARD_GENERATION_BOUND_NO_FISCAL_PRODUCTION"
            and binding["scope"] == FISCAL_TASK and binding["wait_plan"] == board["owner_plan"]
            and binding["previous_fiscal_exit"] == board["previous_fiscal_exit"]
            and binding["previous_fiscal_result"] == wait_plan["prior_fiscal_result"]
            and binding["fiscal_stage"] == wait_plan["fiscal_staging"]
            and binding["prior_cross_failed_check_result"] == board["previous_failed_result"]
            and binding["cross_owner_path"] == board["board"]
            and binding["cross_owner_pid"] == upstream["controller_pid"]
            and binding["cross_producer_pid"] == upstream["phases"]["compute"]["pid"]
            and binding["cross_board_pins"] == 204
            and binding["cross_preflight"] == upstream["preflight"]
            and binding["cross_acquisition"] == upstream["acquisition"]
            and binding["cross_native_lock"] == upstream["live_lock"]
            and binding["cross_launch"] == upstream["phases"]["compute"]["launch"]
            and binding["board_plan"] == board["plan"]["plan"]
            and Path(binding["board_result"]) == CROSS_BOARD_RUN / "RESULT.json"
            and Path(binding["cross_releasing"]) == CROSS_BOARD_RUN / "LOCK_RELEASING.json"
            and Path(binding["daily_success_envelope"]) == terminal_path
            and binding["current_flock_inode"] == st.st_ino and not binding["fiscal_outputs_created"],
            "FISCAL_BOARD_EXACT_CROSS_OWNER_AND_FROZEN_STAGE")
    if prior_code is not None:
        require(prior_owner["pid"] != waiter["pid"], "FISCAL_BOARD_LIVE_PID_IS_PRESERVED_FAILURE")
    identity = (waiter["pgid"], waiter["start_identity_sha256"])
    current = exact_pid(waiter["pid"], identity)
    if active:
        require(len(active) == 1 and current and active[0]["pid"] == waiter["pid"]
                and active[0]["ppid"] == waiter["ppid"]
                and active[0]["command"].endswith(f"follow_cross_board.py {binding['fiscal_stage']['sha256']}"),
                "FISCAL_BOARD_LIVE_PID_AND_ARGV")
    present_admission = (F / "run-001/admission.json").is_file()
    code = exit_if(exit_path)
    handoff = read_if(handoff_path)
    if handoff:
        success = handoff["single_success_terminal"]
        required = success["requires"]
        require(handoff["status"] == "AUTHORIZED_BOARD_CROSS_WAIT_BOUND"
                and handoff["scope"] == FISCAL_TASK and handoff["successor"] == W.TASK
                and handoff["fiscal_current_waiter"] == waiter and handoff["new_cross_owner"] == board["board"]
                and handoff["new_cross_owner_pid"] == binding["cross_owner_pid"]
                and handoff["actual_cross_producer"] == binding["cross_producer_pid"]
                and handoff["expected_cross_terminal"] == binding["board_result"]
                and handoff["new_cross_flanked_by_same_lock"] == binding["cross_acquisition"]
                and handoff["preserved_previous_queue_exit"] == binding["previous_fiscal_exit"]
                and handoff["current_wait_binding"] == receipt(binding_path)
                and Path(success["path"]) == terminal_path
                and success["required_status"] == "PASS_FISCAL_REAL_NATIVE_AND_B_TERMINAL"
                and Path(required["queue_exit_file"]) == exit_path and required["queue_exit_code"] == 0
                and required["verification"] == str(F / "VERIFICATION.json")
                and required["native_compute_exit"] == str(F / "run-001/compute.exit.json")
                and required["native_check_exit"] == str(F / "run-001/check.exit.json")
                and required["both_native_exit_codes"] == [0, 0] and required["verification_under_flock"]
                and required["all_fiscal_processes_exited_and_flock_released"], "FISCAL_BOARD_SUPPORTED_HANDOFF")
    if current:
        state = "FISCAL_BOARD_NATIVE_RUNNING" if present_admission else "FISCAL_BOARD_WAITING"
    elif code is None:
        state = "FISCAL_BOARD_AWAIT_ACTUAL_EXIT"
    elif code == 0:
        state = "FISCAL_BOARD_AWAIT_OWNER_TERMINAL"
    else:
        state = "FISCAL_BOARD_ACTUAL_EXIT_WITHOUT_SUCCESS"
    snapshot = status | dict(state=state, binding=receipt(binding_path), waiter=waiter, live=current,
                             handoff=receipt(handoff_path), exit_expected=str(exit_path), exit=receipt(exit_path),
                             exit_code=code, terminal=receipt(terminal_path), admission=receipt(F / "run-001/admission.json"),
                             verification=receipt(F / "VERIFICATION.json"))
    if board["ready"] and not current and not active and handoff and snapshot["terminal"]:
        selected = exit_path
        if code == 1:
            selected = board_fiscal_recovered_readback(snapshot, st, openers)
        if exit_if(selected) == 0:
            board_fiscal_terminal(snapshot, board, st, openers, selected)
            snapshot.update(ready=True, state="FISCAL_BOARD_ORIGINAL_NATIVE_AND_B_TERMINAL_ZERO",
                            verified_exit=receipt(selected))
    return snapshot


def board_fiscal_recovered_readback(snapshot, st, openers):
    selected = F / "queue_board_readback.exit"
    recovery_ref = receipt(F / "BOARD_READBACK_RECOVERY_VERIFIED.json")
    started_ref = receipt(F / "BOARD_READBACK_RECOVERY_STARTED.json")
    recovery, started = map(W.checked, (recovery_ref, started_ref))
    terminal = W.checked(snapshot["terminal"])
    verification = W.checked(snapshot["verification"])
    failed_log = F / "queue_board_owner.log"
    require(exit_if(selected) == 0 and terminal["queue_exit"] == receipt(selected)
            and terminal["original_queue_exit"] == snapshot["exit"]
            and terminal["original_queue_exit_code"] == snapshot["exit_code"] == 1
            and terminal["recovered_readback"] == recovery_ref
            and terminal["readback_only_recovered_under_reacquired_flock"]
            and terminal["production_lease_released_before_readback_recovery"]
            and recovery["scope"] == started["scope"] == FISCAL_TASK and recovery["readback_only"]
            and recovery["proof"] == snapshot["verification"] and recovery["started"] == started_ref
            and started["original_wrapper_exit"] == snapshot["exit"]
            and started["original_wrapper_log"] == receipt(failed_log)
            and "TypeError: main() got an unexpected keyword argument 'lease_fd'" in failed_log.read_text()
            and started["explicit_local_readback"] == receipt(F / "readback.py")
            and started["no_compute_restarted"] and started["no_check_restarted"]
            and W.same_ident(started, st, "heavy_lock_device", "heavy_lock_inode")
            and started["pid"] not in openers and pid_tools.process_identity(started["pid"]) is None
            and started["original_native_exits"] == {phase: verification["native"][phase]["wait"] for phase in ("compute", "check")}
            and datetime.fromisoformat(verification["native"]["check"]["exited"]) <= datetime.fromisoformat(started["at"])
            <= datetime.fromisoformat(verification["at"]) <= datetime.fromisoformat(recovery["at"])
            <= datetime.fromisoformat(terminal["at"]), "FISCAL_BOARD_NATIVE_PRESERVED_READBACK_RECOVERY")
    snapshot.update(original_exit_preserved=snapshot["exit"], recovered_readback=recovery_ref,
                    recovered_readback_start=started_ref)
    return selected


def board_fiscal_terminal(snapshot, board, st, openers, selected):
    admission = W.checked(snapshot["admission"])
    verification = fiscal_scope_result(W.checked(snapshot["verification"]), board)
    terminal = W.checked(snapshot["terminal"])
    cross_result = W.checked(board["evidence"]["verified_terminal"])
    links = dict(cross_result=board["evidence"]["verified_terminal"], cross_board_binding=snapshot["binding"],
                 cross_original_lock_release=cross_result["released"])
    predecessors = admission["predecessors"]
    require(terminal["generation"] == "AUTHORIZED_CROSS_BOARD_OWNER"
            and verification["scope"] == FISCAL_TASK and verification["staged"] == admission["staged"] == receipt(F / "STAGING.json")
            and verification["verification_published_under_shared_flock"]
            and W.same_ident(admission, st, "lock_device", "lock_inode")
            and sum(map(len, verification["commit_pins"].values())) == 128
            and predecessors == verification["predecessors"]
            and predecessors["ready"] and predecessors["valid_new_result"]
            and predecessors["cross_pre_fiscal_flock"] == board["evidence"]["acquisition"]
            and all(predecessors[field] == ref for field, ref in links.items())
            and datetime.fromisoformat(cross_result["at"]) <= datetime.fromisoformat(admission["at"]),
            "FISCAL_BOARD_NATIVE_ADMISSION_ORDER_AND_OUTPUT_CLOSURE")
    for phase in ("compute", "check"):
        base = F / "run-001"
        native = verification["native"][phase]
        launch_ref, identity_ref, exit_ref = (receipt(base / f"{phase}.{part}.json") for part in ("launch", "identity", "exit"))
        require(native["launch"] == launch_ref and native["identity"] == identity_ref and native["wait"] == exit_ref,
                "FISCAL_BOARD_ORIGINAL_NATIVE_PATHS")
        launch, identity, exit_ = map(W.checked, (launch_ref, identity_ref, exit_ref))
        require(native["pid"] == launch["pid"] == exit_["pid"] == identity["pid"]
                and native["ppid"] == identity["ppid"] == snapshot["waiter"]["pid"]
                and exit_["exit_code"] == native["exit_code"] == 0 and exit_["source"] == "OWN_SUBPROCESS_WAIT"
                and exit_["launched"] == launch_ref and launch["argv"] == exit_["argv"]
                and identity["staged_sha256"] == admission["staged"]["sha256"]
                and W.same_ident(identity, st, "inherited_lock_device", "inherited_lock_inode"),
                "FISCAL_BOARD_ORIGINAL_NATIVE_WAITS")
    verified_fiscal_terminal(snapshot, selected, links, verification, st, openers)


def fiscal_generation(rows, st, cross, openers):
    initial = F / "INITIAL_WAITER_IDENTITIES.json"
    old = S.read(initial)
    stage = W.checked(old["fiscal_staging"])
    cross_plan = W.checked(old["cross_frozen_preflight"])
    require(stage["scope"] == FISCAL_TASK and cross_plan["task"] == CROSS_TASK, "FISCAL_11_ORIGINAL_SCOPE_CHAIN")
    old_code_path = F / "queue_wait.exit"
    reattach_path = F / "QUEUE_REATTACH.json"
    next_exit_path = F / "queue_reattach.exit"
    old_active = W.selected(rows, "fiscal/wave11", "queue_wait.py")
    new_active = W.selected(rows, "fiscal/wave11", "reattach_wait.py")
    require(not old_active or (len(old_active) == 1 and old_active[0]["pid"] == old["financial_waiter"]["pid"]
                               and exact_pid(old_active[0]["pid"], old["financial_waiter"]["identity"])),
            "FISCAL_ORIGINAL_PID_IDENTITY")
    old_code = exit_if(old_code_path)
    reattach, next_code = read_if(reattach_path), exit_if(next_exit_path)
    recovery = fiscal_recovery(rows, st, cross, old["fiscal_staging"], next_exit_path)
    selected_terminal = fiscal_exit_route(F, reattach is not None, bool(recovery["binding"]))
    state = "ORIGINAL_WAIT_ACTIVE" if old_active else "AWAIT_ORIGINAL_OR_REATTACH_RECORD"
    if old_code == 75 and not old_active:
        state = "OLD_FISCAL_75_WAIT_ONLY_SCOPE_RETAINED"
    if new_active:
        state = "REATTACH_STARTING_AWAIT_SCOPE_RECEIPT"
    if reattach:
        require(reattach["old_financial_pid"] == old["financial_waiter"]["pid"]
                and reattach["old_cross_pid"] == old["cross_old_waiter"]["pid"]
                and reattach["both_old_waiters_exited"] and reattach["prior_financial_wait_exit"] == old_code == 75
                and reattach["native_cross_restart_pid"] != cross["old_pid"]
                and reattach["exact_cross_preflight"] == old["cross_frozen_preflight"]
                and reattach["fiscal_staging"] == old["fiscal_staging"]
                and reattach["prior_cross_blocker"] == cross["sources"]["old_timeout"],
                "FISCAL_REATTACH_SCOPE_AND_CROSS_GENERATION")
        S.match(reattach["prior_fiscal_wait"])
        start = W.checked(cross["sources"]["reattach_start"])
        require(reattach["native_cross_restart_pid"] == start["new_waiter_pid"]
                and reattach["native_cross_restart_identity"] == start["new_waiter_identity"],
                "FISCAL_REATTACH_CROSS_GENERATION_IDENTITY")
        if "cross_wait002_started" in reattach:
            require(reattach["cross_wait002_started"] == cross["sources"]["reattach_start"]
                    and reattach["prior_fiscal_exit"] == receipt(old_code_path)
                    and reattach["prior_cross_terminal"] == cross["sources"]["old_exit"]
                    and reattach["recorded_cross_helper_argv"] == start["actual_helper_argv"]
                    and reattach["same_lock_inode"] == st.st_ino, "FISCAL_REATTACH_GENERATION_AND_PREDECESSOR")
            S.match(reattach["cross_helper"])
            arguments = f"reattach_wait.py {old['fiscal_staging']['sha256']}"
        else:
            arguments = f"reattach_wait.py {cross['current_pid']} {old['fiscal_staging']['sha256']}"
        if new_active:
            require(len(new_active) == 1 and new_active[0]["command"].endswith(arguments), "FISCAL_REATTACH_ARGV")
            new_active[0]["native_start_identity"] = pid_tools.process_identity(new_active[0]["pid"])
        state = "REATTACHED_WAIT_ACTIVE" if new_active else "REATTACH_WITHOUT_OBSERVED_TERMINAL"
        if next_code is not None:
            state = "REATTACH_TERMINAL_ZERO" if next_code == 0 else "REATTACH_EXIT_WITHOUT_PASS"
    stage_script = F / "reattach_wait.py"
    text = stage_script.read_text()
    source_mismatch = ('actual.endswith(name + " " + actual.split()[-1])' in text and
                       "resume_wait.py" not in text)
    report = F / "VERIFICATION.json"
    verification = read_if(report)
    resolved = False
    records = {}
    selected_code = exit_if(selected_terminal)
    recovery_active = bool(recovery["active"] or recovery.get("live"))
    recovery_has_contract = bool(recovery.get("handoff") and recovery["terminal"])
    if (verification is not None and selected_code == 0 and not new_active and not old_active and not recovery_active
            and (not recovery["binding"] or recovery_has_contract)):
        fiscal_scope_result(verification, cross)
        require(W.same_ident(verification["shared_lock"], st)
                and verification["verification_published_under_shared_flock"]
                and verification["staged"] == old["fiscal_staging"]
                and len(verification["payload_pins"]) == 896, "FISCAL_TERMINAL_SHARED_LOCK_AND_OUTPUT_CLOSURE")
        admission = S.read(F / "run-001/admission.json")
        saved_cross_result = admission["predecessors"]["cross_result"]
        require(saved_cross_result == cross["sources"]["result"], "FISCAL_DID_NOT_USE_EXACT_CROSS_TERMINAL")
        if recovery["binding"]:
            require(admission["predecessors"]["cross_retry_binding"] == recovery["binding"]
                    and admission["predecessors"]["cross_retry_terminal"] == cross["retry_terminal"]
                    and admission["predecessors"]["cross_pre_fiscal_flock"] == cross["acquired"]
                    and admission["predecessors"] == verification["predecessors"]
                    and datetime.fromisoformat(W.checked(cross["retry_terminal"])["at"]) <=
                    datetime.fromisoformat(admission["at"]), "FISCAL_RECOVERY_ACTUAL_PREDECESSOR_ORDER")
        owner_pids = set()
        for p in ("compute", "check"):
            native = F / "run-001" / f"{p}.exit.json"
            exit_record = S.read(native)
            ident = S.read(native.with_name(f"{p}.identity.json"))
            require(exit_record["exit_code"] == 0 and exit_record["source"] == "OWN_SUBPROCESS_WAIT"
                    and exit_record["pid"] == ident["pid"] == verification["native"][p]["pid"]
                    and verification["native"][p]["wait"] == receipt(native)
                    and verification["native"][p]["identity"] == receipt(native.with_name(f"{p}.identity.json"))
                    and W.same_ident(ident, st, "inherited_lock_device", "inherited_lock_inode"),
                    f"FISCAL_{p}_NATIVE_EXIT_IDENTITY")
            records[p] = receipt(native)
            owner_pids.add(ident["ppid"])
        require(len(owner_pids) == 1, "FISCAL_COMPUTE_AND_CHECK_ACTUAL_OWNER_MISMATCH")
        capture_path = W.HERE / "REATTACH_OBSERVATION.json"
        if recovery["binding"]:
            require(owner_pids == {recovery["waiter"]["pid"]}, "FISCAL_RECOVERY_NATIVE_PARENT")
            verified_fiscal_terminal(recovery, selected_terminal, {
                "cross_retry_terminal": cross["retry_terminal"], "cross_result": cross["sources"]["result"],
            }, verification, st, openers)
        elif reattach and capture_path.is_file():
            capture = S.read(capture_path)["fiscal"]
            if capture["reattach_start"] == receipt(reattach_path) and capture["new_active"]:
                require(owner_pids == {p["pid"] for p in capture["new_active"]},
                        "FISCAL_NATIVE_PARENT_MISMATCHES_OBSERVED_NEW_WAITER")
        resolved, state = True, "FISCAL_ORIGINAL_NATIVE_AND_B_TERMINAL_ZERO"
    handoff_path = F / "DAILY6_HANDOFF.json"
    blocked_path = F / "DAILY6_FISCAL_BLOCKED.json"
    contract = read_if(handoff_path)
    owner_blocked = read_if(blocked_path)
    if contract:
        require(contract["fiscal_scope"] == FISCAL_TASK and contract["intended_daily_successor"] == W.TASK
                and contract["fiscal_frozen_staging"] == old["fiscal_staging"]
                and contract["wait_only_binding"] == receipt(reattach_path)
                and Path(contract["success"]["selected_wait_exit"]["path"]) == next_exit_path
                and contract["success"]["verification"]["task_id"] == FISCAL_TASK
                and contract["success"]["verification"]["prespecified_samples"] == 5832,
                "FISCAL_SUPPORTED_DAILY6_HANDOFF_MISMATCH")
        S.match(contract["process_role_evidence"])
        if verification is not None:
            require(verification["keys"] == contract["success"]["verification"]["keys"],
                    "FISCAL_HANDOFF_FROZEN_KEY_COUNT")
    if owner_blocked:
        require(owner_blocked["fiscal_scope"] == FISCAL_TASK and owner_blocked["daily_scope"] == W.TASK
                and owner_blocked["terminal_requirements"] == receipt(handoff_path)
                and owner_blocked["actual_selected_exit"] == receipt(next_exit_path)
                and owner_blocked["selected_exit_code"] == next_code,
                "FISCAL_OWNER_BLOCKED_RECEIPT_MISMATCH")
    if recovery["active"] and not recovery["binding"]:
        state = "FISCAL_RECOVERY_STARTING_AWAIT_BINDING"
    elif recovery["binding"] and not resolved:
        if recovery_active:
            state = "FISCAL_RECOVERY_PRODUCTION_ACTIVE" if cross["ready"] and (F / "run-001/admission.json").is_file() else "FISCAL_RECOVERY_WAITING"
        else:
            state = "FISCAL_RECOVERY_AWAIT_ACTUAL_EXIT" if selected_code is None else (
                "FISCAL_RECOVERY_WAIT_EXIT_WITHOUT_PASS" if selected_code != 0 else "FISCAL_RECOVERY_AWAIT_OWNER_TERMINAL")
    elif owner_blocked and not resolved:
        state = ("OLD_FISCAL_REATTACH_75_AWAITING_NEXT_GENERATION_FOR_CROSS26_RETRY"
                 if cross["retry_start"] else "FISCAL_REATTACH_EXIT_75_WITHOUT_PRODUCTION")
    return dict(ready=resolved, state=state, scope=FISCAL_TASK, old_active=old_active, new_active=new_active,
                recovery=recovery, selected_exit_expected=str(selected_terminal), selected_exit_code=selected_code,
                supported_handoff=receipt(handoff_path), owner_blocked=receipt(blocked_path),
                initial=receipt(initial), original_wait_exit=receipt(old_code_path), original_wait_code=old_code,
                reattach_start=receipt(reattach_path), reattach_exit=receipt(next_exit_path),
                reattach_code=next_code, most_recent_selected_exit=receipt(selected_terminal),
                verification=receipt(report), native=records, source_check=dict(
                    script=receipt(stage_script), original_cross_command_tail_only=source_mismatch,
                    known_resume_helper="cross26/wave3/resume_wait.py"))


def observe():
    st = R.LOCK.stat()
    process = W.process_list()
    current = W.technical(process, st)
    journal = W.lines(W.HERE / "ACTIVITY.jsonl")
    reservations = {r["wave"]: r["reservation"] for r in journal
                    if r["event"] == "EARLIER_MONTHLY_NATIVE_OWNER_OBSERVED"}
    monthly = W.monthly(process, st, reservations, read_only=True)
    openers = R.process_snapshot()
    current_pids = {int(pid) for pid in openers["openers"]}
    cross = cross_generation(process, st, current, current_pids)
    fiscal = fiscal_generation(process, st, cross, current_pids)
    board = board_predecessor(process, st, current_pids)
    board_fiscal = board_fiscal_wait(process, st, board, current_pids)
    later_prerequisites = (board["ready"] and board_fiscal["ready"]) if board else (cross["ready"] and fiscal["ready"])
    return dict(at=R.now(), scope=W.TASK, formal_predecessors=predecessors(), lock=dict(
        path=str(R.LOCK), device=st.st_dev, inode=st.st_ino, openers=openers),
        technical=current, cross26=cross, fiscal=fiscal, monthly=monthly, board_successor=board,
        board_fiscal=board_fiscal,
        live_daily6_old_watcher=[p for p in process if "daily6/wave6/continue51.py wait " in p["command"]],
        predecessors_verified=current["ready"] and later_prerequisites and monthly["ready"],
        acquisition_attempted=False, production_launched=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", type=int, metavar="SECONDS")
    args = parser.parse_args()
    if args.watch is None:
        print(json.dumps(observe(), ensure_ascii=False, indent=2))
        return 0
    deadline = time.monotonic() + args.watch
    current = None
    while True:
        try:
            observation = observe()
        except (AssertionError, KeyError, OSError, ValueError) as exc:
            event = (type(exc).__name__, str(exc))
            if event != current:
                print(json.dumps(dict(at=R.now(), scope=W.TASK, observer_error=event,
                                      acquisition_attempted=False, production_launched=False),
                                 ensure_ascii=False), flush=True)
                current = event
            if time.monotonic() >= deadline:
                return 75
            time.sleep(min(20, max(0, deadline - time.monotonic())))
            continue
        digest = (observation["technical"]["ready"], observation["cross26"]["state"],
                  observation["fiscal"]["state"], observation["cross26"]["current_pid"],
                  (observation["board_successor"] or {}).get("state"),
                  (observation["board_fiscal"] or {}).get("state"),
                  tuple(observation["monthly"]["pending"]),
                  observation["predecessors_verified"])
        if digest != current:
            print(json.dumps(observation, ensure_ascii=False), flush=True)
            current = digest
        if observation["predecessors_verified"]:
            return 0
        if time.monotonic() >= deadline:
            return 75
        time.sleep(min(20, max(0, deadline - time.monotonic())))


if __name__ == "__main__":
    raise SystemExit(main())
