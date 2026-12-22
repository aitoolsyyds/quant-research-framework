"""Independently read back both plan receipts and the actual predecessor state."""
from datetime import datetime
import json
from pathlib import Path
import shutil
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight as p

from pair_parent import observed_openers

HERE, W28, CROSS, FISCAL = p.HERE, p.W28, p.CROSS, p.FISCAL
read, pin, checked, need = p.read, p.pin, p.checked, p.need


def document(ref):
    return read(checked(ref))


def actual_predecessors(installed):
    lock_path = p.R.LOCK
    st = lock_path.stat()
    lock = dict(path=str(lock_path), device=st.st_dev, inode=st.st_ino)
    cross_moderator = pin(CROSS / "MODERATOR_WAVE11_FINAL_READBACK.json")
    cross = document(cross_moderator)
    cross_result = document(cross["original_result"])
    cross_wait = document(cross["actual_parent_wait"])
    cross_release = document(cross["same_inode_released"])
    leaving = document(cross_result["leaving"])
    for role, refs in cross_result["native_terminals"].items():
        exit_ref, = refs
        terminal = document(exit_ref)
        need(terminal["native_exit"] == 0 and terminal["source"] == "OWN_SUBPROCESS_WAIT",
             "CROSS_NATIVE_EXIT_CHANGED " + role)
    need(cross_result["status"] == "NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED"
         and cross_result["task"] == "cross26.00.2016.segment.096_104"
         and (cross_result["keys"], cross_result["fixed_state_samples"], cross_result["formal_credit"]) == (16224, 20, 0)
         and cross_wait["verification"] == cross["original_result"] and cross_wait["source"] == "ACTUAL_PARENT_WAIT"
         and cross_wait["native_exit"] == 0 and cross_release["native_parent_wait"] == cross["actual_parent_wait"]
         and cross_release["acquired"] and cross_release["closed"]
         and all(cross_release[k] == lock[k] for k in lock)
         and all(leaving[k] == lock[k] for k in ("device", "inode"))
         and datetime.fromisoformat(cross_wait["at"]) <= datetime.fromisoformat(cross_release["acquired_at"])
             <= datetime.fromisoformat(cross_release["closed_at"]), "CROSS_ORIGINAL_CHAIN_OR_RELEASE_DRIFT")

    refs = {label: pin(FISCAL / name) for label, name in
            (("admission", "run-001/admission.json"), ("parent", "controller_launch/LAUNCH.json"),
             ("compute", "run-001/compute.launch.json"), ("staging", "STAGING.json"))}
    admission, parent, compute, staging = (document(refs[k]) for k in ("admission", "parent", "compute", "staging"))
    queue = admission["predecessors"]["queue_predecessors"]
    need(queue["cross_parent_wait"] == cross["actual_parent_wait"]
         and queue["cross_exclusive_release"] == cross["same_inode_released"] and queue["cross_result"] == cross["original_result"]
         and queue["original_inode"] == staging["shared_lock"] == lock
         and parent["scope"] == staging["scope"] == "fiscal162.201902.201903"
         and admission["pid"] == parent["pid"] and admission["parent_identity"] == parent["identity"]
         and (admission["lock_device"], admission["lock_inode"]) ==
             (compute["heavy_lock_device"], compute["heavy_lock_inode"]) == (st.st_dev, st.st_ino)
         and datetime.fromisoformat(cross_release["closed_at"]) <= datetime.fromisoformat(parent["at"])
             <= datetime.fromisoformat(admission["at"]) <= datetime.fromisoformat(compute["at"]),
         "FISCAL_ORIGINAL_CROSS_OR_SHARED_INODE_CHANGED")
    runtime_probe = """
import json,sys
sys.path.insert(0,sys.argv[1])
from pair_parent import runtime
_, identity, memory = runtime(json.loads(sys.argv[2]))
print(json.dumps({'identities':{int(pid):identity(int(pid)) for pid in sys.argv[3:]},
                  'memory_available_bytes':memory()}))
"""
    cmd = [str(p.monthly.PY), "-I", "-B", "-c", runtime_probe, str(p.MONTHLY / "wave17"),
           json.dumps(installed), str(parent["pid"]), str(compute["pid"])]
    child = subprocess.run(cmd, capture_output=True, text=True, timeout=30, check=True)
    live = json.loads(child.stdout)
    openers = observed_openers(lock_path)
    refs_if_present = {}
    for name in ("run-001/compute.exit.json", "run-001/check.exit.json", "VERIFICATION.json",
                 "controller_launch/WAIT.json"):
        path = FISCAL / name
        refs_if_present[name] = pin(path) if path.is_file() else None
    observed = dict(at=p.now(), lock=lock, metadata_openers=openers, fiscal_scope=staging["scope"],
        fiscal_expected_keys=staging["expected_keys"], fiscal_expected_samples=staging["expected_samples"],
        fiscal_refs=refs, fiscal_original_admission_predecessor_chain=queue["chain"],
        fiscal_parent_pid=parent["pid"], fiscal_compute_pid=compute["pid"],
        matches_parent_identity=live["identities"][str(parent["pid"])] == parent["identity"],
        matches_compute_identity=live["identities"][str(compute["pid"])] == compute["observed_process_identity"],
        fiscal_terminal_files_observed=refs_if_present, cross_current_original_audit=cross_moderator,
        cross_terminal_verified=cross["original_result"], cross_actual_parent_wait=cross["actual_parent_wait"],
        cross_actual_same_inode_release=cross["same_inode_released"], opened_production_lock=False)
    need(refs_if_present["controller_launch/WAIT.json"] or
         (observed["matches_parent_identity"] and parent["pid"] in openers),
         "FISCAL_PARENT_UNVERIFIABLE_REFRESH_HANDOFF")
    return observed, live["memory_available_bytes"], child.returncode


def old_month_candidates(scan, selected):
    rows = scan["monthly"]["pending"]
    earlier = rows[:next(i for i, row in enumerate(rows) if row["scope"] == selected)]
    registry = {row["scope"]: row for row in document(scan["monthly"]["original_native_registry"])["jobs"]}
    hist = p.monthly.HIST
    legacy = hist / "month61_remaining_native"
    gc = hist / "month61_gc_execution_v1"
    present = []
    for row in earlier:
        if row["status"] != "OLD_OUTPUT_OR_ATTEMPT":
            continue
        scope = row["scope"]
        node_ref = registry[scope]["node"]
        node = document(node_ref)
        logical_ref = node["runtime_binding"]["original_node"]
        logical = document(logical_ref)
        gcrun = gc / "native_runs" / scope
        a = node["attempt"]
        attempts = legacy / "native_state/attempts" / scope
        proofs = {}
        for role in ("compute", "check"):
            path = attempts / f"{role}-{a:03d}/exit.json"
            if path.is_file():
                proof = read(path)
                proofs[role] = {"ref": pin(path), "native_exit": proof.get("native_exit"), "reason": proof.get("reason"),
                                "supervisor_exit": proof.get("supervisor_exit")}
            else:
                proofs[role] = None
        gc_receipts = {name: pin(gcrun / name) for name in
                       ("COMPUTE_LAUNCH.json", "CHECK_LAUNCH.json", "TERMINAL.json", "TERMINAL_FAILED.json")
                       if (gcrun / name).is_file()}
        need((node["mode"], a, node["retained_keys"]) == ("fresh", 1, 0)
             and row["old_paths"] and (attempts / "compute-001").exists(),
             "OLD_MONTH_ATTEMPT_OR_RESUME_POLICY_CHANGED " + scope)
        present.append(dict(scope=scope, status=("WAIT_REAL_NATIVE_TERMINAL" if proofs["compute"] is None else
                                                "OLD_ATTEMPT_RETAINED_NO_EXCLUSIVE_RESUME_PATH"),
                            process=row["exact_scope_processes"], existing_owner_paths=row["old_paths"],
                            mode=node["mode"], attempt=a, retained_keys_in_native_node=node["retained_keys"],
                            resume_policy=logical["task"]["resume_policy"], max_attempts=logical["task"]["max_attempts"],
                            old_node=node_ref, original_node=logical_ref, actual_phase_exits=proofs,
                            existing_gc_receipts=gc_receipts))
    special = {key: pin(p.MONTHLY / path) for key, path in (
        ("41_original_refusals", "checkpoint_recovery_41_2012/ENTRY_SURFACE_READBACK.json"),
        ("41_mixed_candidate_B", "checkpoint_recovery_41_2012/mixed_source_candidate_v1/moderator-b-20261208T1922/MIXED_B_COMPARISON.json"),
        ("41_new_parts_numerical", "checkpoint_recovery_41_2012/supplemental_numeric_independent/moderator-1931/RESULT.json"),
        ("36_original_failed_prefix_and_41", "wave28/checkpoint_review/CHECKPOINT_READBACK.json"),
        ("54_mixed_candidate", "checkpoint_recovery_54_2019/RESULT.json"),
        ("54_original_refusals", "checkpoint_recovery_54_2019/NATIVE_ENTRY_READBACK_002.json"))}
    need(document(special["41_mixed_candidate_B"])["official_B_receipt"] is False,
         "OLDER_MONTH_NOW_HAS_OFFICIAL_B")
    return dict(earlier_total=len(earlier), earlier_without_release=sum(row["status"] == "NO_OLD_QUEUE_RELEASE" for row in earlier),
                earlier_attempts=present, special_recovery_refs=special, frozen_gc_source=pin(gc / "gc_common.py"),
                original_gc_scope_guard=pin(gc / "run.py"),
                special_separate_scope="54/2019 ranks after the pair candidate, still lacks native original single-custody terminal/B")


def main():
    p.install_guard({})
    scan = p.baseline()
    day_ref, month_ref = [pin(HERE / f"{name}_PREFLIGHT.json") for name in ("DAILY", "MONTH")]
    day, month = document(day_ref), document(month_ref)
    m = document(month["control"])
    native_month = document(m["native_empty_plan"])
    original_native_day = day["original_plan"]["original"]["dry_runs"]
    day_exit = day["original_plan"]["installed_exit"]
    day_plan = document(day_exit["stdout"])
    month_plan = document(native_month["stdout"])
    need(day_exit["exit"] == native_month["native_exit"] == 0 and native_month["source"] == "OWN_SUBPROCESS_WAIT"
         and all(document(original_native_day[k]["exit"])["native_exit"] == code for k, code in
                 (("legacy_registry", 2), ("exact_registry", 0)))
         and day_plan["dry_run"] and month_plan["dry_run"]
         and [item["id"] for item in day_plan["tasks"]] == [day["scope"]]
         and [item["id"] for item in month_plan["tasks"]] == [month["scope"]]
         and day["scope"] == scan["daily"]["first_unposted"]
         and month["scope"] == scan["monthly"]["unowned_in_frozen_order"][0], "ORIGINAL_PLANS_NOT_EXACT_OR_CHANGED")
    wave28_release = pin(W28 / "RELEASE.json")
    previous_release = document(wave28_release)
    for ref in previous_release["files"].values():
        checked(ref)
    old_pair = document(previous_release["files"]["contract"])
    old_day = Path(day["original_plan"]["original"]["owner"])
    old_month = Path(m["month"]["owner"])
    need(m["installed"] == day["original_plan"]["installed"] == old_pair["installed"]
         and m["shared_lock_path"] == old_pair["real_shared_lock_path"] == str(p.R.LOCK)
         and old_day.is_relative_to(HERE) and old_month.is_relative_to(HERE)
         and not old_day.is_relative_to(old_month) and not old_month.is_relative_to(old_day)
         and not (old_day / "state").exists() and not (old_day / "outputs").exists()
         and not Path(m["month"]["state"]).exists() and not Path(m["month"]["output"]).exists()
         and Path(m["month"]["private_lock"]) not in {old_day / "state/scheduler.lock", p.R.LOCK},
         "PAIR_ISOLATED_LAYOUT_OR_RUNTIME_CHANGED")
    cache = {ref["path"] for ref in day["frozen"]["cache"]}
    mcache = {ref["path"] for ref in month["admission"]["payloads_by_group"]["prepared_cache"]}
    need(not cache & mcache, "PAIR_PREPARED_QUOTE_CACHE_OVERLAP")
    previous, available, probe_exit = actual_predecessors(m["installed"])
    caps, mcaps = day["frozen"]["caps"], m["resource"]["work_resource"]
    observed = {str(d): shutil.disk_usage(d).free for d in (old_day, old_month)}
    budget = dict(rss=caps["rss_bytes"] + mcaps["rss_bytes"], threads=caps["threads"] + mcaps["threads"],
                  output_bytes=caps["output_bytes"] + mcaps["output_bytes"], disk_reserve=caps["min_free_disk_bytes"])
    need(budget == old_pair["resource_group"], "PAIR_CAPS_DO_NOT_MATCH_PRECEDENT")
    old = old_month_candidates(scan, month["scope"])
    need(p.formal_pins(p.H.raw_formal()) == scan["formal_three_books"], "THREE_BOOKS_CHANGED_DURING_FINAL_READBACK")
    result = dict(at=p.now(), status="PAIR_READ_ONLY_PREFLIGHT_PASSED_WAIT_FISCAL_TERMINAL_AND_CONTROLLER",
        source_controller="REF_REDACTED", daily=day_ref, monthly=month_ref,
        recommended_candidate_pair=[day["scope"], month["scope"]], daily_queue_ordinal=scan["daily"]["original_first_ordinal"],
        queue_scan=pin(HERE / "QUEUE_SCAN.json"), earlier_monthly=old, actual_predecessors=previous,
        original_pair_release=wave28_release, original_pair_verified_pins=len(previous_release["files"]),
        read_only_pair_layout=dict(distinct_plan_roots=[str(old_day), str(old_month)],
            distinct_intended_private_lock_paths=[str(old_day / "state/scheduler.lock"), m["month"]["private_lock"]],
            identical_installed_scheduler=m["installed"], cache_overlap_count=len(cache & mcache)),
        resource=dict(expected_caps=budget, memory_available_bytes=available, min_free_disk_observed=min(observed.values()),
                      available_disk_bytes_by_path=observed, passes=available>=budget["rss"] and
                      min(observed.values())>=budget["output_bytes"]+budget["disk_reserve"], runtime_probe_exit=probe_exit),
        three_books_unchanged=scan["formal_three_books"],
        required_for_controller=["actual fiscal compute and check waits", "actual fiscal parent wait",
            "same native inode exclusive reacquire/close evidence from controller", "unique fiscal formal acceptance/readback",
            "new exact inherited daily/monthly production binding with issuer, scope, immutable release and live signed slots"],
        effects=dict(production_lock_opened=False, production_started=False, new_slot_issued=False, owner_claimed=False,
                     formal_writes=False, clickup_writes=False, old_receipt_writes=False),
        experience=dict(revision=1, release="7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919",
                        applied=["BASE-RESPONSE-STYLE"]),
        handoff_scope="Only wave29 artifacts. Main console owns the final queue ordering and all live actions.")
    print(json.dumps(p.seal(HERE / "RESULT.json", result), ensure_ascii=False))


if __name__ == "__main__":
    main()
