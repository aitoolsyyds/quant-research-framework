"""Read back the Wave16 no-production handoff and exact controller commands."""
from datetime import datetime
import json
from shlex import join

import cross_predecessor as cross
import run_pair as r
from wave16_admission import MODERATOR,PRIOR


def main():
    a,home=r.A,r.HOME
    stage=a.read(r.STAGING)
    ref=a.pin(r.STAGING)
    baseline=stage["baseline"]
    assert (baseline["official_months"],baseline["official_keys"],baseline["planned_months"],baseline["planned_keys"])==(
        106,40_761_630,192,79_327_674)
    assert baseline["earliest_frozen_candidates"][0]==r.SCOPE and baseline["original_attempts"]==0
    _,policy,_,_=r.frozen_controls()
    assert policy["fiscal_pairs"]==sorted(policy["fiscal_pairs"])
    position=policy["fiscal_pairs"].index(r.PERIODS)+1
    assert len(policy["fiscal_pairs"])==79 and position==37
    assert a.checked(baseline["prior_formal_receipt"])==PRIOR/"formal_post_candidate/FORMAL_ACCEPTANCE.json"
    a.checked(baseline["prior_idempotent_repost"])
    a.checked(baseline["fiscal_index"])
    assert a.checked(stage["readback_module"])==PRIOR/"fiscal_wave15_readback.py"
    assert a.checked(stage["publication_module"])==PRIOR/"publication_baseline.py"
    actual_path=home/"ORIGINAL_NATIVE_PREFLIGHT.json"
    actual=a.read(actual_path)
    native=a.read(a.checked(actual["stdout"]))
    assert actual["exit_code"]==0 and not a.checked(actual["stderr"]).read_bytes()
    assert native["scope"]==r.SCOPE==stage["scope"] and native["periods"]==r.PERIODS
    assert native["keys"]==stage["expected_keys"]==773388 and native["numeric_body_opens"]==0
    assert native["ready"]=={period:stage["expected"][period]["ready"] for period in r.PERIODS}
    assert [stage["calendar"][p]["keys"] for p in r.PERIODS]==[387180,386208]
    assert sum(stage["expected"][p]["frozen_sample_count"] for p in r.PERIODS)==5832
    assert stage["cache_reuse_witness"]["same_exact_prepared_pins"]==709
    assert stage["cache_reuse_witness"]["same_read_once_bytes"]==native["prepared_bytes"]==350760923
    assert a.checked(stage["cross26_terminal"])==cross.TERMINAL
    closure=a.read(cross.TERMINAL)
    assert cross.read(r,stage["cross26_attempt"])==closure and not closure["lock_opened_by_check"]
    assert closure["original_parent_exit"]==0 and all(row["native_exit"]==0 for row in closure["phase_exits"].values())
    assert closure["lock"]==stage["shared_lock"]
    actual_cross_end=a.read(a.checked(closure["original_parent_wait"]))["at"]
    assert datetime.fromisoformat(actual_cross_end)<=datetime.fromisoformat(stage["at"])
    snapshot=a.read(home/"resources.log")
    assert not snapshot["lock_acquisition_attempted"] and snapshot["shared_lock"]==closure["lock"]
    assert snapshot["available_memory_bytes"]>=stage["caps"]["rss_bytes"]
    assert snapshot["available_disk_bytes"]>=stage["caps"]["disk_reserve_bytes"]+stage["caps"]["output_bytes"]
    order=str(home/"CONTROLLER_ORDER.json")
    python=[str(a.PYTHON),"-B","-u"]
    argv=python+[str(r.CODE)]
    check=argv+["controller-preflight",ref["sha256"],order]
    launch=argv+["run",ref["sha256"],order]
    order_exists=(home/"CONTROLLER_ORDER.json").is_file()
    controller_observation=None
    if order_exists:
        order_ref=a.pin(home/"CONTROLLER_ORDER.json")
        activate=a.read(a.checked(order_ref))
        main=home/"moderator_native_launch"
        started=a.read(main/"LAUNCH.json")
        prelaunch=a.read(main/"PRELAUNCH_READBACK.json")
        admit=a.read(r.RUN/"admission.json")
        compute=a.read(r.RUN/"compute.identity.json")
        assert started["status"]=="ACTUAL_FISCAL_NATIVE_LAUNCH" and started["scope"]==r.SCOPE and started["argv"]==launch
        assert started["order"]==prelaunch["order"]==admit["predecessors"]["controller_order_receipt"]==order_ref
        assert activate["cross26_terminal"]==admit["predecessors"]["cross26_terminal"]==stage["cross26_terminal"]
        assert admit["predecessors"]["cross26_parent_wait"]==closure["original_parent_wait"]
        assert prelaunch["stage"]==admit["staged"]==ref and prelaunch["same_inode"]==closure["lock"]
        assert prelaunch["result"]["order_valid"] and not prelaunch["result"]["lock_attempted"]
        assert not prelaunch["result"]["production_started"] and not prelaunch["result"]["lock_openers"]
        assert compute["ppid"]==started["pid"] and compute["staged_sha256"]==ref["sha256"]
        pid,ppid=compute["pid"],compute["ppid"]
        assert a.process_identity(pid)==(compute["pgid"],compute["start_identity"])
        observation=r.resources()
        assert {pid,ppid}.issubset(observation["open_descriptor_pids"])
        assert (compute["inherited_lock_device"],compute["inherited_lock_inode"])==(
            observation["shared_lock"]["device"],observation["shared_lock"]["inode"])
        assert datetime.fromisoformat(actual_cross_end)<datetime.fromisoformat(started["at"])
        controller_observation={"issuer":activate["issuer_chat"],"origin":"MAIN_CONTROLLER",
            "order":order_ref,"prelaunch_readback":a.pin(main/"PRELAUNCH_READBACK.json"),"launch":a.pin(main/"LAUNCH.json"),
            "actual_admission":a.pin(r.RUN/"admission.json"),"compute_identity":a.pin(r.RUN/"compute.identity.json"),
            "parent_pid":ppid,"compute_pid":pid,"same_inode_openers":observation,"observed_parent_and_compute_running":True}
    else:
        assert not r.RUN.exists()
    runs={}
    for name,cmd,rc in (
      ("cross_terminal",python+[str(home/"cross_predecessor.py")],0),
      ("resources",argv+["resources"],0),("stage",argv+["stage"],0),
      ("verify_stage",argv+["verify-stage",ref["sha256"]],0),("no_order_preflight",check,75),
    ):
        code=home/f"{name}.exit"
        log=home/f"{name}.log"
        assert int(code.read_text())==rc
        runs[name]={"argv":cmd,"exit_code":rc,"exit_receipt":a.pin(code),"log":a.pin(log)}
    negative=json.loads((home/"no_order_preflight.log").read_text().splitlines()[-1])
    assert not negative["order_valid"] and not negative["production_started"] and not negative["lock_attempted"]
    status={"status":"PASS","at":a.now(),"scope":r.SCOPE,"periods":r.PERIODS,"clickup_task_keys":["02:F03-03"],
        "runs":runs,"original_native_preflight":a.pin(actual_path),"native_preflight_actual":actual,
        "fiscal_live_baseline":baseline,"frozen_pair_count":79,"frozen_queue_one_based_position":position,
        "inputs":{"staging":ref,"policy":stage["policy"],"frozen_expected":stage["expected"],
            "metadata_inputs":stage["metadata_inputs"],"cache_witness":stage["cache_reuse_witness"],
            "original_producer":stage["producer"],"original_V2_wrapper":stage["wrapper"],
            "original_B":stage["independent_adapter"],"original_comparator":stage["comparator"],
            "reused_publication_guard":stage["publication_module"],"reused_fiscal_readback":stage["readback_module"],
            "runner":stage["implementation"],"admission_code":stage["admission_module"],
            "cross_predecessor_code":stage["cross26_gate_code"],"original_cross_attempt":stage["cross26_attempt"],
            "original_cross_terminal":stage["cross26_terminal"]},
        "output_plan":{"one_fresh_owner":str(r.RUN),"original_producer_payloads":str(r.OUT),
            "producer_ready":str(r.OUT/"RESULT_READY.json"),"compute_wait":str(r.RUN/"compute.exit.json"),
            "independent_B":str(r.RUN/"independent_comparison.json"),"check_wait":str(r.RUN/"check.exit.json"),
            "published_verification_under_same_lock":str(home/"VERIFICATION.json")},
        "verified_scope":{"keys":stage["expected_keys"],"prespecified_samples":stage["expected_samples"],
            "calendar":stage["calendar"],"planned_buckets":128,"planned_parquet_files":896,
            "forecast_after_independent_formal_acceptance":{"months":108,"keys":41_535_018},
            "planned_io":stage["planned_io"],"caps":stage["caps"],"resource_observation":snapshot},
        "cross26_predecessor":closure,"controller_handoff":{"cwd":str(a.ROOT),"order_path":order,
            "required_order_fields":{"issuer_chat":MODERATOR,"status":"RELEASED_FOR_THIS_SCOPE","scope":r.SCOPE,
                "staging":ref,"formal_index":baseline["fiscal_index"],"prior_fiscal_formal_receipt":baseline["prior_formal_receipt"],
                "prior_fiscal_same_lock_release":baseline["prior_same_lock_release"],"shared_lock":stage["shared_lock"],
                "cross26_predecessor":cross.TASK,"cross26_attempt":stage["cross26_attempt"],"cross26_terminal":stage["cross26_terminal"]},
            "actual_window_fields":["start_at","end_at"],"earliest_controller_start_allowed":actual_cross_end,
            "controller_preflight_argv":check,"controller_preflight_shell":join(check),
            "later_authorized_run_argv":launch,"later_authorized_run_shell":join(launch),
            "sequential_original_native_phases":["compute","check"],"controller_order_exists":order_exists,
            "controller_observation":controller_observation},
        "production_started_by_this_preparation":False,"shared_heavy_flock_acquired_by_this_preparation":False,
        "formal_ledger_written":False,
        "remaining":["Read the controller-owned computation and independent B's actual terminal results."] if order_exists
                  else ["Controller independently validates the prepared slot and issues the timed order.",
                        "Wave16 production and its independent B have not run."]}
    path=home/"RESULT.json"
    a.save(path,status)
    assert a.read(path)==status
    print(json.dumps(a.pin(path),ensure_ascii=False))


if __name__=="__main__":
    main()
