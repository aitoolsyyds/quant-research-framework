"""Report the frozen Wave17 pair, actual preflights, and timed controller prerequisites."""
import json
from pathlib import Path
from shlex import join

import queue_predecessors as queue
import run_pair as r
from wave17_admission import MODERATOR


def main():
    a,home=r.A,r.HOME
    stage=a.read(r.STAGING)
    staging=a.pin(r.STAGING)
    baseline=stage["baseline"]
    assert (baseline["official_months"],baseline["official_keys"])==(108,41_535_018)
    a.checked(baseline["fiscal_index"])
    assert baseline["earliest_frozen_candidates"][0]==r.SCOPE and baseline["original_attempts"]==0
    assert not Path(baseline["original_output"]).exists() and not Path(baseline["original_attempt"]).exists()
    formal=a.read(a.checked(baseline["prior_formal_receipt"]))
    assert formal["repeat_added"]==0 and formal["formal_index"]==baseline["fiscal_index"]
    _,policy,_,_=r.frozen_controls()
    assert policy["fiscal_pairs"]==sorted(policy["fiscal_pairs"])
    position=policy["fiscal_pairs"].index(r.PERIODS)+1
    assert position==38 and len(policy["fiscal_pairs"])==79
    preflight_path=home/"ORIGINAL_NATIVE_PREFLIGHT.json"
    preflight=a.read(preflight_path)
    original=a.read(a.checked(preflight["stdout"]))
    assert preflight["exit_code"]==0 and not a.checked(preflight["stderr"]).read_bytes()
    assert original["scope"]==r.SCOPE and original["periods"]==r.PERIODS
    assert original["keys"]==stage["expected_keys"]==768366 and original["numeric_body_opens"]==0
    assert original["ready"]=={p:stage["expected"][p]["ready"] for p in r.PERIODS}
    scope=a.read(home/"FROZEN_SCOPE_CHECK.json")
    assert scope["status"]=="PASS_D104_C110_AND_CROSS_YEAR_ORIGINAL_B_READSET"
    assert scope["scope"]==r.SCOPE and scope["staging"]==staging
    assert [m["planned_keys"] for m in scope["months"].values()]==[384750,383616]
    assert sum(m["B_keys"] for m in scope["months"].values())==5832
    assert original["prepared_bytes"]==stage["cache_reuse_witness"]["same_read_once_bytes"]
    assert a.checked(stage["queue_binding"])==queue.SEED and a.checked(stage["queue_gate"])==Path(queue.__file__).resolve()
    observed_queue=a.read(home/"QUEUE_STATUS.json")
    assert observed_queue["pair"]["status"]=="PASS_ACTUAL_COMPUTE_B_PARENT_AND_SAME_INODE_RELEASE"
    assert observed_queue["selected_cross_scope"]==queue.CROSS_TASK and not observed_queue["production_lock_opened"]
    snapshot=r.resources()
    assert not snapshot["lock_acquisition_attempted"] and snapshot["shared_lock"]==stage["shared_lock"]
    assert snapshot["available_memory_bytes"]>=stage["caps"]["rss_bytes"]
    assert snapshot["available_disk_bytes"]>=stage["caps"]["disk_reserve_bytes"]+stage["caps"]["output_bytes"]
    order=str(home/"CONTROLLER_ORDER.json")
    python=[str(a.PYTHON),"-B","-u"]
    argv=python+[str(r.CODE)]
    check=argv+["controller-preflight",staging["sha256"],order]
    launch=argv+["run",staging["sha256"],order]
    runs={}
    for name,cmd,expected in (
        ("stage",argv+["stage"],0),("verify_stage",argv+["verify-stage",staging["sha256"]],0),
        ("queue_predecessors",python+[str(home/"queue_predecessors.py")],0),
        ("frozen_readset",python+[str(home/"frozen_readset.py")],0),("no_order_preflight",check,75),
    ):
        code=home/f"{name}.exit"
        assert int(code.read_text())==expected
        runs[name]={"argv":cmd,"exit_code":expected,"exit_receipt":a.pin(code),"log":a.pin(home/f"{name}.log")}
    negative=json.loads((home/"no_order_preflight.log").read_text().splitlines()[-1])
    assert not negative["order_valid"] and not negative["lock_attempted"] and not negative["production_started"]
    closed=home/"CROSS26_TERMINAL_READBACK.json"
    actual_terminal=None
    if closed.is_file():
        closed_doc=a.read(closed)
        assert closed_doc["status"]=="PASS_ACTUAL_PREDECESSOR_TERMINALS_NO_ORDER_ISSUED"
        assert closed_doc["scope"]==r.SCOPE and closed_doc["still_requires_controller_order"]
        assert closed_doc["staging"]==staging and closed_doc["queue_gate"]==stage["queue_gate"]
        assert int((home/"verify_predecessor_terminal.exit").read_text())==0
        runs["verify_predecessor_terminal"]={
            "argv":python+[str(home/"verify_predecessor_terminal.py")],"exit_code":0,
            "exit_receipt":a.pin(home/"verify_predecessor_terminal.exit"),"log":a.pin(home/"verify_predecessor_terminal.log")}
        actual_terminal={"proof":a.pin(closed),"original_phase_references":closed_doc["terminal_source_pins"]}
    expected_paths={k:str(v) for k,v in (queue.EXPECTED_CROSS|{"cross_parent_wait":queue.CROSS_BOARD/"WAIT.json"}).items()}
    limits=[
        "Missing or unsettled controller order and predecessor evidence give read-only exit 75. No lock is opened.",
        "Refuse a changed scope, evidence hash, formal fiscal baseline, wrong owner, or wrong inode. Preserve the actual error.",
        "A failed native compute or B must keep the existing attempt and exit evidence. Do not make another attempt from this fresh-only owner.",
        "Preserve any publication failure after both children complete. Use the existing scoped readback path and separately reviewed evidence, without rerunning compute or B.",
    ]
    result={"status":"PASS","at":a.now(),"scope":r.SCOPE,"periods":r.PERIODS,"clickup_task_keys":["02:F03-03"],
        "runs":runs,"native_preflight":preflight,"native_preflight_pin":a.pin(preflight_path),
        "d104_and_c110_readback":a.pin(home/"FROZEN_SCOPE_CHECK.json"),"frozen_scope":scope["months"],
        "first_missing_pair_on_frozen_queue":r.PERIODS,"one_based_position":position,"fiscal_baseline":baseline,
        "prepared_io":stage["planned_io"],"prepared_cache":stage["cache_reuse_witness"],"caps":stage["caps"],
        "resources":snapshot,"queue_readback":a.pin(home/"QUEUE_STATUS.json"),"joint_terminal":observed_queue["pair"],
        "cross_readback_at_preflight":observed_queue["observed_cross_activation"],"actual_cross_terminal_readback":actual_terminal,
        "inputs":{"staging":staging,"policy":stage["policy"],"prior_compute_and_B":stage["cache_reuse_witness"]["prior_original_verification"],
          "original_producer":stage["producer"],"original_B":stage["independent_adapter"],"original_comparator":stage["comparator"],
          "publication_guard":stage["publication_module"],"fiscal_readback":stage["readback_module"],
          "queue_binding":stage["queue_binding"],"queue_gate":stage["queue_gate"],"runner":stage["implementation"],
          "admission":stage["admission_module"]},
        "output_plan":{"owner":str(r.RUN),"two_original_native_phases":["compute","check"],"bucket_commits":128,"parquets":896,
          "producer":str(r.OUT/"RESULT_READY.json"),"B_report":str(r.RUN/"independent_comparison.json"),
          "root_evidence":str(home/"VERIFICATION.json"),"expected_after_formal":{"months":110,"keys":42_303_384}},
        "controller_handoff":{"cwd":str(a.ROOT),"planned_order_path":order,
          "fields_from_pinned_facts":{"issuer_chat":MODERATOR,"status":"RELEASED_FOR_THIS_SCOPE","scope":r.SCOPE,
             "staging":staging,"formal_index":baseline["fiscal_index"],"prior_fiscal_formal_receipt":baseline["prior_formal_receipt"],
             "prior_fiscal_same_lock_release":baseline["prior_same_lock_release"],"shared_lock":stage["shared_lock"],
             "queue_binding":stage["queue_binding"],"queue_order":[r.PREVIOUS,queue.PAIR,queue.CROSS_TASK,r.SCOPE]},
          "actual_original_cross_receipt_fields":expected_paths,"required_timed_fields":["start_at","end_at"],
          "controller_preflight_shell":join(check),"controller_preflight_argv":check,
          "later_authorized_run_shell":join(launch),"later_authorized_run_argv":launch,
          "read_only_full_predecessor_proof_argv":python+[str(home/"verify_predecessor_terminal.py")]},
        "failure_handling":limits,"production_lock_opened":False,"production_started":False,"formal_ledger_written":False,
        "retained_initial_gate_readbacks":[a.pin(home/"stage.attempt1.log"),a.pin(home/"queue_predecessors.attempt2.log"),
            a.pin(home/"verify_predecessor_terminal.log.before_actual_cross_wait")],
        "corrections":"Reused publication module resolves from Wave15. Cross10 actual launch uses scope, and actual parent wait binds native stdout content instead of embedding the original result reference.",
        "remaining":[
            "Controller rechecks the original joint and Cross26 zero exits with the same inode release, then issues an actual timed order.",
            "Wave17 output and B have not run. Preflight validates modeled cutoffs and frozen input identity, not actual vendor publication timestamps.",
        ]}
    p=home/"RESULT.json"
    a.save(p,result)
    print(json.dumps(a.pin(p),ensure_ascii=False))


if __name__=="__main__":
    main()
