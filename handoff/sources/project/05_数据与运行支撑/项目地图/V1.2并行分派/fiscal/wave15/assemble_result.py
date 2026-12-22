"""Assemble the reviewable no-production handoff from the actual Wave15 command receipts."""
import json
from shlex import join

import publication_baseline as guard
import run_pair as run
from wave15_admission import MODERATOR,PREVIOUS


def main():
    a,home=run.A,run.HOME
    stage=a.read(run.STAGING)
    baseline=stage["baseline"]
    stage_ref=a.pin(run.STAGING)
    argv=[str(a.PYTHON),"-B","-u",str(run.CODE)]
    assert [baseline["official_months"],baseline["official_keys"]]==[104,39_990_834]
    assert baseline["earliest_frozen_candidates"][0]==run.SCOPE and baseline["original_attempts"]==0
    assert not run.RUN.exists() and not (home/"CONTROLLER_ORDER.json").exists()
    a.checked(baseline["fiscal_index"])
    a.checked(baseline["prior_formal_receipt"])
    a.checked(baseline["prior_same_lock_release"])
    input_proofs={}
    for phase,root in (("admission","admission"),("closing","close")):
        prior=a.read(PREVIOUS/("run-001/admission.json" if phase=="admission" else "run-001/final_live_readback.json"))
        meta=prior["readback"] if phase=="admission" else prior
        fixtures={name:a.pin(home/"fixtures/wave14"/root/name) for name in guard.NAMES}
        assert all(fixtures[name][k]==meta["fiscal_transaction_files"][name][k]
                   for name in guard.NAMES for k in ("bytes","sha256"))
        input_proofs[phase]=fixtures
    daily_proofs={}
    for tag in ("admission","close"):
        folder=home/"fixtures/daily56"
        meta_file=folder/(tag+"_meta.json")
        meta=a.read(meta_file)
        fixtures={name:a.pin(folder/tag/name) for name in guard.NAMES}
        assert all(fixtures[name][k]==meta["fiscal_transaction_files"][name][k]
                   for name in guard.NAMES for k in ("bytes","sha256"))
        daily_proofs[tag]={"meta":a.pin(meta_file),"files":fixtures}

    runs={}
    def command(name,args,code):
        path=home/f"{name}.exit"
        assert int(path.read_text())==code
        runs[name]={"argv":args,"exit_code":code,"exit_receipt":a.pin(path),"log":a.pin(home/f"{name}.log")}
    command("stage",argv+["stage"],0)
    command("verify_stage",argv+["verify-stage",stage_ref["sha256"]],0)
    command("no_order",argv+["run",stage_ref["sha256"]],75)
    command("resources",argv+["resources"],0)
    command("publication_tests",[str(a.PYTHON),"-B","-u",str(home/"test_publication_baseline.py")],0)
    regression=(home/"publication_tests.log").read_text()
    assert "Ran 11 tests" in regression and "\nOK\n" in regression
    assert "INDEPENDENT_NUMERIC_CASES 5832 ZERO_DIFFERENCES" in regression
    assert "OUTPUT_CLOSURE_128_COMMITS_896_PARQUET 765450" in regression
    old=a.read(PREVIOUS/"moderator_native_handoff_1557/WAIT.json")
    assert old["native_exit"]==1 and not (PREVIOUS/"VERIFICATION.json").exists()
    native_path=home/"ORIGINAL_NATIVE_PREFLIGHT.json"
    native_run=a.read(native_path)
    native=a.read(a.checked(native_run["stdout"]))
    assert native_run["exit_code"]==0 and not a.checked(native_run["stderr"]).read_bytes()
    assert native["scope"]==stage["scope"]==run.SCOPE and native["periods"]==run.PERIODS
    assert native["keys"]==stage["expected_keys"]==run.KEYS and native["numeric_body_opens"]==0
    assert native["ready"]=={p:stage["expected"][p]["ready"] for p in run.PERIODS}
    assert sum(stage["calendar"][p]["keys"] for p in run.PERIODS)==run.KEYS
    assert sum(stage["expected"][p]["frozen_sample_count"] for p in run.PERIODS)==5832
    res=a.read(home/"resources.log")
    assert not res["lock_acquisition_attempted"] and res["shared_lock"]==stage["shared_lock"]
    ready_path=str(home/"CONTROLLER_ORDER.json")
    preflight=argv+["controller-preflight",stage_ref["sha256"],ready_path]
    launch=argv+["run",stage_ref["sha256"],ready_path]
    result={"status":"PASS","scope":run.SCOPE,"periods":run.PERIODS,"at":a.now(),"clickup_task_keys":["02:F03-03"],
      "repository_cwd":str(a.ROOT),"runs":runs,"original_native_preflight":native_run,
      "inputs":{"official_baseline":baseline,"frozen_policy":stage["policy"],"prepared_input_manifest":stage_ref,
          "cache_witness":stage["cache_reuse_witness"],"frozen_expected":stage["expected"],"frozen_metadata_inputs":stage["metadata_inputs"],
          "frozen_producer":stage["producer"],"frozen_wrapper":stage["wrapper"],"frozen_comparator":stage["comparator"],
          "frozen_B_adapter":stage["independent_adapter"],"prior_true_failed_outer_wait":a.pin(PREVIOUS/"moderator_native_handoff_1557/WAIT.json"),
          "prior_true_failed_outer_stderr":old["stderr"],"prior_unchanged_runner":a.pin(PREVIOUS/"run_pair.py"),
          "prior_unchanged_readback":a.pin(PREVIOUS/"fiscal_wave14_readback.py"),
          "exact_original_regression_file_hashes":input_proofs,"actual_daily_56_byte_fixture":daily_proofs},
      "paths":{"staging":stage_ref,"native_preflight":a.pin(native_path),"runner":a.pin(run.CODE),
          "readback":stage["readback_module"],"admission":stage["admission_module"],"publication_baseline":stage["publication_module"],
          "regression":a.pin(home/"test_publication_baseline.py")},
      "verified":{"historical_real_append_and_same_native_product_readback":True,"previous_parent_exit_preserved":1,
          "observed_original_outputs":{"buckets":128,"parquets":896,"keys":765450,"fixed_samples":5832,"differences":0},
          "isolated_tests_passed":11,"covered_append_contracts":stage["official_append_contracts"],
          "next_batch":{"keys":run.KEYS,"planned_buckets":128,"fixed_samples":5832,"calendar":stage["calendar"],
             "planned_io":stage["planned_io"],"caps":stage["caps"],"observed_resources":res}},
      "controller_handoff":{"actual_controller_release_missing":True,"controller_preflight_argv":preflight,
          "controller_preflight_shell":join(preflight),"later_launch_argv":launch,"later_launch_shell":join(launch),
          "two_native_phases":["compute","check"],"output_owner":str(run.OUT),
          "required_order_fields":{"issuer_chat":MODERATOR,"status":"RELEASED_FOR_THIS_SCOPE","scope":run.SCOPE,
              "staging":stage_ref,"formal_index":baseline["fiscal_index"],"prior_fiscal_formal_receipt":baseline["prior_formal_receipt"],
              "prior_fiscal_same_lock_release":baseline["prior_same_lock_release"],"shared_lock":res["shared_lock"]},
          "actual_timed_fields":["start_at","end_at","observed_native_predecessors"]},
      "production_started":False,"shared_heavy_lock_acquired":False,"formal_ledger_written":False,
      "remaining":["Controller must independently accept this candidate, bind actual scheduling predecessors and authorize the native slot.",
         "An event family or scope without a pinned and proved original transaction stops publication; registered cases here are PRICE265 SHARADAR:192707/2010 and daily 56/2023.",
         "August and September native compute/check and actual vendor publication timestamps remain unverified."]}
    dst=home/"RESULT.json"
    a.save(dst,result)
    assert a.read(dst)==result
    print(json.dumps(a.pin(dst),ensure_ascii=False))


if __name__=="__main__":
    main()
