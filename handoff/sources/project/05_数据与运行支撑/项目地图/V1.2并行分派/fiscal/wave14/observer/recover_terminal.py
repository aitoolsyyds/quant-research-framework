"""Read the completed children after the parent rejected an unrelated ledger append."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import sys

import verify_terminal as vt

r, a, home = vt.pair, vt.A, vt.HOME
PROOF=home/"RECOVERED_VERIFICATION.json"
DRIFT=home/"PARENT_PUBLICATION_FAILURE_READBACK.json"
INDEX="自动财报162阶段验收索引_v1.json"
EVENT="验收记录.jsonl"
PROGRESS="阶段进度百分比_当前.json"


def exact_prefix(ref):
    with Path(ref["path"]).open("rb") as handle:
        data=handle.read(ref["bytes"])
    assert len(data)==ref["bytes"] and sha256(data).hexdigest()==ref["sha256"]
    return data


def check_shared_drift(begin,end,parent_wait,terminal):
    excluded="fiscal_transaction_files"
    assert {k:v for k,v in begin.items() if k!=excluded}=={k:v for k,v in end.items() if k!=excluded}
    start,close=begin[excluded],end[excluded]
    assert set(start)==set(close)=={INDEX,EVENT,PROGRESS}
    assert start[INDEX]==close[INDEX]==begin["fiscal_index"]==end["fiscal_index"]
    assert a.pin(Path(close[INDEX]["path"]))==close[INDEX]
    assert all(start[name]["path"]==close[name]["path"] and start[name]!=close[name] for name in (EVENT,PROGRESS))
    prefix=exact_prefix(start[EVENT])
    event_body=exact_prefix(close[EVENT])
    assert prefix.endswith(b"\n") and event_body.startswith(prefix)
    appended=[json.loads(raw) for raw in event_body[len(prefix):].splitlines()]
    delta,=appended
    assert delta["event"]=="PRICE265_SECURITY_YEAR_SUPPLEMENTAL_ACCEPTED_V1"
    assert delta["family"]=="PRICE265" and delta["security_year"]=="SHARADAR:192707/2010"
    assert delta["bucket_year_keys_delta"]==delta["structure_keys_delta"]==0 and delta["effects"] is False
    assert datetime.fromisoformat(delta["at"])<datetime.fromisoformat(parent_wait["at"])<=datetime.fromisoformat(terminal["at"])
    live_progress=Path(close[PROGRESS]["path"])
    progress=a.read(live_progress)
    fiscal=progress["FISCAL162_formal_axis_current"]
    indexed=a.read(Path(close[INDEX]["path"]))["pairs"]
    assert r.SCOPE not in indexed and fiscal["accepted_keys"]==39_225_384
    assert len(fiscal["accepted_periods"])==102 and set(r.PERIODS).isdisjoint(fiscal["accepted_periods"])
    assert progress["PRICE265_security_year_acceptance_v1"]["accepted_security_years"]["SHARADAR:192707/2010"]==delta["record"]
    current_progress=a.pin(live_progress)
    return {"admission_files":start,"closing_files":close,"current_progress":current_progress,
            "closing_progress_hash_still_current":current_progress==close[PROGRESS],
            "fiscal_progress":fiscal,"unchanged_fiscal_index":close[INDEX],"preserved_event_prefix":start[EVENT],
            "proved_unrelated_prefix_delta":delta,"all_other_original_baseline_fields_equal":True,
            "baseline_progress_body_independently_available":False}


def replay_pinned_verifier(stage,begin,end):
    path=a.checked(stage["readback_module"])
    assert path==r.LOCAL_READBACK
    original=path.read_text()
    old='    assert final == admission["readback"]'
    new='    assert final == validated_close and admission["readback"] == validated_admission'
    assert original.count(old)==1
    namespace={"validated_close":end,"validated_admission":begin}
    exec(compile(original.replace(old,new),str(path),"exec"),namespace)
    return namespace["verify_completed"](r)


def main():
    assert not sys.argv[1:] and not (r.HOME/"VERIFICATION.json").exists()
    src=home/"TERMINAL_OBSERVATION.json"
    terminal=a.read(src)
    start=a.read(a.checked(terminal["start"]))
    parent=start["parent"]
    parent_pid=parent["pid"]
    exit_file=r.HOME/"moderator_native_handoff_1557/WAIT.json"
    exit_receipt=a.read(exit_file)
    stderr=a.checked(exit_receipt["stderr"]).read_text()
    assert exit_receipt["source"]=="ACTUAL_PARENT_WAIT" and parent_pid==exit_receipt["pid"]==93356
    assert exit_receipt["native_exit"]==int((home/"observe.exit").read_text())==1
    assert stderr.rstrip().endswith("AssertionError") and 'assert final == admission["readback"]' in stderr
    assert "fiscal_wave14_readback.py" in stderr and "in verify_completed" in stderr
    assert terminal["scope"]==r.SCOPE and terminal["committed_buckets"]==dict.fromkeys(r.PERIODS,64)
    assert not any(terminal[k] for k in ("parent_alive","verification_visible","success"))
    assert set(terminal["native"])=={"compute","check"}
    assert all(not row["active"] and row["native_exit"]==0 for row in terminal["native"].values())
    assert a.process_identity(parent_pid)!=tuple(parent["identity"])
    pids={parent_pid}
    for role,row in terminal["native"].items():
        pids.add(row["pid"])
        assert a.process_identity(row["pid"])!=tuple(row["observed_start_identity"])
        wait=a.read(r.RUN/f"{role}.exit.json")
        assert wait["pid"]==row["pid"] and wait["source"]=="OWN_SUBPROCESS_WAIT" and wait["exit_code"]==0
    openers=vt.observer.openers()
    assert pids.isdisjoint(openers) and pids.isdisjoint(terminal["observed_lock_openers"])
    assert r.lock_ref()==start["lock"]
    assert a.read(a.checked(start["controller_native_launch"]))["pid"]==parent_pid
    custody=a.read(a.checked(start["independent_parent_custody"]))
    assert custody["pid"]==parent_pid and custody["identity"]==parent["identity"]
    stage=a.read(a.checked(start["staged"]))
    admission=a.read(a.checked(start["admission"]))
    closed=r.RUN/"final_live_readback.json"
    begin,end=admission["readback"],a.read(closed)
    drift=check_shared_drift(begin,end,exit_receipt,terminal)
    order=a.read(a.checked(start["controller_order"]))
    technical=order["technical_completion"]
    assert technical==admission["predecessors"]["technical_completion"]
    for ref in (technical["native_wait"],technical["scheduler_state"],technical["technical_acquisition"],
                *technical["phases"].values()):
        a.checked(ref)
    result=replay_pinned_verifier(stage,begin,end)
    assert result["keys"]==765_450 and len(result["payload_pins"])==896
    assert result["prespecified_samples"]==5832 and result["prespecified_differences"]==0
    assert {k:v["pid"] for k,v in result["native"].items()}=={k:v["pid"] for k,v in terminal["native"].items()}
    assert all(v["ppid"]==parent_pid for v in result["native"].values())
    assert result["official_unchanged"]==end
    samples={}
    for month in r.PERIODS:
        sample=vt.expected_sample(month,stage)
        report=result["independent_month_reports"][month]
        assert sample["keys"]==report["independent_cases"]==2916
        assert report["finite_exact_matches"]+report["finite_tolerance_matches"]==sample["expected_states"].get("FINITE",0)
        assert report["difference_count"]==0 and not report["difference_fields"] and not report["examples"]
        samples[month]=sample | {"actual_b_finite_exact":report["finite_exact_matches"],
            "actual_b_finite_tolerance":report["finite_tolerance_matches"],"actual_b_differences":0}
    legacy={str(pid):row for pid,row in a.ps_members({54806,67237,67240}).items()}
    assert legacy==end["old_processes"] and all(legacy[str(pid)]["os_state"].startswith("T") for pid in (54806,67237,67240))
    a.save(DRIFT,{"at":a.now(),"status":"ORIGINAL_PUBLICATION_FAILED_EXACT_UNRELATED_TECHNICAL_APPEND",
        "scope":r.SCOPE,"outer_wait":a.pin(exit_file),"outer_native_exit":1,"stages_native_exit":{"compute":0,"check":0},
        "response":drift,"same_flock_closed_without_reacquisition":True,"terminal":a.pin(src),
        "original_verification_exists":False,"closing_readback":a.pin(closed)})
    a.save(PROOF,result | {"verification_published_under_shared_flock":False,"shared_lock":start["lock"],
        "post_exit_readonly_route":"SCOPE_PRESERVING_READBACK_AFTER_PARENT_PUBLICATION_FAILURE",
        "actual_parent_exit":a.pin(exit_file),"parent_publication_failure":a.pin(DRIFT)})
    a.save(home/"FINAL_VERIFICATION.json",{"at":a.now(),
        "status":"PASS_READONLY_RECOVERY_AFTER_NATIVE_PARENT_PUBLICATION_FAILURE",
        "scope":r.SCOPE,"terminal_observation":a.pin(src),"production_verification":a.pin(PROOF),
        "source_readback_code":stage["readback_module"],"observer_readback_code":a.pin(Path(__file__).resolve()),
        "native":result["native"],"parent_identity":parent,"parent_wait":a.pin(exit_file),"parent_native_exit":1,
        "parent_publication_failure":a.pin(DRIFT),"lock":start["lock"],"lock_openers_after_this_attempt":openers,
        "this_attempt_released_shared_lock":True,"fixed_sample_readback":samples,"prespecified_differences":0,
        "parquet_files":896,"committed_buckets":terminal["committed_buckets"],"structure":result["structure"],
        "keys":result["keys"],"prepared_and_sample_boundary":result["observed_approved_io"],
        "frozen_controls":result["staged"],"producer_ready":result["producer_ready"],
        "producer_result":result["producer_result"],"check_report":result["check_report"],
        "official_baseline_from_runner":begin,"actual_admission":start["admission"],"final_live_readback":a.pin(closed),
        "actual_controller_order":start["controller_order"],"actual_technical_predecessor":technical,
        "old_processes_after":legacy,"authority":{"recompute_started":False,"check_process_started":False,
        "shared_lock_acquired":False,"formal_posted":False,"all_keys_independent_arithmetic":False,
        "strict_publication_PIT_verified":False}})
    print(json.dumps(a.pin(home/"FINAL_VERIFICATION.json"),ensure_ascii=False))


if __name__=="__main__":
    main()
