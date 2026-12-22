"""Wave14 adoption into the original three-file journal with a latest-baseline read."""
from datetime import datetime, timezone
from functools import cache
import json
import os
from pathlib import Path
import subprocess
from tempfile import mkdtemp
import sys
from types import FunctionType, SimpleNamespace

HOME=Path(__file__).resolve().parent
WAVE=HOME.parent
sys.path.insert(0,str(WAVE))
import run_pair as R
from wave14_admission import previous_acceptance

A=R.A
TASK,PERIODS,KEYS=R.SCOPE,tuple(R.PERIODS),R.KEYS
BASELINE,EXPECTED=(102,39_225_384),(104,39_990_834)
OBS=WAVE/"observer/FINAL_VERIFICATION.json"
RECOVERED=WAVE/"observer/RECOVERED_VERIFICATION.json"
CASH=WAVE/"observer/CASHFLOW_AND_CLOCKS.json"
BINDING=HOME/"ADOPTION_BINDING.json"
REVIEW=HOME/"INDEPENDENT_REVIEW.json"
TRIALS=HOME/"transactions"
prior=previous_acceptance()
prior_observed,prior_proof=prior.verified_observation()
previous=prior.adapter_for(prior_observed,prior_proof)
original=R.collector()
T,L=original.T,original.L
CONTROL,JOURNAL=T.v1.evidence.CTL,T.v1.previous.WORK
PRIOR=prior.PRIOR | {prior.TASK:"wave13/moderator_acceptance/FORMAL_ACCEPTANCE.json"}


def clock():
    return datetime.now(timezone.utc).isoformat()


def save(path, value):
    assert path.resolve()==path and path.is_relative_to(HOME)
    with path.open("x",encoding="utf-8") as out:
        json.dump(value,out,ensure_ascii=False,indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    assert A.read(path)==value
    return T.pin(path)


def totals(state):
    return len(state["official"]),sum(state["official"].values())


def frozen_axis_digest(state):
    return L.sha(json.dumps(state["progress"][L.AXIS],ensure_ascii=False,
                             sort_keys=True,separators=(",",":")).encode())


def native_evidence():
    final=T.doc(OBS)
    observer_terminal=A.read(A.checked(final["terminal_observation"]))
    proof_path=RECOVERED
    proof=T.doc(proof_path)
    cash=T.doc(CASH)
    assert final["status"]=="PASS_READONLY_RECOVERY_AFTER_NATIVE_PARENT_PUBLICATION_FAILURE"
    assert final["scope"]==cash["scope"]==proof["scope"]==TASK
    assert final["production_verification"]==T.pin(proof_path) and final["native"]==proof["native"]
    assert proof["post_exit_readonly_route"]=="SCOPE_PRESERVING_READBACK_AFTER_PARENT_PUBLICATION_FAILURE"
    assert proof["verification_published_under_shared_flock"] is False and not (WAVE/"VERIFICATION.json").exists()
    failure=A.read(A.checked(proof["parent_publication_failure"]))
    assert final["parent_publication_failure"]==proof["parent_publication_failure"]
    assert failure["status"]=="ORIGINAL_PUBLICATION_FAILED_EXACT_UNRELATED_TECHNICAL_APPEND"
    assert failure["scope"]==TASK and failure["stages_native_exit"]=={"compute":0,"check":0}
    assert failure["outer_wait"]==proof["actual_parent_exit"]==final["parent_wait"]
    assert A.read(A.checked(final["parent_wait"]))["native_exit"]==final["parent_native_exit"]==1
    assert final["keys"]==proof["keys"]==KEYS and final["parquet_files"]==896
    assert final["committed_buckets"]==dict.fromkeys(PERIODS,64)
    assert final["prespecified_differences"]==0 and sum(x["keys"] for x in final["fixed_sample_readback"].values())==5832
    assert all(n["exit_code"]==0 for n in final["native"].values())
    assert not any(observer_terminal[key] for key in ("parent_alive","success","verification_visible"))
    assert final["this_attempt_released_shared_lock"] and final["lock"]==R.lock_ref()
    parent=final["parent_identity"]
    assert A.process_identity(parent["pid"])!=tuple(parent["identity"])
    assert {parent["pid"],*[info["pid"] for info in proof["native"].values()]}.isdisjoint(
        R.resources()["open_descriptor_pids"])
    assert cash["status"]=="PASS_READONLY_5832_VALUES_CASHFLOW_AND_MODELED_CLOCKS"
    assert cash["terminal"]==T.pin(OBS) and cash["frozen_policy"]==A.read(R.STAGING)["policy"]
    assert sum(x["samples_read_back"] for x in cash["months"].values())==5832
    assert sum(x["cash_flow_cases"]["sample_cases"] for x in cash["months"].values())==828
    assert sum(x["cash_flow_cases"]["report_clock_vector_matches"] for x in cash["months"].values())==828
    assert all(x["numeric_differences"]==x["clock_differences"]==0 for x in cash["months"].values())
    assert not cash["actual_publication_verified"] and not cash["all_keys_independent_arithmetic"]
    return T.pin(OBS),T.pin(proof_path),T.pin(CASH)


def adapter_for(observed, proof, cash):
    template=prior.prior_pair.previous.previous
    scope=template.__dict__.copy()
    scope.update(previous=previous,home=lambda _:WAVE,TASK=TASK,PERIODS=PERIODS,KEYS=KEYS,
                 PRIOR=PRIOR,PROOF_SHA=proof["sha256"],
                 ROUTE="NATIVE_CHILDREN_VERIFIED_PARENT_SHARED_LEDGER_DRIFT_RECOVERY_201806_201807")

    def pinned_read(target, ref, expected):
        if expected == WAVE/"ADOPTION_BINDING.json":
            expected=BINDING
        if expected == WAVE/"VERIFICATION.json":
            expected=RECOVERED
        return template.pinned_read(target,ref,expected)

    scope["pinned_read"]=pinned_read
    built=cache(FunctionType(template.verified_body.__wrapped__.__code__,scope))

    def evidence(target, core_key, wire):
        out=built(target,core_key,wire)
        _, binding, source, *_=out
        assert binding["verification"]==proof and binding["terminal"]==observed and binding["cashflow_and_clocks"]==cash
        assert T.pin(OBS)==observed and T.pin(CASH)==cash and source["native"]==T.doc(OBS)["native"]
        assert source["parent_publication_failure"]==binding["parent_publication_failure"]
        assert source["actual_parent_exit"]==binding["parent_wait"]
        assert A.read(A.checked(binding["parent_wait"]))["native_exit"]==1
        assert not source["verification_published_under_shared_flock"]
        return out

    scope["verified_body"]=evidence
    names=("native_phase","candidate","accepted_records","read_ledger","verify_prior","changes_for")
    for name in names:
        scope[name]=FunctionType(getattr(template,name).__code__,scope)
    return SimpleNamespace(**{name:scope[name] for name in names})


def stable_before(adapter, base):
    before=adapter.read_ledger(T,CONTROL,base)
    assert totals(before)==BASELINE and TASK not in before["index"]["pairs"]
    assert {name:L.read(CONTROL/name) for name in L.NAMES}==before["raw"],"FORMAL_SNAPSHOT_CHANGED_RETRY"
    return before


def binding_fields(adapter, base, snapshot, refs):
    observed,proof,cash=refs
    old=previous.accepted_records(T,base,snapshot)
    assert set(old)==set(PRIOR)
    admission=T.doc(WAVE/"run-001/admission.json")
    final=T.doc(OBS)
    stage=T.doc(R.STAGING)
    marker=T.pin(CONTROL/L.INDEX)
    assert admission["readback"]==final["official_baseline_from_runner"]
    parent_failure=A.read(A.checked(final["parent_publication_failure"]))
    assert parent_failure["closing_readback"]==final["final_live_readback"]==T.pin(R.RUN/"final_live_readback.json")
    assert parent_failure["response"]["unchanged_fiscal_index"]==marker
    assert (admission["readback"]["official_months"],admission["readback"]["official_keys"])==BASELINE
    assert admission["readback"]["fiscal_index"]==marker and L.sha(snapshot["raw"][L.INDEX])==marker["sha256"]
    assert all(period not in snapshot["official"] for period in PERIODS)
    lock=R.lock_ref()
    assert (admission["lock_device"],admission["lock_inode"])==(lock["device"],lock["inode"])
    return {"task_id":TASK,"task_identity":base["nodes"][TASK]["identity"],"scope":list(PERIODS),
       "frozen_keys":KEYS,"verification":proof,"terminal":observed,"cashflow_and_clocks":cash,
       "parent_publication_failure":final["parent_publication_failure"],"parent_wait":final["parent_wait"],
       "current_fiscal_index":marker,"baseline_fiscal_progress_sha256":frozen_axis_digest(snapshot),
       "actual_admission":T.pin(R.RUN/"admission.json"),"policy":stage["policy"],
       "lock_device":lock["device"],"lock_inode":lock["inode"],
       "prior_formal_receipts":{k:T.pin(WAVE.parent/v) for k,v in PRIOR.items()},
       "prior_recovery_identities":{k:v["recovery"]["independent_recovery_identity"] for k,v in old.items()}}


def prepare_candidate(adapter, base, binding_ref):
    candidate=adapter.candidate(T,base,binding_ref)
    tx=FunctionType(L.commit.__code__,L.commit.__globals__ | {"changes":adapter.changes_for(T,base,candidate)})
    return candidate,tx


def real_source_recheck(adapter, context, state, candidate):
    base=context["base"]
    orphan=T.N["verify_recovery"](base)
    existing,pins,_=adapter.verify_prior(T,context,state,orphan)
    assert existing==state["index"]["pairs"]
    T.closure(candidate,pins)
    T.recheck(pins)
    return pins


def copy_guard(control, journal):
    assert control.is_absolute() and journal.is_absolute() and control.resolve()==control and journal.resolve()==journal
    assert control.parent==journal.parent and control.parent.parent.parent==TRIALS
    assert control.name=="control" and journal.name=="journal" and control!=CONTROL and journal!=JOURNAL


def child_interrupt(adapter, base, tx, candidate, control, journal, boundary):
    copy_guard(control,journal)
    assert boundary in (L.EVENTS,L.PROGRESS)
    with L.writer(journal):
        before=adapter.read_ledger(T,control,base)
        def stop(name):
            if name==boundary:
                os._exit(86)
        tx(control,journal,before,[candidate],before_replace=stop)
    raise AssertionError("No interruption at the requested private-copy boundary")


def hashes(state):
    return {name:L.sha(state["raw"][name]) for name in L.NAMES}


def unchanged_other_axes(before, after):
    first={k:v for k,v in before["progress"].items() if k not in {L.AXIS,"at"}}
    last={k:v for k,v in after["progress"].items() if k not in {L.AXIS,"at"}}
    assert first==last and after["raw"][L.EVENTS].startswith(before["raw"][L.EVENTS])
    return sorted(first)


def evolve_nonfiscal_fixture(control, before):
    """Add an explicitly marked synthetic other-axis change on the private copy only."""
    progress=json.loads(before["raw"][L.PROGRESS])
    axis="PRICE265_security_year_acceptance_v1"
    assert axis!=L.AXIS
    progress[axis]=dict(progress[axis],wave14_private_fixture_only="SIMULATED_OTHER_AXIS_MOVED_AFTER_PREVIEW")
    event={"event":"WAVE14_PRIVATE_NONFISCAL_FIXTURE_ONLY","axis":axis,"at":clock(),"effects":False}
    changed={L.PROGRESS:(json.dumps(progress,ensure_ascii=False,indent=2)+"\n").encode(),
             L.EVENTS:before["raw"][L.EVENTS]+(json.dumps(event,ensure_ascii=False)+"\n").encode()}
    for name,content in changed.items():
        temp=control/(name+".private-fixture")
        L.durable(temp,content)
        os.replace(temp,control/name)
    return axis


def simulate(adapter, context, before, candidate, tx, binding_ref):
    base=context["base"]
    refs=real_source_recheck(adapter,context,before,candidate)
    TRIALS.mkdir(exist_ok=True)
    run_root=Path(mkdtemp(prefix="review-",dir=TRIALS))
    trials=[]
    for name,boundary in (("event",L.EVENTS),("progress",L.PROGRESS)):
        work=run_root/name
        control,journal=work/"control",work/"journal"
        copy_guard(control,journal)
        control.mkdir(parents=True)
        for file,content in before["raw"].items():
            L.durable(control/file,content)
        cmd=[str(A.PYTHON),"-B","-u",str(Path(__file__).resolve()),"interrupt",str(control),str(journal),boundary]
        failed=subprocess.run(cmd,cwd=A.ROOT,capture_output=True,text=True,timeout=180)
        receipt=save(work/"INTERRUPTION.json",{"argv":cmd,"returncode":failed.returncode,
                      "stdout":failed.stdout,"stderr":failed.stderr})
        assert failed.returncode==86,failed.stderr
        journal_state=T.doc(journal/"active.json")
        assert journal_state["tasks"]==[TASK]
        partial={file:L.sha(L.read(control/file)) for file in L.NAMES}
        assert partial==journal_state["before"] | {f:journal_state["after"][f] for f in L.NAMES[:L.NAMES.index(boundary)]}
        with L.writer(journal):
            recovered=L.recover(control,journal)
            assert recovered==[TASK]
            after=adapter.read_ledger(T,control,base)
            original.compare(before,after["raw"],recovered,[candidate])
            axes=unchanged_other_axes(before,after)
            assert totals(after)==EXPECTED and after["index"]["pairs"][TASK]==candidate
            repeat=tx(control,journal,after,[candidate],before_replace=lambda _:None)
            assert repeat==[] and not (journal/"active.json").exists()
            assert adapter.read_ledger(T,control,base)["raw"]==after["raw"]
            real_source_recheck(adapter,context,after,candidate)
        trials.append({"boundary_file":boundary,"native_exit":receipt,"partial_hashes":partial,
                       "recovered":recovered,"repeat_added":len(repeat),"before":hashes(before),"after":hashes(after),
                       "fiscal_total_after":list(EXPECTED),"other_axis_values_preserved":axes})

    work=run_root/"late_other_axis"
    control,journal=work/"control",work/"journal"
    copy_guard(control,journal)
    control.mkdir(parents=True)
    for file,content in before["raw"].items():
        L.durable(control/file,content)
    changed=evolve_nonfiscal_fixture(control,before)
    with L.writer(journal):
        advanced=adapter.read_ledger(T,control,base)
        assert hashes(advanced)!=hashes(before) and advanced["raw"][L.INDEX]==before["raw"][L.INDEX]
        assert frozen_axis_digest(advanced)==frozen_axis_digest(before)
        x,n=perform(adapter,context,advanced,candidate,tx,A.read(A.checked(binding_ref)),control,journal)
        assert n==[TASK] and changed in unchanged_other_axes(advanced,x)
    T.recheck(refs)
    latest=stable_before(adapter,base)
    assert latest["raw"][L.INDEX]==before["raw"][L.INDEX] and frozen_axis_digest(latest)==frozen_axis_digest(before)
    return save(REVIEW,{"status":"PASS_ORIGINAL_JOURNAL_PRIVATE_INTERRUPTION_RECOVERY_AND_REBASE",
                        "scope":TASK,"binding":binding_ref,"adoption_code":T.pin(Path(__file__).resolve()),
                        "original_journal_code":T.pin(Path(L.__file__).resolve()),
                        "at":clock(),"source_pins_checked":len(refs),"trials":trials,
                        "future_other_axis_fixture":{"other_axis":changed,"before_advanced":hashes(advanced),"final":hashes(x),
                        "non_fiscal_update_retained":True,"synthetic_change_private_only":True},
                        "review_start_latest_formal_hashes":hashes(before),"review_end_latest_formal_hashes":hashes(latest),
                        "production_lock_opened":False,"formal_ledger_written_by_review":False})


def perform(adapter,context,before,candidate,tx,bound,control,journal):
    base=context["base"]
    if TASK not in before["index"]["pairs"]:
        assert totals(before)==BASELINE and L.sha(before["raw"][L.INDEX])==bound["current_fiscal_index"]["sha256"]
        assert frozen_axis_digest(before)==bound["baseline_fiscal_progress_sha256"],"FORMAL_FISCAL_BASELINE_MOVED"
    else:
        assert before["index"]["pairs"][TASK]==candidate and totals(before)==EXPECTED
    refs=real_source_recheck(adapter,context,before,candidate)
    added=tx(control,journal,before,[candidate],before_replace=lambda _:T.recheck(refs))
    after=adapter.read_ledger(T,control,base)
    assert totals(after)==EXPECTED and after["index"]["pairs"][TASK]==candidate
    if added:
        original.compare(before,after["raw"],added,[candidate])
        unchanged_other_axes(before,after)
    else:
        assert after["raw"]==before["raw"]
    assert tx(control,journal,after,[candidate],before_replace=lambda _:None)==[]
    assert adapter.read_ledger(T,control,base)["raw"]==after["raw"] and not (journal/"active.json").exists()
    real_source_recheck(adapter,context,after,candidate)
    return after,added


def formal(adapter,context,candidate,tx,binding_ref,review_ref):
    review=A.read(A.checked(review_ref))
    assert review["binding"]==binding_ref and len(review["trials"])==2
    assert review["adoption_code"]==T.pin(Path(__file__).resolve())
    assert review["original_journal_code"]==T.pin(Path(L.__file__).resolve())
    assert [trial["boundary_file"] for trial in review["trials"]]==[L.EVENTS,L.PROGRESS]
    for trial in review["trials"]:
        wait=A.read(A.checked(trial["native_exit"]))
        assert wait["returncode"]==86 and trial["recovered"]==[TASK] and trial["repeat_added"]==0
    assert review["future_other_axis_fixture"]["non_fiscal_update_retained"]
    bound=A.read(A.checked(binding_ref))
    with L.writer(JOURNAL):
        recovered=[]
        if (JOURNAL/"active.json").exists():
            active=T.doc(JOURNAL/"active.json")
            assert active["tasks"]==[TASK],"DIFFERENT_ACTIVE_SHARED_TRANSACTION"
            recovered=L.recover(CONTROL,JOURNAL)
        before=adapter.read_ledger(T,CONTROL,context["base"])
        after, added=perform(adapter,context,before,candidate,tx,bound,CONTROL,JOURNAL)
        data={"status":"PASS_FISCAL_201806_201807_OFFICIAL","at":clock(),"task":TASK,"added":added or recovered,
              "keys_this_pair":KEYS,"samples_this_pair":5832,"official_months":EXPECTED[0],"official_keys":EXPECTED[1],
              "formal_index":T.pin(CONTROL/L.INDEX),"original_journal_review":review_ref,
              "current_other_axes_preserved":unchanged_other_axes(before,after),"repeat_added":0,
              "strict_publication_pit_verified":False,"all_keys_independent_arithmetic":False}
        path=HOME/"FORMAL_ACCEPTANCE.json"
        if path.is_file():
            old=T.doc(path)
            assert not added and not recovered and old["formal_index"]==data["formal_index"]
            return T.pin(path)
        return save(path,data)


def audit_copy_mode(event,args):
    if event!="open" or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    path=Path(os.fsdecode(args[0])).resolve()
    assert path!=A.HEAVY
    if args[2] & (os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC|os.O_APPEND):
        assert path.is_relative_to(HOME),"COPY_REHEARSAL_WRITE_OUTSIDE_ADOPTION_DIRECTORY"


def main():
    mode,*args=sys.argv[1:]
    if mode in {"review","interrupt"}:
        sys.addaudithook(audit_copy_mode)
    refs=native_evidence()
    adapter=adapter_for(*refs)
    context,_=T.lc.load()
    base=context["base"]
    if mode=="review":
        assert not args and not (JOURNAL/"active.json").exists(),"WAIT_FOR_QUIESCENT_FORMAL_SNAPSHOT"
        if REVIEW.is_file():
            old=T.doc(REVIEW)
            assert old["binding"]==T.pin(BINDING) and old["scope"]==TASK
            return T.pin(REVIEW)
        current=stable_before(adapter,base)
        opinion=binding_fields(adapter,base,current,refs)
        if BINDING.is_file():
            assert T.doc(BINDING)==opinion
            binding_ref=T.pin(BINDING)
        else:
            binding_ref=save(BINDING,opinion)
        candidate,tx=prepare_candidate(adapter,base,binding_ref)
        return simulate(adapter,context,current,candidate,tx,binding_ref)
    binding_ref=T.pin(BINDING)
    candidate,tx=prepare_candidate(adapter,base,binding_ref)
    if mode=="interrupt":
        control,journal,boundary=args
        return child_interrupt(adapter,base,tx,candidate,Path(control),Path(journal),boundary)
    assert mode=="post" and len(args)==2
    review_ref=T.pin(REVIEW)
    assert args==[binding_ref["sha256"],review_ref["sha256"]]
    return formal(adapter,context,candidate,tx,binding_ref,review_ref)


if __name__=="__main__":
    print(json.dumps(main(),ensure_ascii=False))
