"""Rehearse and admit the exact successful Wave17 native pair through the original journal."""
from datetime import datetime,timezone
from functools import cache
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import mkdtemp
from types import FunctionType,SimpleNamespace

import native_receipt as native
from publication_baseline import fiscal_progress
from wave17_admission import previous as load_previous

HOME,WAVE,R,A=native.HOME,native.WAVE,native.r,native.A
TASK,PERIODS,KEYS=R.SCOPE,tuple(R.PERIODS),R.KEYS
BASELINE,EXPECTED=native.BASELINE,(110,42_303_384)
HISTORICAL_BASELINE=(106,40_761_630)
BINDING=HOME/"ADOPTION_BINDING.json"
REVIEW=HOME/"INDEPENDENT_REVIEW.json"
HISTORY=HOME/"HISTORICAL_REHEARSAL.json"
TRIALS=HOME/"transactions"
prior=load_previous()
assert prior.native.FINAL.is_file()
previous=prior.adapter_for(*prior.native.check())
shared=prior.shared
T,L=prior.T,prior.L
CONTROL,JOURNAL=prior.CONTROL,prior.JOURNAL
PRIOR=prior.PRIOR|{prior.TASK:"wave16/formal_post_candidate/FORMAL_ACCEPTANCE.json"}


def now():
    return datetime.now(timezone.utc).isoformat()


def save(path,value):
    assert path.resolve()==path and path.is_relative_to(HOME)
    with path.open("x",encoding="utf-8") as out:
        json.dump(value,out,ensure_ascii=False,indent=2)
        out.write("\n")
        out.flush()
        os.fsync(out.fileno())
    assert T.doc(path)==value
    return T.pin(path)


def adapter_for(observed,proof):
    template=prior.prior.prior.prior.prior_pair.previous.previous
    scope=template.__dict__.copy()
    scope.update(previous=previous,home=lambda _:WAVE,TASK=TASK,PERIODS=PERIODS,KEYS=KEYS,
                 PRIOR=PRIOR,PROOF_SHA=proof["sha256"],ROUTE="ISOLATED_NATIVE_COMPUTE_AND_INDEPENDENT_CHECK_201812_201901")

    def pinned_read(target,ref,expected):
        if expected==WAVE/"ADOPTION_BINDING.json":
            expected=BINDING
        return template.pinned_read(target,ref,expected)

    scope["pinned_read"]=pinned_read
    original=cache(FunctionType(template.verified_body.__wrapped__.__code__,scope))

    def verified_body(target,core_key,wire):
        out=original(target,core_key,wire)
        _, bound, original_proof, *_=out
        receipt=A.read(A.checked(observed))
        wait=A.read(A.checked(bound["parent_wait"]))
        assert bound["verification"]==proof and bound["terminal"]==observed
        assert receipt["production_verification"]==proof and receipt["scope"]==TASK and receipt["native"]==original_proof["native"]
        assert bound["parent_wait"]==receipt["parent_actual_wait"] and native.wait_code(wait)==0
        assert receipt["same_inode_wave15_closed"] and receipt["published_under_same_inode"]==original_proof["shared_lock"]
        assert original_proof["verification_published_under_shared_flock"] is True
        assert bound["publication_baseline"]==original_proof["publication_baseline"]==receipt["publication_baseline"]
        assert A.checked(bound["cross26_predecessor"])==WAVE/"CROSS26_TERMINAL_READBACK.json"
        assert bound["cross26_predecessor"]==receipt["actual_cross26_predecessor"]
        return out

    scope["verified_body"]=verified_body
    names=("native_phase","candidate","accepted_records","read_ledger","verify_prior","changes_for")
    for name in names:
        scope[name]=FunctionType(getattr(template,name).__code__,scope)
    return SimpleNamespace(**{name:scope[name] for name in names})


def raw_fiscal_sha(state):
    return L.sha(json.dumps(fiscal_progress(state["raw"]),sort_keys=True,separators=(",",":"),
                            ensure_ascii=False).encode())


def compare_baseline(state,bound,expected):
    assert shared.totals(state)==expected,"FISCAL_BASELINE_TOTALS_MOVED"
    assert L.sha(state["raw"][L.INDEX])==bound["current_fiscal_index"]["sha256"],"FISCAL_INDEX_MOVED"
    assert raw_fiscal_sha(state)==bound["fiscal_axis_sha256"],"FISCAL_PROGRESS_MOVED"


def prepare_binding(base,state,observed,proof):
    receipt=A.read(A.checked(observed))
    admission=A.read(A.checked(receipt["actual_admission"]))
    terminal=A.read(A.checked(proof))
    stage=A.read(A.checked(terminal["staged"]))
    before=admission["readback"]
    assert before["fiscal_index"]==terminal["official_unchanged"]["fiscal_index"]==T.pin(CONTROL/L.INDEX)
    assert (before["official_months"],before["official_keys"])==BASELINE and before["prior_pair_formal"]
    assert all(p not in state["official"] for p in PERIODS)
    observed_progress=A.checked(admission["progress_raw"]).read_bytes()
    digest=raw_fiscal_sha({"raw":{L.PROGRESS:observed_progress}})
    older=previous.accepted_records(T,base,state)
    assert set(older)==set(PRIOR)
    fields={k:v["recovery"]["independent_recovery_identity"] for k,v in older.items()}
    assert fields==before["previously_accepted"]
    bound={"task_id":TASK,"task_identity":base["nodes"][TASK]["identity"],"scope":list(PERIODS),
        "frozen_keys":KEYS,"verification":proof,"terminal":observed,"policy":stage["policy"],
        "parent_wait":receipt["parent_actual_wait"],"publication_baseline":receipt["publication_baseline"],
        "cross26_predecessor":receipt["actual_cross26_predecessor"],
        "actual_admission":receipt["actual_admission"],"current_fiscal_index":before["fiscal_index"],
        "fiscal_axis_sha256":digest,"lock_device":receipt["published_under_same_inode"]["device"],
        "lock_inode":receipt["published_under_same_inode"]["inode"],
        "prior_formal_receipts":{task:T.pin(WAVE.parent/path) for task,path in PRIOR.items()},
        "prior_recovery_identities":fields}
    compare_baseline(state,bound,BASELINE)
    return bound


def selected(mode,base):
    if mode=="history":
        ref=T.pin(prior.BINDING)
        record,txn=shared.prepare_candidate(previous,base,ref)
        return previous,record,txn,ref
    refs=native.check()
    adapter=adapter_for(*refs)
    if not BINDING.is_file():
        state=stable_state(adapter,base)
        save(BINDING,prepare_binding(base,state,*refs))
    ref=T.pin(BINDING)
    record,txn=shared.prepare_candidate(adapter,base,ref)
    return adapter,record,txn,ref


def stable_state(adapter,base):
    assert not (JOURNAL/"active.json").exists(),"FORMAL_JOURNAL_ACTIVE_RETRY"
    state=adapter.read_ledger(T,CONTROL,base)
    assert {name:L.read(CONTROL/name) for name in L.NAMES}==state["raw"],"FORMAL_SNAPSHOT_CHANGED_RETRY"
    assert not (JOURNAL/"active.json").exists(),"FORMAL_JOURNAL_ACTIVE_RETRY"
    return state


def isolated(control,journal):
    assert control.resolve()==control and journal.resolve()==journal and control.parent==journal.parent
    assert control.name=="control" and journal.name=="journal" and control.parent.parent.parent==TRIALS


def setup_copy(folder,raw):
    control,journal=folder/"control",folder/"journal"
    isolated(control,journal)
    control.mkdir(parents=True)
    for name,data in raw.items():
        L.durable(control/name,data)
    return control,journal


def current_raw(control):
    return {name:L.read(control/name) for name in L.NAMES}


def interview_error(call,expected):
    try:
        call()
    except (AssertionError,ValueError) as failure:
        assert expected in str(failure),str(failure)
        return str(failure)
    raise AssertionError("Expected protected rejection: "+expected)


def hashes(raw):
    return {name:L.sha(body) for name,body in raw.items()}


def crash_on_copy(adapter,base,txn,candidate,control,journal,boundary):
    isolated(control,journal)
    assert boundary in {L.EVENTS,L.PROGRESS}
    pid=os.getpid()
    assert os.getpgid(pid)==pid
    with L.writer(journal):
        state=adapter.read_ledger(T,control,base)

        def before_replace(name):
            if name==boundary:
                save(control.parent/"SIGKILL_TRIGGER.json",{"pid":pid,"pgid":os.getpgid(pid),
                    "signal":int(signal.SIGKILL),"boundary":name,"private_original_journal":str(journal),
                    "candidate_task":candidate["task_id"]})
                os.kill(pid,signal.SIGKILL)

        txn(control,journal,state,[candidate],before_replace=before_replace)
    raise AssertionError("Expected the owned copy subprocess to receive SIGKILL")


def interrupt_copy(root,control,journal,role,boundary):
    cmd=[str(A.PYTHON),"-B","-u",str(Path(__file__).resolve()),"interrupt",role,str(control),str(journal),boundary]
    with subprocess.Popen(cmd,cwd=A.ROOT,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,
                          start_new_session=True) as child:
        try:
            stdout,stderr=child.communicate(timeout=180)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate()
            raise
    assert child.returncode==-signal.SIGKILL,stderr
    trigger=root/"SIGKILL_TRIGGER.json"
    marker=T.doc(trigger)
    assert marker["pid"]==marker["pgid"]==child.pid and marker["signal"]==int(signal.SIGKILL)
    assert marker["boundary"]==boundary and marker["private_original_journal"]==str(journal)
    return save(root/"EXIT.json",{"argv":cmd,"pid":child.pid,"exit_code":child.returncode,
        "actual_signal":"SIGKILL","trigger":T.pin(trigger),"stdout":stdout,"stderr":stderr})


def verify_result(adapter,base,control,before,candidate,expected):
    task=candidate["task_id"]
    final=adapter.read_ledger(T,control,base)
    assert shared.totals(final)==expected and final["index"]["pairs"][task]==candidate
    shared.original.compare(before,final["raw"],[task],[candidate])
    axes=shared.unchanged_other_axes(before,final)
    assert sum(e.get("task_id")==task and e.get("event")==L.EVENT
               for row in final["raw"][L.EVENTS].splitlines() if (e:=json.loads(row)))==1
    return final,axes


def rehearse(role,raw,adapter,context,candidate,txn,binding):
    base=context["base"]
    expected=BASELINE if role=="history" else EXPECTED
    task=candidate["task_id"]
    TRIALS.mkdir(exist_ok=True)
    root=Path(mkdtemp(prefix=role+"-",dir=TRIALS))
    trials=[]
    for case,boundary in (("event",L.EVENTS),("progress",L.PROGRESS),("foreign_hash_conflict",L.PROGRESS)):
        control,journal=setup_copy(root/case,raw)
        before=adapter.read_ledger(T,control,base)
        receipt=interrupt_copy(root/case,control,journal,role,boundary)
        doc=T.doc(journal/"active.json")
        partial=hashes(current_raw(control))
        assert doc["tasks"]==[task] and partial==doc["before"] | {
            n:doc["after"][n] for n in L.NAMES[:L.NAMES.index(boundary)]}
        with L.writer(journal):
            if case=="foreign_hash_conflict":
                temp=control/"edited_progress.private"
                L.durable(temp,L.read(control/L.PROGRESS)+b" ")
                os.replace(temp,control/L.PROGRESS)
                altered=current_raw(control)
                reason=interview_error(lambda:L.recover(control,journal),"OFFICIAL_EXPORT_RECOVERY_CONFLICT")
                assert current_raw(control)==altered and (journal/"active.json").is_file()
                trials.append({"case":case,"original_crash":receipt,"recovery_denied":reason,
                               "all_three_files_unchanged_after_reject":True})
                continue
            assert L.recover(control,journal)==[task]
            final,axes=verify_result(adapter,base,control,before,candidate,expected)
            repeat=txn(control,journal,final,[candidate],before_replace=lambda _:None)
            assert repeat==[] and not (journal/"active.json").exists() and final["raw"]==current_raw(control)
        trials.append({"case":case,"boundary":boundary,"original_crash":receipt,"partial_hashes":partial,
                       "recovered":[task],"repeat_added":0,"before":hashes(raw),"after":hashes(final["raw"]),
                       "official_totals_after":list(expected),"other_axes_preserved":axes})

    closure=A.read(HOME/"LEGIT_OTHER_AXIS_ADVANCE.json")
    early={name:L.read(A.checked(ref)) for name,ref in closure["earlier_108_fixture"].items()}
    if role=="history":
        guard={"current_fiscal_index":prior.A.read(prior.BINDING)["current_fiscal_index"],
               "fiscal_axis_sha256":raw_fiscal_sha({"raw":raw})}
        acc={name:L.read(HOME/"fixtures/actual108"/name) for name in L.NAMES}
        control,journal=setup_copy(root/"actual_108_already_accepted",acc)
        baseline108=adapter.read_ledger(T,control,base)
        assert shared.totals(baseline108)==BASELINE and baseline108["index"]["pairs"][task]==candidate
        assert early[L.INDEX]==acc[L.INDEX] and acc[L.EVENTS].startswith(early[L.EVENTS])
        with L.writer(journal):
            assert txn(control,journal,baseline108,[candidate],before_replace=lambda _:None)==[]
            assert current_raw(control)==acc and not (journal/"active.json").exists()
            stale=baseline108|{"index":baseline108["index"]|{"pairs":baseline108["index"]["pairs"]|{
                task:candidate|{"structure_keys":candidate["structure_keys"]+1}}}}
            conflict=interview_error(lambda:txn(control,journal,stale,[candidate],before_replace=lambda _:None),
                                     "OCT_EXISTING_EVIDENCE_CONFLICT")
            assert current_raw(control)==acc and not (journal/"active.json").exists()
        rebase={"true_108_same_pair_repeat_added":0,"same_scope_conflict_rejected":conflict,
                "actual_108_copy_files_byte_identical_after_repeat_and_conflict":True,
                "other_families_preserved_after_earlier_formal_acceptances":closure["actual_later_slots"]}
    else:
        guard=A.read(A.checked(binding))
        compare_baseline(before,guard,BASELINE)
        historic_guard={"official":before["official"],"raw":early}
        compare_baseline(historic_guard,guard,BASELINE)
        assert early[L.INDEX]==raw[L.INDEX] and raw[L.EVENTS].startswith(early[L.EVENTS])
        assert [row["slots"][0] for row in closure["actual_later_events"]]==closure["actual_later_slots"]
        rebase={"actual_latest_official_other_axes_retained":True,"proved_other_axis_actual_later_slots":closure["actual_later_slots"],
                "earlier_actual_108_progress_and_ledger_changed":early[L.PROGRESS]!=raw[L.PROGRESS] and early[L.EVENTS]!=raw[L.EVENTS],
                "fiscal_baseline_identical_between_earlier_and_latest":True,"new_original_write_uses_latest_snapshot":True,
                "other_axis_byte_proof":T.pin(HOME/"LEGIT_OTHER_AXIS_ADVANCE.json")}
        assert rebase["earlier_actual_108_progress_and_ledger_changed"]

    unchanged={"official":before["official"],"raw":before["raw"]}
    wanted=HISTORICAL_BASELINE if role=="history" else BASELINE
    index_bad=unchanged|{"raw":unchanged["raw"]|{L.INDEX:unchanged["raw"][L.INDEX]+b" "}}
    p=json.loads(unchanged["raw"][L.PROGRESS])
    p[L.AXIS]["scope"]="PRIVATE_NEGATIVE_ONLY_UNEXPECTED_FISCAL_PROGRESS"
    progress_bad=unchanged|{"raw":unchanged["raw"]|{L.PROGRESS:L.wire(p)}}
    guards=[interview_error(lambda:compare_baseline(index_bad,guard,wanted),"FISCAL_INDEX_MOVED"),
            interview_error(lambda:compare_baseline(progress_bad,guard,wanted),"FISCAL_PROGRESS_MOVED")]
    target=HISTORY if role=="history" else REVIEW
    return save(target,{"status":"PASS_ORIGINAL_JOURNAL_PRIVATE_HISTORICAL_ROLE" if role=="history" else
        "PASS_ORIGINAL_JOURNAL_PRIVATE_ACTUAL_WAVE17_REHEARSAL","at":now(),"requested_scope":TASK,
        "tested_original_scope":task,"real_candidate_binding":binding,"candidate_driver":T.pin(Path(__file__).resolve()),
        "journal_code":T.pin(Path(L.__file__).resolve()),"source_snapshot_sha256":hashes(raw),"trials":trials,
        "rebase":rebase,"baseline_guard_rejections":guards,"production_lock_opened":False,"formal_written":False})


def formal(adapter,context,candidate,txn,binding,review):
    proof=A.read(A.checked(review))
    assert proof["status"]=="PASS_ORIGINAL_JOURNAL_PRIVATE_ACTUAL_WAVE17_REHEARSAL"
    assert proof["tested_original_scope"]==TASK and proof["real_candidate_binding"]==binding
    assert proof["candidate_driver"]==T.pin(Path(__file__).resolve()) and proof["journal_code"]==T.pin(Path(L.__file__).resolve())
    assert proof["baseline_guard_rejections"]==["FISCAL_INDEX_MOVED","FISCAL_PROGRESS_MOVED"]
    assert proof["rebase"]["actual_latest_official_other_axes_retained"]
    for row in proof["trials"]:
        crash=A.read(A.checked(row["original_crash"]))
        trigger=A.read(A.checked(crash["trigger"]))
        assert crash["exit_code"]==-signal.SIGKILL and trigger["signal"]==int(signal.SIGKILL)
        assert crash["actual_signal"]=="SIGKILL" and crash["pid"]==trigger["pid"]==trigger["pgid"]
    assert [row["case"] for row in proof["trials"]]==["event","progress","foreign_hash_conflict"]
    assert all(row["repeat_added"]==0 and row["recovered"]==[TASK] for row in proof["trials"][:2])
    assert proof["trials"][2]["all_three_files_unchanged_after_reject"]
    bound=A.read(A.checked(binding))
    base=context["base"]
    with L.writer(JOURNAL):
        recovered=[]
        if (JOURNAL/"active.json").exists():
            assert T.doc(JOURNAL/"active.json")["tasks"]==[TASK],"DIFFERENT_ACTIVE_SHARED_TRANSACTION"
            recovered=L.recover(CONTROL,JOURNAL)
        before=adapter.read_ledger(T,CONTROL,base)
        already=before["index"]["pairs"].get(TASK)
        if already is None:
            compare_baseline(before,bound,BASELINE)
        else:
            assert already==candidate and shared.totals(before)==EXPECTED
        pins=shared.real_source_recheck(adapter,context,before,candidate)
        added=txn(CONTROL,JOURNAL,before,[candidate],before_replace=lambda _:T.recheck(pins))
        after=adapter.read_ledger(T,CONTROL,base)
        assert shared.totals(after)==EXPECTED and after["index"]["pairs"][TASK]==candidate
        if added:
            verify_result(adapter,base,CONTROL,before,candidate,EXPECTED)
        else:
            assert before["raw"]==after["raw"]
        assert txn(CONTROL,JOURNAL,after,[candidate],before_replace=lambda _:None)==[]
        assert after["raw"]==current_raw(CONTROL) and not (JOURNAL/"active.json").exists()
        shared.real_source_recheck(adapter,context,after,candidate)
        receipt=HOME/"FORMAL_ACCEPTANCE.json"
        value={"status":"PASS_FISCAL_201812_201901_OFFICIAL","scope":TASK,"task":TASK,"at":now(),
            "added":added or recovered,"keys_this_pair":KEYS,"samples_this_pair":5832,
            "official_months":EXPECTED[0],"official_keys":EXPECTED[1],"repeat_added":0,
            "formal_index":T.pin(CONTROL/L.INDEX),"actual_native_terminal":bound["terminal"],
            "original_journal_review":review,"other_axes_preserved":shared.unchanged_other_axes(before,after),
            "strict_publication_pit_verified":False,"all_keys_independent_arithmetic":False}
        if receipt.is_file():
            assert not added and not recovered and T.doc(receipt)["formal_index"]==value["formal_index"]
            return T.pin(receipt)
        return save(receipt,value)


def guard_copy_io(event,args):
    if event=="open" and isinstance(args[0],(str,bytes,os.PathLike)):
        path=Path(os.fsdecode(args[0])).resolve()
        assert path!=A.HEAVY
        if args[2] & (os.O_CREAT|os.O_WRONLY|os.O_RDWR|os.O_TRUNC|os.O_APPEND):
            assert path.is_relative_to(HOME),"ONLY_ISOLATED_CANDIDATE_FILES_MAY_BE_WRITTEN"


def main():
    mode,*args=sys.argv[1:]
    assert mode in {"history","review","interrupt","post"}
    if mode!="post":
        sys.addaudithook(guard_copy_io)
    role=args[0] if mode=="interrupt" else "history" if mode=="history" else "live"
    assert role in {"history","live"}
    if role=="live" and native.missing():
        print(json.dumps({"status":"WAIT_FOR_ACTUAL_WAVE17_TERMINALS","files":native.missing()},ensure_ascii=False))
        raise SystemExit(75)
    context,_=T.lc.load()
    base=context["base"]
    if mode=="post":
        assert len(args)==2 and BINDING.is_file() and REVIEW.is_file()
        assert args==[T.pin(BINDING)["sha256"],T.pin(REVIEW)["sha256"]]
    adapter,candidate,txn,binding=selected(role,base)
    if mode=="interrupt":
        _, control, journal, boundary=args
        control,journal=Path(control),Path(journal)
        isolated(control,journal)
        return crash_on_copy(adapter,base,txn,candidate,control,journal,boundary)
    if mode=="post":
        return formal(adapter,context,candidate,txn,binding,T.pin(REVIEW))
    assert not args
    if role=="history":
        if HISTORY.is_file():
            return T.pin(HISTORY)
        raw={name:L.read(HOME/"fixtures/historical106"/name) for name in L.NAMES}
        original=T.doc(prior.R.RUN/"admission.json")["readback"]["fiscal_transaction_files"]
        assert hashes(raw)=={name:ref["sha256"] for name,ref in original.items()}
    else:
        if REVIEW.is_file():
            return T.pin(REVIEW)
        state=stable_state(adapter,base)
        compare_baseline(state,A.read(A.checked(binding)),BASELINE)
        shared.real_source_recheck(adapter,context,state,candidate)
        raw=state["raw"]
    return rehearse(role,raw,adapter,context,candidate,txn,binding)


if __name__=="__main__":
    print(json.dumps(main(),ensure_ascii=False))
