"""Actual journal interruption and recovery on copies of the formal files only."""
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import adopt as A

T,P,B=A.T,A.P,A.B
L,need,pin=T.L,P.need,P.pin


def copy(state, ctl):
    ctl.mkdir(parents=True)
    for name,raw in state['raw'].items():
        with (ctl/name).open('xb') as out:
            out.write(raw)
    return ctl


def reject(fn, expected, cls=ValueError):
    try:
        fn()
    except cls as error:
        need(str(error).startswith(expected),'UNEXPECTED_REJECTION:' + str(error))
        return str(error)
    raise AssertionError('EXPECTED_REJECTION:' + expected)


def interrupt(case, mode):
    ctl,base,work=case/'copies',case/'before',case/'journal'
    record=json.loads((case/'FIXTURE_ONLY.json').read_bytes())
    def point(name):
        target=L.EVENTS if mode=='before_events' else L.PROGRESS
        if name==target:
            A.publish_private(case/'INTERRUPTED.json',{'pid':os.getpid(),'point':name,'actual_signal':'SIGKILL'})
            os.kill(os.getpid(),signal.SIGKILL)
    T.post(ctl,work,record,T.snapshot(base),hook=point)
    raise AssertionError('PRIVATE_CHILD_DID_NOT_REACH_INTERRUPT')


def exercise(root, name, baseline, record):
    case=root/name
    ctl=copy(baseline,case/'copies')
    base=copy(baseline,case/'before')
    work=case/'journal'
    A.publish_private(case/'FIXTURE_ONLY.json',record)
    argv=[sys.executable,'-I','-B',str(Path(__file__)), 'interrupt',str(case),name]
    with (case/'crash.stdout').open('xb') as out,(case/'crash.stderr').open('xb') as err,subprocess.Popen(argv,stdout=out,stderr=err) as child:
        code=child.wait(timeout=40)
    point=json.loads((case/'INTERRUPTED.json').read_bytes())
    journal=json.loads((work/'active.json').read_bytes())
    torn=T.snapshot(ctl)
    need(code==-signal.SIGKILL and child.pid==point['pid'] and journal['tasks']==[P.SCOPE]
         and journal['before']==T.digests(baseline) and T.snapshot(base)==baseline
         and torn['raw'][L.INDEX]==baseline['raw'][L.INDEX]
         and torn['raw'][L.PROGRESS]==baseline['raw'][L.PROGRESS]
         and (torn['raw'][L.EVENTS]!=baseline['raw'][L.EVENTS])==(name=='after_events'), 'ACTUAL_PRIVATE_SIGKILL_WRONG_POINT')
    actual=A.publish_private(case/'OBSERVED_TORN_JOURNAL.json',journal)
    before=T.totals(baseline)
    recovered=T.post(ctl,work,record,baseline)
    final=T.snapshot(ctl)
    repeat=T.post(ctl,work,record,baseline)
    need(recovered['recovered']==[P.SCOPE] and not recovered['added']
         and not repeat['added'] and not repeat['recovered'] and T.snapshot(ctl)==final
         and T.totals(final)==[before[0]+1,before[1]+P.KEYS]
         and T.digests(final)==journal['after'] and T.exact_existing(final,record)==recovered['event'],
         'EXACT_PRIVATE_RECOVERY_AND_REPLAY')
    T.invariant(baseline,final)
    bad=record | {'independent_review':{'fixture':'wrong provenance'}}
    conflict=reject(lambda:T.post(ctl,work,bad,baseline),'FOREIGN_OR_DRIFTED_MONTH29_FORMAL_EVENT_PRESERVE')
    return {'actual_exit':code,'actual_pid':child.pid,'actual_crash':pin(case/'INTERRUPTED.json'),
            'torn_journal':actual,'preimage_axis':before,'readback_axis':T.totals(final),
            'recovered':recovered['recovered'],'repeat_added':repeat['added'],'wrong_candidate_refused':conflict}


def later(root, baseline, record):
    other=P.SCOPE.replace('.29.2012','.36.2018')
    inventory,_=T.original.shared.doc(T.original.shared.INVENTORY,T.original.shared.INV_SHA)
    other_row,=(row for row in inventory['rows'] if (row['bucket'],row['year'])==(36,2018))
    ordinary={'scope':other,'formal_keys':other_row['keys'],'acceptance':{'path':'PRIVATE_LATER_MONTH_FIXTURE_ONLY'}}
    # Exercise the installed annual reducer against a distinct copy-only event. No future real receipt is manufactured.
    _, projected = T.original.changes(root,baseline,[ordinary])
    forward={'raw':projected}
    ctl = copy(forward,root/'later_base')
    work = root/'later_work'
    before=T.snapshot(ctl)
    moved=reject(lambda:T.post(ctl,work,record,baseline),'CURRENT_ORIGINAL_BOOKS_MOVED_REVIEW_EXACT_NEW_BASELINE',P.Pending)
    need(T.snapshot(ctl)==before and not (work/'active.json').exists(),'STALE_ADMISSION_CHANGED_PRIVATE_BOOKS')
    passage=T.post(ctl,work,record,forward)
    final=T.snapshot(ctl)
    T.invariant(forward,final)
    need(passage['added']==[P.SCOPE]
         and len([e for e in T.entries(final) if e.get('slots')==[other]])==1
         and T.totals(final)==[T.totals(forward)[0]+1,T.totals(forward)[1]+P.KEYS],'LATEST_LOCAL_BASELINE_REQUIRED')
    return {'clearly_labelled_test_only_unrelated_annual_slot':other,'private_projection_before':T.totals(forward),
            'private_projection_after':T.totals(final),'old_approval_refused':moved,'unrelated_appended_event_preserved':True}


def original_rejection():
    prefix=B.report()
    plan=P.exact(prefix['case']['plan'])
    ref=prefix['original_provenance']['a92_code_and_b_oracle']['check']
    sys.path.insert(0, str(B.Original.PIPE/'month61_autonomous_v1'))
    import controls
    check=controls.module('_formal_29_old_original_check',Path(ref['path']),ref)
    return reject(lambda:check.inspect_product(check.Controls(),B.Original.OUT,plan,
         list(prefix['case']['parts'].values()),prefix['original_output_calculation_identity'],{}),'FULL_COMMITTED_PART_SET')


def main(root):
    root.mkdir()
    source=A.current()
    inv=T.frozen_inventory()
    need(not T.slot_events(source),'FORMAL_SCOPE_ALREADY_CHANGED')
    fixture=A.publish_private(root/'TRANSACTION_FIXTURE_NOT_ADOPTION_APPROVAL.json',{'fixture_only':True,'authorized_formal_write':False})
    record={'scope':P.SCOPE,'formal_keys':P.KEYS,'independent_samples':P.SAMPLES,'acceptance':fixture,
            'acceptance_contract':P.CONTRACT,'inventory':inv,'full_key_sha256':P.FULL_SHA,'sample_key_sha256':P.SAMPLE_SHA,
            'independent_review':fixture,'all_keys_independent_arithmetic':False,'effects':False}
    rejected=reject(lambda:T.plan(T.CTL,source,record|{'scope':'month61.28.2012'}),'EXACT_MONTH29_MULTI_OWNER_FORMAL_SCOPE')
    ctl=copy(source,root/'foreign_books')
    work=root/'foreign_journal'
    work.mkdir()
    foreign=A.publish_private(work/'active.json',{'tasks':['month61.31.2020'],'ctl':str(ctl),'before':T.digests(source)})
    wrong=reject(lambda:T.post(ctl,work,record,source),'FOREIGN_PENDING_FORMAL_JOURNAL_PRESERVE')
    need(pin(Path(foreign['path']))==foreign and T.snapshot(ctl)==source,'FOREIGN_JOURNAL_OR_COPY_CHANGED')
    # Snapshot was an actual read of the real books. All subsequent mutations are private.
    checks={name:exercise(root,name,source,record) for name in ('before_events','after_events')}
    forward=later(root,source,record)
    refusal=original_rejection()
    latest=A.current()
    result={'status':'PASS_ACTUAL_TWO_PRIVATE_ATOMIC_RECOVERIES_AND_LATER_BASE_REPLAYS','actual_ledger_at_entry':T.totals(source),
            'actual_source_fingerprints_at_entry':T.digests(source),'actual_source_fingerprints_on_exit':T.digests(latest),
            'actual_source_same_during_this_test':T.digests(source)==T.digests(latest),'checks':checks,
            'later_axis_copy':forward,'wrong_scope_refused':rejected,'foreign_journal_refused_preserved':wrong,
            'actual_old_single_owner_refusal':refusal,'formal_write':False,'opened_production_lock':False}
    print(json.dumps(A.publish_private(root/'RESULT.json',result),ensure_ascii=False))


if __name__=='__main__':
    A.restrict(private=True)
    if sys.argv[1]=='interrupt':
        _,_,path,mode=sys.argv
        interrupt(Path(path),mode)
    else:
        label,=sys.argv[1:]
        need(re.fullmatch(r'private_[a-zA-Z0-9_]+',label) is not None,'NEW_PRIVATE_REPLAY_ONLY')
        main(HERE/label)
