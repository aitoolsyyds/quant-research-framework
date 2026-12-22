"""Run the unchanged annual publisher and interrupt it on private ledger copies."""
from copy import deepcopy
from hashlib import sha256
import importlib.util
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from readback import HERE, KEYS, PIPE, SCOPE, audit, checked, need, pin, read, seal

PUBLISHER = PIPE/'validation/month61_annual_posting_v2/post.py'
PUBLISHER_SHA = 'cbe05d4b7e7f283f8e15074fd4aee14cf1a57a59d56e621f0bef4016cd96637f'
PROJECT = PIPE.parents[1]


def guard(event, args):
    audit(event,args)
    if event in ('os.rename','os.remove','os.rmdir','os.mkdir'):
        paths = args[:2] if event=='os.rename' else args[:1]
        need(all(Path(p).resolve().is_relative_to(HERE) for p in paths),'LEDGER_MUTATION_OUTSIDE_OBSERVER')


def writer():
    need(pin(PUBLISHER)['sha256']==PUBLISHER_SHA,'ORIGINAL_PUBLISHER_DRIFT')
    spec = importlib.util.spec_from_file_location('_official_annual_publisher',PUBLISHER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def digests(raw):
    return {name:sha256(data).hexdigest() for name,data in raw.items()}


def original_03_controls():
    model = PROJECT/'03_风控与交易执行/V1.2自有模拟'
    parallel = HERE.parents[2]
    execution = parallel/'execution'
    stable_controls = [p for p in sorted(model.iterdir()) if p.is_file() and p.suffix in ('.py','.json')]
    stable_controls.extend(execution/p for p in ('continuous_paper.py','p1_send_guard.py','p1_open_evidence.json',
        'wave30/moderator_canonical_readback/VERIFICATION.json'))
    return [pin(p) for p in stable_controls]


def publish_until_signal(original, case, record):
    ctl, scratch = case/'ledger_copy',case/'transaction'
    before_events = case.name=='before_events'
    need((case.name in ('before_events','after_events')) and case.is_relative_to(HERE),
         'WRONG_CRASH_FIXTURE')

    def interrupt(name):
        expected = original.L.EVENTS if before_events else original.L.PROGRESS
        if name==expected:
            seal(case/'TERMINATION_POINT.json',{'pid':os.getpid(),'before_replace':name,'signal':'SIGKILL'})
            os.kill(os.getpid(),signal.SIGKILL)

    original.publish(ctl,[record],work=scratch,hook=interrupt)
    raise AssertionError('INJECTED_SIGKILL_DID_NOT_RUN')


def expect_reject(operation, reason):
    try:
        operation()
    except ValueError as exc:
        need(str(exc)==reason,'UNEXPECTED_REJECTION '+str(exc))
        return str(exc)
    raise AssertionError('EXPECTED_REJECTION '+reason)


def exercise(original, before, record, case):
    shared, ledger = original.shared, original.L
    ctl, scratch = case/'ledger_copy',case/'transaction'
    ctl.mkdir(parents=True)
    for name, raw in before['raw'].items():
        (ctl/name).write_bytes(raw)
    add, _ = original.changes(ctl,before,[record])
    need(add==[SCOPE],'EXACT_SCOPE_NOT_FRESH_ON_PRIVATE_COPY')
    argv = [sys.executable,'-B',str(Path(__file__).resolve()),'signal',str(case)]
    with (case/'crash.stdout').open('xb') as out, (case/'crash.stderr').open('xb') as err:
        child = subprocess.Popen(argv,stdout=out,stderr=err)
        exit_code = child.wait(timeout=30)
    marker = read(case/'TERMINATION_POINT.json')
    journal_path = scratch/'active.json'
    journal = read(journal_path)
    interrupted = shared.snapshot(ctl)
    after_events = case.name=='after_events'
    need(exit_code==-signal.SIGKILL and marker['pid']==child.pid and journal['tasks']==[SCOPE]
         and journal['ctl']==str(ctl) and digests(before['raw'])==journal['before']
         and interrupted['raw'][ledger.PROGRESS]==before['raw'][ledger.PROGRESS]
         and interrupted['raw'][ledger.INDEX]==before['raw'][ledger.INDEX]
         and (interrupted['raw'][ledger.EVENTS]!=before['raw'][ledger.EVENTS])==after_events,
         'PROCESS_DID_NOT_STOP_AT_INTENDED_DURABLE_POINT')
    crash_evidence = seal(case/'ACTIVE_JOURNAL_AT_SIGKILL.json',journal)
    recovery_conflict = None
    if after_events:
        progress = ctl/ledger.PROGRESS
        unrelated_progress = before['raw'][ledger.PROGRESS]+b'\n'
        progress.write_bytes(unrelated_progress)
        rejected_before = shared.snapshot(ctl)
        recovery_conflict = expect_reject(lambda: original.publish(ctl,[record],work=scratch),
                                          'OFFICIAL_EXPORT_RECOVERY_CONFLICT')
        need(shared.snapshot(ctl)==rejected_before and read(journal_path)==journal,
             'RECOVERY_CONFLICT_CHANGED_DESTINATION_OR_JOURNAL')
        progress.write_bytes(before['raw'][ledger.PROGRESS])
    first = original.publish(ctl,[record],work=scratch)
    settled = shared.snapshot(ctl)
    need(first['recovered']==[SCOPE] and not first['added'] and not journal_path.exists()
         and digests(settled['raw'])==journal['after'],'EXACTLY_ONE_SLOT_NOT_RECOVERED')
    prefix = before['raw'][ledger.EVENTS]
    need(settled['raw'][ledger.EVENTS].startswith(prefix),'EXISTING_EVENT_PREFIX_CHANGED')
    event, = map(json.loads,settled['raw'][ledger.EVENTS][len(prefix):].splitlines())
    need(event['event']==original.EVENT and event['slots']==[SCOPE] and event['evidence']==record,
         'RECOVERED_EVENT_IS_NOT_CANDIDATE')
    replay = original.publish(ctl,[record],work=scratch)
    need(not replay['added'] and not replay['recovered'] and shared.snapshot(ctl)==settled,
         'REPLAY_CHANGED_COPIED_LEDGER')
    faulty = deepcopy(record)
    faulty['sample_key_sha256'] = '0'*64
    conflict = expect_reject(lambda: original.publish(ctl,[faulty],work=scratch),'ANNUAL_PRIOR_EVIDENCE_DRIFT')
    need(shared.snapshot(ctl)==settled,'CONFLICT_CHANGED_COPIED_LEDGER')
    start = json.loads(before['raw'][ledger.PROGRESS])
    finish = json.loads(settled['raw'][ledger.PROGRESS])
    def totals(doc):
        axis = doc[shared.AXIS]
        return (axis['accepted_bucket_years'],axis['accepted_keys'])
    n,k = totals(start)
    unchanged = lambda document:{name:value for name,value in document.items() if name!=shared.AXIS}
    need(totals(finish)==(n+1,k+KEYS) and unchanged(start)==unchanged(finish)
         and settled['raw'][ledger.INDEX]==before['raw'][ledger.INDEX],
         'ANNUAL_INCREMENT_OR_EXTERNAL_AXIS_CHANGED')
    return {'command':argv,'pid':child.pid,'sigkill_returncode':exit_code,'termination_point':pin(case/'TERMINATION_POINT.json'),
            'journal_at_interruption':crash_evidence,'source_before':digests(before['raw']),
            'interrupted_targets':digests(interrupted['raw']),'index_and_other_axes_unchanged':True,
            'preserved_non_month_progress_fields':sorted(set(start)-{shared.AXIS}),
            'original_event_prefix_sha256':sha256(before['raw'][ledger.EVENTS]).hexdigest(),
            'started_totals':totals(start),'settled_totals':totals(finish),'recovered':first['recovered'],
            'recovery_added':first['added'],'recovery_conflict':recovery_conflict,'replay_added':replay['added'],
            'candidate_conflict':conflict,'settled_copies':{n:pin(ctl/n) for n in ledger.NAMES}}


def main():
    sys.addaudithook(guard)
    original = writer()
    observer = read(HERE/'INDEPENDENT_READBACK.json')
    record = read(checked(observer['candidate']))
    if len(sys.argv)==3 and sys.argv[1]=='signal':
        publish_until_signal(original,Path(sys.argv[2]).resolve(),record)
    if sys.argv[1:]==['plan']:
        shared,ledger = original.shared,original.L
        base = shared.snapshot(shared.CTL)
        added, proposed = original.changes(shared.CTL,base,[record])
        initial = json.loads(base['raw'][ledger.PROGRESS])
        projected_raw = proposed or base['raw']
        projected = json.loads(projected_raw[ledger.PROGRESS])
        need(projected_raw[ledger.INDEX]==base['raw'][ledger.INDEX]
             and projected_raw[ledger.EVENTS].startswith(base['raw'][ledger.EVENTS])
             and {k:v for k,v in initial.items() if k!=shared.AXIS}=={k:v for k,v in projected.items() if k!=shared.AXIS},
             'PLAN_CHANGES_NON_MONTH_OR_EXISTING_EVENTS')
        daily_scope = 'other39-daily6.59.2023'
        daily_events = [e for raw in base['raw'][ledger.EVENTS].splitlines()
                        if (e:=json.loads(raw)).get('task_id')==daily_scope or daily_scope in (e.get('slots') or [])]
        need(len(daily_events)<=1,'DAILY59_FORMAL_DUPLICATE_FOUND')
        events = [e for line in base['raw'][ledger.EVENTS].splitlines()
                  if SCOPE in (e:=json.loads(line)).get('slots',[]) or e.get('task_id')==SCOPE]
        need(shared.snapshot(shared.CTL)==base and
             ((added==[SCOPE] and not events) or (not added and len(events)==1 and events[0]['evidence']==record)),
             'MOVED_OR_UNEXPECTED_FORMAL_SCOPE')
        print(json.dumps({'scope':SCOPE,'eligible':added,'candidate':observer['candidate'],
                          'baseline':initial[shared.AXIS],'projection':projected[shared.AXIS],
                          'official_source_sha256':digests(base['raw']),
                          'fiscal_index_byte_identical':True,'original_event_prefix_preserved':True,
                          'all_other_axes_preserved':True,'matching_formal_events':len(events),
                          'daily59_existing_events':len(daily_events),
                          'daily_axis_preserved':projected['OTHER39_daily6_formal_axis_current'],
                          'formal_event':events[0] if events else None,'formal_write':False},ensure_ascii=False))
        return

    args = sys.argv[1:]
    archive = len(args)==2 and args[0]=='--sealed-baseline'
    need(len(args)<=1 or archive,'INVALID_REHEARSAL_COMMAND')
    destination = Path(args[-1]).resolve() if args else HERE/'transactions'
    need(destination.parent==HERE,'INVALID_COPY_ROOT')
    destination.mkdir()
    official = original.shared.snapshot(original.shared.CTL)
    before = original.shared.snapshot(HERE/'baseline_exact') if archive else official
    if archive:
        seal_ref = read(HERE/'BASELINE_PIN.json')
        need(digests(before['raw'])==seal_ref['sha256_by_filename'],'SEALED_BASELINE_DRIFT')
    execution_before = original_03_controls()
    checks = {case:exercise(original,before,record,destination/case) for case in ('before_events','after_events')}
    execution_after = original_03_controls()
    need(execution_before==execution_after,'ORIGINAL_03_CONTROL_CHANGED_DURING_PRIVATE_REHEARSAL')
    reread = original.shared.snapshot(original.shared.CTL)
    source_hashes = {'before':digests(official['raw']),'after':digests(reread['raw'])}
    result = seal(destination/'COPY_REHEARSAL.json',{
        'status':'PASS_TWO_NATIVE_JOURNAL_RECOVERIES','scope':SCOPE,'original_publisher':pin(PUBLISHER),
        'original_transaction':pin(Path(original.L.__file__).resolve()),'candidate':observer['candidate'],
        'archive_mode':archive,'copy_baseline':digests(before['raw']),
        'official_source_snapshots':source_hashes,'official_snapshots_identical':reread==official,
        'original_03_source_and_control_pins':execution_after,'original_03_observed_controls_unchanged':True,
        'original_03_ledger_databases_opened':False,
        'copy_only':True,'formal_write':False,'checks':checks})
    print(json.dumps(result,ensure_ascii=False))


if __name__=='__main__':
    main()
