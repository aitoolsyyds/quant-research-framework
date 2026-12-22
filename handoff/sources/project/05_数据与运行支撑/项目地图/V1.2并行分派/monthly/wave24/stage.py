"""Prepare the earliest released monthly annual scope and its isolated scheduler preview."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import FunctionType
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
MONTH = 'month61.33.2015'
YEAR,BUCKET = 2015,33
OWNER = HERE/MONTH
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY,REAL_LOCK,checked,load,need,pin,read,seal
sys.path.insert(0,str(MONTHLY/'wave19'))
from next_scope import priority,scan_existing,reconcile,recovery,select_earliest
from resume_monthly import HIST,prepare,historical_paths,EVENTS,PROGRESS
sys.path.insert(0,str(MONTHLY/'wave16'))
import prepare_month


def protect(event,args):
    if event!='open' or isinstance(args[0],int):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    need(p!=REAL_LOCK,'STAGE_MUST_NOT_OPEN_PRODUCTION_LOCK')
    if args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        need(p.is_relative_to(HERE) or p==Path('/dev/null'),'STAGE_WRITE_OUTSIDE_OWN_WAVE')
    if p.suffix.lower() in {'.parquet','.zip','.gz','.arrow','.feather','.sqlite','.sqlite3','.db','.zst','.npz'}:
        need(p.name=='eligibility_axes.npz' and p.parent.name=='A_正式月度61网格与列式原型_v66',
             'ONLY_ORIGINAL_FROZEN_ELIGIBILITY_BODY_ALLOWED_AT_BINDING')


def rank(inventory):
    scan_existing.THIS = MONTH
    _,live = reconcile(MONTH,inventory)
    scan = scan_existing.scan()
    need(scan['formal_baseline']['formal_event_file']==live['events'] and not scan['read_only_adoption_candidates'],
         'RETAINED_COMPLETE_CANDIDATE_OR_FORMAL_CHANGED')
    order = FunctionType(priority.__code__,priority.__globals__|{'YEAR':YEAR},priority.__name__)
    rows = order(inventory['rows'],set(live['accepted_scopes']),scan)
    released = [r for r in rows if r['status']=='FROZEN_RELEASED_UNOWNED']
    need([r['scope'] for r in released]==[MONTH,'month61.36.2015','month61.43.2015'],'EARLIEST_ALLOWED_MONTH_ORDER_CHANGED')
    first = rows.index(released[0])
    return live,scan,rows[:first],released


def previous_formal(live):
    evidence = MONTHLY/'wave23/moderator_observer_month/CANDIDATE_B_RECORD.json'
    post = [e for s in EVENTS.read_bytes().splitlines() if (e:=json.loads(s)).get('slots')==['month61.43.2014']]
    need(len(post)==1 and post[0]['evidence']==read(evidence) and 'month61.43.2014' in live['accepted_scopes'],
         '43_2014_CLOSURE_MISMATCH')
    return {'scope':'month61.43.2014','posting_event':post[0],'accepted_candidate':pin(evidence),
            'actual_native_pair':pin(MONTHLY/'wave23/controller_runs/mp43_dp54_20261208_1515/RESULT.json'),
            'recorded_formal_rollup':live['axis']}


def process_check():
    rows = subprocess.check_output(['ps','-ww','-axo','pid,ppid,pgid,stat,command'],text=True).splitlines()[1:]
    targets = []
    for line in rows:
        _,_,_,state,cmd = line.split(maxsplit=4)
        if not cmd.startswith('/Library/Frameworks/Python.framework/'):
            continue
        need(MONTH not in cmd,'MONTH_SCOPE_APPEARS_IN_LIVE_PROCESS')
        if str(HIST) in cmd and 'month61' in cmd:
            need(state.startswith(('T','Z')),'OLD_MONTH61_PROCESS_IS_ACTIVE')
            targets.append(line.strip())
    return targets


def preview(install,node,year,task):
    template = MONTHLY/'wave16/inert_monthly_plan'
    deny = OWNER/'deny_control_child.py'
    with deny.open('x') as out:
        out.write('raise SystemExit(78)\n')
    config,policy = read(template/'config.json'),read(template/'policy.json')
    config['scope'] = {'scope_id':MONTH,'control_only':True}
    out = task['outputs'][0]
    cmd = [str(PY),'-B','-u',str(deny)]
    config['tasks'] = [task|{'inputs':[*task['inputs'],node,year],
                             'command':cmd+['compute',out],'check_command':cmd+['check',out]}]
    policy.update(state_dir=str(OWNER/'native_state'),output_roots=[str(OWNER/'runs')])
    for e in policy['entries']:
        e.update(cwd=str(OWNER),argv_prefix=cmd,pins=[pin(PY,executable=True),pin(deny)],tail_regex=[e['role'],re.escape(out)])
    c,p = seal(OWNER/'config.inert-plan.json',config),seal(OWNER/'policy.inert-plan.json',policy)
    argv = [str(PY),'-B','-u',install['scheduler']['path'],'--config',c['path'],'--policy',p['path'],'plan']
    log,err = HERE/'native-plan.stdout',HERE/'native-plan.stderr'
    with log.open('xb') as a,err.open('xb') as b:
        child = subprocess.Popen(argv,stdout=a,stderr=b)
        code = child.wait(timeout=30)
    r = read(log)
    need(code==0 and r['dry_run'] and len(r['tasks'])==1 and r['tasks'][0]['id']==MONTH and
         r['tasks'][0]['resume_policy']=='checkpoint' and not (OWNER/'native_state').exists() and not (OWNER/'runs').exists(),
         'ORIGINAL_SCHEDULER_PREVIEW_CHANGED_SCOPE_OR_STATE')
    refused = subprocess.run([str(PY),'-B',str(deny)],capture_output=True,timeout=5)
    need(refused.returncode==78,'PREVIEW_WORKER_CAN_EXECUTE')
    return seal(HERE/'NATIVE_PLAN_EXIT.json',{'argv':argv,'pid':child.pid,'native_exit':code,'source':'OWN_SUBPROCESS_WAIT',
         'stdout':pin(log),'stderr':pin(err),'inert_child_exit':refused.returncode,'config':c,'policy':p,
         'dry_run_scheduler_identity':r['tasks'][0]['identity']})


def main():
    sys.addaudithook(protect)
    inv = pin(scan_existing.INVENTORY)
    inventory = read(checked(inv))
    live,scan,earlier,released = rank(inventory)
    predecessor = previous_formal(live)
    earlier_partial = [r for r in scan['other_retained_partial_controls'] if r['scope'] in {x['scope'] for x in earlier}]
    ownership = dict(released[0],unoccupied_historical_paths=[str(p) for p in historical_paths(MONTH)],
                     legacy_bucket_lease=str(recovery.LANE/'bucket_leases/bucket_33.lock'),
                     old_stopped_processes=process_check())
    need(not OWNER.exists() and not any(Path(p).exists() for p in ownership['unoccupied_historical_paths']) and
         Path(ownership['legacy_bucket_lease']).is_file(),'EXACT_MONTH_OWNER_OR_PRIOR_RESULT_CHANGED')
    runner = checked(read(MONTHLY/'wave7/RESULT.json')['runner'])
    sys.path.insert(0,str(MONTHLY/'wave7'))
    import entry as original
    node,row,_ = prepare(OWNER,MONTH,ownership,persist=False)
    prepare_month.SCOPE,prepare_month.BUCKET,prepare_month.YEAR = MONTH,BUCKET,YEAR
    exact = prepare_month.controlled_readset(runner,node,row,OWNER,original)
    exact['native_date_caps'] = {str(k):v for k,v in exact['native_date_caps'].items()}
    need(sum(v['keys'] for v in exact['expected_parts'].values())==row['keys']==29951
         and exact['frozen_B_states']['sample_keys']==row['source_expectation_keys']==1464
         and not exact['original_quote_ok'] and not exact['effects'],'ORIGINAL_SCOPE_EXPECTATION_CHANGED')
    ownership_ref = seal(HERE/'QUEUE_AND_RETAINED_OUTPUTS.json',{'status':'EARLIEST_RELEASED_SCOPE_SELECTED_WITHOUT_RECOMPUTE',
        'scope':MONTH,'formal':live['axis'],'ledger':live['events'],'progress':live['progress'],'closed_43_2014':predecessor,
        'inventory':inv,'ranked_through_year':YEAR,'earlier_unposted':earlier,'earlier_reasons':dict(Counter(r['status'] for r in earlier)),
        'earlier_retained_partial_outputs':earlier_partial,'fresh_scan_totals':scan['status_counts'],
        'released_same_year_in_order':released,'ownership':ownership,'historical_release_audit':pin(select_earliest.AUDIT),
        'original_runtime_registry':pin(select_earliest.NODES),'computation_started':False,'formal_write':False})
    OWNER.mkdir()
    adapter = HERE/'next_entry.py'
    a = checked(read(MONTHLY/'wave19/NEXT_SCOPE.json')['sources']['entry'])
    with adapter.open('xb') as x:
        x.write(a.read_bytes())
    need(pin(adapter)['sha256']==pin(a)['sha256'],'MONTHLY_ADAPTER_COPY_CHANGED')
    yr = seal(OWNER/'YEAR_READSET.json',exact)
    path = OWNER/'runs'/MONTH
    task = node['task'] | {'cwd':str(OWNER),'outputs':[str(path)]}
    for label,phase in (('command','compute'),('check_command','check')):
        task[label] = task[label][:3]+[str(adapter),str(OWNER),phase,MONTH]
    from contracts import digest
    binding = node['isolated_binding'] | {'task':task,'adapter':pin(adapter),'year_readset':yr}
    full = node | {'task':task,'isolated_binding':binding,'identity':digest(binding)}
    node_ref = seal(OWNER/f'{MONTH}.native_plan.json',full)
    wave23 = read(MONTHLY/'wave23/RELEASE.json')
    old_contract = read(checked(wave23['files']['contract']))
    install = old_contract['installed']
    for ref in (install['entry'],install['manifest'],install['scheduler']):
        checked(ref)
    empty = preview(install,node_ref,yr,task)
    need((pin(EVENTS),pin(PROGRESS))==(live['events'],live['progress']), 'FORMAL_CHANGED_DURING_EXACT_BINDING')
    staged = {'status':'EXACT_MONTHLY_CONTROL_AND_INSTALLED_NATIVE_PLAN_PASSED','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
         'month':{'scope':MONTH,'owner':str(OWNER),'state':str(OWNER/'native_state'),'output':str(path),
                  'private_lock':ownership['legacy_bucket_lease'],'identity':full['identity'],'keys':29951,'samples':1464,
                  'node':node_ref,'year_readset':yr,'inventory':inv,'source':ownership_ref},
         'year_counts':{'parts':len(exact['expected_parts']),'frames':len(exact['prepared_frames']),
                        'prepared_files':len(exact['prepared_payloads']),'B_files':len(exact['B_payloads']),
                        'public_references':len(exact['public_references'])},'formal':live['axis'],'formal_events':live['events'],
         'resource':{k:full[k] for k in ('work_resource','check_resource')},'timeout_seconds':task['timeout_seconds'],
         'installed':install,'receipt_code':old_contract['receipt_code'],'native_empty_plan':empty,'share_lock':str(REAL_LOCK),
         'input_bodies_hashed_in_this_step':False,'shared_lock_opened':False,'production_started':False,'formal_write':False}
    print(json.dumps(seal(HERE/'MONTH_CONTROL.json',staged),ensure_ascii=False))


if __name__=='__main__':
    main()
