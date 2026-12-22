"""Bind MONTH61 43/2014 and run both exact control plans without executing workers."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
LANES = MONTHLY.parent
MO, DAY = 'month61.43.2014','other39-daily6.54.2023'
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import PY, REAL_LOCK, checked, load, need, pin, read, seal
sys.path.insert(0,str(MONTHLY/'wave2'))
from resume_monthly import EVENTS, PROGRESS, historical_paths, prepare, reconcile

DAILY = LANES/'daily6/wave11'
DAILY_LAUNCH = LANES/'daily6/wave12/PAIR_DAILY_BINDING.json'
TECH = LANES/'technical/wave9'
OWNER = HERE/MO
CONTROL = HERE/'PAIR_CONTROL.json'
MONTH_FORMAL = MONTHLY/'moderator_33_2014/FORMAL_ACCEPTANCE.json'
DAY_FORMAL = LANES/'daily6/moderator_53_acceptance/FORMAL_ACCEPTANCE.json'


def safe_io(event,args):
    if event!='open' or isinstance(args[0],int):
        return
    p = Path(os.fsdecode(args[0])).resolve()
    need(p!=REAL_LOCK,'PRODUCTION_LEASE_OPEN_FORBIDDEN')
    if args[2] & (os.O_RDWR|os.O_WRONLY|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
        need(p.is_relative_to(HERE) or p==Path('/dev/null'),'OUTSIDE_PREFLIGHT_OWNER')
    # The original preflight compiler reads controls, never market bodies.
    if p.suffix in {'.parquet','.zip','.gz','.arrow','.sqlite3','.db','.zst','.npz'}:
        need(p.name=='eligibility_axes.npz' and 'A_正式月度61网格与列式原型_v66' in str(p),'PAYLOAD_OUTSIDE_EXACT_CONTROL')


def paired_formal(daily_source, month_inventory):
    before = pin(EVENTS),pin(PROGRESS)
    events = [json.loads(s) for s in EVENTS.read_bytes().splitlines()]
    for p, prior, key, total in ((MONTH_FORMAL,'month61.33.2014','formal_keys',31720),
                                 (DAY_FORMAL,'other39-daily6.53.2023','keys',74466)):
        doc = read(p)
        e, = [r for r in events if r.get('slots')==[prior] and r==doc['event']]
        need(doc['repeat_added']==0 and (e['evidence'][key] if key=='formal_keys' else e[key])==total,
             'FORMAL_PREDECESSOR_EXACT_RECORD '+prior)
    _, monthly = reconcile(MO,read(checked(month_inventory)))
    need('month61.33.2014' in monthly['accepted_scopes'] and monthly['events']==before[0], 'MONTH_FORMAL_SEQUENCE')
    axis = read(PROGRESS)['OTHER39_daily6_formal_axis_current']
    _, daily = daily_source.formal_position()
    queue = daily_source.H.QUEUE/'QUEUE.json'
    need(daily['axis']==axis and daily['formal_53']==read(DAY_FORMAL)['event']
         and daily['current_earliest']==daily['next_after_53']==DAY,
         'DAILY_EXACT_54_QUEUE')
    need((pin(EVENTS),pin(PROGRESS))==before,'FORMAL_CHANGED_DURING_PREFLIGHT')
    return {'ledger':before[0],'progress':before[1],'month':monthly['axis'],'daily':axis,
            'prior_month':pin(MONTH_FORMAL),'prior_day':pin(DAY_FORMAL),
            'daily_queue':pin(queue)}


def phase(argv,label):
    log = HERE/f'{label}.stdout'
    err = HERE/f'{label}.stderr'
    with log.open('xb') as a,err.open('xb') as b:
        p = subprocess.Popen(argv,stdout=a,stderr=b)
        code = p.wait(timeout=30)
    body = read(log)
    note = seal(HERE/f'{label}.exit.json',{'argv':argv,'pid':p.pid,'exit_code':code,'source':'OWN_SUBPROCESS_WAIT',
                                           'stdout':pin(log),'stderr':pin(err)})
    need(code==0 and body['dry_run'],'NATIVE_EMPTY_PLAN_FAILED '+label)
    return body,note


def same(path,body):
    if path.is_file():
        need(read(path)==body,'EXISTING_PREVIEW_CONTROL_CHANGED '+str(path))
        return pin(path)
    return seal(path,body)


def main():
    sys.addaudithook(safe_io)
    d = load('_original_daily54_control_source',DAILY/'accept53_preview54.py')
    month_prior = pin(MONTHLY/'wave21/PREFLIGHT_43_2014.json')
    m = read(month_prior['path'])
    dry_prior = pin(DAILY/'ACCEPTANCE_AND_NEXT_PREFLIGHT.json')
    day_prior = read(dry_prior['path'])['next_preflight']
    staged = read(MONTHLY/'wave20/PAIR_CONTRACT.json')
    installed = staged['installed']
    for name in ('entry','manifest','scheduler'):
        checked(installed[name])
    day_binding = read(DAILY_LAUNCH)
    real_day = day_binding['daily']
    exact_day = read(checked(real_day['staging']))
    checked(real_day['launcher'])
    need(day_binding['candidate_precheck_passed'] and not day_binding['controller_slot_supplied']
         and real_day['scope']==DAY and (real_day['keys'],real_day['samples'])==(66312,72)
         and real_day['owner']==str(d.BOARD) and exact_day['installed']==day_binding['installed']==installed
         and day_binding['lock']==str(REAL_LOCK),'DAILY54_ORIGINAL_LAUNCH_PACKAGE_BINDING')
    need(m['scope']==MO and day_prior['task']==d.NEXT==DAY and (day_prior['keys'],day_prior['samples'])==(66312,72)
         and str(d.BOARD)==day_prior['candidate_board'] and not d.BOARD.exists() and not d.S.owned_native(DAY).exists()
         and not any(p.exists() for p in historical_paths(MO)) and not any((OWNER/n).exists() for n in ('native_state','runs')),
         'PAIR_NEW_OWNERS_ONLY')
    inventory = read(MONTHLY/'wave19/NEXT_SCOPE.json')['sources']['inventory']
    formal = paired_formal(d,inventory)
    node,row,_ = prepare(OWNER,MO,m['historical_ownership'],persist=False)
    need((row['keys'],row['source_expectation_keys'])==(23851,1464), 'MONTH43_FROZEN_PLAN_COUNTS')
    native = m['exact_readset_metadata']
    for ref in native['prepared_payloads']+native['B_payloads']+native['public_references']:
        p = Path(ref['path'])
        need(p.resolve()==p and p.is_file() and p.stat().st_size==ref['bytes'],'MONTH43_EXACT_READSET_LENGTH')
    OWNER.mkdir(exist_ok=True)
    adapter = HERE/'next_entry.py'
    original_adapter = checked(read(MONTHLY/'wave19/NEXT_SCOPE.json')['sources']['entry'])
    if not adapter.exists():
        with adapter.open('xb') as stream:
            stream.write(original_adapter.read_bytes())
    need(pin(adapter)['sha256']==pin(original_adapter)['sha256'],'BOUND_ENTRY_DRIFT')
    out = OWNER/'runs'/MO
    task = node['task']|{'cwd':str(OWNER),'outputs':[str(out)]}
    for label, phase_name in (('command','compute'),('check_command','check')):
        task[label] = task[label][:3]+[str(adapter),str(OWNER),phase_name,MO]
    binding = node['isolated_binding']|{'adapter':pin(adapter),'year_readset':same(OWNER/'YEAR_READSET.json',native),'task':task}
    sys.path.insert(0,str(Path(installed['scheduler']['path']).parent))
    from contracts import digest
    identity = digest(binding)
    branch = same(OWNER/f'{MO}.native_plan.json',node|{'identity':identity,'task':task,'isolated_binding':binding})
    template = MONTHLY/'wave16/inert_monthly_plan'
    config,policy = read(template/'config.json'),read(template/'policy.json')
    config['scope'] = {'scope_id':MO,'control_only':True}
    deny = OWNER/'deny_control_child.py'
    if not deny.exists():
        with deny.open('x') as stream:
            stream.write('raise SystemExit(78)\n')
    need(deny.read_text()=='raise SystemExit(78)\n','INERT_CHILD_CHANGED')
    dry_task = task|{'inputs':[*task['inputs'],branch,binding['year_readset']],
                    'command':[str(PY),'-B','-u',str(deny),'compute',str(out)],
                    'check_command':[str(PY),'-B','-u',str(deny),'check',str(out)]}
    config['tasks'] = [dry_task]
    policy.update(state_dir=str(OWNER/'native_state'),output_roots=[str(OWNER/'runs')])
    for entry in policy['entries']:
        cmd = dry_task['command' if entry['role']=='compute' else 'check_command']
        entry.update(cwd=task['cwd'],argv_prefix=cmd[:4],pins=[pin(PY,executable=True),pin(deny)],tail_regex=[re.escape(x) for x in cmd[4:]])
    mc,mp = same(OWNER/'config.inert-plan.json',config),same(OWNER/'policy.inert-plan.json',policy)
    start = [str(PY),'-B','-u',installed['scheduler']['path']]
    monthly,month_exit = phase(start+['--config',mc['path'],'--policy',mp['path'],'plan'],'month-inert-owner-plan')
    need(monthly['tasks'][0]['id']==MO and monthly['tasks'][0]['resume_policy']=='checkpoint','MONTH_EXACT_OWNER_NATIVE_PLAN')

    source_plan = day_prior['native_plan']
    day_config = read(checked(source_plan['config']))
    original_control = d.H.preflight_control
    fresh_compiler = FunctionType(original_control.__code__,original_control.__globals__|{
        'HERE':HERE,'TASK':DAY,'FROZEN':d.FROZEN,'BOARD_OWNER':d.BOARD,
        'write':lambda p,b:seal(p,b)},original_control.__name__,original_control.__defaults__,original_control.__closure__)
    # The compiler's source expression resolves its sibling wave3 relative to HERE.parent.
    # Supply a pinned loader for that one original runner while retaining out-of-tree ordinary imports.
    original_loader = d.S.load
    module_config = type('Loader',(),{'load':staticmethod(lambda name,_:original_loader(name,LANES/'daily6/wave3/run50.py')),
                                     'read':staticmethod(d.S.read),'pin':staticmethod(d.S.pin)})
    fresh_compiler.__globals__['S'] = module_config
    frozen = {'keys':66312,'frozen_references':day_config['tasks'][0]['inputs']}
    day_owner = HERE/'daily54-control-owner'
    day = fresh_compiler(day_owner,frozen,isolated=True)
    daily,day_exit = phase(start+['--config',day['config']['path'],'--policy',day['exact_policy']['path'],'plan'],'daily-installed-new-owner-plan')
    need(daily['tasks']==day['dry_runs']['exact_registry']['body']['tasks'] and not d.BOARD.exists() and
         not any((root/name).exists() for root,names in ((OWNER,('native_state','runs')),(day_owner,('state','outputs'))) for name in names),
         'NATIVE_EMPTY_PLAN_CHANGED_OWNER_OR_IDENTITY')
    contract = {'status':'ISOLATED_REAL_SCOPE_PLANS_PASSED','pair':[DAY,MO],'real_shared_lock_path':str(REAL_LOCK),
                'formal':formal,'resource_group':{'rss':3*(1<<30),'threads':4,'output_bytes':128<<20,'disk_reserve':8<<30},
                'month':{'scope':MO,'owner':str(OWNER),'state':str(OWNER/'native_state'),'output':str(out),
                         'private_lock':m['historical_ownership']['legacy_bucket_lease'],'identity':identity,'node':branch,
                         'year_readset':binding['year_readset'],'inventory':inventory,'keys':23851,'samples':1464,
                         'source':month_prior,'native_plan':month_exit,'plan_only_config':mc,'plan_only_policy':mp},
                'daily':real_day|{'frames':1476,'formal_binding_source':pin(DAILY_LAUNCH),'native_result':day_binding['native_result'],
                         'source':dry_prior,'frozen_refs':frozen['frozen_references'],'original_isolated_control':day,
                         'installed_native_plan':day_exit},
                'installed':installed,'receipt_code':staged['receipt_code'],'shared_lock_opened':False,
                'production_started':False,'formal_effects':False}
    print(json.dumps(seal(CONTROL,contract),ensure_ascii=False))


if __name__=='__main__':
    main()
