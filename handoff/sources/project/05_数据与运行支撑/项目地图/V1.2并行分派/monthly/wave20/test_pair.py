"""Check precise dry plans and exercise the joint controller through real processes."""
import fcntl
import json
from datetime import datetime
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from bind_pair import DAY, MONTH, MONTHLY, PY, checked, need, pin, read, seal
import coordinator as pair


CASES = ('success','month_failure','daily_failure','prep_failure','prep_timeout','prep_torn','month_timeout','daily_timeout')


def run(argv, expected, contains=None):
    p = subprocess.run(argv,capture_output=True,text=True,timeout=30)
    need(p.returncode==expected and (contains is None or contains in (p.stderr+p.stdout)),
         f'REGRESSION_FAILED {p.returncode} {p.stderr} {p.stdout}')
    return {'argv':argv,'exit':p.returncode,'stdout':p.stdout,'stderr':p.stderr}


def dump(path, value):
    path.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')


def setup(root, case, old, kit, earlier, release):
    flavor = {'prep_failure':'prepare_failure','prep_timeout':'prepare_timeout','prep_torn':'success'}.get(case,case)
    original_lock = old.fixture(root,flavor,release['sha256'],kit,earlier)
    lock = root/'synthetic-production.lock'
    original_lock.rename(lock)
    for role in ('month','daily'):
        location = root/role
        args = read(location/'input.json')
        args['fds']['production'] = str(lock)
        dump(location/'input.json',args)
        config = read(location/'config.json')
        config['tasks'][0]['inputs'] = [pin(location/'input.json')]
        dump(location/'config.json',config)
        if (case=='month_failure' and role=='daily') or (case=='daily_failure' and role=='month'):
            adapter = location/'synthetic_adapter.py'
            code = adapter.read_text()
            need(code.count('time.sleep(.25)')==1,'TEST_SIBLING_DELAY_SOURCE')
            adapter.write_text(code.replace('time.sleep(.25)','time.sleep(.85)'))
            policy = read(location/'policy.json')
            for entry in policy['entries']:
                entry['pins'] = [pin(adapter) if ref['path']==str(adapter) else ref for ref in entry['pins']]
            dump(location/'policy.json',policy)
    f = seal(root/'PAIR_FIXTURE.json',{'release':release,'case':case,'type':'WAVE20_TEST',
            'daily_timeout':1.3 if case=='prep_timeout' else (3.2 if case=='daily_timeout' else 21),
            'month_timeout':1.7 if case=='month_timeout' else 14})
    return lock, f


def invoke(root, case, old, release, lock, spec):
    args = [str(PY),'-I','-B',str(HERE/'coordinator.py'),'synthetic','--release-sha256',release['sha256'],'--fixture',spec['path']]
    out, err = root/'process.stdout',root/'process.stderr'
    overlap = None
    duplicate = None
    with out.open('xb') as o, err.open('xb') as e:
        p = subprocess.Popen(args,stdout=o,stderr=e,stdin=subprocess.DEVNULL)
        try:
            if not case.startswith('prep_'):
                overlap = old.check_held(root,p,lock)
                gate = read(root/'journal/DAILY_PREPARED.json')
                day_launch, month_launch = (read(root/f'journal/{r}.launch.json') for r in ('daily','month'))
                final_exit = checked(gate['native_preparation']['installed_final_plan']['exit'])
                need(gate['parent_pid']==day_launch['pid'] and datetime.fromisoformat(month_launch['at']).timestamp()>=final_exit.stat().st_mtime
                     and day_launch['inherited_fd']==month_launch['inherited_fd'], 'GATE_OR_FD_NOT_SHARED')
                if case=='success':
                    marker = read(root/'daily/native/PARTIAL_FINAL_VISIBLE.json')
                    need(datetime.fromisoformat(month_launch['at']).timestamp()-datetime.fromisoformat(marker['at']).timestamp()>=.30,
                         'MONTH_USED_PARTIAL_FINAL_PLAN')
                    duplicate = run(args,73,'DUPLICATE_RUN_REFUSED')
                for lane in ('daily','month'):
                    (root/lane/'FIXTURE_RELEASE').touch()
            code = p.wait(timeout=25)
        finally:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
    path = root/'journal/RESULT.json'
    result = read(path)
    need(old.guarded_probe(lock,False)=='ACQUIRED' and result['shared_fd_closed']
         and result['drain']['all_other_openers_gone'] and not result['explicit_unlock'],'SYNTHETIC_FLOCK_NOT_RELEASED')
    expected = {'daily','month'} if case=='success' else (set() if case.startswith('prep_') else
                ({'daily'} if case.startswith('month') else {'month'}))
    need(code==(0 if case=='success' else 1) and set(result['business'])==expected
         and all(r['source']=='OWN_SUBPROCESS_WAIT' for r in result['waits'].values()),'SYNTHETIC_WAITS_OR_BUSINESS_CHANGED')
    if case.startswith('prep_'):
        need(set(result['waits'])=={'daily'} and result['daily_plan'] is None
             and not (root/'journal/month.launch.json').exists(),'FAILED_PREP_LAUNCHED_MONTH')
    before = pin(path)
    repeat = run(args,73,'DUPLICATE_RUN_REFUSED')
    need(pin(path)==before,'REPEAT_CHANGED_SETTLED_RESULT')
    return {'argv':args,'exit':code,'journal':before,'stdout':pin(out),'stderr':pin(err),'overlap':overlap,
            'live_duplicate':duplicate,'settled_duplicate':repeat}


def dry_plans(root,c):
    wave19 = pair.load('_w19_native_inert_regression',MONTHLY/'wave19/test_candidate.py')
    month = c['month']
    bound = seal(root/'MONTH_INERT_BINDING.json',{'scope':MONTH,'node':month['node'],'year_readset':month['year_readset']})
    monthly = wave19.next_preview(root/'month_inert',{'next_monthly_control':bound,'installed':c['installed']})
    original = read(checked(c['daily']['native_control']))
    code = run(original['argv'],0)
    task, = json.loads(code['stdout'])['tasks']
    need(task['id']==DAY and task==original['native_plan']['tasks'][0]
         and json.loads(code['stdout'])['dry_run'] and not Path(c['daily']['owner']).exists(),'DAILY_ORIGINAL_EMPTY_PLAN_DRIFT')
    return {'month_inert':monthly,'day_original_empty_plan':code,'production_spawned':False}


def main():
    label, = sys.argv[1:]
    need(re.fullmatch('[a-z0-9_]+',label),'TEST_FOLDER_LABEL')
    root = HERE/'synthetic'/label
    root.mkdir(parents=True)
    release,c = pair.load_release(pin(pair.MANIFEST)['sha256'])
    old = pair.load('_w17_rehearsal',MONTHLY/'wave17/rehearse.py')
    kit = pair.load('_w13_fixture',MONTHLY/'wave13/acceptance.py')
    earlier = read(MONTHLY/'wave13/RELEASE.json')
    cli = [str(PY),'-I','-B',str(HERE/'coordinator.py')]
    audit = run(cli+['audit','--release-sha256',release['sha256']],0)
    denied = run(cli+['audit','--release-sha256','0'*64],75,'PAIR_VERSION_PIN')
    plans = dry_plans(root,c)
    results = {}
    for case in CASES:
        path = root/case
        lock,spec = setup(path,case,old,kit,earlier,release)
        results[case] = invoke(path,case,old,release,lock,spec)
        print(case,results[case]['exit'],flush=True)
    root_busy = root/'external_busy'
    lock,spec = setup(root_busy,'success',old,kit,earlier,release)
    with lock.open('rb') as held:
        fcntl.flock(held,fcntl.LOCK_EX)
        busy = run(cli+['synthetic','--release-sha256',release['sha256'],'--fixture',spec['path']],1,'REFUSED_BEFORE_PAIR')
        need(not (root_busy/'journal/daily.launch.json').exists(),'BUSY_LEASE_LAUNCHED_WRITER')
    print(json.dumps(seal(root/'ACCEPTANCE.json',{'status':'PASS','release':release,'audit':audit,
          'pins_negative':denied,'plans':plans,'synthetic':results,'external_busy':busy,'real_started':False,
          'global_lock_opened':False,'ledger_written':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
