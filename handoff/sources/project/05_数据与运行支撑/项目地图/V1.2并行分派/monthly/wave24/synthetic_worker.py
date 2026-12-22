"""Use actual installed scheduler children with isolated data and flock."""
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
import coordinator as runner
from pair_binding import HERE, PY, REAL_LOCK, checked, need, pin, read, seal
from pair_parent import now, runtime


def fixture(path):
    need(path is not None and path.is_absolute() and path.resolve()==path and path.name=='PAIR_FIXTURE.json'
         and path.is_relative_to(HERE/'synthetic'),'ISOLATED_FIXTURE_REQUIRED')
    root = path.parent
    lock = root/'synthetic-production.lock'
    need(lock.resolve()==lock and lock!=REAL_LOCK and lock.stat().st_nlink==1,'DISTINCT_SYNTHETIC_LOCK')
    return root,lock,read(path)


def synthetic(path, rel, c, identify, stop):
    root,lock,spec = fixture(path)
    need(spec['release']==rel and spec['type']=='WAVE24_TEST','TEST_RELEASE_BINDING')
    journal = root/'journal'
    try:
        journal.mkdir()
    except FileExistsError:
        print('DUPLICATE_RUN_REFUSED',file=sys.stderr)
        return 73
    daily = read(root/'daily/config.json')['tasks'][0]['id']
    shadow = c | {'daily':{'owner':str(root/'daily'),'scope':daily}}
    limit = time.monotonic()+30

    def launch(role,fd,seconds):
        return [str(PY),'-I','-B',str(Path(__file__).resolve()),role,str(path),str(fd)],time.monotonic()+seconds

    def collect(role, settled, plan):
        owner = root/role
        task = read(owner/'config.json')['tasks'][0]['id']
        state = owner/'state/attempts'/task
        records = {phase:pin(state/f'{phase}-001/exit.json') for phase in ('compute','check')}
        need(all((r['native_exit'],r['supervisor_exit'])==(0,0) for r in (read(p['path']) for p in records.values())),
             'SYNTHETIC_REAL_NATIVE_EXIT')
        receipt = pin(state/'check-001/receipt.json')
        b = read(receipt['path'])
        need(b['status']=='passed' and b['complete'] and b['task_id']==task and
             (role!='daily' or b['task_identity']==plan['identity']),'SYNTHETIC_BOUND_B')
        return {'receipt':receipt,'phases':records}

    return runner.joined(journal,lock,identify,stop,lambda fd,_:launch('daily',fd,spec['daily_timeout']),
                         lambda pid:runner.final_daily_plan(shadow,pid),
                         lambda fd,*_:launch('month',fd,spec['month_timeout']),collect,limit,synthetic=True)


def native_plan(owner, scheduler, spec):
    native = owner/'native'
    native.mkdir()
    argv = [str(PY),'-B','-u',scheduler,'--config',str(owner/'config.json'),'--policy',str(owner/'policy.json'),'plan']
    for stage in ('control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan'):
        if stage=='projection' and spec['case']=='prep_failure':
            return 19
        if stage=='projection' and spec['case']=='prep_timeout':
            time.sleep(20)
        line = argv if stage in ('control_plan','production_plan','installed_final_plan') else [str(PY),'-I','-B','-c','print("fixture")']
        with (native/f'{stage}.log').open('xb') as log:
            p = subprocess.Popen(line,stdout=log,stderr=log)
            begin = seal(native/f'{stage}.launch.json',{'argv':line,'parent_pid':os.getpid(),'pid':p.pid,'at':now()})
            code = p.wait(timeout=10)
        terminal = native/f'{stage}.exit.json'
        exit_record = {'pid':p.pid,'native_wait':True,'native_exit':code,'reason':None,'launch':begin,
                       'log':pin(native/f'{stage}.log')}
        if stage=='installed_final_plan' and spec['case'] in ('success','prep_torn'):
            with terminal.open('x') as file:
                file.write('{')
                file.flush()
                seal(native/'PARTIAL_FINAL_VISIBLE.json',{'pid':os.getpid(),'at':now()})
                time.sleep(.35)
                if spec['case']=='prep_torn':
                    return 17
                file.write(json.dumps(exit_record)[1:])
        else:
            seal(terminal,exit_record)
        if code:
            return code
    return 0


def main():
    role,path,raw = sys.argv[1:]
    root,lock,spec = fixture(Path(path))
    rel,c = runner.load_release(spec['release']['sha256'])
    need(rel==spec['release'] and role in {'daily','month'},'SYNTHETIC_CHILD_SCOPE')
    native,_,_ = runtime(c['installed'])
    from pipeline import inherited_production_lease
    owner = root/role
    fd = inherited_production_lease(int(raw),lock,owner/'state')
    scheduler = c['installed']['scheduler']['path']
    config, policy = owner/'config.json', owner/'policy.json'
    if role=='daily':
        result = native_plan(owner,scheduler,spec)
        if result:
            return result
        args = [str(PY),'-B','-u',scheduler,'--config',str(config),'--policy',str(policy),'run',
                '--production-lease-fd',str(fd),'--production-lease-path',str(lock)]
        os.set_inheritable(fd,True)
        os.execv(str(PY),args)
    state,_,nodes,_ = native.load_plan(config,policy,verify_inputs=True)
    node, = nodes.values()
    state.mkdir()
    native.ID,native.HERE,native.ATTEMPT = node['task']['id'],owner/'standalone-control',1
    native.HERE.mkdir()
    for sig in (signal.SIGTERM,signal.SIGINT,signal.SIGHUP):
        signal.signal(sig,native.stop)
    with (state/'scheduler.lock').open('xb') as private:
        fcntl.flock(private,fcntl.LOCK_EX)
        options = {'production_lease_fd':fd,'production_lease_path':lock}
        native.phase(state,node,'compute',private.fileno(),**options)
        receipt = native.phase(state,node,'check',private.fileno(),**options)
        native.checked_receipt(receipt,node)
    return 0


if __name__=='__main__':
    sys.exit(main())
