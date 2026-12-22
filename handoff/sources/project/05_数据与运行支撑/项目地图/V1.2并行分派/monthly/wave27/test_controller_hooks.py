"""Replay the two real inert plans and exercise rebinding under a private lock."""
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
from controller_hooks import hooks
from prepare import HERE, MONTH, PY, REAL_LOCK, checked, guard, need, pin, read, seal
from pair_parent import now


def child(folder, role, fd, failing):
    fd = int(fd)
    root = Path(folder)
    need(root.parent.parent==HERE/'synthetic' and root.resolve()==root,'FIXTURE_ROOT_ONLY')
    s = os.fstat(fd)
    lock = root/'local.lock'
    t = lock.stat()
    need((s.st_dev,s.st_ino)==(t.st_dev,t.st_ino) and lock!=REAL_LOCK,'FIXTURE_INHERITED_FD_MISMATCH')
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if role=='daily' and failing=='yes':
        return 19
    seal(root/f'{role}.fd.json',{'fd':fd,'device':s.st_dev,'inode':s.st_ino,'pid':os.getpid(),'at':now()})
    time.sleep(.65 if role=='daily' else .2)
    return 0


def plans(root, month, peer):
    roles = {'month':read(checked(month['native_empty_plan'])),'daily':peer['original_plan']['installed_exit']}
    outcome = {}
    for role,record in roles.items():
        argv = record['argv']
        want = read(checked(record['stdout']))
        need(argv[-1]=='plan' and want['dry_run'],'CONTROL_REPLAY_MUST_BE_INERT')
        cp = subprocess.run(argv,cwd=record.get('cwd'),capture_output=True,timeout=30)
        need(cp.returncode==0 and json.loads(cp.stdout)==want,'NATIVE_PLAN_REPLAY_DRIFT '+role)
        log = root/f'{role}.plan.stdout'
        log.write_bytes(cp.stdout)
        outcome[role] = {'argv':argv,'exit':cp.returncode,'stdout':pin(log),'task':want['tasks'][0]}
    return outcome


def unit(engine, root, fixture):
    root.mkdir()
    lock = root/'local.lock'
    lock.touch()
    scope = 'fixture.'+fixture
    journal = root/'journal'
    journal.mkdir()
    def launch(role,fd):
        return [str(PY),'-I','-B',__file__,'child',str(root),role,str(fd),'yes' if fixture=='prep_failure' else 'no'],time.monotonic()+4
    def gate(pid):
        f = root/'daily.fd.json'
        if f.exists():
            r = read(f)
            need(r['pid']==pid,'PRIVATE_DAY_PLAN_PID')
            return {'identity':scope,'state':pin(f)}
        return None
    def collect(role, settled, plan):
        f = root/f'{role}.fd.json'
        r = read(f)
        need(r['pid']==settled['pid'] and plan['identity']==scope,'PRIVATE_BRANCH_PID')
        return {'file':pin(f),'fd':r['fd'],'device':r['device'],'inode':r['inode']}
    code = engine.joined(journal,lock,lambda pid:(pid,'fixture'),[],lambda fd,_:launch('daily',fd),gate,
                         lambda fd,*_:launch('month',fd),collect,time.monotonic()+6,synthetic=True)
    result = read(journal/'RESULT.json')
    with lock.open('rb') as probe:
        fcntl.flock(probe,fcntl.LOCK_EX|fcntl.LOCK_NB)
    need(result['shared_fd_closed'] and result['drain']['all_other_openers_gone'],'PRIVATE_LOCK_NOT_CLOSED')
    if fixture=='ok':
        m,d = [result['business'][r] for r in ('month','daily')]
        need(code==0 and all(m[k]==d[k] for k in ('fd','device','inode'))
             and read(root/'month.fd.json')['at']<=result['waits']['daily']['at'],'NO_SHARED_FD_OR_OVERLAP')
    else:
        need(code==1 and result['waits']['daily']['native_exit']==19
             and not (journal/'month.launch.json').exists(),'DAILY_PREP_FAILURE_LAUNCHED_MONTH')
    return {'exit':code,'result':pin(journal/'RESULT.json'),'private_probe_after_close':True}


def main():
    label, = sys.argv[1:]
    sys.addaudithook(guard({},[]))
    root = (HERE/'synthetic'/label).resolve()
    need(root.parent==HERE/'synthetic','TEST_OUTPUT_OUTSIDE_WAVE')
    root.mkdir(parents=True)
    interface = read(HERE/'PAIR_INTERFACE.json')
    linked = read(HERE/'PEER_PREFLIGHT_LINK.json')
    peer = read(checked(linked['read_only_daily_preflight']))
    m = read(checked(interface['month_control']))
    shadow = {'pair':linked['pair'],'daily':peer['pair_interface']['daily'],'month':m['month'],'installed':interface['installed'],
              'original_parent_source':interface['original_parent_source']}
    engine = hooks(interface,shadow)
    proof = {'status':'PASS','inert_plans':plans(root,m,peer),
             'private_processes':{k:unit(engine,root/k,k) for k in ('ok','prep_failure')},
             'global_lock_opened':False,'formal_write':False,'real_started':False}
    print(json.dumps(seal(root/'CONTROLLER_HOOKS_RESULT.json',proof),ensure_ascii=False))


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='child':
        sys.exit(child(*sys.argv[2:]))
    main()
