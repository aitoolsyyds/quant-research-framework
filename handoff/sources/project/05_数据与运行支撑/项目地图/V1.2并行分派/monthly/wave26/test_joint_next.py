"""Isolated exercises of the new fiscal/Cross queue and the same-FD parent."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import FISCAL_SCOPE, HERE, ISSUER, MONTH, PRIOR, PY, REAL_LOCK, need, pin, read, seal
from controller_hooks import hooks
from coordinator import capacities, daily_entry
import queue_next as queue

FIX_CROSS = 'cross26.fixture'


def stamp(n):
    return (datetime(2020,1,1,tzinfo=timezone.utc)+timedelta(seconds=n)).isoformat()


def obj(root, name, body):
    p = root/name
    p.parent.mkdir(parents=True,exist_ok=True)
    return seal(p,body)


def native_close(root, job, pid, moment, lock):
    parent = obj(root,job/'WAIT.json',{'pid':pid,'source':'ACTUAL_PARENT_WAIT','native_exit':0,'at':stamp(moment)})
    closed = obj(root,job/'RELEASE.json',{'native_wait':parent,'lock':lock,'same_inode_reacquired_and_closed':True,
                                       'at':stamp(moment+1)})
    return {'parent_wait':parent,'lock_release':closed}


def entry(root, scope, pid, ident, record):
    d = {'scope':scope,'issuer_chat':ISSUER,'disposition':'NATIVE_COMPLETE_AND_RELEASED'}|record
    return {'scope':scope,'pid':pid,'identity':ident,'verified_terminal_and_release':obj(root,'signed.json',d)}


def fixtures(root):
    lockpath = root/'queue.fixture.lock'
    lockpath.touch()
    st = lockpath.stat()
    lock = {'path':str(lockpath),'device':st.st_dev,'inode':st.st_ino}
    last = root/'prior'
    take = obj(last,'take.json',{'pid':1010,'lock':lock['path'],'device':lock['device'],'inode':lock['inode']})
    old = obj(last,'result.json',{'status':'PASS_PAIR','acquisition':take,'shared_fd_closed':True,
                                  'drain':{'at':stamp(1),'other_openers':[],'all_other_openers_gone':True}})
    terminals = {k:[obj(last,k+'.json',{'native_exit':0})] for k in ('compute','check')}
    p = {'completion_evidence':old,'native_terminals':terminals}
    previous = obj(last,'evidence.json',{'pid':1010,'identity':[1010,'prev']}|p)
    old_entry = entry(last,PRIOR,1010,[1010,'prev'],p)

    f = root/'fiscal'
    command = obj(f,'run_pair.py.json',{})
    stg = obj(f,'STAGING.json',{'scope':FISCAL_SCOPE,'implementation':command,'shared_lock':lock})
    order = obj(f,'CONTROLLER_ORDER.json',{})
    pre = obj(f,'run-001/admission.json',{'at':stamp(3),'staged':stg,'code':command,
                      'lock_device':lock['device'],'lock_inode':lock['inode'],'predecessors':{'controller_order_receipt':order}})
    job = Path('moderator_native_launch')
    launch = obj(f,job/'LAUNCH.json',{'pid':1020,'scope':FISCAL_SCOPE,'status':'ACTUAL_FISCAL_NATIVE_LAUNCH',
                                      'argv':['py','-B','-u',command['path'],'run',stg['sha256'],order['path']],
                                      'order':order,'at':stamp(2)})
    live = obj(f,'live.json',{'pid':1020,'scope':FISCAL_SCOPE,'identity':[1020,'fisc'],
                  'status':'OBSERVED_ORIGINAL_FISCAL_PARENT_ON_SHARED_INODE','launch':launch,'observed_openers':[1020]})
    phases = {}
    for i,role in enumerate(('compute','check')):
        child = 1021+i
        proof = obj(f,f'run-001/{role}.identity.json',{'pid':child,'ppid':1020,'staged_sha256':stg['sha256'],
                         'inherited_lock_device':lock['device'],'inherited_lock_inode':lock['inode']})
        go = obj(f,f'run-001/{role}.launch.json',{'pid':child,'argv':['py','-B','-u',command['path'],'child',role],
                                               'at':stamp(4+i*2)})
        wait = obj(f,f'run-001/{role}.exit.json',{'pid':child,'exit_code':0,'source':'OWN_SUBPROCESS_WAIT',
                                                'launched':go,'at':stamp(5+i*2)})
        phases[role] = {'wait':wait,'identity':proof,'launch':go,'pid':child,'ppid':1020,'exit_code':0}
    ver = obj(f,'VERIFICATION.json',{'status':'PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK','scope':FISCAL_SCOPE,
        'staged':stg,'shared_lock':lock,'native':phases,'verification_published_under_shared_flock':True,
        'keys':770796,'prespecified_samples':5832,'prespecified_differences':0,'at':stamp(8)})
    fiscal = entry(f,FISCAL_SCOPE,1020,[1020,'fisc'],native_close(f,job,1020,9,lock)|{
        'completion_evidence':ver,'admission':pre,'native_terminals':{k:[v['wait']] for k,v in phases.items()}})

    cr = root/'cross'
    cp = obj(cr,'preflight.json',{'first':{'task':FIX_CROSS}})
    wave = cr/'wave1'
    cj = Path('outer')
    slot = obj(wave,'original_slot.json',{})
    c_launch = obj(wave,cj/'LAUNCH.json',{'pid':1030,'slot':slot,'at':stamp(11)})
    c_take = obj(wave,'LOCK_ACQUIRED.json',{'task':FIX_CROSS,'pid':1030,'identity':[1030,'cross'],'slot':slot,
                                         'at':stamp(12),'device':lock['device'],'inode':lock['inode']})
    c_leave = obj(wave,'LEAVING_LOCK.json',{'pid':1030,'acquisition':c_take,'at':stamp(14),
                                         'device':lock['device'],'inode':lock['inode']})
    c_native = {k:[obj(wave,f'native/{FIX_CROSS}/{k}.exit.json',
                       {'source':'OWN_SUBPROCESS_WAIT','native_exit':0,'reason':None,'pid':1031+i})]
                for i,k in enumerate(('compute','check'))}
    c_result = obj(wave,'NATIVE_RESULT.json',{'status':'NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED','task':FIX_CROSS,'acquisition':c_take,
                                           'leaving':c_leave,'native_terminals':c_native,'lock_after':lock,'formal_writes':False})
    cx = entry(wave,FIX_CROSS,1030,[1030,'cross'],native_close(wave,cj,1030,15,lock)|{
        'parent_launch':c_launch,'completion_evidence':c_result,'native_terminals':c_native})
    return {'lock':lock,'previous_daily':previous,'fiscal_root':str(f),'fiscal_stage':stg,'fiscal_live_identity':live,
            'cross_root':str(cr),'cross_preflight':cp},[old_entry,fiscal,cx]


def denied(fn, error):
    try:
        fn()
    except ValueError as exc:
        need(str(exc).startswith(error),'WRONG_REFUSAL '+str(exc))
        return str(exc)
    raise AssertionError('EXPECTED_REFUSAL '+error)


def queue_cases(root):
    root.mkdir()
    context,entries = fixtures(root)
    full = {'predecessors':entries,'shared_lock':context['lock'],'start_at':stamp(17)}
    resolve = lambda order,openers=():queue.validate(order,context,lambda pid:None,openers)
    first = resolve(full)
    two = full|{'predecessors':entries[:2]}
    stopped = {'omitted_actual_cross':denied(lambda:resolve(two),'OBSERVED_CROSS_MUST_BE_IN_SIGNED_SEQUENCE'),
               'wrong_order':denied(lambda:resolve(full|{'predecessors':list(reversed(entries))}),'REQUIRE_PREVIOUS_PAIR'),
               'cross_too_early':denied(lambda:resolve(full|{'start_at':stamp(15)}),'CROSS_PREDECESSOR_TIME_ORDER'),
               'fiscal_still_holds_fd':denied(lambda:resolve(full,[1020]),'ORIGINAL_PREDECESSOR_STILL_HOLDS_LEASE')}
    for label,key,reason in (('missing_fiscal_wait','parent_wait','ACTUAL_PARENT_WAIT_MISSING'),
                             ('missing_fiscal_close','lock_release','MISSING_SAME_INODE_RELEASE'),
                             ('missing_fiscal_B','native_terminals','EXACT_NATIVE_PHASE_REQUIRED')):
        alternate = deepcopy(full)
        altered = read(alternate['predecessors'][1]['verified_terminal_and_release']['path'])
        altered.pop(key)
        alternate['predecessors'][1]['verified_terminal_and_release'] = obj(root,label+'.json',altered)
        stopped[label] = denied(lambda:resolve(alternate),reason)
    bad = deepcopy(full)
    altered = read(bad['predecessors'][2]['verified_terminal_and_release']['path'])
    ref = Path(altered['lock_release']['path'])
    bad_close = read(ref)
    bad_close['lock']['inode'] += 1
    altered['lock_release'] = obj(ref.parent,'alternate-cross-release.json',bad_close)
    bad['predecessors'][2]['verified_terminal_and_release'] = obj(root,'altered-cross.json',altered)
    stopped['cross_wrong_inode'] = denied(lambda:resolve(bad),'UNPROVEN_SAME_INODE_CLOSE')
    marker = Path(context['cross_root'])/'wave1/NATIVE_RESULT.json'
    marker.rename(marker.with_name('INERT_NOT_LAUNCHED.json'))
    without_cross = resolve(two)
    return {'with_actual_cross':first,'without_scheduled_cross':without_cross,'refusals':stopped}


def temporary_daily(root):
    root.mkdir()
    source = root/'stub.py'
    staging = obj(root,'staged.json',{'ready':True})
    predecessor = obj(root,'previous.json',{'native_ready':True})
    source.write_text("def prospective_binding():\n    return {'ready': True}\n\ndef predecessor_facts():\n    return {'native_ready': True}\n")
    c = {'daily':{'launcher':pin(source),'staging':staging},'queue':{'previous_daily':predecessor}}
    need(daily_entry(c).prospective_binding()=={'ready':True},'NO_NATIVE_PEER_LOAD')
    wrong = obj(root,'mismatch.json',{'ready':False})
    c['daily']['staging'] = wrong
    failure = denied(lambda:daily_entry(c),'DAY_ORIGINAL_PREFLIGHT_DRIFT')
    end = time.monotonic()+5
    resources = {'month':{'owner':str(root/'m')},'daily':{'owner':str(root/'d')},
                 'resource_group':{'rss':3,'disk_reserve':8,'output_bytes':2}}
    capacities(resources,lambda:3,lambda _:SimpleNamespace(free=10),end)
    return {'peer_load':'PASS','changed_peer_staging':failure,'rss':denied(
                lambda:capacities(resources,lambda:2,lambda _:SimpleNamespace(free=10),end),'JOINT_RESOURCE_OR_TIME'),
            'disk':denied(lambda:capacities(resources,lambda:3,lambda _:SimpleNamespace(free=9),end),'JOINT_RESOURCE_OR_TIME')}


def interruption_child(root, role, fd):
    fd = int(fd)
    expected = (root/'lease.lock').stat()
    current = os.fstat(fd)
    need((current.st_dev,current.st_ino)==(expected.st_dev,expected.st_ino),'PRIVATE_FD_NOT_INHERITED')
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    obj(root,role+'.json',{'fd':fd,'inode':current.st_ino,'pid':os.getpid()})
    time.sleep(12)


def interruption_parent(root):
    m = read(HERE/'PAIR_INTERFACE.json')
    c = {'pair':['fixture.day',MONTH],'daily':{'scope':'fixture.day'},'month':m['monthly'],
         'installed':m['installed'],'original_parent_source':m['original_parent_source']}
    stop = []
    signal.signal(signal.SIGTERM,lambda n,_:stop.append(n))
    def branch(role,fd):
        return [str(PY),'-I','-B',__file__,'child',str(root),role,str(fd)],time.monotonic()+10
    def probe(pid):
        path = root/'daily.json'
        if path.is_file():
            return {'pid':pid,'source':pin(path)}
        return None
    return hooks(m,c).joined(root/'journal',root/'lease.lock',lambda pid:(pid,'private'),stop,
         lambda fd,_:branch('daily',fd),probe,lambda fd,*_:branch('month',fd),
         lambda *_:{},time.monotonic()+12,synthetic=True)


def interrupt(root):
    root.mkdir()
    (root/'journal').mkdir()
    (root/'lease.lock').touch()
    args = [str(PY),'-I','-B',__file__,'interrupt',str(root)]
    with (root/'parent.stdout').open('xb') as out,(root/'parent.stderr').open('xb') as err:
        p = subprocess.Popen(args,stdout=out,stderr=err)
        try:
            limit = time.monotonic()+8
            while not (root/'month.json').is_file() and time.monotonic()<limit and p.poll() is None:
                time.sleep(.04)
            month,daily = [read(root/f'{r}.json') for r in ('month','daily')]
            need(month['fd']==daily['fd'] and month['inode']==daily['inode'],'NO_SHARED_FD_BEFORE_SIGNAL')
            os.kill(p.pid,signal.SIGTERM)
            code = p.wait(timeout=10)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
    j = read(root/'journal/RESULT.json')
    with (root/'lease.lock').open('rb') as fd:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    need(code==1 and set(j['waits'])=={'daily','month'} and j['shared_fd_closed']
         and j['drain']['all_other_openers_gone'] and all(v['native_exit']!=0 for v in j['waits'].values()),
         'INTERRUPTED_PAIR_DID_NOT_DRAIN_AND_RELEASE')
    return {'argv':args,'pid':p.pid,'signal':'SIGTERM','exit':code,'common_fd':month['fd'],
            'journal':pin(root/'journal/RESULT.json'),'private_reacquired':True}


def main():
    label, = sys.argv[1:]
    root = (HERE/'synthetic'/label).resolve()
    need(root.parent==HERE/'synthetic','EXACT_TEST_DESTINATION')
    root.mkdir(parents=True)
    print(json.dumps(seal(root/'JOINT_ACCEPTANCE.json',{'status':'PASS','queue':queue_cases(root/'queue'),
              'peer_and_resources':temporary_daily(root/'loading'),'interruption':interrupt(root/'interrupt'),
              'shared_production_lock_opened':False,'production_started':False,'formal_write':False}),ensure_ascii=False))


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1] in ('child','interrupt'):
        root = Path(sys.argv[2])
        need(root.resolve()==root and root.parent.parent==HERE/'synthetic','PRIVATE_CHILD_ONLY')
        if sys.argv[1]=='child':
            interruption_child(root,*sys.argv[3:])
        else:
            sys.exit(interruption_parent(root))
    else:
        main()
