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
from pair_binding import CROSS_SCOPE, FISCAL_KEYS, FISCAL_SCOPE, HERE, ISSUER, MONTH, PRIOR, PY, REAL_LOCK, need, pin, read, seal
from controller_hooks import hooks
from coordinator import capacities, daily_entry
import queue_next as queue

FIX_CROSS = CROSS_SCOPE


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
    with (root/f'{role}.private').open('rb') as private:
        fcntl.flock(private,fcntl.LOCK_EX|fcntl.LOCK_NB)
        obj(root,role+'.private.json',{'role':role,'inode':os.fstat(private.fileno()).st_ino})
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
    for name in ('lease.lock','daily.private','month.private'):
        (root/name).touch()
    args = [str(PY),'-I','-B',__file__,'interrupt',str(root)]
    with (root/'parent.stdout').open('xb') as out,(root/'parent.stderr').open('xb') as err:
        p = subprocess.Popen(args,stdout=out,stderr=err)
        try:
            limit = time.monotonic()+8
            while not (root/'month.json').is_file() and time.monotonic()<limit and p.poll() is None:
                time.sleep(.04)
            month,daily = [read(root/f'{r}.json') for r in ('month','daily')]
            need(month['fd']==daily['fd'] and month['inode']==daily['inode'],'NO_SHARED_FD_BEFORE_SIGNAL')
            until = time.monotonic()+4
            while not all((root/f'{role}.private.json').is_file() for role in ('month','daily')) and time.monotonic()<until:
                time.sleep(.02)
            blocked = []
            for name in ('lease.lock','daily.private','month.private'):
                with (root/name).open('rb') as competing:
                    try:
                        fcntl.flock(competing,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    except BlockingIOError:
                        blocked.append(name)
            need(len(blocked)==3,'PRIVATE_OR_COMMON_LOCK_NOT_HELD_DURING_WRITES')
            os.kill(p.pid,signal.SIGTERM)
            code = p.wait(timeout=10)
        finally:
            if p.poll() is None:
                p.kill()
                p.wait()
    j = read(root/'journal/RESULT.json')
    for name in blocked:
        with (root/name).open('rb') as fd:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    need(code==1 and set(j['waits'])=={'daily','month'} and j['shared_fd_closed']
         and j['drain']['all_other_openers_gone'] and all(v['native_exit']!=0 for v in j['waits'].values()),
         'INTERRUPTED_PAIR_DID_NOT_DRAIN_AND_RELEASE')
    return {'argv':args,'pid':p.pid,'signal':'SIGTERM','exit':code,'common_fd':month['fd'],
            'journal':pin(root/'journal/RESULT.json'),'reacquired_and_closed':blocked}



def denied(fn, error):
    try:
        fn()
    except ValueError as exc:
        need(str(exc).startswith(error),'WRONG_REFUSAL '+str(exc))
        return str(exc)
    raise AssertionError('EXPECTED_REFUSAL '+error)


def fixtures(root):
    lockpath = root/'queue.fixture.lock'
    lockpath.touch()
    st = lockpath.stat()
    lock = {'path':str(lockpath),'device':st.st_dev,'inode':st.st_ino}
    device = {k:lock[k] for k in ('device','inode')}
    last = root/'prior'
    take = obj(last,'take.json',{'pid':1010,'lock':lock['path']}|device)
    old = obj(last,'result.json',{'status':'PASS_PAIR','acquisition':take,'shared_fd_closed':True,
                                  'drain':{'at':stamp(1),'other_openers':[],'all_other_openers_gone':True}})
    terminals = {k:[obj(last,k+'.json',{'native_exit':0})] for k in ('compute','check')}
    close = native_close(last,Path('owner'),1010,2,lock)
    prior = {'completion_evidence':old,'native_terminals':terminals}
    previous = obj(last,'evidence.json',{'pid':1010,'identity':[1010,'prev'],'pair_parent_wait':close['parent_wait'],
                                        'same_inode_release':close['lock_release']}|prior)
    old_entry = entry(last,PRIOR,1010,[1010,'prev'],prior|close)

    cross = root/'cross'
    outer = Path('moderator_064_072_launch')
    slot = obj(cross,'COORDINATOR_SLOT.json',{})
    c_launch = obj(cross,outer/'LAUNCH.json',{'pid':1030,'slot':slot,'at':stamp(4)})
    c_take = obj(cross,'LOCK_ACQUIRED.json',{'task':FIX_CROSS,'pid':1030,'identity':[1030,'cross'],
                                           'at':stamp(5),'slot':slot}|device)
    c_leave = obj(cross,'LEAVING_LOCK.json',{'pid':1030,'acquisition':c_take,'at':stamp(7)}|device)
    c_wait = obj(cross,outer/'WAIT.json',{'pid':1030,'at':stamp(8),'source':'ACTUAL_PARENT_WAIT','native_exit':0})
    c_phases = {}
    for i,k in enumerate(('compute','check')):
        pid = 1031+i
        folder = cross/'native'/FIX_CROSS
        launch = obj(folder,f'{k}.launch.json',{'pid':pid})
        wait = obj(folder,f'{k}.exit.json',{'source':'OWN_SUBPROCESS_WAIT','native_exit':0,'reason':None,'pid':pid})
        c_phases[k] = {'pid':pid,'native_exit':0,'launch':launch,'wait':wait}
    c_native = {k:[v['wait']] for k,v in c_phases.items()}
    c_result = obj(cross,'NATIVE_RESULT.json',{'status':'NATIVE_COMPUTE_AND_FIXED_STATE_B_PASSED','task':FIX_CROSS,
            'acquisition':c_take,'leaving':c_leave,'native_terminals':c_native,
            'lock_after':lock|{'observed_open_pids':[]},'formal_writes':0})
    attempt = obj(cross,'CROSS_ATTEMPT.json',{'scope':FIX_CROSS,'target_fiscal_scope':FISCAL_SCOPE,
                                             'lock':lock,'parent_pid':1030,'board_identity':[1030,'cross']})
    cross_terminal = obj(cross,'CROSS_TERMINAL.json',{'status':'PASS_EXACT_CROSS26_NATIVE_ZERO_AND_SAME_INODE_RELEASE',
        'scope':FIX_CROSS,'for_fiscal_scope':FISCAL_SCOPE,'lock':lock,'parent_pid':1030,'original_parent_exit':0,
        'original_attempt':attempt,'original_parent_wait':c_wait,'original_result':c_result,'original_leaving':c_leave,
        'phase_exits':c_phases,'prior_users_no_longer_hold_inode':[1030,1031,1032]})
    cross_entry = entry(cross,FIX_CROSS,1030,[1030,'cross'],{'parent_wait':c_wait,'parent_launch':c_launch,
                   'lock_release':cross_terminal,'completion_evidence':c_result,'native_terminals':c_native})

    f = root/'fiscal'
    command = obj(f,'run_pair.py.json',{})
    stg = obj(f,'STAGING.json',{'scope':FISCAL_SCOPE,'implementation':command,'shared_lock':lock})
    order = obj(f,'CONTROLLER_ORDER.json',{})
    pre = obj(f,'run-001/admission.json',{'at':stamp(10),'staged':stg,'code':command,
        'lock_device':lock['device'],'lock_inode':lock['inode'],'predecessors':{'controller_order_receipt':order,
                'cross26_terminal':cross_terminal,'cross26_parent_wait':c_wait}})
    job = Path('moderator_native_launch')
    launch = obj(f,job/'LAUNCH.json',{'pid':1020,'scope':FISCAL_SCOPE,'status':'ACTUAL_FISCAL_NATIVE_LAUNCH',
         'argv':['py','-B','-u',command['path'],'run',stg['sha256'],order['path']],'order':order,'at':stamp(9)})
    live = obj(f,'live.json',{'pid':1020,'scope':FISCAL_SCOPE,'identity':[1020,'fisc'],'lock':lock,
         'status':'OBSERVED_ORIGINAL_FISCAL_PARENT_ON_SHARED_INODE','launch':launch,'observed_openers':[1020]})
    phases = {}
    for i,role in enumerate(('compute','check')):
        pid = 1021+i
        child = obj(f,f'run-001/{role}.identity.json',{'pid':pid,'ppid':1020,'staged_sha256':stg['sha256'],
                         'inherited_lock_device':lock['device'],'inherited_lock_inode':lock['inode']})
        go = obj(f,f'run-001/{role}.launch.json',{'pid':pid,'argv':['py','-B','-u',command['path'],'child',role],
                                               'at':stamp(11+i*2)})
        wait = obj(f,f'run-001/{role}.exit.json',{'pid':pid,'exit_code':0,'source':'OWN_SUBPROCESS_WAIT',
                                                'launched':go,'at':stamp(12+i*2)})
        phases[role] = {'wait':wait,'identity':child,'launch':go,'pid':pid,'ppid':1020,'exit_code':0}
    ver = obj(f,'VERIFICATION.json',{'status':'PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK','scope':FISCAL_SCOPE,
          'staged':stg,'shared_lock':lock,'native':phases,'verification_published_under_shared_flock':True,
          'keys':FISCAL_KEYS,'prespecified_samples':5832,'prespecified_differences':0,'at':stamp(15)})
    close = native_close(f,job,1020,16,lock)
    fiscal_index = obj(root,'index.json',{'pairs':{FISCAL_SCOPE:{'months':{'201810':{},'201811':{}},
          'structure_keys':FISCAL_KEYS,'prespecified_numeric_cases':5832,'recovery':{'verification':ver}}}})
    event = obj(root,'events.jsonl',{'task_id':FISCAL_SCOPE,'event':'AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1',
          'periods':['201810','201811'],'added_keys':FISCAL_KEYS,'accepted_keys':41535018,
          'prespecified_numeric_cases':5832,'standalone_recovery':{'verification':ver},'at':stamp(18)})
    # The project event journal is one JSON record per line.
    events = Path(event['path'])
    events.write_text(json.dumps(read(events))+'\n')
    terminal = obj(f,'formal/NATIVE_TERMINAL_READBACK.json',{'at':stamp(17),'scope':FISCAL_SCOPE,
        'production_verification':ver,'parent_actual_wait':close['parent_wait'],'parent_exit_code':0,
        'published_under_same_inode':lock,'actual_admission':pre,'native':phases})
    formal = obj(f,'formal/FORMAL_ACCEPTANCE.json',{'status':'PASS_FISCAL_201810_201811_OFFICIAL',
        'scope':FISCAL_SCOPE,'task':FISCAL_SCOPE,'keys_this_pair':FISCAL_KEYS,'samples_this_pair':5832,'official_months':108,
        'official_keys':41535018,'repeat_added':0,'actual_native_terminal':terminal,'formal_index':fiscal_index,
        'original_journal_review':obj(f,'formal/ORIGINAL_JOURNAL_REVIEW.json',{}),'at':stamp(19)})
    fiscal = entry(f,FISCAL_SCOPE,1020,[1020,'fisc'],close|{
        'formal_receipt':formal,'completion_evidence':ver,'admission':pre,
        'native_terminals':{k:[v['wait']] for k,v in phases.items()}})
    return {'lock':lock,'previous_daily':previous,'fiscal_root':str(f),'fiscal_stage':stg,'fiscal_live_identity':live,
            'fiscal_formal_index':fiscal_index['path'],'fiscal_events':str(events),
            'cross_terminal':cross_terminal,'cross_parent_wait':c_wait},[old_entry,cross_entry,fiscal]


def queue_cases(root):
    root.mkdir()
    context,entries = fixtures(root)
    full = {'predecessors':entries,'shared_lock':context['lock'],'start_at':stamp(22)}
    resolve = lambda order,openers=():queue.validate(order,context,lambda _:None,openers)
    first = resolve(full)
    stopped = {'omitted_cross':denied(lambda:resolve(full|{'predecessors':[entries[0],entries[2]]}),'REQUIRE_PREVIOUS_PAIR'),
               'wrong_order':denied(lambda:resolve(full|{'predecessors':list(reversed(entries))}),'REQUIRE_PREVIOUS_PAIR'),
               'formal_post_too_late':denied(lambda:resolve(full|{'start_at':stamp(18)}),'ACTUAL_PREDECESSOR_TIME_ORDER'),
               'fiscal_still_holds_fd':denied(lambda:resolve(full,[1020]),'ORIGINAL_PREDECESSOR_STILL_HOLDS_LEASE')}
    fiscal_body = read(entries[2]['verified_terminal_and_release']['path'])

    def edit(label, update):
        request = deepcopy(full)
        body = deepcopy(fiscal_body)
        update(body)
        request['predecessors'][2]['verified_terminal_and_release'] = obj(root,label+'.json',body)
        return request

    for key,error in (('parent_wait','ACTUAL_PARENT_WAIT_MISSING'),('lock_release','MISSING_SAME_INODE_RELEASE'),
                      ('native_terminals','EXACT_NATIVE_PHASE_REQUIRED'),('completion_evidence','FISCAL_VERIFICATION_TERMINAL_MISSING'),
                      ('formal_receipt','FISCAL_ORIGINAL_FORMAL_RECEIPT_REQUIRED')):
        alt = edit(key,lambda body:body.pop(key))
        stopped[key] = denied(lambda:resolve(alt),error)
    loose = read(fiscal_body['lock_release']['path'])
    loose['lock']['inode'] += 1
    wrong = obj(root/'fiscal','wrong-inode.json',loose)
    bad = edit('wrong-inode',lambda body:body.update(lock_release=wrong))
    stopped['wrong_inode'] = denied(lambda:resolve(bad),'UNPROVEN_SAME_INODE_CLOSE')
    fake = obj(root,'FORMAL_ACCEPTANCE.json',read(fiscal_body['formal_receipt']['path']))
    bad = edit('outside-formal',lambda body:body.update(formal_receipt=fake))
    stopped['foreign_formal'] = denied(lambda:resolve(bad),'FISCAL_ORIGINAL_FORMAL_RECEIPT_REQUIRED')
    full_close = obj(root/'fiscal','full-close.json',context['lock']|{
        'source':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','native_parent_wait':fiscal_body['parent_wait'],
        'acquired':True,'closed':True,'acquired_at':stamp(17),'closed_at':stamp(18)})
    allowed = resolve(edit('genuine_full_shape',lambda body:body.update(lock_release=full_close)))
    events = Path(context['fiscal_events'])
    line = events.read_text()
    events.write_text(line+line)
    stopped['duplicate_formal_event'] = denied(lambda:resolve(full),'FISCAL_EXACTLY_ONE_OFFICIAL_ACCEPT_EVENT_REQUIRED')
    return {'compact_release':first,'explicit_release':allowed,'refusals':stopped}


def branch_failure(root):
    root.mkdir()
    journal = root/'journal'
    journal.mkdir()
    lease = root/'lease.lock'
    lease.touch()
    m = read(HERE/'PAIR_INTERFACE.json')
    contract = {'pair':['fixture.day',MONTH],'daily':{'scope':'fixture.day'},'month':m['monthly'],
                'installed':m['installed'],'original_parent_source':m['original_parent_source']}
    engine = hooks(m,contract)
    deadline = time.monotonic()+8

    def branch(role,fd):
        return [str(PY),'-I','-B',__file__,'ordinary',str(root),role,str(fd)],deadline

    def probe(pid):
        p = root/'daily.ready.json'
        return {'pid':pid,'source':pin(p)} if p.is_file() else None

    code = engine.joined(journal,lease,lambda pid:(pid,'fixture'),[],lambda fd,_:branch('daily',fd),
                         probe,lambda fd,*_:branch('month',fd),lambda *_:{'collected':True},deadline,synthetic=True)
    j = read(journal/'RESULT.json')
    need(code==1 and j['waits']['month']['native_exit']==17 and j['waits']['daily']['native_exit']==0
         and queue.timestamp(j['waits']['month']['at'])<=queue.timestamp(j['waits']['daily']['at'])
         and set(j['business'])=={'daily'} and j['shared_fd_closed']
         and j['drain']['all_other_openers_gone'],'A_FAILED_BRANCH_MUST_WAIT_FOR_THE_OTHER')
    with lease.open('rb') as competitor:
        fcntl.flock(competitor,fcntl.LOCK_EX|fcntl.LOCK_NB)
    return {'exit':code,'journal':pin(journal/'RESULT.json'),'reacquired_and_closed':True}


def ordinary(root,role,fd):
    fd = int(fd)
    need(os.fstat(fd).st_ino==(root/'lease.lock').stat().st_ino,'SHARED_INODE_DRIFT')
    if role=='month':
        return 17
    obj(root,'daily.ready.json',{'pid':os.getpid(),'fd':fd})
    time.sleep(.9)
    return 0


def exclusive_competition(root):
    root.mkdir()
    (root/'journal').mkdir()
    lease = root/'lease.lock'
    lease.touch()
    with lease.open('rb') as competitor:
        fcntl.flock(competitor,fcntl.LOCK_EX|fcntl.LOCK_NB)
        p = subprocess.run([str(PY),'-I','-B',__file__,'interrupt',str(root)],capture_output=True,timeout=5)
    j = read(root/'journal/RESULT.json')
    need(p.returncode==1 and j['status']=='REFUSED_BEFORE_PAIR' and not j['waits']
         and j['acquisition'] is None and j['shared_fd_closed'],'CONTENDED_LEASE_LAUNCHED_BRANCH')
    return {'exit':p.returncode,'journal':pin(root/'journal/RESULT.json')}


def main():
    label, = sys.argv[1:]
    root = (HERE/'synthetic'/label).resolve()
    need(root.parent==HERE/'synthetic','EXACT_TEST_DESTINATION')
    root.mkdir()
    output = {'status':'PASS','queue':queue_cases(root/'queue'),'resources_and_peer':temporary_daily(root/'resource'),
              'interrupted_parent':interrupt(root/'interrupt'),'ordinary_month_failure':branch_failure(root/'ordinary_failure'),
              'contested_lock':exclusive_competition(root/'contention'),'official_lock_opened':False}
    print(json.dumps(seal(root/'JOINT_QUEUE_RESULT.json',output),ensure_ascii=False))


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='child':
        interruption_child(Path(sys.argv[2]),*sys.argv[3:])
    elif len(sys.argv)>1 and sys.argv[1]=='interrupt':
        sys.exit(interruption_parent(Path(sys.argv[2])))
    elif len(sys.argv)>1 and sys.argv[1]=='ordinary':
        sys.exit(ordinary(Path(sys.argv[2]),*sys.argv[3:]))
    else:
        main()
