"""Run the release-aware parent with signed fixture receipts and child processes."""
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
from types import FunctionType, SimpleNamespace

sys.path.insert(0,str(Path(__file__).resolve().parent))
from production_binding import DAY, CROSS_SCOPE, FISCAL_KEYS, FISCAL_SCOPE, HERE, ISSUER, MONTH, PRIOR, PY, REAL_LOCK, checked, need, pin, read, seal
from pair_parent import observed_openers, now
from controller_hooks import hooks
import coordinator
import queue_next as queue

FIX_CROSS = CROSS_SCOPE


def stamp(n):
    return (datetime(2020,1,1,tzinfo=timezone.utc)+timedelta(seconds=n)).isoformat()

def obj(root, name, body):
    p = root/name
    p.parent.mkdir(parents=True,exist_ok=True)
    return seal(p,body)

def entry(root, scope, pid, ident, record):
    d = {'scope':scope,'issuer_chat':ISSUER,'disposition':'NATIVE_COMPLETE_AND_RELEASED'}|record
    return {'scope':scope,'pid':pid,'identity':ident,'verified_terminal_and_release':obj(root,'signed.json',d)}

def native_close(root, job, pid, moment, lock):
    parent = obj(root,job/'WAIT.json',{'pid':pid,'source':'ACTUAL_PARENT_WAIT','native_exit':0,'at':stamp(moment)})
    closed = obj(root,job/'RELEASE.json',{'native_wait':parent,'lock':lock,'same_inode_reacquired_and_closed':True,
                                       'at':stamp(moment+1)})
    return {'parent_wait':parent,'lock_release':closed}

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
    outer = Path('moderator_080_088_launch')
    slot = obj(cross,'COORDINATOR_SLOT.json',{})
    c_launch = obj(cross,outer/'LAUNCH.json',{'pid':1030,'slot':slot,'at':stamp(4)})
    c_take = obj(cross,'LOCK_ACQUIRED.json',{'task':FIX_CROSS,'pid':1030,'identity':[1030,'cross'],
                                           'at':stamp(5),'slot':slot}|device)
    c_leave = obj(cross,'LEAVING_LOCK.json',{'pid':1030,'acquisition':c_take,'at':stamp(7)}|device)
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
            'lock_after':lock|{'observed_open_pids':[]},'formal_writes':0,'formal_credit':0})
    c_wait = obj(cross,outer/'WAIT.json',{'pid':1030,'at':stamp(8),'source':'ACTUAL_PARENT_WAIT','native_exit':0,
                                          'result':c_result,'launch':c_launch})
    cross_audit = {'cross_scope':FIX_CROSS,'physical_inode':lock,'cross_slot':slot,
                   'cross_result':c_result,'cross_parent_wait':c_wait,'cross_parent_launch':c_launch,
                   'cross_same_inode_leaving':c_leave,'cross_native_exits':{k:v['wait'] for k,v in c_phases.items()}}
    cross_terminal = obj(cross,'CROSS_TERMINAL.json',{'status':'PASS_ACTUAL_PREDECESSOR_TERMINALS_NO_ORDER_ISSUED',
          'scope':FISCAL_SCOPE,'cross_and_joint':cross_audit})
    cross_entry = entry(cross,FIX_CROSS,1030,[1030,'cross'],{'parent_wait':c_wait,'parent_launch':c_launch,
                   'lock_release':cross_terminal,'completion_evidence':c_result,'native_terminals':c_native})

    f = root/'fiscal'
    command = obj(f,'run_pair.py.json',{})
    stg = obj(f,'STAGING.json',{'scope':FISCAL_SCOPE,'implementation':command,'shared_lock':lock})
    order = obj(f,'CONTROLLER_ORDER.json',{'cross_result':c_result,'cross_parent_wait':c_wait})
    pre = obj(f,'run-001/admission.json',{'at':stamp(10),'staged':stg,'code':command,
        'lock_device':lock['device'],'lock_inode':lock['inode'],'predecessors':{'controller_order_receipt':order,
                'queue_predecessors':cross_audit}})
    job = Path('moderator_native_launch')
    launch = obj(f,job/'LAUNCH.json',{'pid':1020,'scope':FISCAL_SCOPE,'stage':stg,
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
    fiscal_index = obj(root,'index.json',{'pairs':{FISCAL_SCOPE:{'months':{'201812':{},'201901':{}},
          'structure_keys':FISCAL_KEYS,'prespecified_numeric_cases':5832,'recovery':{'verification':ver}}}})
    event = obj(root,'events.jsonl',{'task_id':FISCAL_SCOPE,'event':'AUTOMATIC_FISCAL162_PAIR_ACCEPTED_V1',
          'periods':['201812','201901'],'added_keys':FISCAL_KEYS,'accepted_keys':42303384,
          'prespecified_numeric_cases':5832,'standalone_recovery':{'verification':ver},'at':stamp(18)})
    # The project event journal is one JSON record per line.
    events = Path(event['path'])
    events.write_text(json.dumps(read(events))+'\n')
    terminal = obj(f,'formal/NATIVE_TERMINAL_READBACK.json',{'at':stamp(17),'scope':FISCAL_SCOPE,
        'production_verification':ver,'parent_actual_wait':close['parent_wait'],'parent_exit_code':0,
        'published_under_same_inode':lock,'actual_admission':pre,'native':phases})
    formal = obj(f,'formal/FORMAL_ACCEPTANCE.json',{'status':'PASS_FISCAL_201812_201901_OFFICIAL',
        'scope':FISCAL_SCOPE,'task':FISCAL_SCOPE,'keys_this_pair':FISCAL_KEYS,'samples_this_pair':5832,'official_months':110,
        'official_keys':42303384,'repeat_added':0,'actual_native_terminal':terminal,'formal_index':fiscal_index,
        'original_journal_review':obj(f,'formal/ORIGINAL_JOURNAL_REVIEW.json',{}),'at':stamp(19)})
    fiscal = entry(f,FISCAL_SCOPE,1020,[1020,'fisc'],close|{
        'formal_receipt':formal,'completion_evidence':ver,'admission':pre,
        'native_terminals':{k:[v['wait']] for k,v in phases.items()}})
    return {'lock':lock,'previous_daily':previous,'fiscal_root':str(f),'fiscal_stage':stg,'fiscal_live_identity':live,
            'fiscal_formal_index':fiscal_index['path'],'fiscal_events':str(events),
            'cross_terminal':cross_terminal,'cross_parent_wait':c_wait,'fiscal_order':order,
            'successor_native_markers':[str(root/'cross096_started.json')]},[old_entry,cross_entry,fiscal]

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

PHASES = ('control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan')


def adapt(function, **bindings):
    result = FunctionType(function.__code__,function.__globals__|bindings,function.__name__,
                          function.__defaults__,function.__closure__)
    result.__kwdefaults__ = function.__kwdefaults__
    return result


def process_identity(pid):
    command = subprocess.run(['ps','-p',str(pid),'-o','pgid=,lstart='],capture_output=True,text=True)
    parts = command.stdout.strip().split(maxsplit=1)
    return (int(parts[0]),parts[1]) if len(parts)==2 else None


def branch(root, role, ticket):
    store = read(root/'fixture.json')
    c = read(checked(store['contract']))
    job = Path(ticket).parent
    ticket = read(ticket)
    fd = int(ticket['fd']) if role=='month' else int(sys.argv[-1])
    acquired = read(job/'LOCK_ACQUIRED.json')
    original = read(job/'JOINT_SLOT.json')
    observed = os.fstat(fd)
    need((observed.st_dev,observed.st_ino,fd)==(acquired['device'],acquired['inode'],acquired['fd'])
         and original['controller_pid']==os.getppid()==acquired['pid'],'REAL_FIXTURE_BRANCH_FD_OR_PARENT')
    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
    control = c[role]
    owner = Path(control['owner'])
    owner.mkdir()
    with (owner/'scheduler.lock').open('xb') as private:
        fcntl.flock(private,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if role=='daily':
            need(ticket['joint_control_source']==pin(job/'JOINT_SLOT.json'),'DAILY_SLOT_REFERENCES_EXACT_PARENT')
            for i,phase in enumerate(PHASES):
                if store['case']=='prep_failure' and i==3:
                    return 19
                obj(owner,phase+'.done.json',{'phase':phase,'native_pid':os.getpid(),'at':now()})
        else:
            need(ticket['daily_plan']==read(job/'DAILY_PREPARED.json'),'MONTH_MUST_FOLLOW_ALL_SIX_DAILY_PREP_STEPS')
        with (owner/'descriptor.json').open('x') as log:
            json.dump({'fd':fd,'lease_inode':observed.st_ino,'private_inode':os.fstat(private.fileno()).st_ino,
                       'wrapper_pid':os.getpid()},log)
        if role=='month' and store['case']=='month_failure':
            return 17
        path = owner/'state/attempts'/control['scope']
        all_exits = []
        for phase in ('compute','check'):
            argv = [str(PY),'-I','-B','-c','import os,sys; s=os.fstat(int(sys.argv[1])); '
                    'assert (s.st_dev,s.st_ino)==tuple(map(int,sys.argv[2:]));',
                    str(fd),str(observed.st_dev),str(observed.st_ino)]
            with subprocess.Popen(argv,pass_fds=(fd,)) as native:
                lane = path/f'{phase}-001'
                launch_ref = obj(lane,'worker_launched.json',{'pid':native.pid,
                    'production_lease':{'fd':fd,'device':observed.st_dev,'inode':observed.st_ino}})
                code = native.wait(timeout=10)
            all_exits.append(obj(lane,'exit.json',{'native_exit':code,'supervisor_exit':code,'pid':native.pid,
                'supervisor_pid':native.pid,'reason':None,'phase':phase,'reconciled_orphan':False,
                'proofs':{'worker_launched':launch_ref}}))
            need(code==0,'ACTUAL_SYNTHETIC_PHASE_FAILED')
        counts = {k:{'expected':control[v],'checked':control[v],'differences':0}
                  for k,v in (('structure','keys'),('numeric','samples'))}
        ref = obj(path/'check-001','receipt.json',{'task_id':control['scope'],'status':'passed',
                  'complete':True,'observed':{'counts':counts},'synthetic_fixture':True})
        obj(owner,'branch.json',{'exits':all_exits,'receipt':ref,'coverage':counts,'synthetic_fixture':True})
        if role=='daily':
            time.sleep(.6)
    return 0


def fixture_parent(root):
    holder = read(root/'fixture.json')
    c = read(checked(holder['contract']))
    lock = Path(c['queue']['lock']['path'])
    need(lock.parent.is_relative_to(HERE/'synthetic') and lock!=REAL_LOCK,'NO_REAL_LOCK_FIXTURE')
    interface = read(HERE/'PAIR_INTERFACE.json')
    ref = holder['release']
    exact = hooks(interface,c)

    def check_day_order(order):
        need([row['scope'] for row in order['predecessors']]==[PRIOR,CROSS_SCOPE,FISCAL_SCOPE],
             'DAILY_V3_FIXTURE_ORDER')

    def probe(c, pid):
        board = Path(c['daily']['owner'])
        paths = [board/(p+'.done.json') for p in PHASES]
        if not all(p.is_file() for p in paths):
            return None
        need(all(read(p)['native_pid']==pid for p in paths),'DAY_FINAL_PREP_WRONG_PID')
        return {'parent_pid':pid,'native_preparation':{p.stem:pin(p) for p in paths},'synthetic_fixture':True}

    def collect(c, role, wait, plan):
        child_path = Path(c[role]['owner'])/'branch.json'
        body = read(child_path)
        need(wait['native_exit']==0 and plan['synthetic_fixture'] is True
             and len(plan['native_preparation'])==6,'BRANCH_COLLECTED_BEFORE_DAILY_PREPARATION')
        return body

    def fixture_joined(*args,**kwargs):
        need(args[1]==lock,'NO_REAL_LEASE')
        return exact.joined(*args,synthetic=True)

    stop=[]
    signal.signal(signal.SIGTERM,lambda sig,frame:stop.append(sig))
    bound = adapt(coordinator.real,HERE=root,REAL_LOCK=lock,
        signed_slot=adapt(coordinator.signed_slot,CONTRACT=Path(holder['contract']['path'])),
        CONTRACT=Path(holder['contract']['path']),daily_entry=lambda _:SimpleNamespace(checked_predecessors=check_day_order),
        month_preflight=lambda c,**_: {'fixture_month_unchanged':True},
        engine=lambda _:SimpleNamespace(joined=fixture_joined,final_daily_plan=probe,collect_real=collect))
    try:
        return bound(root/'controller_runs/job',ref,c,process_identity,lambda:4<<30,stop,3)
    except ValueError as error:
        print(str(error),file=sys.stderr)
        return 75


def make_launcher(dest, root):
    # Import the fixture worker in the same process so os.getppid is the real joint parent.
    program = f"import runpy\nm=runpy.run_path({__file__!r})\nfrom pathlib import Path\nimport sys\n"
    if dest.name=='month_worker.py':
        program += f"p=Path(sys.argv[1])/'MONTH_DISPATCH.json'\nassert m['pin'](p)['sha256']==sys.argv[2]\n"
        flavor = 'month'
    else:
        program += "p=Path(sys.argv[sys.argv.index('--slot')+1])\nassert m['pin'](p)['sha256']==sys.argv[sys.argv.index('--slot-sha256')+1]\n"
        flavor = 'daily'
    program += f"sys.exit(m['branch'](Path({str(root)!r}),{flavor!r},p))\n"
    dest.write_text(program)
    return pin(dest)


def physical_case(root, label):
    root.mkdir()
    evidence = root/'predecessors'
    evidence.mkdir()
    qe, rows = fixtures(evidence)
    daily = {'scope':DAY,'owner':str(root/'daily-owner'),'state':str(root/'daily-owner/state'),'keys':2,'samples':1,
             'launcher':make_launcher(root/'daily_launcher.py',root),'staging':obj(root,'fixture_daily_stage.json',{})}
    make_launcher(root/'month_worker.py',root)
    month = {'scope':MONTH,'owner':str(root/'monthly-owner'),'state':str(root/'monthly-owner/state'),'keys':3,'samples':2}
    original = read(HERE/'PAIR_INTERFACE.json')
    c = {'pair':[DAY,MONTH],'daily':daily,'month':month,'installed':original['installed'],
         'original_parent_source':original['original_parent_source'],'queue':qe,'decision':'FIXTURE_SIGNED_WINDOW',
         'resource_group':{'disk_reserve':512,'output_bytes':1024,'rss':1<<30,'threads':4}}
    contract = obj(root,'contract.json',c)
    release_ref = obj(root,'release.json',{'synthetic_fixture':True,'owner':str(root),'files':{'contract':contract}})
    obj(root,'fixture.json',{'synthetic_fixture':True,'case':label,'contract':contract,'release':release_ref})
    journal = root/'controller_runs/job'
    journal.mkdir(parents=True)
    argv = [str(PY),'-I','-B',__file__,'--fixture-parent',str(root)]
    with (root/'parent.stdout').open('xb') as out,(root/'parent.stderr').open('xb') as err:
        proc = subprocess.Popen(argv,stdout=out,stderr=err)
        limit=time.monotonic()+6
        try:
            req_path=journal/'REQUEST.json'
            request=None
            while time.monotonic() < limit and proc.poll() is None:
                if req_path.is_file():
                    try:
                        request=read(req_path)
                        break
                    except json.JSONDecodeError:
                        pass
                time.sleep(.02)
            need(request and request['pid']==proc.pid and tuple(request['identity'])==process_identity(proc.pid),'FIXTURE_ACTUAL_REQUEST_MISSING')
            moment=datetime.now(timezone.utc)
            ordered = rows if label!='wrong_order' else [rows[0],rows[2],rows[1]]
            slot = {'predecessors':ordered,'shared_lock':qe['lock'],'issuer_chat':ISSUER,'decision':c['decision'],
                'controller_pid':proc.pid,'controller_identity':request['identity'],'request':pin(req_path),
                'release':release_ref,'contract':contract,'pair':c['pair'],'start_at':moment.isoformat(),
                'end_at':(moment+timedelta(seconds=10)).isoformat(),'synthetic_fixture':True}
            slot_ref=obj(journal,'JOINT_SLOT.json',slot)
            (journal/'JOINT_SLOT.sha256').write_text(slot_ref['sha256']+'\n')
            code=proc.wait(timeout=12)
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=6)
    if label=='wrong_order':
        need(code==75 and not (journal/'LOCK_ACQUIRED.json').exists()
             and 'REQUIRE_PREVIOUS_PAIR' in (root/'parent.stderr').read_text(),'BAD_ORDER_ENTERED_WRITER')
        return {'successfully_refused':True,'exit':code,'request':pin(req_path),'slot':slot_ref}
    result=read(journal/'RESULT.json')
    waits=result['waits']
    need(result['shared_fd_closed'] and result['drain']['all_other_openers_gone'] and not result['production'],
         'FIXTURE_SHARED_FD_DID_NOT_DRAIN')
    with Path(qe['lock']['path']).open('rb') as fd:
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        reacquired=now()
    if label=='success':
        wait_ref = obj(journal,'WAIT.json',{'source':'ACTUAL_PARENT_WAIT','native_exit':code,'pid':proc.pid,
           'at':reacquired,'controller_result':pin(journal/'RESULT.json'),'synthetic_fixture':True})
        close_ref = obj(root,'SYNTHETIC_JOINT_SAME_LOCK_RELEASE.json',qe['lock']|{
            'source':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','native_parent_wait':wait_ref,
            'acquired':True,'closed':True,'acquired_at':reacquired,'closed_at':now(),'synthetic_fixture':True})
        obj(root,'CROSS096_FIXTURE_INPUT.json',{'fiscal_terminal':ordered[-1]['verified_terminal_and_release'],
            'pair_disposition':'PAIR_RELEASED_BEFORE_CURRENT_SEGMENT','queue_order':[FISCAL_SCOPE,c['pair']],
            'pair_result':pin(journal/'RESULT.json'),'pair_joint_slot':slot_ref,'pair_parent_wait':wait_ref,
            'pair_same_lock_release':close_ref,'synthetic_fixture':True})
        need(code==0 and result['status']=='PASS_PAIR' and len(result['daily_plan']['native_preparation'])==6
             and all(row['native_exit']==0 for row in waits.values()),'SIGNED_PAIR_DID_NOT_SUCCEED')
    elif label=='prep_failure':
        need(code==1 and set(waits)=={'daily'} and waits['daily']['native_exit']==19
             and not (journal/'MONTH_DISPATCH.json').exists(),'PARTIAL_PREPARATION_DISPATCHED_MONTH')
    elif label=='month_failure':
        need(code==1 and waits['month']['native_exit']==17 and waits['daily']['native_exit']==0
             and queue.timestamp(waits['month']['at'])<=queue.timestamp(waits['daily']['at'])
             and set(result['business'])=={'daily'},'FAILED_MONTH_LOST_COMPLETED_DAILY')
        completed=pin(Path(c['daily']['owner'])/'branch.json')
        second=subprocess.run(argv,capture_output=True,text=True,timeout=8)
        need(second.returncode==75 and 'FRESH_DAILY_BOARD_REQUIRED' in second.stderr and completed==pin(Path(completed['path'])),
             'FAILED_PAIR_RESTART_RERAN_DAILY')
    if label!='prep_failure':
        day_doc,month_doc = [read(Path(c[k]['owner'])/'descriptor.json') for k in ('daily','month')]
        need(day_doc['lease_inode']==month_doc['lease_inode'] and day_doc['fd']==month_doc['fd']
             and day_doc['private_inode']!=month_doc['private_inode'],'SHARED_OR_PRIVATE_FD_BOUNDARY')
    return {'parent':proc.pid,'native_exit':code,'result':pin(journal/'RESULT.json'),'request':pin(req_path),
            'slot':slot_ref,'inherited_fd':read(journal/'LOCK_ACQUIRED.json')['fd'],'acquired_again_at':reacquired,
            'retained_day_after_month_failure':label=='month_failure'}


def main():
    label,=sys.argv[1:]
    root=(HERE/'synthetic'/label).resolve()
    need(root.parent==HERE/'synthetic','EXACT_TEST_ROOT')
    root.mkdir()
    cases={name:physical_case(root/name,name) for name in ('success','wrong_order','prep_failure','month_failure')}
    queue_proof=queue_cases(root/'queue_contract')
    need(not any((HERE/'controller_runs').glob('wave28_signed*')),'FIXTURE_OPENED_REAL_RUN_ROOT')
    print(json.dumps(seal(root/'SIGNED_PAIR_TEST.json',{'status':'PASS','cases':cases,'queue':queue_proof,
          'real_production_start':False,'production_lock_opened':False}),ensure_ascii=False))


if __name__=='__main__':
    if len(sys.argv)>1 and sys.argv[1]=='--fixture-parent':
        sys.exit(fixture_parent(Path(sys.argv[2])))
    main()
