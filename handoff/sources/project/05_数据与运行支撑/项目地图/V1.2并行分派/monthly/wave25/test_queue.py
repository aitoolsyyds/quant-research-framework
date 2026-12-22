"""Isolated checks of the live queue validator against the original receipt formats."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
import coordinator
import joint_queue
from pair_binding import FISCAL_SCOPE, HERE, ISSUER, PRIOR, TECH, need, pin, read, seal


def stamp(second):
    return (datetime(2020,1,1,tzinfo=timezone.utc)+timedelta(seconds=second)).isoformat()


def obj(path, data):
    path.parent.mkdir(parents=True,exist_ok=True)
    return seal(path,data)


def finished():
    return {'issuer_chat':ISSUER,'disposition':'NATIVE_COMPLETE_AND_RELEASED'}


def fixture(root):
    lock_path = root/'test-only.lock'
    lock_path.touch()
    st = lock_path.stat()
    lock = {'path':str(lock_path),'device':st.st_dev,'inode':st.st_ino}
    def release(folder,pid,scope,end):
        ident = [pid,f'fixture-{pid}']
        wait = obj(folder/'MODERATOR_PARENT_WAIT.json',
                   {'pid':pid,'identity':ident,'source':'OWN_SUBPROCESS_WAIT','exit_code':0,'exited_at':stamp(end)})
        proof = obj(folder/'MODERATOR_LOCK_RELEASE_PROBE.json',lock|{'native_parent_wait':wait,'acquired':True,
              'closed':True,'method':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE',
              'acquired_at':stamp(end+1),'closed_at':stamp(end+2)})
        return {'pid':pid,'identity':ident,'scope':scope},finished()|{'scope':scope,'parent_wait':wait,'lock_release':proof}

    old = root/'prior'
    earlier = {'scope':PRIOR,'pid':1002,'identity':[1002,'fixture-1002'],'native_terminals':{
        phase:[obj(old/f'{phase}.json',{'phase':phase,'native_exit':0})] for phase in ('compute','check')}}
    acq = obj(old/'acquisition.json',{'pid':1002,'lock':lock['path'],'device':lock['device'],'inode':lock['inode']})
    earlier['completion_evidence'] = obj(old/'RESULT.json',{'status':'PASS_PAIR','shared_fd_closed':True,
        'drain':{'all_other_openers_gone':True,'other_openers':[],'at':stamp(2)},'acquisition':acq})
    daily_ref = obj(old/'predecessor.json',earlier)
    r0 = obj(old/'DISPOSITION.json',finished()|{k:earlier[k] for k in ('scope','completion_evidence','native_terminals')})

    tech = root/'technical'
    te, tr = release(tech/'controller',1003,TECH,10)
    start = obj(tech/'native/LAUNCH.json',{'lock':lock,'scheduler':1004})
    bridge = obj(tech/'bridge.json',{'lock':lock,'at':stamp(3)})
    slot = obj(tech/'slot.json',{'task':TECH,'lock':lock})
    runtime = obj(tech/'ACTIVE_SLOT.json',{'sha256':slot['sha256'],'launcher_pid':1005,'launcher_start':'fixture-launcher'})
    outer = obj(tech/'controller/LAUNCH.json',{'pid':1005,'coordinator_pid':1003,'lock':lock,'slot':slot,
                'argv':['python','-B','-u',str(tech/'operate.py'),'run-authorized',slot['sha256'],'3']})
    active = obj(tech/'TECH_ACTIVE.json',{'scope':TECH,'lock':lock,'controller_pid':1003,'launcher_pid':1005,
        'scheduler_pid':1004,'started':start,'acquisition':bridge,'controller_launch':outer,'original_slot':slot,
        'lock_openers':{'1003':{'identity':te['identity']},'1005':{'identity':[1003,'fixture-launcher']}}})
    status = obj(tech/'status.json',{'counts':{'passed':1,'total':1}})
    native_wait = obj(tech/'native/WAIT.json',{'scheduler_state':status,'pid':1004,'exit':0,'release_requested':False,'at':stamp(9)})
    native = {}
    for i,phase in enumerate(('compute','check')):
        where = tech/'attempts'/f'{phase}-001'
        launch = obj(where/'worker_launched.json',{'pid':2005+i,'production_lease':{'fd':3,'device':lock['device'],'inode':lock['inode']}})
        native[phase] = [obj(where/'exit.json',{'phase':phase,'native_exit':0,'supervisor_exit':0,'reason':None,
                       'reconciled_orphan':False,'pid':2015+i,'supervisor_pid':2005+i,'proofs':{'worker_launched':launch}})]
    tech_b = obj(tech/'attempts/check-001/receipt.json',{'task_id':TECH,'status':'passed','complete':True,'observed':{
        'counts':{'structure':{'checked':79632,'differences':0},'numeric':{'checked':252,'differences':0}}}})
    tr |= {'active_binding':active,'completion_evidence':native_wait,'native_terminals':native,'full_year_receipt':tech_b}

    fiscal = root/'fiscal'
    fe,fr = release(fiscal,1023,FISCAL_SCOPE,20)
    runner = obj(fiscal/'run_pair.py.fixture',{})
    staging = obj(fiscal/'STAGING.json',{'scope':FISCAL_SCOPE,'shared_lock':lock,'implementation':runner})
    run = fiscal/'run-001'
    admission = obj(run/'admission.json',{'at':stamp(13),'lock_inode':lock['inode'],'lock_device':lock['device'],
            'staged':staging,'code':runner,'predecessors':{'ready':True}})
    phases = {}
    for i,phase in enumerate(('compute','check')):
        pid = 1033+i
        who = obj(run/f'{phase}.identity.json',{'pid':pid,'ppid':1023,'staged_sha256':staging['sha256'],
                   'inherited_lock_inode':lock['inode'],'inherited_lock_device':lock['device']})
        launch = obj(run/f'{phase}.launch.json',{'pid':pid,'at':stamp(14+i*2),
                    'argv':['python','-B','-u',runner['path'],'child',phase,'3',staging['sha256']]})
        wait = obj(run/f'{phase}.exit.json',{'pid':pid,'source':'OWN_SUBPROCESS_WAIT','exit_code':0,
                   'at':stamp(15+i*2),'launched':launch})
        phases[phase] = {'pid':pid,'ppid':1023,'wait':wait,'identity':who,'launch':launch,'exit_code':0}
    proof = obj(fiscal/'VERIFICATION.json',{'scope':FISCAL_SCOPE,'shared_lock':lock,'at':stamp(18),
          'status':'PASS_ISOLATED_FISCAL162_FRESH_COMPUTE_AND_INDEPENDENT_CHECK','verification_published_under_shared_flock':True,
          'staged':staging,'predecessors':{'ready':True},'keys':765450,'prespecified_samples':5832,
          'prespecified_differences':0,'native':phases})
    fr |= {'admission':admission,'completion_evidence':proof,
           'native_terminals':{phase:[phase_ev['wait']] for phase,phase_ev in phases.items()}}
    contract = {'lock':lock,'daily55_predecessor':daily_ref,'technical_active':active,'technical_attempts':str(tech/'attempts'),
                'technical_runtime_active_slot':runtime,
                'technical_job':str(tech/'controller'),'fiscal_home':str(fiscal),'fiscal_staging':staging}
    order = {'start_at':stamp(23),'shared_lock':lock,'predecessors':[
        {k:earlier[k] for k in ('pid','identity','scope')}|{'verified_terminal_and_release':r0},
        te|{'verified_terminal_and_release':obj(tech/'DISPOSITION.json',tr)},
        fe|{'verified_terminal_and_release':obj(fiscal/'DISPOSITION.json',fr)}]}
    return order,contract


def rejected(call, expected):
    try:
        call()
    except ValueError as error:
        need(str(error).startswith(expected),'UNEXPECTED_REFUSAL '+str(error))
        return str(error)
    raise AssertionError('Expected refusal '+expected)


def moderator_fixture(root, good):
    order = deepcopy(good)
    entry = order['predecessors'][1]
    decision = read(entry['verified_terminal_and_release']['path'])
    tech = root/'technical/controller'
    log = obj(tech/'native.stdout',{'fixture':True})
    wait = obj(tech/'WAIT.json',{'source':'ACTUAL_PARENT_WAIT','pid':1005,'native_exit':0,'at':stamp(10),'log':log})
    real = {'native_wait':wait,'lock':order['shared_lock'],'same_inode_reacquired_and_closed':True,'at':stamp(12)}
    decision['parent_wait'] = wait
    decision['lock_release'] = obj(tech/'RELEASE.json',real)
    entry['verified_terminal_and_release'] = obj(tech/'ACTUAL_DISPOSITION.json',decision)
    return order, real, decision


def main():
    (label,) = sys.argv[1:]
    root = HERE/'synthetic'/label/'queue'
    need(root.resolve()==root and root.parent.parent==HERE/'synthetic','ONLY_LOCAL_QUEUE_FIXTURE')
    root.mkdir(parents=True)
    good,c = fixture(root)
    def run(order, openers=()):
        return joint_queue.validate(order,c,lambda _pid:None,openers)
    passed = run(good)
    current, observed_release, decision = moderator_fixture(root,good)
    current_passed = run(current)
    need(current_passed['technical']['wait_source']=='ACTUAL_PARENT_WAIT','MODERATOR_NATIVE_FORMAT_NOT_EXERCISED')
    tests = {}
    current_path = root/'technical/controller/RELEASE.json'
    current_path.write_text(json.dumps(observed_release|{'same_inode_reacquired_and_closed':False}))
    wrong_release = deepcopy(current)
    wrong_release['predecessors'][1]['verified_terminal_and_release'] = obj(root/'wrong_same_inode.json',
        decision|{'lock_release':pin(current_path)})
    tests['new_format_unproven_release'] = rejected(lambda:run(wrong_release),'UNPROVEN_SAME_INODE_RELEASE')
    current_path.write_text(json.dumps(observed_release|{'lock':observed_release['lock']|{'inode':999}}))
    wrong_release['predecessors'][1]['verified_terminal_and_release'] = obj(root/'new_wrong_inode.json',
        decision|{'lock_release':pin(current_path)})
    tests['new_format_wrong_inode'] = rejected(lambda:run(wrong_release),'UNPROVEN_SAME_INODE_RELEASE')
    current_path.write_text(json.dumps(observed_release,ensure_ascii=False,indent=2)+'\n')
    need(run(current)==current_passed,'MODERATOR_RELEASE_FIXTURE_NOT_RESTORED')
    wrong = deepcopy(good)
    wrong['predecessors'][1:] = reversed(wrong['predecessors'][1:])
    tests['order'] = rejected(lambda:run(wrong),'REQUIRE_DAILY55_THEN_FULL_TECH_THEN_FISCAL')
    for label,index,field,reason in (
        ('missing_tech_wait',1,'completion_evidence','TECH_ACTUAL_SCHEDULER_TERMINAL_MISSING'),
        ('missing_fiscal_parent',2,'parent_wait','MISSING_ACTUAL_PARENT_WAIT'),
        ('missing_fiscal_release',2,'lock_release','MISSING_SAME_INODE_RELEASE'),
        ('wrong_fiscal_release_inode',2,'lock_release','UNPROVEN_SAME_INODE_RELEASE')):
        broken = deepcopy(good)
        entry = broken['predecessors'][index]
        prev = read(entry['verified_terminal_and_release']['path'])
        old = prev.pop(field)
        if label=='missing_tech_wait':
            prev[field] = old|{'path':str(Path(old['path']).with_name('NOT-TERMINAL.json'))}
        if label=='wrong_fiscal_release_inode':
            fault = read(old['path'])
            fault['inode']+=1
            prev[field] = obj(Path(old['path']).with_name('wrong-inode.json'),fault)
        entry['verified_terminal_and_release'] = obj(root/f'{label}.json',prev)
        tests[label] = rejected(lambda:run(broken),reason)
    tests['fiscal_still_has_fd'] = rejected(lambda:run(good,{1034}),'PREDECESSOR_STILL_OWNS_DESCRIPTOR')
    out_of_time = deepcopy(good)
    out_of_time['start_at'] = stamp(21)
    tests['start_before_release'] = rejected(lambda:run(out_of_time),'ACTUAL_LOCK_PREDECESSOR_CHRONOLOGY')
    choice = {'resource_group':{'rss':3,'disk_reserve':8,'output_bytes':2},
              'month':{'owner':str(root/'m')},'daily':{'owner':str(root/'d')}}
    deadline = time.monotonic()+20
    coordinator.capacities(choice,lambda:3,lambda _p:SimpleNamespace(free=10),deadline)
    tests['insufficient_memory'] = rejected(
         lambda:coordinator.capacities(choice,lambda:2,lambda _p:SimpleNamespace(free=10),deadline),'JOINT_RESOURCE_OR_TIME')
    tests['insufficient_disk'] = rejected(
         lambda:coordinator.capacities(choice,lambda:3,lambda _p:SimpleNamespace(free=9),deadline),'JOINT_RESOURCE_OR_TIME')
    print(json.dumps(seal(root/'QUEUE_ACCEPTANCE.json',{'status':'PASS','positive':passed,'actual_report_format':current_passed,'refusals':tests,
                                  'fixture_only':True,'shared_production_lock_opened':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
