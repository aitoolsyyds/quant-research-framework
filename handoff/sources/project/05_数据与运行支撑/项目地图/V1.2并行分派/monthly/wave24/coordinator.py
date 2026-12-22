"""One bounded lease owner for 33/2015 and the original Daily55 inherited entry."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import signal
import stat
from subprocess import SubprocessError
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from pair_binding import (CONTRACT, DAY, FISCAL, LANES, MONTH, MONTHLY, PY, REAL_LOCK, checked, need, pin, read, seal)
from queue_gate import STD, daily_module, facts, validate_live
from pair_parent import SIGNALS, drain, journal_launch, load, now, observed_openers, runtime, wait_all

MANIFEST = HERE/'RELEASE.json'
ISSUER = 'REF_REDACTED'
SCHEMA = 'MONTH33_2015_DAILY55_2023_PAIR_V1'


def load_release(digest):
    r = pin(MANIFEST)
    release = read(MANIFEST)
    need(r['sha256']==digest and release['schema']==SCHEMA and release['owner']==str(HERE),'PAIR_VERSION_PIN')
    for ref in release['files'].values():
        checked(ref)
    need(Path(release['files']['contract']['path'])==CONTRACT,'PAIR_CONTRACT_PATH')
    c = read(CONTRACT)
    need(c['pair']==[DAY,MONTH] and c['real_shared_lock_path']==str(REAL_LOCK),'PAIR_CHANGED')
    return r,c


def month_preflight(c, *, body_hash):
    m = c['month']
    node, year = [read(checked(m[x])) for x in ('node','year_readset')]
    root = Path(m['owner'])
    need(root==CONTRACT.parent/MONTH and root.resolve()==root and Path(m['state'])==root/'native_state'
         and Path(m['output'])==root/'runs'/MONTH and node['task']['id']==year['scope']==MONTH
         and node['task']['cwd']==str(root) and node['task']['outputs']==[m['output']]
         and node['isolated_binding']['year_readset']==m['year_readset'],'MONTH_EXACT_OWNER')
    from contracts import digest
    need(digest(node['isolated_binding'])==node['identity']==m['identity'],'MONTH_ANNUAL_IDENTITY')
    sys.path.insert(0,str(MONTHLY/'wave2'))
    from resume_monthly import historical_paths, reconcile
    _, current = reconcile(MONTH,read(checked(m['inventory'])))
    older = MONTHLY/'wave22'/MONTH
    names = ('runs','native_state','compute-001-control','check-001-control','VERIFIED.json')
    need(not any((base/name).exists() for base in (root,older) for name in names)
         and not any(p.exists() for p in historical_paths(MONTH)),'MONTH_EXISTING_OWNER_OR_OUTPUT')
    for ref in (*node['task']['inputs'],*node['code_pins'],*node['isolated_binding'].values()):
        if isinstance(ref,dict) and 'path' in ref:
            need(pin(PY,executable=True)==ref,'MONTH_PINNED_PYTHON') if Path(ref['path'])==PY else checked(ref)
    refs = year['prepared_payloads']+year['public_references']+year['B_payloads']
    for ref in refs:
        if body_hash:
            checked(ref)
        else:
            p = Path(ref['path'])
            need(p.resolve()==p and p.is_file() and p.stat().st_size==ref['bytes'],'MONTH_FROZEN_INPUT_LENGTH')
    return {'ledger':current['events'],'progress':current['progress'],'exact_payload_hashes':len(refs) if body_hash else 0}


def final_daily_plan(c, daily_pid):
    board = Path(c['daily']['owner'])
    native_path = board/'native'
    end_path = native_path/'installed_final_plan.exit.json'
    if not end_path.is_file():
        return None
    try:
        final_end = read(end_path)
    except json.JSONDecodeError:
        # The original daily writer opens the final exit file before writing JSON.
        # Let the daily child finish publishing it before starting any monthly work.
        return None
    pinned = {}
    for phase in ('control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan'):
        end_file = native_path/f'{phase}.exit.json'
        end = final_end if end_file==end_path else read(end_file)
        launch = read(checked(end['launch']))
        log = checked(end['log'])
        need(Path(end['launch']['path'])==native_path/f'{phase}.launch.json' and log==native_path/f'{phase}.log'
             and end['native_wait'] is True and end['native_exit']==0 and end['reason'] is None
             and end['pid']==launch['pid'] and launch['parent_pid']==daily_pid,'DAY_NATIVE_PREP_'+phase)
        pinned[phase] = {'exit':pin(end_file),'launch':end['launch'],'log':end['log']}
    config, policy = pin(board/'config.json'),pin(board/'policy.json')
    preview = read(pinned['installed_final_plan']['log']['path'])
    original = read(pinned['production_plan']['log']['path'])
    task, = preview['tasks']
    invocation = read(pinned['installed_final_plan']['launch']['path'])['argv']
    expected = [str(PY),'-B','-u',c['installed']['scheduler']['path'],'--config',config['path'],'--policy',policy['path'],'plan']
    day = c['daily']['scope']
    need(invocation==expected and preview['dry_run'] is True and original['tasks']==preview['tasks']
         and task['id']==day and task['resume_policy']=='fresh_only'
         and (preview['versions']['config_sha256'],preview['versions']['policy_sha256'])==(config['sha256'],policy['sha256']),
         'DAY_ORIGINAL_AND_INSTALLED_PLAN_BINDING')
    return {'task':day,'parent_pid':daily_pid,'identity':task['identity'],'config':config,'policy':policy,'native_preparation':pinned}


def await_day_prepare(active, probe, stop, deadline):
    while not stop and time.monotonic()<deadline:
        plan = probe(active['process'].pid)
        if plan is not None:
            return plan
        if active['process'].poll() is not None:
            break
        time.sleep(.1)
    return None


def joined(job, lock, identity, stop, start_day, day_probe, start_month, collect, deadline, *, synthetic):
    active, waits, verified = {}, {}, {}
    acquired = plan = closing = None
    causes = {}
    descriptor = None
    shared_closed = False
    grace = 2 if synthetic else 45
    try:
        descriptor = os.open(lock,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW)
        st = os.fstat(descriptor)
        need(stat.S_ISREG(st.st_mode) and st.st_nlink==1,'PAIR_LOCK_FILE_TYPE')
        fcntl.flock(descriptor,fcntl.LOCK_EX|fcntl.LOCK_NB)
        acquired = seal(job/'LOCK_ACQUIRED.json',{'at':now(),'pid':os.getpid(),'fd':descriptor,'lock':str(lock),
                                                'device':st.st_dev,'inode':st.st_ino})
        day_command, day_deadline = start_day(descriptor,acquired)
        active['daily'] = journal_launch(job,'daily',day_command,descriptor,identity,min(deadline,day_deadline))
        plan = await_day_prepare(active['daily'],day_probe,stop,min(deadline,day_deadline))
        if plan is None:
            causes['daily_preparation'] = 'DAY_FINAL_PLAN_ABSENT_NO_MONTH_DISPATCH'
        else:
            seal(job/'DAILY_PREPARED.json',plan)
            try:
                need(not stop and time.monotonic()<deadline,'PAIR_STOP_BEFORE_MONTH')
                argv, month_deadline = start_month(descriptor,acquired,active['daily']['launch'],plan)
                active['month'] = journal_launch(job,'month',argv,descriptor,identity,min(deadline,month_deadline))
            except (ValueError,OSError,KeyError,RuntimeError) as e:
                causes['month_launch'] = str(e)
        waits = wait_all(job,active,stop,grace)
        for label, settled in waits.items():
            if settled['native_exit']==0 and settled['interruption'] is None and not settled.get('terminal_evidence_error'):
                try:
                    verified[label] = collect(label,settled,plan)
                except (ValueError,OSError,KeyError,RuntimeError) as e:
                    causes[label] = str(e)
    except (OSError,ValueError,KeyError,TypeError,RuntimeError,SubprocessError) as e:
        causes['coordinator'] = str(e)
    finally:
        if descriptor is not None:
            try:
                if active:
                    waits |= wait_all(job,active,True,grace)
                if acquired:
                    closing = drain(lock,identity,4 if synthetic else 30)
            except (OSError,ValueError,RuntimeError,SubprocessError) as e:
                closing = {'all_other_openers_gone':False,'reason':str(e)}
            finally:
                os.close(descriptor)
                shared_closed = True
    good = set(verified)=={'daily','month'} and closing and closing['all_other_openers_gone']
    result = {'status':'PASS_PAIR' if good else ('ISSUES' if waits else 'REFUSED_BEFORE_PAIR'),
              'waits':waits,'business':verified,'problems':causes,'daily_plan':plan,'acquisition':acquired,
              'drain':closing,'shared_fd_closed':shared_closed,'explicit_unlock':False,'production':not synthetic,
              'formal_write':False}
    seal(job/'RESULT.json',result)
    print(json.dumps(result,ensure_ascii=False))
    return 0 if good else 1


def collect_real(c, label, settled, plan):
    summary = Path(checked(settled['stdout'])).read_text().splitlines()
    need(bool(summary),'NATIVE_WRAPPER_RESULT_MISSING')
    p = checked(json.loads(summary[-1]))
    if label=='daily':
        need(p==Path(c['daily']['launcher']['path']).with_name('NATIVE_RESULT.json'),'DAILY_RESULT_OWNER')
        folder = Path(c['daily']['state'])/'attempts'/DAY
        task, identity, expected = DAY,plan['identity'],c['daily']
        exit_files = [folder/f'{phase}-001/exit.json' for phase in ('compute','check')]
        receipt = pin(folder/'check-001/receipt.json')
    else:
        need(p==Path(c['month']['owner'])/'VERIFIED.json','MONTH_RESULT_OWNER')
        v = read(p)
        receipt = v['B_receipt']
        need(v['scope']==MONTH and v['status']=='PASS' and v['formal_write'] is False,'MONTH_VERIFIED_RESULT')
        exit_files = [checked(v[k]['receipt']) for k in ('native_compute','native_B')]
        task, identity, expected = MONTH,c['month']['identity'],c['month']
    phases = [read(path) for path in exit_files]
    need(all(e['native_exit']==e['supervisor_exit']==0 and e['reason'] is None for e in phases),'NATIVE_PHASE_EXIT')
    proof = read(checked(receipt))
    counts = proof['observed']['counts']
    need(proof['task_id']==task and proof['task_identity']==identity and proof['status']=='passed' and proof['complete']
         and counts['structure']=={'mode':'full','expected':expected['keys'],'checked':expected['keys'],'differences':0}
         and counts['numeric']=={'mode':'prespecified_sample','expected':expected['samples'],'checked':expected['samples'],'differences':0},
         'NATIVE_B_BOUND_FULL_AND_SAMPLE')
    return {'result':pin(p),'receipt':receipt,'exits':[pin(path) for path in exit_files],'coverage':counts}


def real(job, rel, c, identity, available, stop, wait):
    caller = identity(os.getpid())
    formal = month_preflight(c,body_hash=False)
    need(not Path(c['daily']['owner']).exists(),'DAY_BOARD_ALREADY_OWNED')
    daily = daily_module(c['daily']['launcher'])
    need(daily.prospective_binding()==read(checked(c['daily']['staging'])),'DAY_ORIGINAL_PRECHECK_DRIFT')
    request = seal(job/'REQUEST.json',{'pid':os.getpid(),'identity':caller,'pair':c['pair'],'release':rel,
                                      'contract':pin(CONTRACT),'request_formal':formal,'at':now()})
    print(json.dumps({'request':request}),flush=True)
    marker = job/'JOINT_SLOT.sha256'
    until = time.monotonic()+wait
    while not marker.is_file():
        need(not stop and time.monotonic()<until,'JOINT_SLOT_NOT_SUPPLIED')
        time.sleep(.2)
    slot_file = job/'JOINT_SLOT.json'
    ref = pin(slot_file)
    slot = read(checked(ref))
    moment = datetime.now(timezone.utc)
    start, finish = [datetime.fromisoformat(slot[k]) for k in ('start_at','end_at')]
    need(marker.read_text().strip()==ref['sha256'] and slot['issuer_chat']==ISSUER
         and slot['decision']=='RUN_MONTH33_2015_AND_DAILY55_2023_AFTER_VERIFIED_RELEASE' and slot['request']==request
         and slot['controller_pid']==os.getpid() and tuple(slot['controller_identity'])==caller
         and slot['release']==rel and slot['contract']==pin(CONTRACT) and slot['pair']==c['pair']
         and slot['shared_lock']['path']==str(REAL_LOCK) and start<=moment<finish,'EXACT_JOINT_ORDER_REQUIRED')
    signed_queue = validate_live(slot,identity)
    daily.checked_predecessors(slot)
    need(FISCAL.is_file() and not stop,'STD5_FOUR_DAY_TERMINAL_OR_STOP')
    expires = time.monotonic()+(finish-moment).total_seconds()

    def start_day(fd, acquired):
        a = read(checked(acquired))
        need((a['device'],a['inode'])==(slot['shared_lock']['device'],slot['shared_lock']['inode']),'JOINT_FLOCK_INODE')
        need(validate_live(read(checked(ref)),identity)==signed_queue,'PREDECESSOR_RELEASE_CHANGED')
        daily.checked_predecessors(read(checked(ref)))
        month_preflight(c,body_hash=True)
        caps = c['resource_group']
        need(available()>=caps['rss'] and all(shutil.disk_usage(Path(c[key]['owner']).parent).free>=caps['disk_reserve']+caps['output_bytes']
                                             for key in ('month','daily')) and time.monotonic()<expires,'JOINT_RESOURCE_OR_TIME')
        release = {'issuer_chat':ISSUER,'scope':DAY,'status':'RELEASED_FOR_THIS_SCOPE','staging':c['daily']['staging'],
                   'board':c['daily']['owner'],'controller_pid':os.getpid(),'controller_identity':caller,
                   'start_at':slot['start_at'],'end_at':slot['end_at'],'shared_lock':slot['shared_lock'],'predecessors':slot['predecessors'],
                   'joint_control_source':ref,'queue_clearance':signed_queue}
        day_slot = seal(job/'DAILY_SLOT.json',release)
        argv = [str(PY),'-B','-u',c['daily']['launcher']['path'],'run-inherited','--slot',day_slot['path'],
                '--slot-sha256',day_slot['sha256'],'--production-lease-fd',str(fd)]
        return argv,expires

    def start_month(fd, acquired, day_launch, plan):
        month_preflight(c,body_hash=False)
        checked(ref)
        dispatch = seal(job/'MONTH_DISPATCH.json',{'controller_pid':os.getpid(),'controller_identity':caller,
                        'fd':fd,'release':rel,'month':c['month'],'acquisition':acquired,'joint_slot':ref,
                        'daily_launch':day_launch,'daily_plan':plan,'queue_clearance':signed_queue})
        return [str(PY),'-I','-B',str(HERE/'month_worker.py'),str(job),dispatch['sha256']],expires

    return joined(job,REAL_LOCK,identity,stop,start_day,lambda pid:final_daily_plan(c,pid),start_month,
                  lambda label,out,plan:collect_real(c,label,out,plan),expires,synthetic=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('audit','synthetic','real'))
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--job')
    parser.add_argument('--fixture',type=Path)
    parser.add_argument('--wait-seconds',type=int,default=120)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'RUN_WITH_I_B')
    rel,c = load_release(args.release_sha256)
    stop = []
    for sig in SIGNALS:
        signal.signal(sig,lambda code,frame:stop.append(code))
    _, identity, available = runtime(c['installed'])
    if args.mode=='audit':
        need(args.job is args.fixture is None,'AUDIT_SCOPE')
        day = daily_module(c['daily']['launcher'])
        need(day.prospective_binding()==read(checked(c['daily']['staging'])),'DAY_STAGING_DRIFT')
        print(json.dumps({'release':rel,'pair':c['pair'],'month':month_preflight(c,body_hash=False),
                          'daily_owner_absent':not Path(c['daily']['owner']).exists(),'predecessor_readback':facts(read(STD/'MODERATOR_PREDECESSOR_RELEASE.json')['lock'],
                                                                                 identity,observed_openers(REAL_LOCK)),
                          'global_lock_opened':False,'production_started':False},ensure_ascii=False))
        return 0
    if args.mode=='synthetic':
        from synthetic_worker import synthetic
        return synthetic(args.fixture,rel,c,identity,stop)
    need(args.fixture is None and args.job and re.fullmatch('[a-zA-Z0-9_-]{1,55}',args.job)
         and 1<=args.wait_seconds<=900,'REAL_JOB_ARGUMENTS')
    dir = HERE/'controller_runs'
    dir.mkdir(exist_ok=True)
    need(dir.resolve()==dir,'CONTROLLER_JOURNAL_ALIAS')
    job = dir/args.job
    try:
        job.mkdir()
    except FileExistsError:
        print('DUPLICATE_RUN_REFUSED',file=sys.stderr)
        return 73
    return real(job,rel,c,identity,available,stop,args.wait_seconds)


if __name__=='__main__':
    try:
        sys.exit(main())
    except (ValueError,OSError,KeyError,TypeError,RuntimeError,SubprocessError) as err:
        print(str(err),file=sys.stderr)
        sys.exit(75)
