"""Run the exact 36/2015 and 56/2023 pair under one signed original lease."""
import argparse
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import re
import shutil
import signal
from subprocess import SubprocessError
import sys
import time
from types import FunctionType

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import (CONTRACT, DAY, DECISION, HERE, ISSUER, MONTH, MONTHLY,
                          PY, REAL_LOCK, RELEASE, SCHEMA, checked, load, need, pin, read, seal)
from pair_parent import SIGNALS, now, observed_openers, runtime
import joint_queue

MANIFEST = RELEASE
BASE = MONTHLY/'wave24'


def base():
    pinned = read(RELEASE)['files']['wave24_controller']
    need(Path(pinned['path'])==BASE/'coordinator.py','EXACT_PRIOR_COORDINATOR')
    previous = load('_wave24_proven_joint_controller',checked(pinned))
    sys.path.remove(str(BASE))
    return previous


_old = None


def prior():
    global _old
    if _old is None:
        _old = base()
    return _old


def adapted(f, **overrides):
    clone = FunctionType(f.__code__,f.__globals__|overrides,f.__name__,f.__defaults__,f.__closure__)
    clone.__kwdefaults__ = f.__kwdefaults__
    return clone


def load_release(digest):
    ref = pin(RELEASE)
    released = read(RELEASE)
    need(ref['sha256']==digest and released['schema']==SCHEMA and released['owner']==str(HERE),'PAIR_VERSION_PIN')
    for source in released['files'].values():
        checked(source)
    c = read(checked(released['files']['contract']))
    need(Path(released['files']['contract']['path'])==CONTRACT and c['pair']==[DAY,MONTH]
         and c['real_shared_lock_path']==str(REAL_LOCK),'EXACT_JOINT_CONTRACT')
    return ref,c


def month_preflight(c, *, body_hash):
    owners = [p for p in MONTHLY.glob(f'wave*/{MONTH}') if p!=Path(c['month']['owner'])]
    need(not owners,'DUPLICATE_MONTH_PRIVATE_OWNER')
    check = adapted(prior().month_preflight,CONTRACT=CONTRACT,MONTH=MONTH)
    return check(c,body_hash=body_hash)


def final_daily_plan(c, daily_pid):
    return prior().final_daily_plan(c,daily_pid)


def joined(*args,**kwargs):
    return prior().joined(*args,**kwargs)


def collect_real(c, role, settled, plan):
    return adapted(prior().collect_real,MONTH=MONTH,DAY=DAY)(c,role,settled,plan)


def read_daily(c):
    daily = prior().daily_module(c['daily']['launcher'])
    need(daily.prospective_binding()==read(checked(c['daily']['staging'])),'DAY_ORIGINAL_PRECHECK_DRIFT')
    return daily


def capacities(c, available, disk_usage, deadline):
    caps = c['resource_group']
    need(time.monotonic()<deadline and available()>=caps['rss']
         and all(disk_usage(Path(c[key]['owner']).parent).free>=caps['disk_reserve']+caps['output_bytes']
                 for key in ('month','daily')),'JOINT_RESOURCE_OR_TIME')


def slot_readback(job, request, caller, release, c, moment):
    marker = job/'JOINT_SLOT.sha256'
    ref = pin(job/'JOINT_SLOT.json')
    slot = read(checked(ref))
    start,finish = (joint_queue.time(slot[k]) for k in ('start_at','end_at'))
    need(marker.read_text().strip()==ref['sha256'] and slot['issuer_chat']==ISSUER and slot['decision']==DECISION
         and slot['request']==request and slot['controller_pid']==os.getpid() and tuple(slot['controller_identity'])==caller
         and slot['release']==release and slot['contract']==pin(CONTRACT) and slot['pair']==c['pair']
         and slot['shared_lock']==c['queue']['lock'] and start<=moment<finish,'EXACT_JOINT_ORDER_REQUIRED')
    return ref,slot,finish


def audit(c, release, identity, available):
    need(not Path(c['daily']['owner']).exists(),'DAY_BOARD_ALREADY_OWNED')
    daily = read_daily(c)
    facts = daily.predecessor_facts()
    need(facts==read(checked(c['queue']['daily55_predecessor'])),'DAY55_PREDECESSOR_DRIFT')
    native = read(checked(read(checked(c['queue']['technical_active']))['started']))
    active = read(checked(c['queue']['technical_active']))
    need(native['lock']==c['queue']['lock'],'TECH_ACTIVE_WRONG_LOCK')
    tech_wait = Path(active['started']['path']).with_name('WAIT.json')
    fiscal = Path(c['queue']['fiscal_home'])
    openers = observed_openers(REAL_LOCK)
    return {'release':release,'pair':c['pair'],'month':month_preflight(c,body_hash=False),
            'daily_owner_absent':True,'daily_pinned_predecessor':c['queue']['daily55_predecessor'],
            'technical_wait_present':tech_wait.is_file(),'fiscal_native_terminal_files_present':{
                f:(fiscal/f).is_file() for f in ('run-001/compute.exit.json','run-001/check.exit.json','VERIFICATION.json')},
            'known_original_lock_openers':openers,'actual_memory_available_bytes':available(),
            'actual_disk_free_bytes':shutil.disk_usage(HERE).free,
            'global_lock_opened':False,'production_started':False,'predecessor_acceptance_claimed':False}


def real(job, release, c, identity, available, stop, wait):
    caller = identity(os.getpid())
    formal = month_preflight(c,body_hash=False)
    need(not Path(c['daily']['owner']).exists(),'DAY_BOARD_ALREADY_OWNED')
    daily = read_daily(c)
    request = seal(job/'REQUEST.json',{'pid':os.getpid(),'identity':caller,'pair':c['pair'],'release':release,
                   'contract':pin(CONTRACT),'request_formal':formal,'at':now()})
    print(json.dumps({'request':request}),flush=True)
    until = time.monotonic()+wait
    while not (job/'JOINT_SLOT.sha256').is_file():
        need(not stop and time.monotonic()<until,'JOINT_SLOT_NOT_SUPPLIED')
        time.sleep(.2)
    moment = datetime.now(timezone.utc)
    ref,slot,finish = slot_readback(job,request,caller,release,c,moment)
    def queue(current):
        return joint_queue.validate(current,c['queue'],identity,observed_openers(REAL_LOCK))
    signed_queue = queue(slot)
    daily.checked_predecessors(slot)
    need(not stop,'STOP_BEFORE_SHARED_LOCK')
    deadline = time.monotonic()+(finish-moment).total_seconds()
    capacities(c,available,shutil.disk_usage,deadline)

    def start_day(fd, acquired):
        a = read(checked(acquired))
        need((a['device'],a['inode'])==(slot['shared_lock']['device'],slot['shared_lock']['inode']),'JOINT_FLOCK_INODE')
        current = read(checked(ref))
        need(queue(current)==signed_queue,'PREDECESSOR_RELEASE_CHANGED')
        daily.checked_predecessors(current)
        month_preflight(c,body_hash=True)
        capacities(c,available,shutil.disk_usage,deadline)
        child_slot = seal(job/'DAILY_SLOT.json',{
            'issuer_chat':ISSUER,'scope':DAY,'status':'RELEASED_FOR_THIS_SCOPE','staging':c['daily']['staging'],
            'board':c['daily']['owner'],'controller_pid':os.getpid(),'controller_identity':caller,
            'start_at':slot['start_at'],'end_at':slot['end_at'],'shared_lock':slot['shared_lock'],
            'predecessors':slot['predecessors'],'joint_control_source':ref,'queue_clearance':signed_queue})
        return [str(PY),'-B','-u',c['daily']['launcher']['path'],'run-inherited','--slot',child_slot['path'],
                '--slot-sha256',child_slot['sha256'],'--production-lease-fd',str(fd)],deadline

    def start_month(fd, acquired, launched, plan):
        month_preflight(c,body_hash=False)
        capacities(c,available,shutil.disk_usage,deadline)
        checked(ref)
        dispatch = seal(job/'MONTH_DISPATCH.json',{
            'controller_pid':os.getpid(),'controller_identity':caller,'fd':fd,'release':release,
            'month':c['month'],'acquisition':acquired,'joint_slot':ref,'daily_launch':launched,
            'daily_plan':plan,'queue_clearance':signed_queue})
        return [str(PY),'-I','-B',str(HERE/'month_worker.py'),str(job),dispatch['sha256']],deadline

    return joined(job,REAL_LOCK,identity,stop,start_day,lambda pid:final_daily_plan(c,pid),start_month,
                  lambda label,settled,plan:collect_real(c,label,settled,plan),deadline,synthetic=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('audit','synthetic','real'))
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--job')
    parser.add_argument('--fixture',type=Path)
    parser.add_argument('--wait-seconds',type=int,default=120)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'RUN_WITH_I_B')
    release,c = load_release(args.release_sha256)
    stop = []
    for sig in SIGNALS:
        signal.signal(sig,lambda code,frame:stop.append(code))
    _, identity, available = runtime(c['installed'])
    if args.mode=='audit':
        need(args.job is args.fixture is None,'AUDIT_SCOPE')
        print(json.dumps(audit(c,release,identity,available),ensure_ascii=False))
        return 0
    if args.mode=='synthetic':
        need(args.job is None,'SYNTHETIC_JOB_ONLY')
        from synthetic_worker import synthetic
        return synthetic(args.fixture,release,c,identity,stop)
    need(args.fixture is None and args.job and re.fullmatch('[a-zA-Z0-9_-]{1,55}',args.job)
         and 1<=args.wait_seconds<=900,'REAL_JOB_ARGUMENTS')
    directory = HERE/'controller_runs'
    directory.mkdir(exist_ok=True)
    need(directory.resolve()==directory,'CONTROLLER_JOURNAL_ALIAS')
    job = directory/args.job
    try:
        job.mkdir()
    except FileExistsError:
        print('DUPLICATE_RUN_REFUSED',file=sys.stderr)
        return 73
    return real(job,release,c,identity,available,stop,args.wait_seconds)


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except (ValueError,OSError,KeyError,TypeError,RuntimeError,SubprocessError) as err:
        print(str(err),file=sys.stderr)
        raise SystemExit(75)
