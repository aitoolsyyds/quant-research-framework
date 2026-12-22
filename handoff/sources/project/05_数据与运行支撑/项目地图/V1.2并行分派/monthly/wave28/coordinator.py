"""Join the two frozen native writers after actual shared-lease predecessors close."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import shutil
import signal
from subprocess import SubprocessError
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
from production_binding import CONTRACT, DAY, HERE, ISSUER, MONTH, MONTHLY, PY, REAL_LOCK, RELEASE, SCHEMA, checked, load, need, pin, read, seal
from pair_parent import SIGNALS, now, observed_openers, runtime
from controller_hooks import hooks
import queue_next


def load_release(digest):
    ref = pin(RELEASE)
    data = read(RELEASE)
    need(ref['sha256']==digest and data['schema']==SCHEMA and data['owner']==str(HERE),'EXACT_JOINT_RELEASE_PIN')
    for ref2 in data['files'].values():
        checked(ref2)
    need(Path(data['files']['contract']['path'])==CONTRACT,'JOINT_CONTRACT_OWNER')
    contract = read(CONTRACT)
    need(contract['pair']==[DAY,MONTH] and contract['daily']['scope']==DAY and contract['month']['scope']==MONTH
         and contract['real_shared_lock_path']==str(REAL_LOCK),'EXACT_PAIR_SCOPE')
    return ref,contract


def engine(c):
    return hooks(read(checked(c['monthly_interface'])),c)


def month_preflight(c, *, body_hash):
    need(not [p for p in MONTHLY.glob(f'wave*/{MONTH}') if p!=Path(c['month']['owner'])],'DUPLICATE_MONTH_PRIVATE_OWNER')
    return engine(c).month_preflight(c,body_hash=body_hash)


def final_daily_plan(c, pid):
    return engine(c).final_daily_plan(c,pid)


def daily_entry(c):
    path = checked(c['daily']['launcher'])
    sys.path.insert(0,str(path.parent))
    try:
        entry = load('_exact_peer_native_launcher',path)
    finally:
        sys.path.remove(str(path.parent))
    need(entry.prospective_binding()==read(checked(c['daily']['staging']))
         and entry.predecessor_facts()==read(checked(c['queue']['previous_daily'])),'DAY_ORIGINAL_PREFLIGHT_DRIFT')
    return entry


def capacities(c, available, disk_usage, deadline):
    cap = c['resource_group']
    need(time.monotonic()<deadline and available()>=cap['rss'] and
         all(disk_usage(Path(c[k]['owner']).parent).free>=cap['disk_reserve']+cap['output_bytes'] for k in ('month','daily')),
         'JOINT_RESOURCE_OR_TIME')


def signed_slot(job, caller, request, rel, c):
    ref = pin(job/'JOINT_SLOT.json')
    slot = read(checked(ref))
    start, end = [queue_next.timestamp(slot[k]) for k in ('start_at','end_at')]
    moment = datetime.now(timezone.utc)
    need((job/'JOINT_SLOT.sha256').read_text().strip()==ref['sha256'] and slot['issuer_chat']==ISSUER
         and slot['decision']==c['decision'] and slot['controller_pid']==os.getpid()
         and tuple(slot['controller_identity'])==caller and slot['request']==request and slot['release']==rel
         and slot['contract']==pin(CONTRACT) and slot['pair']==c['pair']
         and slot['shared_lock']==c['queue']['lock'] and start<=moment<end,'EXACT_SIGNED_JOINT_SLOT_REQUIRED')
    return ref,slot,time.monotonic()+(end-moment).total_seconds()


def real(job, rel, c, identity, available, stop, wait):
    caller = identity(os.getpid())
    need(caller and not Path(c['daily']['owner']).exists(),'FRESH_DAILY_BOARD_REQUIRED')
    daily = daily_entry(c)
    preflight = month_preflight(c,body_hash=False)
    request = seal(job/'REQUEST.json',{'pid':os.getpid(),'identity':caller,'pair':c['pair'],'release':rel,
                                     'contract':pin(CONTRACT),'request_formal':preflight,'at':now()})
    print(json.dumps({'request':request}),flush=True)
    until = time.monotonic()+wait
    while not (job/'JOINT_SLOT.sha256').is_file():
        need(not stop and time.monotonic()<until,'JOINT_SLOT_NOT_SUPPLIED')
        time.sleep(.2)
    ref,slot,deadline = signed_slot(job,caller,request,rel,c)
    def predecessors(order):
        result = queue_next.validate(order,c['queue'],identity,observed_openers(REAL_LOCK))
        daily.checked_predecessors(order)
        return result
    queue = predecessors(slot)
    need(not stop,'STOP_BEFORE_SHARED_LEASE')
    capacities(c,available,shutil.disk_usage,deadline)
    def start_day(fd,acquired):
        a = read(checked(acquired))
        current = read(checked(ref))
        need(all(a[k]==slot['shared_lock'][k] for k in ('device','inode')) and predecessors(current)==queue,
             'JOINT_LOCK_OR_PREDECESSOR_CHANGED')
        month_preflight(c,body_hash=True)
        capacities(c,available,shutil.disk_usage,deadline)
        day = seal(job/'DAILY_SLOT.json',{'issuer_chat':ISSUER,'scope':c['daily']['scope'],'status':'RELEASED_FOR_THIS_SCOPE',
             'staging':c['daily']['staging'],'board':c['daily']['owner'],'controller_pid':os.getpid(),
             'controller_identity':caller,'start_at':slot['start_at'],'end_at':slot['end_at'],'shared_lock':slot['shared_lock'],
             'predecessors':slot['predecessors'],'joint_control_source':ref,'queue_clearance':queue})
        return [str(PY),'-B','-u',c['daily']['launcher']['path'],'run-inherited','--slot',day['path'],
                '--slot-sha256',day['sha256'],'--production-lease-fd',str(fd)],deadline
    def start_month(fd,acquired,launched,plan):
        month_preflight(c,body_hash=False)
        capacities(c,available,shutil.disk_usage,deadline)
        checked(ref)
        event = seal(job/'MONTH_DISPATCH.json',{'controller_pid':os.getpid(),'controller_identity':caller,'fd':fd,
                    'release':rel,'month':c['month'],'acquisition':acquired,'joint_slot':ref,
                    'daily_launch':launched,'daily_plan':plan,'queue_clearance':queue})
        return [str(PY),'-I','-B',str(HERE/'month_worker.py'),str(job),event['sha256']],deadline
    native = engine(c)
    return native.joined(job,REAL_LOCK,identity,stop,start_day,lambda pid:native.final_daily_plan(c,pid),start_month,
                         lambda role,settled,plan:native.collect_real(c,role,settled,plan),deadline,synthetic=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode',choices=('audit','real'))
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--job')
    parser.add_argument('--wait-seconds',type=int,default=120)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    rel,c = load_release(args.release_sha256)
    _,identity,available = runtime(c['installed'])
    if args.mode=='audit':
        need(args.job is None,'AUDIT_HAS_NO_PRODUCTION_JOB')
        daily_entry(c)
        from prepare_predecessors import evidence
        openers = observed_openers(REAL_LOCK)
        capacity_ok = available()>=c['resource_group']['rss']
        print(json.dumps({'release':rel,'pair':c['pair'],'month':month_preflight(c,body_hash=False),
                          'predecessors':evidence(c['queue'],identity=identity,openers=openers),
                          'free_memory_at_least_budget':capacity_ok,'disk_free_bytes':{
                              k:shutil.disk_usage(Path(c[k]['owner']).parent).free for k in ('daily','month')},
                          'day_owner_exists':Path(c['daily']['owner']).exists(),
                          'production_started':False},ensure_ascii=False))
        return 0
    need(args.job and re.fullmatch('[a-zA-Z0-9_-]{1,55}',args.job) and 1<=args.wait_seconds<=900,'EXACT_JOB_AND_WAIT')
    stop = []
    for sig in SIGNALS:
        signal.signal(sig,lambda code,_frame:stop.append(code))
    runs = HERE/'controller_runs'
    runs.mkdir(exist_ok=True)
    need(runs.resolve()==runs,'JOINT_JOB_ALIAS')
    job = runs/args.job
    try:
        job.mkdir()
    except FileExistsError:
        print('DUPLICATE_RUN_REFUSED',file=sys.stderr)
        return 73
    return real(job,rel,c,identity,available,stop,args.wait_seconds)


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except (ValueError,OSError,KeyError,TypeError,RuntimeError,SubprocessError) as error:
        print(str(error),file=sys.stderr)
        raise SystemExit(75)
