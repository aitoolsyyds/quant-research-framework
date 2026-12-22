"""Main controller only. Issue a fresh paired slot from verified physical receipts."""
import argparse
from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

sys.path.insert(0,str(Path(__file__).resolve().parent))
import coordinator
import queue_next
from prepare_predecessors import evidence
from production_binding import CONTRACT, HERE, ISSUER, PY, REAL_LOCK, checked, need, pin, read, seal
from pair_parent import observed_openers, runtime


def now():
    return datetime.now(timezone.utc)


def wait_for_request(process,path):
    deadline = time.monotonic()+45
    while time.monotonic()<deadline and process.poll() is None:
        if path.is_file():
            try:
                return read(path)
            except json.JSONDecodeError:
                pass
        time.sleep(.1)
    raise ValueError('ACTUAL_PAIR_REQUEST_MISSING')


def track_release(path,wait,lock,tracked):
    need(set(tracked).isdisjoint(observed_openers(REAL_LOCK)),'JOINT_NATIVE_OWNER_STILL_HAS_DESCRIPTOR')
    with REAL_LOCK.open('rb') as lease:
        fcntl.flock(lease.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        st = os.fstat(lease.fileno())
        need((st.st_dev,st.st_ino)==(lock['device'],lock['inode']),'JOINT_RELEASE_WRONG_INODE')
        acquired = now().isoformat()
    return seal(path,lock|{'source':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','native_parent_wait':wait,
                          'acquired_at':acquired,'closed_at':now().isoformat(),'acquired':True,'closed':True})


def launch(c,release,ready,jobname,identity,available):
    runs = HERE/'controller_runs'
    job = runs/jobname
    receipt_root = HERE/'controller_dispatch'
    box = receipt_root/jobname
    need(runs.resolve()==runs and receipt_root.resolve()==receipt_root and not job.exists() and not box.exists(),
         'EXISTING_OR_ALIASED_JOB_OWNER')
    need(not observed_openers(REAL_LOCK),'PRODUCTION_LEASE_CURRENTLY_HELD')
    coordinator.capacities(c,available,coordinator.shutil.disk_usage,time.monotonic()+45)
    receipt_root.mkdir(exist_ok=True)
    box.mkdir()
    entries = []
    for j,(entry,proof) in enumerate(ready['unsigned_entries_and_resolutions'],1):
        ref = seal(box/f'PREDECESSOR_{j:02}.json',proof)
        entries.append(entry|{'verified_terminal_and_release':ref})
    queue = {'predecessors':entries,'shared_lock':c['queue']['lock']}
    audit_queue = queue|{'start_at':now().isoformat()}
    result = queue_next.validate(audit_queue,c['queue'],identity,observed_openers(REAL_LOCK))
    coordinator.daily_entry(c).checked_predecessors(audit_queue)
    seal(box/'PREDECESSOR_READBACK.json',queue|{'verified':result,'release':release})
    cmd = [str(PY),'-I','-B',str(HERE/'coordinator.py'),'real','--release-sha256',release['sha256'],
           '--job',jobname,'--wait-seconds','120']
    out,err = box/'joint.stdout',box/'joint.stderr'
    slot_ref = failure = None
    with out.open('xb') as stdout,err.open('xb') as stderr:
        child = subprocess.Popen(cmd,stdout=stdout,stderr=stderr)
        try:
            seal(box/'JOINT_LAUNCH.json',{'at':now().isoformat(),'pid':child.pid,'command':cmd,
                                         'formal_fiscal_acceptance':result['fiscal']['formal_receipt']})
            request_path = job/'REQUEST.json'
            request = wait_for_request(child,request_path)
            need(request['pid']==child.pid and tuple(request['identity'])==identity(child.pid)
                 and request['release']==release and request['contract']==pin(CONTRACT) and request['pair']==c['pair'],
                 'LIVE_REQUEST_IDENTITY_OR_RELEASE_DRIFT')
            start = now()
            slot = queue|{'issuer_chat':ISSUER,'decision':c['decision'],'controller_pid':child.pid,
                'controller_identity':request['identity'],'request':pin(request_path),'release':release,
                'contract':pin(CONTRACT),'pair':c['pair'],'start_at':start.isoformat(),
                'end_at':(start+timedelta(minutes=75)).isoformat()}
            queue_next.validate(slot,c['queue'],identity,observed_openers(REAL_LOCK))
            slot_ref = seal(job/'JOINT_SLOT.json',slot)
            with (job/'JOINT_SLOT.sha256').open('x') as marker:
                marker.write(slot_ref['sha256']+'\n')
                marker.flush()
                os.fsync(marker.fileno())
            code = child.wait()
        except (Exception,KeyboardInterrupt) as error:
            failure = str(error) or type(error).__name__
            if child.poll() is None:
                child.terminate()
            code = child.wait()
    response = job/'RESULT.json'
    outcome = pin(response) if response.is_file() else None
    wait_owner = job if job.is_dir() else box
    wait = seal(wait_owner/'WAIT.json',{'at':now().isoformat(),'pid':child.pid,'source':'ACTUAL_PARENT_WAIT',
        'native_exit':code,'controller_result':outcome,'stdout':pin(out),'stderr':pin(err),'issuer_error':failure})
    body = read(checked(outcome)) if outcome else {}
    released = None
    if body.get('shared_fd_closed') and (body.get('drain') or {}).get('all_other_openers_gone'):
        pids = [child.pid,*[ref['pid'] for ref in body['waits'].values()]]
        released = track_release(box/'JOINT_SAME_LOCK_RELEASE.json',wait,queue['shared_lock'],pids)
    if code==0 and failure is None:
        need(slot_ref and outcome and released and body['status']=='PASS_PAIR' and body['production'],
             'PAIR_DID_NOT_SETTLE_WITH_RELEASE')
        handoff = {'fiscal_terminal':entries[-1]['verified_terminal_and_release'],
            'pair_disposition':'PAIR_RELEASED_BEFORE_CURRENT_SEGMENT','queue_order':[entries[-1]['scope'],c['pair']],
            'pair_result':outcome,'pair_joint_slot':slot_ref,'pair_parent_wait':wait,'pair_same_lock_release':released}
        print(json.dumps(seal(box/'CROSS096_INPUT.json',handoff),ensure_ascii=False))
        return 0
    print(json.dumps({'status':'PAIR_NOT_AVAILABLE_FOR_CROSS096','parent_wait':wait,'original_exit':code,
                      'result':outcome,'same_inode_release_if_proved':released,'issuer_error':failure},ensure_ascii=False))
    return code if code>0 else 75


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release-sha256',required=True)
    parser.add_argument('--fiscal-release',type=Path)
    parser.add_argument('--fiscal-formal',type=Path)
    parser.add_argument('--job')
    parser.add_argument('--execute',action='store_true')
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'REQUIRE_I_B')
    release,c = coordinator.load_release(args.release_sha256)
    _,identity,available = runtime(c['installed'])
    openers = observed_openers(REAL_LOCK)
    ready = evidence(c['queue'],args.fiscal_release.resolve() if args.fiscal_release else None,
                     args.fiscal_formal.resolve() if args.fiscal_formal else None,identity=identity,openers=openers)
    if ready['missing'] or not args.execute:
        print(json.dumps(ready,ensure_ascii=False))
        return 75 if ready['missing'] else 0
    need(args.job and re.fullmatch('[a-zA-Z0-9_-]{1,55}',args.job),'FRESH_EXACT_JOB_NAME')
    return launch(c,release,ready,args.job,identity,available)


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except (ValueError,OSError,KeyError,TypeError,RuntimeError,subprocess.SubprocessError) as error:
        print(str(error),file=sys.stderr)
        raise SystemExit(75)
