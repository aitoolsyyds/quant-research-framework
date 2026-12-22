"""Observe the original month worker through its own terminal records."""
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
W23 = HERE.parent
MONTHLY = W23.parent
SCOPE = 'month61.43.2014'
RUN = MONTHLY/'wave22'/SCOPE
OUT = RUN/'runs'/SCOPE
STATE = RUN/'native_state/attempts'/SCOPE
JOB = W23/'controller_runs/mp43_dp54_20261208_1515'
PARENT, MONTH_WRAPPER, NATIVE_COMPUTE = 26026,27501,27506
sys.path.insert(0,str(MONTHLY/'wave17'))
from pair_parent import REAL_LOCK,need,pin,read,seal


def openers(path):
    p = subprocess.run(['lsof','-nP','-Fpf','--',str(path)],capture_output=True,text=True,timeout=8)
    need(p.returncode in (0,1) and not p.stderr,'OS_LOCK_METADATA_READ_FAILED')
    ids = {}
    pid = None
    for line in p.stdout.splitlines():
        if line.startswith('p') and line[1:].isdecimal():
            pid = int(line[1:]); ids[pid] = []
        if line.startswith('f') and line[1:].isdecimal() and pid is not None:
            ids[pid].append(int(line[1:]))
    return ids


def status():
    rows = subprocess.check_output(['ps','-ww','-axo','pid,ppid,pgid,stat,rss,time,command'],text=True)
    observed = {}
    # Only retain this process lineage, including the current B adapter when it starts.
    ancestors = {PARENT,MONTH_WRAPPER,NATIVE_COMPUTE}
    prefixes = (str(STATE),str(JOB),str(RUN))
    for line in rows.splitlines()[1:]:
        pid,ppid,pgid,state,rss,cpu,cmd = line.split(maxsplit=6)
        pid,ppid,pgid = int(pid),int(ppid),int(pgid)
        if pid in ancestors or ppid in ancestors or (ppid!=os_pid and any(s in cmd for s in prefixes) and 'Python' in cmd):
            observed[pid] = {'pid':pid,'ppid':ppid,'pgid':pgid,'state':state,'rss_kib':int(rss),'cpu_time':cpu}
    return observed


def main():
    launched = read(JOB/'month.launch.json')
    global_lease = read(JOB/'LOCK_ACQUIRED.json')
    private = read(JOB/'MONTH_PRIVATE_LOCK.json')
    launch_input = read(STATE/'compute-001/adapter_launched.json')
    need(launched['pid']==MONTH_WRAPPER and launched['parent']==global_lease['pid']==PARENT
         and private['pid']==MONTH_WRAPPER and private['shared_fd']==launched['inherited_fd']==global_lease['fd']==3
         and global_lease['inode']==103179891 and private['inode']!=global_lease['inode']
         and launch_input['pid']==NATIVE_COMPUTE and launch_input['adapter_pid']==27508,'ORIGINAL_ACTIVE_IDENTITY_DRIFT')
    samples = HERE/'LIVE_OBSERVATION.jsonl'
    settled_files = (JOB/'month.exit.json',JOB/'RESULT.json')
    missing_parent = 0
    with samples.open('x') as f:
        while True:
            ids = status()
            record = {'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
                      'processes':list(ids.values()),'global_fd_holders':openers(REAL_LOCK),
                      'private_fd_holders':openers(Path(private['path'])),
                      'commits':len(list((OUT/'baseline').glob('*/commit.json'))),
                      'compute_wait_exists':(STATE/'compute-001/exit.json').is_file(),
                      'B_wait_exists':(STATE/'check-001/exit.json').is_file(),
                      'outer_wait_exists':settled_files[0].is_file(),'pair_result_exists':settled_files[1].is_file()}
            print(json.dumps(record,ensure_ascii=False),file=f,flush=True)
            if all(p.is_file() for p in settled_files):
                try:
                    month,joint = map(read,settled_files)
                except json.JSONDecodeError:
                    time.sleep(.3)
                    continue
                need(month['source']=='OWN_SUBPROCESS_WAIT' and month['pid']==MONTH_WRAPPER
                     and month==joint['waits']['month'],'ORIGINAL_TERMINAL_MISMATCH')
                proof = seal(HERE/'OBSERVED_TERMINAL.json',{'status':'REAL_TERMINAL_READ_BACK','live_samples':pin(samples),
                             'terminal':[pin(p) for p in settled_files],'positive_native_lock_probed_here':False,
                             'month_exit':month['native_exit'],'joint_status':joint['status'],'last_sample':record})
                print(json.dumps(proof,ensure_ascii=False))
                return 0
            missing_parent = 0 if PARENT in ids or MONTH_WRAPPER in ids else missing_parent+1
            if missing_parent>=3:
                seal(HERE/'OBSERVED_TERMINAL.json',{'status':'MISSING_ORIGINAL_WAIT_AFTER_EXIT','live_samples':pin(samples),
                     'last_sample':record,'positive_native_lock_probed_here':False})
                return 1
            time.sleep(5)


if __name__=='__main__':
    from os import getpid
    os_pid = getpid()
    sys.exit(main())
