"""Reproduce a parent exit with an inherited lease still held by a real subprocess."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from pair_binding import PY,need,pin,read,seal
from predecessor import positive_release


def now():
    return datetime.now(timezone.utc).isoformat()


def main():
    root = HERE/'lease_gate_fixture'
    root.mkdir()
    lock = root/'synthetic-only.lock'
    lock.touch()
    st = lock.stat()
    order = {'shared_lock':{'path':str(lock),'device':st.st_dev,'inode':st.st_ino}}
    bound = FunctionType(positive_release.__code__,positive_release.__globals__|{'REAL_LOCK':lock})
    ready, finish = (root/name for name in ('CHILD_ALIVE.json','CHILD_RELEASE'))
    worker = '''
import json,os,sys,time
from pathlib import Path
ready,finish=map(Path,sys.argv[1:3])
with ready.open('x') as f:
    json.dump({'pid':os.getpid(),'fd':int(sys.argv[3]),'inode':os.fstat(int(sys.argv[3])).st_ino},f)
until=time.monotonic()+12
while not finish.exists() and time.monotonic()<until:
    time.sleep(.02)
'''
    launcher = '''
import fcntl,os,subprocess,sys
with open(sys.argv[1],'rb') as lease:
    fd=lease.fileno()
    fcntl.flock(fd,fcntl.LOCK_EX)
    subprocess.Popen([sys.executable,'-I','-B','-c',sys.argv[2],*sys.argv[3:5],str(fd)],pass_fds=(fd,),
                     stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)
print('LEAVING_LOCK_CONTEXT',flush=True)
'''
    command = [str(PY),'-I','-B','-c',launcher,str(lock),worker,str(ready),str(finish)]
    p = subprocess.Popen(command,stdout=subprocess.PIPE,text=True)
    stdout,_ = p.communicate(timeout=10)
    waited = {'source':'OWN_SUBPROCESS_WAIT','exit_code':p.returncode,'pid':p.pid,'identity':['synthetic',p.pid],'exited_at':now()}
    owner = {'pid':p.pid,'identity':waited['identity'],'path':str(lock),'device':st.st_dev,'inode':st.st_ino}
    limit = time.monotonic()+5
    while not ready.is_file() and time.monotonic()<limit:
        time.sleep(.03)
    child = read(ready)
    need(p.returncode==0 and stdout.strip()=='LEAVING_LOCK_CONTEXT' and child['inode']==st.st_ino,'SYNTHETIC_PARENT_WAIT')

    def acquire():
        start = None
        with lock.open('rb') as f:
            try:
                fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                pass
            else:
                start = now()
        return {'method':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','path':str(lock),'device':st.st_dev,'inode':st.st_ino,
                'acquired':start is not None,'closed':True,'pid':os.getpid(),'acquired_at':start,'closed_at':now(),
                'observed_other_openers_after_close':[] if start else [child['pid']]}

    def refuse(probe, message):
        try:
            bound(order,owner,waited,probe,[])
        except ValueError as exc:
            need(message in str(exc),'WRONG_PREDECESSOR_MISMATCH')
            return str(exc)
        raise ValueError('FALSE_RELEASE_ACCEPTED')

    try:
        still_held = acquire()
        need(still_held['acquired'] is False,'DESCENDANT_DROPPED_SHARED_DESCRIPTOR')
        denial = refuse(still_held,'POST_TERMINAL_POSITIVE_RELEASE_PROBE_REQUIRED')
    finally:
        finish.touch()
    limit = time.monotonic()+6
    after = acquire()
    while not after['acquired'] and time.monotonic()<limit:
        time.sleep(.04)
        after = acquire()
    need(after['acquired'] is True,'SYNTHETIC_DESCENDANT_LEASE_NOT_RELEASED')
    bound(order,owner,waited,after,[])
    wrong_inode = refuse(after|{'inode':st.st_ino+1},'PREDECESSOR_LOCK_IDENTITY')
    early = refuse(after|{'acquired_at':'2000-01-01T00:00:00+00:00'},'POST_TERMINAL_POSITIVE_RELEASE_PROBE_REQUIRED')
    print(json.dumps(seal(root/'EVIDENCE.json',{'status':'PASS','original_scope_execution':False,
          'synthetic_launcher_wait':waited,'synthetic_launcher_stdout':stdout,'child':pin(ready),'held_after_exit':still_held,
          'refused_while_child_holds':denial,'validated_after_explicit_acquire_close':after,'wrong_inode_refused':wrong_inode,
          'probe_before_wait_refused':early,'production_lock_opened':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
