
from pathlib import Path
from hashlib import sha256
from datetime import datetime, timezone
import json,os,subprocess,sys
home=Path(__file__).resolve().parent
mode=sys.argv[1]
def print_out(obj, rc=0):
    print(json.dumps(obj)); raise SystemExit(rc)
def at():
    return datetime.now(timezone.utc).isoformat()
def load(path):
    return json.loads(path.read_bytes())
def key(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
def store(path, value):
    with path.open('x') as f:json.dump(value,f)
    return key(path)
settings=load(home/'mode.json')
with (home/'calls.log').open('a') as f:f.write(mode+'\n')
scope='cross26.00.2017'
segment='000_008'
ino={'path':str(home/'distinct-private-inode'),'device':7,'inode':99}
slot=home/'SLOT-attempt-001.json'
attempt=home/'attempt-001'
if mode=='preflight':
    if settings['mode']=='pending':
        print_out(dict(status='WAIT_ACTUAL_DAILY01_2024_MONTH31_2018_FORMAL_AND_SAME_INODE_RELEASE',
                       production_started=False, production_lock_opened=False,formal_credit=0),75)
    if settings['mode']=='failure-before-issue':
        print_out(dict(status='CROSS26_2017_MANAGED_REFUSED_PRESERVE',reason='NONZERO_OR_NONACTUAL_PARENT_WAIT',
                       production_started=False, production_lock_opened=False,formal_credit=0),75)
    payload=dict(scope=scope,segment=segment,shared_lock=ino,daily_month=dict(formal_at=at()),
                fixture_only=True,formal_credit=0,precondition=key(home/'precondition.json'))
    print_out(dict(status='STAGE_TEMPLATE_ONLY_READY_FOR_ORIGINAL_COORDINATOR',slot_fields=payload,
                   production_started=False,production_lock_opened=False,formal_credit=0))
if mode=='native-child':
    print_out({'private_fixture_only':True,'native_pid':os.getpid()},17 if settings['mode']=='real-a-failure' else 0)
assert sys.argv[2]==key(slot)['sha256']
if mode=='dispatch':
    attempt.mkdir()
    args=[sys.executable,'-I','-B',str(Path(__file__).resolve()),'native-child',key(slot)['sha256']]
    with (attempt/'native.stdout').open('xb') as out,(attempt/'native.stderr').open('xb') as err:
        p=subprocess.Popen(args,stdout=out,stderr=err)
        start=store(attempt/'LAUNCH.json',{'source':'ACTUAL_CHILD_LAUNCH','scope':scope,'segment':segment,
            'pid':p.pid,'argv':args,'slot':key(slot),'at':at()})
        code=p.wait()
    w=store(attempt/'WAIT.json',{'source':'ACTUAL_PARENT_WAIT','scope':scope,'segment':segment,'native_exit':code,
        'pid':p.pid,'launch':start,'stdout':key(attempt/'native.stdout'),'stderr':key(attempt/'native.stderr'),'at':at()})
    print_out({'actual_child_exit':code,'parent_wait':w,'formal_credit':0},code)
assert mode=='read-and-close'
w=key(attempt/'WAIT.json')
assert load(attempt/'WAIT.json')['native_exit']==0
if not (attempt/'NATIVE_TERMINAL_READBACK.json').exists():
    completed=store(attempt/'PRIVATE_COMPLETED.json',{'fixture_only':True})
    release=store(attempt/'SAME_INODE_RELEASE.json',ino|{'source':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','scope':scope,
        'segment':segment,'acquired':True,'closed':True,'parent_wait':w,'completion':completed})
    store(attempt/'NATIVE_TERMINAL_READBACK.json',{'status':'ACTUAL_CROSS26_2017_00_000_008_PARENT_AND_AB_SAME_INODE_CLOSED',
        'scope':scope,'segment':segment,'full_bucket_year':False,'keys':16484,'fixed_HELD_samples':46,'formal_credit':0,
        'native_wait':w,'same_inode_release':release,'completion':completed})
ref=key(attempt/'NATIVE_TERMINAL_READBACK.json')
print_out(load(attempt/'NATIVE_TERMINAL_READBACK.json')|{'native_terminal_readback':ref})
