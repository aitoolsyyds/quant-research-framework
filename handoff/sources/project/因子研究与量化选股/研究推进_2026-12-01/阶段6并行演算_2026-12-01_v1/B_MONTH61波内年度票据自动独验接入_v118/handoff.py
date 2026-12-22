"""Adopt immutable A104 annual tickets through the frozen annual comparator."""
from datetime import datetime, timezone
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import NamedTemporaryFile
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A104=NUM/'A_MONTH61后续波次通用运行与03_04准备_v104'
B108=NUM/'B_MONTH61后续60桶通用结果比较准备_v108'
PLAN=A104/'waves/b03_b04_2010_2025'
CODE_SHA='4463a86ac0a6b01c30809897e2b4f06915c75f68a9d6b82e6b678afb4691cb43'
PLAN_SHA='11736f4f982fcd14fbf2e03c7f9a538758fa26bca462498906e1b6140b586b4b'
PLAN_MANIFEST_SHA='edaa2137074eb4eb0351073f577a96d4710361581d1de160e08edf9dd7524409'
KERNEL_SHA='e1e98bb07f0bc649b18e52d3f1bae63185e59a2d8fe157f4475fa6eb8247ff26'
TICKET='A104_COMPARISON_TICKET_UNDER_EXACT_WAVE'
SLOTS=tuple((b,y) for y in range(2010,2026) for b in (3,4))
CAP=64*2**20

def need(ok,why):
    if not ok:
        raise ValueError(why)

def path_of(ref):
    need(type(ref) is dict and set(ref)=={'path','bytes','sha256'} and type(ref['bytes']) is int
         and 0<ref['bytes']<=CAP and re.fullmatch(r'[0-9a-f]{64}',ref['sha256']),
         'EXACT_CONTROL_PIN')
    p=Path(ref['path'])
    need(p.is_absolute() and p==p.resolve(),'CANONICAL_PIN_PATH')
    return p

def pin(path,data):
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())

class Controls:
    def __init__(self):
        self.bytes=0
    def small(self,p,limit=2**20):
        need(p.is_absolute() and p==p.resolve(),'CANONICAL_METADATA')
        pre=p.stat()
        need(0<pre.st_size<=limit and self.bytes+pre.st_size<=CAP,'HANDOFF_CONTROL_CAP')
        with p.open('rb') as f:
            data=f.read(pre.st_size+1)
            post=os.fstat(f.fileno())
        self.bytes+=len(data)
        ident=lambda s:(s.st_dev,s.st_ino,s.st_mtime_ns,s.st_size)
        need(len(data)==pre.st_size and ident(pre)==ident(post)==ident(p.stat()),'IMMUTABLE_METADATA_REQUIRED')
        return data
    def exact(self,p,h,limit=2**20):
        data=self.small(p,limit)
        actual=pin(p,data)
        need(actual['sha256']==h,'EXACT_HASH:'+p.name)
        return data,actual
    def declared(self,ref,p,h=None):
        need(path_of(ref)==p and (h is None or ref['sha256']==h),'EXPECTED_CONTROL_LOCATION_OR_VERSION')
        data,actual=self.exact(p,ref['sha256'])
        need(actual==ref,'EXPECTED_CONTROL_BYTES')
        return data

def atomic(p,obj):
    data=(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':'))+'\n').encode()
    with NamedTemporaryFile(dir=p.parent,delete=False) as f:
        temp=Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            os.link(temp,p)
        finally:
            temp.unlink()
    return pin(p,data)

def tag(slot):
    return f'{slot[0]:02}_{slot[1]}'

def expected_paths(archive,slot):
    need(slot in SLOTS and re.fullmatch(r'[a-z0-9_]{3,40}',archive),'OWN_WAVE_SLOT_ONLY')
    product=A104/'runs'/archive/f'job_{tag(slot)}'
    return product, PLAN/archive/'native'

def open_root(c,p,h):
    need(p.parent==CTL and p.name.endswith('.json'),'CONTROLLER_INDEX_ONLY')
    raw,root=c.exact(p,h)
    value=json.loads(raw)
    need(value['status']=='A101_EXACT_WAVE_JOBS_RELEASED'
         and value['wave_contract']=='A104_EXACT_MONTH61_WAVE_V1'
         and value['effect_authorized'] is False and value['baseline_A92_unchanged'] is True
         and value['max_parallel_processes']==2 and value['keys']==886452 and value['samples']==46848,
         'EXACT_03_04_NUMERICAL_WAVE')
    choice=value['comparison']
    need(choice['mode']=='SERIAL_AFTER_COMPLETE_YEAR' and choice['max_parallel']==1
         and choice['efficacy'] is False and choice['automatic_numeric_comparison_authorized'] is True,
         'EXPLICIT_WAVE_COMPARISON_ADOPTION')
    here=Path(__file__).resolve()
    c.declared(choice['comparator'],here)
    code=json.loads(c.declared(value['A104_manifest'],A104/'code_manifest.json',CODE_SHA))
    runner,=code['files']
    c.declared(runner,A104/'wave_run.py')
    manifest=json.loads(c.declared(value['wave_plan_manifest'],PLAN/'plan_manifest.json',PLAN_MANIFEST_SHA))
    wave=json.loads(c.declared(value['wave_plan'],PLAN/'wave_plan.json',PLAN_SHA))
    need(manifest['plan']==value['wave_plan'] and wave['config']==value['wave_config']
         and wave['prepared_body_opens']==wave['factor_effect_calls']==0,
         'FROZEN_A104_WAVE_PLAN')
    production={(j['bucket'],j['year']):j for j in wave['ordered_jobs']}
    releases={(j['bucket'],j['year']):j for j in value['releases']}
    need(set(production)==set(releases)==set(SLOTS)
         and len(value['releases'])==len(wave['ordered_jobs'])==len(SLOTS)
         and sum(j['expected_keys'] for j in production.values())==value['keys']
         and sum(j['oracle_anchor_count'] for j in production.values())==value['samples']
         and set(value['bucket_independent_expected_ready'])=={'3','4'},'ALL_32_EXACT_JOBS')
    for slot,job in production.items():
        entry=releases[slot]
        ref={k:entry[k] for k in ('path','bytes','sha256')}
        need(path_of(ref).parent==CTL and entry['keys']==job['expected_keys']
             and job['route']=='D74_BASE_A92' and job['overlay_keys']==0,'EXACT_BASE_ANNUAL_RELEASE')
    for b in ('3','4'):
        e=path_of(value['bucket_independent_expected_ready'][b])
        need(e==NUM/'B_MONTH61后续60桶通用独立预期准备_v101'/'wave_03_04_public_v116'/f'bucket_{int(b):02}'/'EXPECTED_READY.json',
             'ONLY_EXPECTED_B117_BUCKET_ARTIFACTS')
    expected_paths(value['archive'],SLOTS[0])
    return root,value,production

def parse_ticket(c,p,root,choice,slot,expected,archive):
    result_root,_=expected_paths(archive,slot)
    need(p==result_root/'comparison_ticket.json','EXACT_DERIVED_TICKET_LOCATION')
    raw=c.small(p)
    t=json.loads(raw)
    need(set(t)=={'status','production_release_index','comparator','max_parallel_comparators','efficacy',
                  'bucket','independent_expected_ready_sha256','years','commits'}
         and t['status']==TICKET and t['production_release_index']==root
         and t['comparator']==choice['comparator'] and t['max_parallel_comparators']==1 and t['efficacy'] is False
         and t['bucket']==slot[0] and t['independent_expected_ready_sha256']==expected['sha256']
         and len(t['years'])==1,'EXACT_A104_COMPARISON_TICKET')
    item,=t['years']
    need(set(item)=={'bucket','year','job_id','result_ready','manifest','production_result'}
         and (item['bucket'],item['year'])==slot and item['job_id']==tag(slot)
         and [path_of(item[k]) for k in ('result_ready','manifest','production_result')]
               ==[result_root/k for k in ('RESULT_READY.json','delivery_manifest.json','production_result.json')],
         'EXACT_ANNUAL_ENVELOPE_ROOT_AND_SCOPE')
    commit_paths=[path_of(x) for x in t['commits']]
    need(commit_paths and len(commit_paths)==len(set(commit_paths))
         and all(x.name=='commit.json' for x in commit_paths),'UNIQUE_COMMIT_PINS')
    return t,pin(p,raw)

def check_commit_closure(t,bound,planned_root):
    run,_,commits,_=bound
    need(run==planned_root and len(commits)==len(t['commits'])
         and {x['path']:x for x in commits}=={x['path']:x for x in t['commits']},
         'EXACT_TICKET_COMMIT_CLOSURE')

def engine(c, ticket, ticket_ref, slot, job, archive, result_root):
    origin=B108/'compare.py'
    raw,_=c.exact(origin,KERNEL_SHA)
    w=ModuleType('_b118_frozen_b108')
    w.__file__=str(origin)
    exec(compile(raw,str(origin),'exec'),vars(w))
    w.A101=A104
    w.HERE=result_root
    w.READ_STATUS=TICKET

    def exact_ticket(path,h):
        need(str(path)==ticket_ref['path'] and h==ticket_ref['sha256'],'ONLY_VALIDATED_TICKET_FOR_B108')
        return ticket
    open_product=w.open_product
    def product(controls,v,ctx,item,record,summary,year):
        batch,bound=open_product(controls,v,ctx,item,record,summary,year)
        _,native=expected_paths(archive,slot)
        need(Path(batch['native_scheduler_receipt']['path'])==native/f'exit_{tag(slot)}.json'
             and summary['full_keys']==job['expected_keys'] and summary['full_sha']==job['expected_key_sha256']
             and summary['sample_keys']==job['oracle_anchor_count'] and summary['sample_sha']==job['oracle_anchor_sha256'],
             'PLANNED_KEY_SAMPLE_AND_ORIGINAL_NATIVE_EXIT')
        check_commit_closure(ticket,bound,Path(job['release_template']['run_path']))
        return batch,bound
    original=w.engine_for
    def counted(ctx):
        b,v=original(ctx)
        boot=v.load_b72
        def add_control():
            x,a,n=boot()
            return x,a,n+c.bytes
        v.load_b72=add_control
        return b,v
    w.adopt=exact_ticket
    w.open_product=product
    w.engine_for=counted
    return w

def state_action(start,terminal,ticket):
    if start is None:
        need(terminal is None,'TERMINAL_WITHOUT_START_PRESERVED')
        return 'START'
    need(start['ticket']==ticket,'PREVIOUS_ATTEMPT_HAS_DIFFERENT_TICKET')
    if terminal and terminal['status']=='VERIFIED':
        need(terminal['ticket']==ticket,'TERMINAL_TICKET_DRIFT')
        return 'ALREADY_VERIFIED'
    return 'PREVIOUS_ATTEMPT_PRESERVED'

def receipt_verified(d,code,h,y,j):
    row=d.get('years',{}).get(str(y),{})
    return (code==0 and d.get('status')=='PASS_A97_SCOPED_ANNUAL_RESULT'
            and d.get('readset_sha256')==h and d.get('labels_or_effects')==0
            and row.get('full_keys')==j['expected_keys'] and row.get('sample_keys')==j['oracle_anchor_count']
            and row.get('differences')=={'structure':0,'sample':0})

def local_receipt(c,path):
    return json.loads(c.small(path)) if path.is_file() else None

def run_one(index,h,slot):
    c=Controls()
    root,config,jobs=open_root(c,index,h)
    job=jobs[slot]
    archive=config['archive']
    src,_=expected_paths(archive,slot)
    ticket_path=src/'comparison_ticket.json'
    if not ticket_path.is_file():
        print(json.dumps(dict(slot=tag(slot),status='WAIT_FOR_PUBLISHED_ANNUAL_TICKET')),flush=True)
        return 0
    dest=HERE/f'wave_{archive}'
    need(dest==dest.resolve(),'OWN_CANONICAL_COMPARISON_DIRECTORY')
    dest.mkdir(exist_ok=True)
    need(dest==dest.resolve(),'OWN_CANONICAL_COMPARISON_DIRECTORY')
    with (dest/'wave.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        t,ref=parse_ticket(c,ticket_path,root,config['comparison'],slot,
                          config['bucket_independent_expected_ready'][str(slot[0])],archive)
        label=tag(slot)
        start_path=dest/f'{label}_start.json'
        end_path=dest/f'{label}_end.json'
        start=local_receipt(c,start_path)
        terminal=local_receipt(c,end_path)
        action=state_action(start,terminal,ref)
        if action!='START':
            print(json.dumps(dict(slot=label,status=action)),flush=True)
            return int(action!='ALREADY_VERIFIED')
        w=engine(c,t,ref,slot,job,archive,dest)
        started=atomic(start_path,dict(status='STARTED',pid=os.getpid(),ticket=ref,entire_wave=root,
                        started_at=datetime.now(timezone.utc).isoformat()))
        try:
            code=w.compare(ticket_path,ref['sha256'])
        except BaseException as e:
            atomic(end_path,dict(status='ATTEMPT_FAILED_PRESERVED',start=started,ticket=ref,exception=repr(e)))
            raise
        outcome=w.output_location(slot[0],slot[1],ref['sha256'])/'result.json'
        result_raw=Controls().small(outcome,CAP)
        result=json.loads(result_raw)
        ok=receipt_verified(result,code,ref['sha256'],slot[1],job)
        atomic(end_path,dict(status='VERIFIED' if ok else 'ATTEMPT_FAILED_PRESERVED',ticket=ref,start=started,
               result=pin(outcome,result_raw),native_comparison_exit=code,pid=os.getpid()))
        return int(not ok)

def main():
    for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[key]='2'
    need(len(sys.argv) in (4,5),'handoff.py --drain INDEX SHA or --annual INDEX SHA BUCKET_YEAR')
    mode,p,h=sys.argv[1:4]
    index=Path(p)
    if mode=='--annual' and len(sys.argv)==5:
        allowed={tag(s):s for s in SLOTS}
        need(sys.argv[4] in allowed,'ONLY_APPROVED_BUCKET_YEAR')
        return run_one(index,h,allowed[sys.argv[4]])
    need(mode=='--drain' and len(sys.argv)==4,'EXACT_HANDOFF_MODE')
    _,value,_=open_root(Controls(),index,h)
    ret=0
    for slot in SLOTS:
        product,_=expected_paths(value['archive'],slot)
        if (product/'comparison_ticket.json').is_file():
            child=subprocess.run([sys.executable,'-B',str(HERE/'handoff.py'),'--annual',p,h,tag(slot)])
            ret |= int(child.returncode!=0)
    return ret

if __name__=='__main__':
    raise SystemExit(main())
