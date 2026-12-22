"""Compare the A108 recovery against the exact original B117/03/2020 expectation."""
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A104=NUM/'A_MONTH61后续波次通用运行与03_04准备_v104'
A108=NUM/'A_MONTH61桶03_2020资源恢复准备_v108'
B108=NUM/'B_MONTH61后续60桶通用结果比较准备_v108'/'compare.py'
B108_SHA='e1e98bb07f0bc649b18e52d3f1bae63185e59a2d8fe157f4475fa6eb8247ff26'
INDEX=CTL/'A106月度61桶03与04全16年实际演算放行索引_v1.json'
INDEX_SHA='04789395ecf3fb3d9f00c949b533f6aec1479b93b4a63de29a60cf425076cf77'
ACTIVE=CTL/'A108月度61桶03_2020资源恢复实际放行_v1.json'
ACTIVE_SHA='17fc006204735188bedec78545e38b6322c1ff015ff39cb94adefff4928be17c'
EXPECTED='b868a183571f6b227feec9a9f72d571e8f5ca67a2c8fa5b55fbb2154e302793d'
ORIGINAL_PID=70688
STATUS='B122_EXACT_A108_RECOVERY_OUTPUT_READ_RELEASED'

def require(ok,why):
    if not ok:
        raise ValueError(why)

def freeze_ref(p,raw):
    return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())

def original_kernel():
    raw=B108.read_bytes()
    require(sha256(raw).hexdigest()==B108_SHA,'FROZEN_B108_NUMERICAL_CODE')
    w=ModuleType('_b122_b108')
    w.__file__=str(B108)
    exec(compile(raw,str(B108),'exec'),vars(w))
    w.A101=A104
    return w,len(raw)

def adopted(p,h):
    require(p.parent==CTL and p==p.resolve() and p.suffix=='.json'
            and re.fullmatch('[a-f0-9]{64}',h) and 0<p.stat().st_size<=2**20,'EXPLICIT_CONTROLLER_READSET')
    raw=p.read_bytes()
    require(sha256(raw).hexdigest()==h,'EXACT_CONTROLLER_DIGEST')
    note=json.loads(raw)
    require(note['status']==STATUS and note['efficacy'] is False and note['bucket']==3
            and note['independent_expected_ready_sha256']==EXPECTED
            and note['original_wave']==dict(path=str(INDEX),sha256=INDEX_SHA,bytes=15536)
            and note['recovery_release']==dict(path=str(ACTIVE),sha256=ACTIVE_SHA,bytes=4129)
            and len(note['years'])==1 and note['years'][0]==dict(bucket=3,year=2020,job_id='03_2020_A108'),
            'EXACT_RECOVERY_READ_SCOPE_ONLY')
    return note,len(raw)

def active_record(w,c,note):
    ctx=w.freeze_inputs(c,note['original_wave'],3,2020,EXPECTED)
    base=ctx['annual']
    ref=note['recovery_release']
    active=c.json(w.ref_path(ref),ref)
    same=('bucket','year','batch_plan','batch_key_sha256','prepared_manifest','runtime_config_sha256',
          'batch_axis_code_sha256','launcher_sha256','verifier_sha256','checkpoint_schema_version',
          'expected_keys','independent_expectations_sha256','independent_numeric_samples')
    require(all(active[k]==base['release'][k] for k in same)
            and active['original_annual_release']==base['release_ref']
            and active['status']=='RELEASED_A108_BUCKET03_2020_RECOVERY'
            and active['real_factor_execution_released'] is active['stop_before_efficacy'] is True
            and active['efficacy_started'] is False and active['run_path']!=base['release']['run_path']
            and Path(active['run_path']).parent==A108
            and ctx['summary']['full_keys']==26718 and ctx['summary']['sample_keys']==1464,
            'UNCHANGED_ORIGINAL_PLAN_SAMPLES_AND_BUILD_EXCEPT_RECOVERY_RUNTIME')
    for key,name in (('actual_recovery_runtime','runtime_recovery.json'),('recovery_wrapper','recover.py'),
                     ('recovery_plan','recovery_plan.json')):
        pin=active[key]
        require(w.ref_path(pin)==A108/name,'EXACT_RECOVERY_CONTROL_PATH')
        c.get(A108/name,pin)
    ctx['annual']=base|dict(release=active,release_ref=ref)
    return ctx

def bind_exit(w,c,note,ctx):
    active=ctx['annual']['release']
    fresh=Path(active['run_path'])
    cp=note['completed']
    ep=note['native_exit']
    require(w.ref_path(cp)==fresh/'recovery_completed.json'
            and w.ref_path(ep).parent in (CTL,A108) and w.ref_path(ep).suffix=='.json',
            'EXACT_NEW_COMPLETION_AND_NATIVE_RECEIPT_LOCATION')
    complete=c.json(w.ref_path(cp),cp)
    native=c.json(w.ref_path(ep),ep)
    pid=native['pid']
    require(type(pid) is int and pid>0 and pid!=ORIGINAL_PID and native['exit']==0
         and native['recovery_release']==note['recovery_release']
         and native['completed']==cp and native['effects'] is False
         and native['argv'][3:]==[active['recovery_wrapper']['path'],'run','--release',str(ACTIVE),
                                  '--release-sha256',ACTIVE_SHA]
         and Path(native['argv'][0])==NUM.parents[2]/'.venv-qlib/bin/python'
         and native['argv'][1:3]==['-B','-u']
         and complete['pid']==pid and complete['status']=='RECOVERY_COMPUTED_AWAITING_INDEPENDENT_COMPARISON'
         and complete['original_wire_identity']==active['prefix_wire_identity']
         and complete['reused_keys']==3721 and complete['new_keys']==22997 and complete['total_keys']==26718
         and complete['effect_calls']==0 and complete['measured_peak_rss']<=active['peak_rss_cap_bytes'],
         'NEW_NATIVE_EXIT0_AND_RECOVERY_COMPLETE')
    provenance=complete['execution']
    require(provenance['controller_release']==note['recovery_release']
         and provenance['actual_recovery_runtime']==active['actual_recovery_runtime']
         and provenance['recovery_wrapper']==active['recovery_wrapper']
         and provenance['checkpoint_identity_runtime']['sha256']==active['runtime_config_sha256'],
         'SEPARATE_RECOVERY_RUNTIME_AND_ORIGINAL_WIRE_IDENTITY')
    inv=w.ref_path(complete['invocation'])
    require(inv==fresh/f'invocation_baseline_{pid}.json','EXACT_RECOVERY_INVOCATION')
    doc=c.json(inv,complete['invocation'])
    require(doc['identity']==active['prefix_wire_identity']
            and doc['counts']['skipped_existing_keys']==3721 and doc['counts']['new_keys']==22997,
            'REUSED_PREFIX_AND_NEW_KEY_COUNTS')
    return complete,pid

def bind_inventory(w,v,c,note,ctx,complete,pid):
    ref=note['inventory']
    path=w.ref_path(ref)
    require(path.parent in (CTL,A108) and path.suffix=='.json','EXACT_ADOPTED_RECOVERY_INVENTORY')
    i=c.json(path,ref)
    a=ctx['annual']
    r=a['release']
    s=ctx['summary']
    require(i['status']=='A108_RECOVERY_RESULT_INVENTORY' and i['effects'] is False
         and i['completed']==note['completed'] and i['native_exit']==note['native_exit']
         and i['release']==note['recovery_release'] and i['identity']==complete['original_wire_identity']
         and i['run_path']==r['run_path'] and i['key_sha256']==s['full_sha']
         and i['full_keys']==s['full_keys']==26718 and i['pid']==pid
         and sorted(x['part'] for x in i['commits'])==complete['part_names'],
         'RECOVERY_INVENTORY_SPECIFIC_EXIT_AND_COMPLETE_PARTS')
    product=dict(bucket=3,year=2020,job_id='03_2020_A108',run_path=r['run_path'],native_exit=0,pid=pid,
                 identity=i['identity'],key_sha256=s['full_sha'],exact_planned_keys=True,actual_keys=26718,
                 expected_keys=26718,plan=r['batch_plan'],prepared_input=r['prepared_manifest'],release=a['release_ref'],
                 commits=i['commits'],output_pins=i['output_pins'],output_pinned_bytes=i['output_pinned_bytes'],
                 phase_keys=i['phase_keys'],states=i['states'])
    bound=v.check_product(product,a,s,2020)
    for member in (*bound[1],*bound[2]):
        payload=w.ref_path(member)
        require(payload.is_relative_to(Path(r['run_path'])) and payload.stat().st_size==member['bytes'],
                'ONLY_NEW_COMPLETE_RECOVERY_OUTPUT_PINS')
    return product,bound

def context(w,note):
    prior=w.load_engine().prior_binding()
    _,v=prior.setup()
    _,axis,boot=v.load_b72()
    c=axis.Control()
    ctx=active_record(w,c,note)
    return c,ctx,boot

def compare(p,h):
    note,read_bytes=adopted(p,h)
    w,code=original_kernel()
    c,ctx,boot=context(w,note)
    complete,pid=bind_exit(w,c,note,ctx)
    base,v=w.engine_for(ctx)
    bound=bind_inventory(w,v,c,note,ctx,complete,pid)
    next_boot=v.load_b72
    def own_controls():
        x,a,n=next_boot()
        a.Control=lambda:c
        return x,a,n+boot+read_bytes+code
    v.load_b72=own_controls
    v.H=HERE/'annual_engine'
    v.source_controls=lambda cc,ax:(ctx['refs'],w.build_pins(base,v,cc,ctx['annual']['release']),
                                 {2020:ctx['summary']},{2020:ctx['annual']})
    v.approved_product=lambda cc,item,record,summary,year:bound
    out=HERE/f'run_03_2020_{h[:12]}'
    require(shutil.disk_usage(HERE).free>=w.RESERVE,'ORIGINAL_COMPARISON_DISK_RESERVE')
    return v.compare_released(p,h,out)

if __name__=='__main__':
    for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[key]='2'
    require(len(sys.argv)==3,'compare_recovery.py EXACT_CONTROLLER_READSET SHA')
    raise SystemExit(compare(Path(sys.argv[1]),sys.argv[2]))
