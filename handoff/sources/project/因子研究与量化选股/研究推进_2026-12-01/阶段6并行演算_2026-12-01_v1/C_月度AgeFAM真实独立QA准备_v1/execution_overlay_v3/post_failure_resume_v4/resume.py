"""Continue comparison from committed C answers/copies only, never recompute."""
import os
for k in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS'):os.environ[k]='2'
import gc,hashlib,json,resource,signal,sys,time
from pathlib import Path
from collections import Counter
from datetime import datetime,timezone
P=Path(__file__).resolve().parent;CORE=P.parent;OLD=CORE/'run1';OUT=P/'run1'
if OUT.exists():raise FileExistsError('Preserve continuation; no automatic replay.')
raw=(P/'resume_plan.json').read_bytes();PLAN=json.loads(raw);B=PLAN['budgets'];START=time.monotonic()
sys.path.insert(0,str(CORE))
from io_meter import Meter
from history_hash import Rolling
from schema_adapter import expected_typed
from comparison import Comparison
payloads=PLAN['expected_answer_files']+PLAN['history_copies']+PLAN['producer_files_unread']
meter=Meter(Path.cwd(),[x['path']for x in payloads],OUT,B['payload_support_checkpoint_file_reads_cap'],B['control_code_metadata_file_reads_cap'],B['combined_new_run_logical_file_IO_cap'])
meter.bytes.update(PLAN['previous_reads'])
meter.charge('continuation_preparation_checkpoint_inspections',PLAN['additional_preparation_checkpoint_read_bytes'],'data')
meter.charge('continuation_preparation_control_reads',PLAN['preparation_control_read_bytes'],'control')
meter.charge(P/'resume_plan.json',len(raw),'control')
OUT.mkdir();(OUT/'consumed_copies').mkdir()
READS={};HASHES={};ACTIVE=0;CMP=Comparison();STAGE='RESUME_BINDINGS'


def write(name,obj):
    q=OUT/name;b=(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n').encode();q.write_bytes(b);HASHES[str(q)]={'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}


def pinread(x):
    d=Path(x['path']).read_bytes();assert len(d)==x['bytes']and hashlib.sha256(d).hexdigest()==x['sha256'],x['path'];return d


def body(x,copy=False):
    key=x['path'];assert key not in READS
    READS[key]={'state':'READ_STARTED'};write('payload_ledger.json',READS)
    d=pinread(x);READS[key]={'state':'VERIFIED_SAME_BUFFER','bytes':len(d),'sha256':x['sha256'],'opens':1}
    if copy:
        q=OUT/'consumed_copies'/(hashlib.sha256(key.encode()).hexdigest()[:20]+'.bin');q.write_bytes(d);HASHES[str(q)]={'path':str(q),'bytes':len(d),'sha256':x['sha256'],'origin':'verifiedsamebuffer'}
    write('payload_ledger.json',READS);return d


def deep(roots):
    stack=list(roots);seen=set();n=0
    while stack:
        x=stack.pop()
        if id(x)in seen:continue
        seen.add(id(x));n+=sys.getsizeof(x)
        if isinstance(x,dict):stack.extend(x.keys());stack.extend(x.values())
        elif isinstance(x,(list,tuple,set)):stack.extend(x)
    return n


def enforce(roots=(),transient=0):
    global ACTIVE
    ACTIVE=max(ACTIVE,deep(roots)+transient)
    assert ACTIVE<=B['active_data_cap'],('ACTIVE',ACTIVE)
    assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<=B['RSS_cap'],'RSS'
    assert time.monotonic()-START+22.12630091700703<=B['total_seconds'],'ACTIVE_NATIVE_RUNTIME'
    assert sum(q.stat().st_size for q in CORE.rglob('*')if q.is_file())<=B['output_cap'],'COMBINED_C_OUTPUT'


def timeout(*a):raise TimeoutError('CONTINUATION_NATIVE_BUDGET_NO_REPLAY')


try:
    signal.signal(signal.SIGALRM,timeout);signal.alarm(577)
    with meter:
        code=json.loads((P/'CODE_READY.json').read_text())
        for x in code['files']:pinread(x)
        assert hashlib.sha256((CORE/'CODE_READY.json').read_bytes()).hexdigest()==PLAN['original_CODE_READY_SHA']
        authority=json.loads(pinread(PLAN['authority']));assert authority['status']=='CONTROLLER_ADOPT_C_MONTHLY_AGE_FAM_FULL_POOL_INDEPENDENT_QA_WITH_FROZEN_EXECUTION_OVERLAY_GATES'
        guard=json.loads((OLD/'actual_guard.json').read_text())
        assert guard['before_any_body_hash_decode']is True and len(guard['original_decisions'])==2 and guard['prc_old_UNKNOWN_ROLE_preserved']is True
        # Same code/authority, failure only comparator path. Do not repeat an
        # expensive independent bootstrap or re-open any spent originalpayload.
        write('resume_guard.json',{'original_actual_guard_reused':True,'original_source_phase_complete':True,'authority_SHA':PLAN['authority']['sha256'],'scope':'committedownanswers+ownDhistorycopies+7previouslyunreadDcomparisonfiles','originalsourceC_and_Dhistory_opens':0,'old_prc_UNKNOWN_ROLE_retained':True})
        meter.authorized=True
        print(json.dumps({'stage':'RESUME_COMPARISON_ONLY','PID':os.getpid(),'carried_reads':PLAN['previous_reads']}),flush=True)
        import pyarrow as pa,pyarrow.parquet as pq
        pa.set_cpu_count(2);pa.set_io_thread_count(2)
        own={};wanted=None;rank=None
        for x in PLAN['expected_answer_files']:
            name=Path(x['path']).name;v=json.loads(body(x))
            if name=='independent_history_hashes.json':wanted=v
            elif name=='independent_qcut_reference.json':rank=v
            else:own[name[len('independent_'):-5]]=v
        targets=[r['permaticker']for r in own['age']];assert len(targets)==2590 and len(set(targets))==2590
        fields=[x['name']for x in PLAN['history_schema']];actual=Rolling(targets,fields,already_retained=True);n=0
        STAGE='HISTORY_COPIES_HASH'
        for x in sorted(PLAN['history_copies'],key=lambda x:x['bucket']):
            data=body(x);pf=pq.ParquetFile(pa.BufferReader(data));assert pf.metadata.num_rows==x['rowcount']
            assert [{'name':f.name,'type':str(f.type),'nullable':f.nullable}for f in pf.schema_arrow]==PLAN['history_schema']
            for batch in pf.iter_batches(batch_size=4096,use_threads=False):
                for r in batch.to_pylist():assert r['v16_bucket']==x['bucket'];actual.feed(r);n+=1
            del pf,data
        # JSON explicitly encodes metadata map integer keys as strings; keep
        # scalar security_id fields integer and preserve all17 row field types.
        actual=json.loads(json.dumps(actual.result()));CMP.compare(wanted,actual,'shared_history')
        assert n==213789
        write('history_verification.json',{'rows':n,'expected':wanted,'actual':actual,'differences':len(CMP.differences),'canonical_field_count':17,'Beta_math':False})
        enforce([wanted,actual,own,rank],8*1024**2);del actual;gc.collect()
        STAGE='D_RESULTS_FIRST_READ'
        for x in PLAN['producer_files_unread']:
            name=Path(x['path']).name;data=body(x,copy=True)
            if name.endswith('.json')and name!='fam_missing_dependency_details.json':
                lane=name[:-5];got=json.loads(data);assert len(got)==len(own[lane])and len({r['permaticker']for r in got})==len(got)
                got.sort(key=lambda r:r['permaticker']);expected=sorted(own[lane],key=lambda r:r['permaticker']);CMP.compare(expected,got,lane+'_JSON')
                enforce([wanted,own,rank,got],len(data)+8*1024**2);del got,expected
            elif name.endswith('.parquet'):
                lane=name[:-8];t=pq.read_table(pa.BufferReader(data));got=t.to_pylist();expected=sorted([expected_typed(r,lane)for r in own[lane]],key=lambda r:r['permaticker']);got.sort(key=lambda r:r['permaticker']);CMP.compare(expected,got,lane+'_TYPED');del t,got,expected
            else:
                extra=json.loads(data)
                write('supplement_structure.json',{'root_type':type(extra).__name__,'keys':list(extra)if isinstance(extra,dict)else None,'not_used_as_oracle':True,'core_full_missingdependency_semantics_compared_in_FAM_JSON':True,'additional_claims_not_automatically_accepted':True})
                del extra
            del data;gc.collect()
        write('differences.json',CMP.differences)
        write('result.json',{'status':'PASS_CORE_AGE_FAM_AND_17FIELD_HISTORY_WAIT_CONTROLLER'if not CMP.differences else'ISSUES','PID':os.getpid(),'Age':2590,'diagnostics':3,'FAM':2590,'history_rows':213789,'history_fields':17,'rank_reference':rank,'states':{lane:dict(Counter(r['status']for r in records))for lane,records in own.items()},'differences':len(CMP.differences),'comparisons':dict(CMP.counts),'maximum_value_difference':CMP.maximum,'reads_cumulative':dict(meter.bytes),'RSS':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'active_bound':ACTIVE,'continuation_seconds':time.monotonic()-START,'old_native_seconds':22.12630091700703,'original_exit1_preserved':True,'mathematical_recomputation':0,'originalA_source_and_oldCbuffers_and_Dhistory_reopens':0,'D_original_result_firstreads':7,'Beta_math':False,'root_acceptance':'PENDING','supplement_limit':'SHA/structureonly forpostdeliveryJSON; allFAMcore missing/sourceuses compared independently via fullreturn_states/dependencies'})
        print(json.dumps({'stage':'COMPLETE','differences':len(CMP.differences),'reads':dict(meter.bytes),'RSS':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}),flush=True)
except BaseException as e:
    write('failure.json',{'stage':STAGE,'PID':os.getpid(),'error':repr(e),'reads':dict(meter.bytes),'no_auto_replay':True});raise
finally:
    signal.alarm(0)
    report=meter.report();report['carried_in_main_reads']=PLAN['previous_reads'];report['preparation_checkpoint_reads_counted']=PLAN['additional_preparation_checkpoint_read_bytes'];write('logical_IO_ledger.json',report);write('write_buffer_hashes.json',list(HASHES.values()))
