import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal as D,localcontext
from dataclasses import asdict
import importlib.util,math,json,hashlib,resource,time,os
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def reader():
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));s=importlib.util.spec_from_file_location('OSAP_price_reader',e/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m.Stage5Reader()
def guards():
    r=reader();assert r.guard_identity()==C['stage5_identity'];kw=dict(purpose='stage6_numeric_validation',**C['stage5_identity'],stage5_approval=C['stage5_approval'])
    d=r.read_for_use(C['source_id'],C['source_role'],**kw,binding=C['binding']);assert d.allowed;checks=[]
    for change in [{'field':'stocks.close'},{'field':'stocks.closeadj'},{'endpoint_matches_contract':False},{'purpose_field_quality_ready':False},{'available_by_signal':False},{'availability_basis':'known_publication'},{'price_reader_version':'unknown'}]:
        q=r.check_use(C['source_id'],C['source_role'],**kw,binding=C['binding']|change);assert not q.allowed;checks.append({'change':change,'decision':asdict(q)})
    return {'before_decode':True,'positive':asdict(d),'negative':checks}
def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,pin in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==pin['sha256']
    assert sha(C['source']['path'])==C['source']['sha256'];g=guards();put('runtime_guard_tests.json',g)
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    p=Path(C['packet']['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==C['packet']['bytes']and hashlib.sha256(payload).hexdigest()==C['packet']['sha256'];pa.set_cpu_count(2)
    cols=['native_security_id','session_date','closeunadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    tab=pq.read_table(pa.BufferReader(payload),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and tab.nbytes<16*1024**2;out=[]
    for pid in C['IDs']:
        w=[r for r in rows if r['native_security_id']==pid and str(r['session_date'])[:10]==C['endpoint']];assert len(w)==1;row=w[0];v=row['closeunadj'];status='VALID'
        if row['source_observation_present']is not True:status='MISSING_TARGET_SOURCE_OBSERVATION'
        elif v is None or not math.isfinite(v)or v<=0:status='INVALID_NOMINAL_PRICE'
        elif row['field_issue_mask'] is None or int(row['field_issue_mask'])&C['quality_mask']:status='PRICE_PURPOSE_QUALITY_HOLD'
        elif row['assumed_available_at']is None or row['assumed_available_at'].tzinfo is None or row['assumed_available_at']>datetime.fromisoformat(C['score_at']):status='ASSUMED_TIME_UNAVAILABLE'
        elif row['published_at']is not None or row['available_at']is not None:status='ACTUAL_TIME_CLAIM_NOT_REGISTERED'
        if status=='VALID':
            raw=math.log(abs(v))
            with localcontext()as ctx:ctx.prec=100;oracle=D.from_float(v).ln()
            assert abs(D.from_float(raw)-oracle)<=D('1e-12')+D('1e-10')*abs(oracle)
        else:raw=oracle=None
        result={'source_id':C['source_id'],'source_version':C['source_version'],'execution_version':C['execution_version'],'native_security_id':pid,'status':status,'raw':raw,'oracle100':str(oracle),'input':row,'field_role':'prc_nominal_endpoint','score_at':C['score_at'],'direction':None,'score':None,'future_label':None};out.append(result);say({'stage':'CASE','id':pid,'status':status,'nominal_price':v,'raw':raw})
    assert(st.st_size,st.st_mtime_ns)==(p.stat().st_size,p.stat().st_mtime_ns);put('raw_results.json',out)
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'actual_exit':0,'pid':os.getpid(),'cases':len(out),'valid':sum(r['status']=='VALID' for r in out),'cache_read_bytes':len(payload),'cache_decode_count':1,'Arrow_bytes':tab.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'source_body_reads':0,'effects':0,'controller_signoff':None};put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
