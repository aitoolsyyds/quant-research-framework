import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from decimal import Decimal as D
from fractions import Fraction as F
import json,hashlib,importlib.util,math,time,os,resource
import pyarrow as pa
import pyarrow.parquet as pq
from moments import calculate,independent_skew
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def check_request(sid,version,field,clock,purpose='stage6_numeric_validation'):
    if sid not in C['source_scope']:raise ValueError('SOURCE_SCOPE_REJECT')
    if version!=C['version']:raise ValueError('PROFILE_VERSION_REJECT')
    if field!=C['field']:raise ValueError('PRICE_INDEX_ROLE_REJECT')
    if clock!=C['score_at']:raise ValueError('CLOCK_REJECT')
    if purpose!='stage6_numeric_validation':raise ValueError('PURPOSE_REJECT')
def guards():
    R=H.parents[3];p=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(p));s=importlib.util.spec_from_file_location('daily_mom_s5',p/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];out=[]
    for sid in C['source_scope']:
        check_request(sid,C['version'],C['field'],C['score_at'])
        d=rd.read_for_use(sid,'ret',purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=C['stage5_approval']);assert d.allowed,(sid,d.code);out.append(asdict(d))
    return out

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,pin in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==pin['sha256']
    for pin in C['source_bindings']:assert sha(pin['path'])==pin['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('runtime_guards.json',{'count':2,'guards':guards(),'before_packet_decode':True})
    p=Path(C['packet']['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==C['packet']['bytes']and hashlib.sha256(payload).hexdigest()==C['packet']['sha256'];pa.set_cpu_count(2)
    cols=['native_security_id','session_date','closeadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    tab=pq.read_table(pa.BufferReader(payload),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and tab.nbytes<16*1024**2
    outputs=[];deps=[]
    for pid in C['IDs']:
        w=sorted([r for r in rows if r['native_security_id']==pid and '2020-11-30'<=str(r['session_date'])[:10]<='2020-12-31'],key=lambda r:r['session_date']);assert len(w)==23 and str(w[0]['session_date'])[:10]=='2020-11-30'
        bad=[];daily=[]
        for r in w:
            v=r['closeadj'];t=r['assumed_available_at'];reason=None
            if not r['source_observation_present']:reason='MISSING_EXACT_SESSION_ENDPOINT'
            elif v is None or not math.isfinite(v)or v<=0:reason='INVALID_OR_UNKNOWN_PRICE_INDEX'
            elif r['field_issue_mask']is None or int(r['field_issue_mask'])&C['quality_mask']:reason='PURPOSE_MASK_HOLD'
            elif t is None or t.tzinfo is None or t>datetime.fromisoformat(C['score_at']):reason='ASSUMED_TIME_UNAVAILABLE'
            elif r['published_at']is not None or r['available_at']is not None:reason='UNEXPECTED_ACTUAL_TIME_CLAIM'
            if reason:bad.append({'date':r['session_date'],'reason':reason})
        if not bad:
            for prev,cur in zip(w,w[1:]):
                value=cur['closeadj']/prev['closeadj']-1;exact=F.from_float(cur['closeadj'])/F.from_float(prev['closeadj'])-1;d=D(exact.numerator)/D(exact.denominator)
                assert abs(D.from_float(value)-d)<=D('1e-12')+D('1e-10')*abs(d)
                daily.append({'date':cur['session_date'],'ret':value,'Fraction_from_endpoints':str(exact),'current_ordinal':cur['parquet_physical_ordinal'],'previous_ordinal':prev['parquet_physical_ordinal']})
            ndays=sum(r['source_observation_present']for r in w[1:]);values=[r['ret']for r in daily];mx,sk,state=calculate(values,ndays);oracle=independent_skew(values)
            assert sk is not None and abs(D.from_float(sk)-oracle)<=D('1e-12')+D('1e-10')*abs(oracle)
            assert mx==max(values)
        else:mx=sk=oracle=None;state='UNKNOWN_RETURN_INPUT_HOLD';ndays=sum(r['source_observation_present']for r in w[1:])
        for sid,raw,stat,ref in [('OSAP:2026.10:MaxRet',mx,'VALID'if mx is not None else'UNKNOWN_RETURN_INPUT_HOLD',repr(mx)),('OSAP:2026.10:ReturnSkew',sk,state,str(oracle))]:
            outputs.append({'source_id':sid,'source_version':C['source_version'],'input_project_version':C['version'],'native_security_id':pid,'status':stat,'raw':raw,'independent_reference':ref,'source_month_rows_ndays':ndays,'valid_return_count':len(daily),'bad_required_inputs':bad,'max_dependency_assumed_available':max((r['assumed_available_at']for r in w if r['assumed_available_at']is not None),default=None),'published_at':None,'available_at':None,'score_at':C['score_at'],'source_return_helper_equal':False,'complete_wealth_return_certified':False,'original_polars_default_compatibility':'NOT_CERTIFIED_PROJECT_POPULATION_BIAS_PROFILE_EXPLICIT'if 'Skew'in sid else None,'directions':None,'scores':None,'future_labels':None})
        deps.append({'native_security_id':pid,'price_rows':w,'daily_return_component':daily});say({'stage':'ID_COMPLETE','id':pid,'ndays':ndays,'max_price_index_return':mx,'population_skew':sk,'status':state})
    assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
    put('raw_results.json',outputs);put('input_lineage.json',{'packet':C['packet'],'columns':cols,'securities':deps})
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    result={'status':'SCOPED_DAILY_PRICE_INDEX_COMPONENTS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'cases':6,'valid':sum(r['status']=='VALID'for r in outputs),'cache_read_bytes':len(payload),'cache_decode_count':1,'Arrow_bytes':tab.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'effects':0,'controller_signoff':None}
    put('run_result.json',result);say(result);log.close()
if __name__=='__main__':main()
