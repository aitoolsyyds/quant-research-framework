import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from collections import Counter,defaultdict
from decimal import Decimal as D
from fractions import Fraction
import json,hashlib,os,time,resource,math
import pyarrow as pa
import pyarrow.parquet as pq
from consumer import C,stage5_guards
from monthly import calculate,independent_answer
H=Path(__file__).resolve().parent;sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def month(key):y,m=map(int,key.split('-'));return y*12+m-1
def key(n):return f'{n//12:04d}-{n%12+1:02d}'
def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,p in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==p['sha256'],n
    assert sha(C['source']['path'])==C['source']['sha256']
    start=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc),'source_body_reads':0})
    g=stage5_guards();put('runtime_guards.json',{'actual_guards':g,'count':len(g),'before_packet_decode':True,'original_data_helpers_and_full_wealth_not_certified':True})
    p=Path(C['input_packet']['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==C['input_packet']['bytes']and hashlib.sha256(payload).hexdigest()==C['input_packet']['sha256'];pa.set_cpu_count(2)
    cols=['native_security_id','session_date','closeadj','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    table=pq.read_table(pa.BufferReader(payload),columns=cols);rows=table.to_pylist();assert len(rows)==17367 and table.nbytes<16*1024**2
    say({'stage':'CACHE_PROJECTED','pid':os.getpid(),'rows':len(rows),'payload_bytes':len(payload),'original_source_body_reads':0})
    outputs=[];monthly=[];failures=[]
    for pid in C['fixed_IDs']:
        grid=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);obs=[r for r in grid if r['source_observation_present']]
        first=min(str(r['session_date'])[:7]for r in obs);buckets=defaultdict(list)
        for r in grid:buckets[str(r['session_date'])[:7]].append(r)
        endpoints=[]
        for m in range(month(first),month(C['endpoint'][:7])+1):
            mk=key(m);r=buckets[mk][-1];v=r['closeadj'];state='VALID_ENDPOINT';score=datetime.fromisoformat(C['score_at']);at=r['assumed_available_at']
            if not r['source_observation_present']:state='MISSING_EXACT_SESSION_ENDPOINT'
            elif v is None or not math.isfinite(v)or v<=0:state='INVALID_OR_UNKNOWN_PRICE_INDEX'
            elif r['field_issue_mask']is None or int(r['field_issue_mask'])&C['quality_mask']:state='PURPOSE_MASK_HOLD'
            elif at is None or at.tzinfo is None or at>score:state='ASSUMED_TIME_UNAVAILABLE'
            elif r['published_at']is not None or r['available_at']is not None:state='UNEXPECTED_ACTUAL_TIME_CLAIM'
            price=v if state=='VALID_ENDPOINT'else None
            prev=endpoints[-1]if endpoints else None
            ret=price/prev['price']-1 if price is not None and prev and prev['price']is not None else None
            retstate='VALID_PRICE_INDEX_RETURN'if ret is not None else'CACHE_LEFT_CENSORED_RETURN'if prev is None else'UNKNOWN_OR_INVALID_MONTH_ENDPOINT'
            endpoints.append({'native_security_id':pid,'month':mk,'month_count_from_project_source_start':len(endpoints)+1,'price':price,'ret':ret,'endpoint_state':state,'return_state':retstate,'exact_endpoint_source':r,'previous_endpoint_month':prev['month']if prev else None,'observed_rows_in_month':sum(x['source_observation_present']for x in buckets[mk]),'grid_session_rows':len(buckets[mk]),'original_ret_lag_dif':None,'original_source_NULL_proved':False,'not_a_wealth_return':True})
        monthly.extend(endpoints)
        for d in C['source_scope']:
            a=calculate(endpoints,d['parameters']);q=independent_answer(endpoints,d['parameters']);raw=a['raw'];comparison=None
            if raw is not None and q is not None:
                x=D(q.numerator)/D(q.denominator);comparison=abs(D.from_float(raw)-x)<=D('1e-12')+D('1e-10')*abs(x)
                if not comparison:failures.append({'source_id':d['source_id'],'id':pid,'raw':raw,'Fraction_oracle':str(q)})
            else:assert raw is None and q is None
            used=a.get('return_months',[]);depend={mk for mk in used}
            for mk in used:depend.add(key(month(mk)-1))
            actual=[r for r in endpoints if r['month']in depend]
            at=[r['exact_endpoint_source']['assumed_available_at']for r in actual if r['price']is not None and r['exact_endpoint_source']['assumed_available_at']is not None]
            outputs.append({'source_id':d['source_id'],'source_version':d['source_version'],'input_project_version':C['version'],'native_security_id':pid,'parameters':d['parameters'],'status':a['status'],'raw':raw,'Fraction_oracle':str(q)if q is not None else None,'comparison_pass':comparison,'details':a,'dependency_months':sorted(depend),'max_dependency_assumed_available':max(at)if at else None,'original_author_return_input_status':d['original_status'],'full_wealth_input_status':'NOT_CERTIFIED_BY_PRICE_INDEX_ARITHMETIC','published_at':None,'available_at':None,'score_at':C['score_at'],'directions':None,'scores':None,'future_labels':None})
        summary=Counter(r['status']for r in outputs if r['native_security_id']==pid)
        say({'stage':'ID_COMPLETE','id':pid,'first_project_observed_month':first,'month_count':len(endpoints),'counts':dict(summary)})
    assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
    for n,v in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==v['sha256']
    put('raw_results.json',outputs);put('monthly_input_lineage.json',{'packet':C['input_packet'],'columns':cols,'rows':monthly});put('comparison_failures.json',failures)
    counts=Counter(r['status']for r in outputs);u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3 and counts['VALID']>0
    r={'status':'LOCAL_PRICE_INDEX_WINDOW_COMPONENTS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'source_associated_IDs':31,'configurations':len(outputs),'counts':dict(counts),'failed_components':len(failures),'original_source_families_complete':0,'original_author_helper_inputs_accepted':0,'project_price_index_only':True,'cache_decode_count':1,'cache_read_bytes':len(payload),'Arrow_bytes':table.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'future_label_reads':0,'effects':0,'controller_signoff':None}
    put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
