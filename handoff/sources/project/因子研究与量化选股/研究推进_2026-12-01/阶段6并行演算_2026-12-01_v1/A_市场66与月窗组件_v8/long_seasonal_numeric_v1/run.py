import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from collections import defaultdict
from decimal import Decimal as D
from dataclasses import asdict
import json,hashlib,importlib.util,csv,time,resource,os
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def module(name,p):s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==b['sha256']
    for b in [C['input_manifest'],C['input_delivery'],C['packet'],C['selection_before_values'],C['qualification'],C['calendar']]:assert sha(b['path'])==b['sha256']
    for sp in C['scope_register']:
        for k in ['parent_contract','kernel']:assert sha(sp[k]['path'])==sp[k]['sha256']
    start=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]})
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));rd=module('longnum_stage5',e/'reader.py').Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];g=[]
    for sp in C['scope_register']:
        role='monthly_total_return'if sp['source_id'].startswith('JKP')else'ret'
        v=rd.read_for_use(sp['source_id'],role,purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=C['stage5_approval']);assert v.allowed;g.append(asdict(v))
    put('runtime_guards.json',{'actual':g,'count':11,'before_new_cache_decode':True})
    packet=Path(C['packet']['path']);payload=packet.read_bytes();assert hashlib.sha256(payload).hexdigest()==C['packet']['sha256'];pa.set_cpu_count(2);tab=pq.read_table(pa.BufferReader(payload));rows=tab.to_pylist()
    expected=[r['session_date']for r in csv.DictReader(Path(C['calendar']['path']).open())]
    expected=[str(d)[:10]for d in expected if '1997-12-31'<=str(d)[:10]<=C['endpoint']]
    assert [str(r['session_date'])for r in rows]==expected and len(rows)==5789
    assert {r['native_security_id']for r in rows}=={C['native_security_id']}
    assert all(r['source_observation_present']and r['closeadj']is not None and not(int(r['field_issue_mask'])&800)and r['assumed_available_at']<=datetime.fromisoformat(C['score_at'])for r in rows)
    buckets=defaultdict(list)
    for r in rows:buckets[str(r['session_date'])[:7]].append(r)
    monthly=[]
    for month,rr in sorted(buckets.items()):
        r=rr[-1];prev=monthly[-1]if monthly else None;p=r['closeadj'];ret=p/prev['price']-1 if prev else None
        monthly.append({'native_security_id':C['native_security_id'],'month':month,'price':p,'ret':ret,'return_state':'VALID_PRICE_INDEX_RETURN'if ret is not None else'CACHE_LEFT_CENSORED_RETURN','exact_endpoint_source':r,'observed_rows_in_month':len(rr),'grid_session_rows':len(rr)})
    assert len(monthly)==277 and monthly[-1]['month']=='2020-12'
    out=[];modules={}
    for sp in C['scope_register']:
        path=sp['kernel']['path'];m=modules.setdefault(path,module('longkernel'+str(len(modules)),path))
        params=sp['source_spec']['parameters']if sp['source_id'].startswith('JKP')else sp['source_spec'];a=m.calculate(monthly,params);q=getattr(m,sp['oracle_function'])(monthly,params);assert a['status']=='VALID'and q is not None,(sp['source_id'],a)
        oracle=D(q.numerator)/D(q.denominator);assert abs(D.from_float(a['raw'])-oracle)<=D('1e-12')+D('1e-10')*abs(oracle)
        out.append({'source_id':sp['source_id'],'source_version':sp['source_spec']['source_version'],'input_project_version':sp['input_project_version'],'case_extension_version':C['version'],'native_security_id':C['native_security_id'],'status':a['status'],'raw':a['raw'],'Fraction_oracle':str(q),'details':a,'score_at':C['score_at'],'published_at':None,'available_at':None,'original_author_data_helper_equivalent':False,'original3cases_unchanged':True,'directions':None,'scores':None,'future_labels':None});say({'stage':'CASE','source_id':sp['source_id'],'native_ID':C['native_security_id'],'raw':a['raw']})
    put('raw_results.json',out);put('monthly_input_lineage.json',{'source_packet':C['packet'],'calendar':C['calendar'],'rows':monthly})
    for sp in C['scope_register']:assert sha(sp['kernel']['path'])==sp['kernel']['sha256']
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'status':'ALL11_LONG_HISTORY_FIXEDCASES_VALID_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'cases':11,'valid':11,'new_cache_read_bytes':len(payload),'new_cache_decode_count':1,'original_source_body_reads':0,'RSS_Darwin_bytes':u.ru_maxrss,'Arrow_bytes':tab.nbytes,'elapsed_seconds':time.monotonic()-start,'month_count':277,'effects':0,'controller_signoff':None};put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
