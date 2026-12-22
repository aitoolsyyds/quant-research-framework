import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from collections import Counter
from decimal import Decimal as D
import json,hashlib,importlib.util,resource,time,os
from operators import calculate,independent_exact
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def request(sid,version,fields,clock,purpose='stage6_numeric_validation'):
    if sid not in {r['source_id']for r in C['source_scope']}:raise ValueError('SOURCE_SCOPE_REJECT')
    if version!=C['version']:raise ValueError('INPUT_PROFILE_VERSION_REJECT')
    if fields!=C['fields']:raise ValueError('PRICE_INDEX_ROLE_REJECT')
    if clock!=C['score_at']:raise ValueError('CLOCK_REJECT')
    if purpose!='stage6_numeric_validation':raise ValueError('PURPOSE_REJECT')
def guards():
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));s=importlib.util.spec_from_file_location('OSAP16_stage5',e/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];out=[]
    for sp in C['source_scope']:
        request(sp['source_id'],C['version'],C['fields'],C['score_at'])
        d=rd.read_for_use(sp['source_id'],'ret',purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':C['fields']},stage5_approval=C['stage5_approval']);assert d.allowed,(sp['source_id'],d.code);out.append(asdict(d))
    return out

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,pin in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==pin['sha256']
    for sp in C['source_scope']:assert sha(sp['source']['path'])==sp['source']['sha256']
    for name in ['monthly_inputs','monthly_input_contract','monthly_input_delivery']:assert sha(C[name]['path'])==C[name]['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    g=guards();put('runtime_guards.json',{'count':len(g),'actual_guards':g,'before_real_monthly_input_read':True})
    p=Path(C['monthly_inputs']['path']);payload=p.read_bytes();assert hashlib.sha256(payload).hexdigest()==C['monthly_inputs']['sha256'];monthly=json.loads(payload)['rows'];results=[];failures=[]
    for pid in C['fixed_IDs']:
        months=sorted([r for r in monthly if r['native_security_id']==pid],key=lambda r:r['month']);assert months[-1]['month']=='2020-12'
        for sp in C['source_scope']:
            a=calculate(months,sp);q=independent_exact(months,sp);passed=None
            if a['raw']is not None:
                assert q is not None;answer=D(q.numerator)/D(q.denominator);passed=abs(D.from_float(a['raw'])-answer)<=D('1e-12')+D('1e-10')*abs(answer)
                if not passed:failures.append({'source_id':sp['source_id'],'id':pid,'raw':a['raw'],'Fraction':str(q)})
            else:assert q is None
            required=sorted({k for lag in sp['lags'] for k in [len(months)-1-lag,len(months)-2-lag]if k>=0})
            dep=[months[k]for k in required];clocks=[r['exact_endpoint_source']['assumed_available_at']for r in dep if r['exact_endpoint_source']['assumed_available_at']is not None]
            results.append({'source_id':sp['source_id'],'source_version':sp['source_version'],'input_project_version':C['version'],'native_security_id':pid,'status':a['status'],'raw':a['raw'],'Fraction_oracle':str(q)if q is not None else None,'comparison_pass':passed,'details':a,'dependency_months':[r['month']for r in dep],'max_dependency_assumed_available':max(clocks)if clocks else None,'original_author_return_input_status':C['original_source_status'],'full_wealth_input_status':'NOT_CERTIFIED_BY_PRICE_INDEX_COMPONENT','published_at':None,'available_at':None,'score_at':C['score_at'],'directions':None,'scores':None,'future_labels':None})
        say({'stage':'ID_COMPLETE','id':pid,'counts':dict(Counter(r['status']for r in results if r['native_security_id']==pid))})
    for name in ['monthly_inputs','monthly_input_contract','monthly_input_delivery']:assert sha(C[name]['path'])==C[name]['sha256']
    put('raw_results.json',results);put('comparison_failures.json',failures)
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'status':'LOCAL_PRICE_INDEX_OSAP16_OPERATORS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'source_associated_IDs':16,'configurations':len(results),'counts':dict(Counter(r['status']for r in results)),'failed_components':len(failures),'source_families_complete':0,'new_quote_cache_decodes':0,'monthly_json_read_bytes':len(payload),'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'future_label_reads':0,'effects':0,'controller_signoff':None}
    put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
