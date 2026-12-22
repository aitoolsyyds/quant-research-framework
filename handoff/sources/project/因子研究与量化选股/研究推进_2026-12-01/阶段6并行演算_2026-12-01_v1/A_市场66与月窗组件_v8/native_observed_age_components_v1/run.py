import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
import json,hashlib,importlib.util,resource,time,os
import pandas as pd
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def age(months,target):
    if len(set(months))!=len(months):raise ValueError('DUPLICATE_SOURCE_MONTH')
    if any(m>target for m in months):raise ValueError('FUTURE_SOURCE_MONTH')
    if target not in months:return None,None
    first=min(months);y,m=map(int,target.split('-'));yy,mm=map(int,first.split('-'))
    return len(months),(y-yy)*12+m-mm

def guard():
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));s=importlib.util.spec_from_file_location('nativeageS5',e/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];out=[]
    for sid,role in [('OSAP:2026.10:FirmAge','time_avail_m'),('JKP153:age','current_month'),('JKP153:age','first_valid_month')]:
        d=rd.read_for_use(sid,role,purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.date']},stage5_approval=C['stage5_approval']);assert d.allowed,(sid,role,d.code);out.append(asdict(d))
    return out

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==b['sha256']
    for n in ['monthly_inputs','monthly_input_delivery']:assert sha(C[n]['path'])==C[n]['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'run.py')],'at_utc':datetime.now(timezone.utc)});put('runtime_guards.json',{'before_real_monthly_input_read':True,'actual_guards':guard()});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    payload=Path(C['monthly_inputs']['path']).read_bytes();assert hashlib.sha256(payload).hexdigest()==C['monthly_inputs']['sha256'];rows=json.loads(payload)['rows'];out=[]
    for pid in C['IDs']:
        rr=[r for r in rows if r['native_security_id']==pid and r['observed_rows_in_month']>0];months=sorted(r['month']for r in rr);a,b=age(months,C['endpoint']);assert a==pd.Series(months).nunique();assert b==pd.Period(C['endpoint'],freq='M').ordinal-pd.Period(months[0],freq='M').ordinal
        for sid,value in [('OSAP:2026.10:FirmAge',a),('JKP153:age',b)]:
            out.append({'source_id':sid,'source_version':C['source_versions'][sid],'input_project_version':C['version'],'native_security_id':pid,'status':'VALID_PROJECT_OBSERVED_HISTORY_COMPONENT','raw':value,'unit':'months','earliest_cached_observed_month':months[0],'actual_observed_months':months,'source_original_age_equivalence':False,'IPO_or_foundation_date_inferred':False,'issuer_bridge_certified':False,'left_history_before_cache_start_unknown':True,'source_firstever_history_certified':False,'score_at':C['score_at'],'published_at':None,'available_at':None,'directions':None,'scores':None,'future_labels':None})
        say({'stage':'ID_COMPLETE','id':pid,'first_cached_month':months[0],'source_month_row_count_1based':a,'native_elapsed_months_0based':b})
    put('raw_results.json',out);u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'status':'PROJECT_OBSERVED_HISTORY_ONLY_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'cases':len(out),'valid':len(out),'new_quote_cache_decodes':0,'monthly_JSON_read_bytes':len(payload),'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'effects':0,'controller_signoff':None};put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
