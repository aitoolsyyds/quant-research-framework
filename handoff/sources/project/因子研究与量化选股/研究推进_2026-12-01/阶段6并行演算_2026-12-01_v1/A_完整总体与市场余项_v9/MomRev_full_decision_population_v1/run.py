import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from fractions import Fraction as F
from collections import Counter
import json,hashlib,importlib.util,time,resource,os,math,csv
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sys.path.insert(0,str(H.parent));from source_qcut import source,scalar_source_reference,exact_math_reference
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def module(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_NUMERIC_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['files'].items():assert sha(H/n)==b['sha256']
    for n in ['source','parent_partial_input_contract','complete_target_population','population_report','partial_vectors','partial_vector_manifest','new_typed_packet','new_input_handoff','new_input_root_acceptance','qcut_module','qcut_tests','qcut_diagnostics','calendar']:assert sha(C[n]['path'])==C[n]['sha256'],n
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));rd=module('fullDecisionMomRevS5',e/'reader.py').Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];g=rd.read_for_use(C['source_id'],'ret',purpose='stage6_numeric_validation',**C['stage5_identity'],stage5_approval=C['stage5_approval'],binding={'fields':['stocks.closeadj','stocks.date']});assert g.allowed;put('runtime_guard.json',{'actual':asdict(g),'before_packet_and_vector_decode':True})
    frame=pd.read_parquet(C['partial_vectors']['path']);population=pd.read_parquet(C['complete_target_population']['path']);assert len(frame)==len(population)==2590 and set(frame.permaticker)==set(population.permaticker)
    packet=pq.read_table(C['new_typed_packet']['path']).to_pylist();calendar=[r['session_date']for r in csv.DictReader(Path(C['calendar']['path']).open())];ends={m:max(x for x in calendar if x.startswith(m))for m in pd.period_range('2017-11','2019-11',freq='M').astype(str).tolist()+pd.period_range('2020-06','2020-11',freq='M').astype(str).tolist()};details=[]
    score=datetime.fromisoformat(C['rank_reference_clock'])
    for pid in C['new_class_ids']:
        rows={str(r['session_date']):r for r in packet if r['native_security_id']==pid};old6=frame.loc[frame.permaticker.eq(pid),'Mom6m_raw_value'].iloc[0];old36=frame.loc[frame.permaticker.eq(pid),'Mom36m_raw_value'].iloc[0];assert pd.isna(old6)and pd.isna(old36)
        for col,months in [('Mom6m_raw_value',pd.period_range('2020-06','2020-11',freq='M').astype(str).tolist()),('Mom36m_raw_value',pd.period_range('2017-11','2019-11',freq='M').astype(str).tolist())]:
            selected=[rows[ends[m]]for m in months];bad=[]
            for r in selected:
                if not r['source_observation_present']or r['input_status']!='VALID_OBSERVATION':bad.append({'date':str(r['session_date']),'reason':r['input_status']})
                elif r['closeadj']is None or not math.isfinite(r['closeadj'])or r['closeadj']<=0 or(int(r['field_issue_mask'])&800):bad.append({'date':str(r['session_date']),'reason':'PURPOSE_OR_DOMAIN'})
                elif r['assumed_available_at']is None or r['assumed_available_at']>score:bad.append({'date':str(r['session_date']),'reason':'ASSUMED_CLOCK'})
                assert r['published_at']is None and r['available_at']is None
            value=oracle=None
            if not bad:
                value=selected[-1]['closeadj']/selected[0]['closeadj']-1;oracle=F.from_float(selected[-1]['closeadj'])/F.from_float(selected[0]['closeadj'])-1
                assert abs(value-float(oracle))<=1e-12+1e-10*abs(float(oracle))
            frame.loc[frame.permaticker.eq(pid),col]=value
            details.append({'native_security_id':pid,'component':col,'raw':value,'status':'VALID_PROJECT_COMPONENT'if value is not None else'REQUIRED_MONTH_ENDPOINT_MISSING','all_required_endpoints':selected,'bad_dependencies':bad,'Fraction_ratio_oracle':str(oracle)if oracle is not None else None,'max_dependency_assumed_available':max((r['assumed_available_at']for r in selected if r['assumed_available_at']is not None),default=None)});say({'stage':'NEW_CLASS_COMPONENT','nativeID':pid,'component':col,'raw':value,'missing':len(bad)})
    values=lambda s:[None if pd.isna(v)else float(v)for v in s]
    mom6,mom36=values(frame.Mom6m_raw_value),values(frame.Mom36m_raw_value);a,bins6=source(mom6,5);b,bins36=source(mom36,5);refa,_=scalar_source_reference(mom6,5);refb,_=scalar_source_reference(mom36,5);assert a==refa and b==refb;exacta,_=exact_math_reference(mom6,5);exactb,_=exact_math_reference(mom36,5)
    out=[];issues=[]
    for i,r in frame.iterrows():
        x,y=a[i],b[i];value=1 if x==5 and y==1 else 0 if x==1 and y==5 else None;reference=1 if refa[i]==5 and refb[i]==1 else 0 if refa[i]==1 and refb[i]==5 else None;assert value==reference
        if x!=exacta[i]or y!=exactb[i]:issues.append({'native_security_id':int(r.permaticker),'source_q5':[x,y],'ideal_q5':[exacta[i],exactb[i]]})
        out.append({'source_id':C['source_id'],'source_version':C['source_version'],'project_version':C['version'],'native_security_id':int(r.permaticker),'raw':value,'status':'VALID_SOURCE_RULE_FINITE'if value is not None else'SOURCE_RULE_NULL','Mom6m_project_raw':mom6[i],'Mom36m_project_raw':mom36[i],'q5_Mom6':x,'q5_Mom36':y,'reference_case_count':2590,'rank_reference_clock':C['rank_reference_clock'],'output_eligibility_clock':C['output_eligibility_clock'],'input_basis':C['input_basis'],'author_CRSP_data_or_population_equal':False,'actual_published_available':None,'direction':None,'research_score':None,'future_label':None})
    assert any(r['raw']is not None for r in out)
    put('raw_results.json',out);put('new_class_component_inputs.json',details);put('qcut_full_pool_proof.json',{'rows':2590,'Mom6m_valid':sum(x is not None for x in mom6),'Mom36m_valid':sum(x is not None for x in mom36),'q5_Mom6_edges':bins6,'q5_Mom36_edges':bins36,'source_vs_scalar_all_labels_exact':True,'source_vs_ideal_real_differences':issues,'reference_pool_matches_output_clock_pool':True,'old_endpoint_pool_not_silently_reused':True})
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1073741824
    r={'status':'FULL2590_POOL_MOMREV_NUMERIC_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'rows':2590,'raw_counts':dict(Counter('NULL'if v['raw']is None else str(v['raw'])for v in out)),'new_components':4,'source_scalar_labels_exact':True,'source_vs_ideal_real_differences':len(issues),'new_price_packet_rows_read':len(packet),'old_originalsource_RG_reads':0,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'effects':0,'controller_signoff':None};put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
