"""Complete decision-pool MomVol project; reuse sparse accepted namespace cache."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction as F
from dataclasses import asdict
from collections import defaultdict,Counter
import importlib.util,json,hashlib,time,resource,os,math,csv
import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sys.path.insert(0,str(H.parent));from source_qcut import source,scalar_source_reference,exact_math_reference
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def module(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def proof_output(catmom,catvol,atleast24):
    if catvol!=3 or catmom is None:return None,'SOURCE_RULE_NULL'
    if atleast24 is False:return None,'SOURCE_OBS_COUNT_LT24'
    if atleast24 is None:return None,'HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE'
    return catmom,'VALID_PROJECT_RAW'

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_CACHE_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['files'].items():assert sha(H/n)==b['sha256']
    for n in ['source','population_report','decision_eligible','prior_vectors','prior_vectors_manifest','namespace_manifest','namespace_acceptance','namespace_calendar','source_index','month_presence_proof_kernel','month_presence_proof_acceptance','qcut_module','qcut_tests','qcut_ideal_diagnostics']:
        assert sha(C[n]['path'])==C[n]['sha256'],n
    start=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]})
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));rd=module('fullpoolMomVolS5',e/'reader.py').Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];guards=[]
    for role,fields in [('ret',['stocks.closeadj','stocks.date']),('vol',['stocks.volume'])]:
        d=rd.read_for_use(C['source_id'],role,purpose='stage6_numeric_validation',**C['stage5_identity'],stage5_approval=C['stage5_approval'],binding={'fields':fields});assert d.allowed;guards.append(asdict(d))
    put('runtime_guard.json',{'actual':guards,'before_cache_body_read':True})
    frame=pd.read_parquet(C['prior_vectors']['path']);assert len(frame)==2590 and frame.permaticker.nunique()==2590;target=list(map(int,frame.permaticker));targetset=set(target)
    cal=pd.read_csv(C['namespace_calendar']['path']);cal['day']=cal.session_date.astype(str).str[:10];calendar={m:sorted(cal.loc[cal.day.str.startswith(m),'day'].tolist())for m in ['2020-06']+C['volume_months']};score=pd.Timestamp(C['rank_reference_clock']);new2=set(json.loads(Path(C['population_report']['path']).read_text())['new_decision_only_ids']);assert new2=={119352,192918}
    assert len(calendar['2020-12'])==22
    aggregate={};prices=defaultdict(dict);presence=defaultdict(set);part_log=[];total_rows=total_bytes=0;month_oracle_checks=0
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    basecols=['date','native_security_id','volume','field_issue_mask','native_key_state','candidate_native_security_id','ordinary_observation_ready','quarantine_reason','parquet_physical_ordinal','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id']
    for b in C['parts']:
        path=Path(b['path']);before=path.stat();payload=path.read_bytes();assert len(payload)==b['bytes']and hashlib.sha256(payload).hexdigest()==b['sha256'];bucket=int(path.stem.split('_')[-1]);cols=basecols+(['closeadj']if bucket in {p%64 for p in new2}else[]);t=pq.read_table(pa.BufferReader(payload),columns=cols);assert len(t)==b['rows'];total_rows+=len(t);total_bytes+=len(payload)
        mask=pc.is_in(t['native_security_id'],value_set=pa.array(target,pa.int64()));q=t.filter(mask);df=q.to_pandas();assert not df.duplicated(['native_security_id','date']).any()
        if len(df):
            assert set(df.native_security_id.astype(int))<=targetset and all(int(pid)%64==bucket for pid in df.native_security_id)
            assert set(df.source_snapshot_id)=={'sharadar-full-history-2026-12-01-fixed-snapshot'}and df.published_at.isna().all()and df.available_at.isna().all()
            df['day']=pd.to_datetime(df.date).dt.strftime('%Y-%m-%d');df['month']=df.day.str[:7]
            assert pd.to_datetime(df.assumed_available_at,utc=True).le(score).all()
            assert set(df.native_key_state)<={'EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'}
            for pid,mo in df[['native_security_id','month']].itertuples(index=False,name=None):presence[int(pid)].add(mo)
            if 'closeadj'in df:
                chosen=df.loc[df.native_security_id.isin(new2)&df.month.isin(['2020-06','2020-07','2020-08','2020-09','2020-10','2020-11'])]
                for r in chosen.to_dict('records'):
                    if r['day']==calendar[r['month']][-1]:prices[int(r['native_security_id'])][r['month']]=r
            d=df.loc[df.month.isin(C['volume_months'])].copy()
            for (pid,month),g in d.groupby(['native_security_id','month'],sort=False):
                pid=int(pid);key=(pid,month);assert key not in aggregate
                values=g.volume.tolist();finite=all(pd.notna(v)and math.isfinite(v)and v>=0 for v in values);quality=all((int(v)&784)==0 for v in g.field_issue_mask);complete=sorted(g.day.tolist())==calendar[month]
                exact=sum((F.from_float(v)for v in values),F(0))if finite else None
                summed=math.fsum(values)if finite else None
                if exact is not None:assert float(exact)==summed;month_oracle_checks+=1
                valid=finite and quality and complete
                aggregate[key]={'native_security_id':pid,'month':month,'volume':summed if valid else None,'source_sum_even_if_incomplete':summed,'status':'VALID_STRICT_MONTH'if valid else'PROJECT_INCOMPLETE_OR_INVALID_MONTH','source_rows':len(g),'expected_session_rows':len(calendar[month]),'all_source_volume_values_finite_nonnegative':finite,'purpose784_clear':quality,'calendar_source_coverage_complete':complete,'source_ordinals':g.parquet_physical_ordinal.tolist(),'max_dependency_assumed_available':g.assumed_available_at.max(),'Fraction_sum_exact':str(exact)if exact is not None else None,'parent_part':path.name}
        assert(path.stat().st_size,path.stat().st_mtime_ns)==(before.st_size,before.st_mtime_ns)
        event={'part':path.name,'rows_decoded':len(t),'target_rows':len(q),'bytes':len(payload),'columns':cols};part_log.append(event);say({'stage':'CACHED_PART_COMPLETE',**event,'RSS':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss})
    assert total_rows==C['budget']['cache_rows_max']and total_bytes==C['budget']['cache_bytes_max']
    # Resolve only incoming classes' Mom6m. The old2588vectors remain byte-identical.
    new_mom=[]
    for pid in sorted(new2):
        points=prices[pid];months=['2020-06','2020-07','2020-08','2020-09','2020-10','2020-11'];bad=[]
        for month in months:
            r=points.get(month)
            if r is None or pd.isna(r['closeadj'])or not math.isfinite(r['closeadj'])or r['closeadj']<=0 or(int(r['field_issue_mask'])&800):bad.append(month)
        raw=None if bad else points['2020-11']['closeadj']/points['2020-06']['closeadj']-1
        exact=None if bad else F.from_float(points['2020-11']['closeadj'])/F.from_float(points['2020-06']['closeadj'])-1
        if exact is not None:assert abs(raw-float(exact))<=1e-12+1e-10*abs(float(exact))
        frame.loc[frame.permaticker.eq(pid),'Mom6m_raw_value']=raw
        new_mom.append({'native_security_id':pid,'raw':raw,'status':'VALID_PROJECT_MOM6'if raw is not None else'REQUIRED_ENDPOINT_MISSING','bad_months':bad,'source_rows':[{k:v for k,v in points[m].items()if k not in ['volume']}for m in months if m in points],'Fraction_endpoint_answer':str(exact)if exact is not None else None})
    monthly=[];meanvol=[]
    for pid in target:
        rr=[]
        for mo in C['volume_months']:
            r=aggregate.get((pid,mo),{'native_security_id':pid,'month':mo,'volume':None,'status':'NO_SOURCE_OBSERVATIONS','source_rows':0,'expected_session_rows':len(calendar[mo]),'source_ordinals':[],'max_dependency_assumed_available':None});rr.append(r);monthly.append(r)
        values=[r['volume']for r in rr if r['volume']is not None];v=math.fsum(values)/len(values)if len(values)>=5 else None
        if v is not None:assert abs(v-float(sum((F.from_float(x)for x in values),F(0))/len(values)))<=1e-12+1e-10*abs(v)
        meanvol.append(v)
    mom=[None if pd.isna(v)else float(v)for v in frame.Mom6m_raw_value];catMom,binsMom=source(mom,10);catVol,binsVol=source(meanvol,3);rMom,refMom=scalar_source_reference(mom,10);rVol,refVol=scalar_source_reference(meanvol,3);assert catMom==rMom and catVol==rVol
    exactMom,_=exact_math_reference(mom,10);exactVol,_=exact_math_reference(meanvol,3)
    indices={int(r['permaticker']):r for r in csv.DictReader(Path(C['source_index']['path']).open())};outputs=[];issues=[]
    for i,r in frame.iterrows():
        pid=int(r.permaticker);minsource=indices.get(pid,{}).get('source_min_date');upper=None
        if minsource:yy,mm=map(int,minsource[:7].split('-'));upper=max(0,(2020-yy)*12+12-mm+1)
        lower=len(presence[pid]);evidence='2020actual_source_month_presence'
        if pd.notna(r.Mom36m_raw_value):lower=max(lower,25);evidence='accepted_finite_LR24strict_kernel_proves25distinctmonth_endpoints'
        gate=True if lower>=24 else False if upper is not None and upper<24 else None
        raw,status=proof_output(catMom[i],catVol[i],gate)
        # Exact source integer rule independently applied, no rankpercent approximation.
        expected=None if rVol[i]!=3 or rMom[i]is None or gate is False else rMom[i]if gate is True else None;assert raw==expected
        if catMom[i]!=exactMom[i]or catVol[i]!=exactVol[i]:issues.append({'native_security_id':pid,'source_catMom':catMom[i],'ideal_catMom':exactMom[i],'source_catVol':catVol[i],'ideal_catVol':exactVol[i]})
        outputs.append({'source_id':C['source_id'],'source_version':C['source_version'],'project_version':C['version'],'native_security_id':pid,'raw':raw,'status':status,'Mom6m':mom[i],'mean_volume_6calendar_min5':meanvol[i],'catMom':catMom[i],'catVol':catVol[i],'observed_month_count_lower_bound':lower,'observed_month_count_upper_bound':upper,'obs24_proof':evidence,'obs24_gate':gate,'source_first_date_notIPO':True,'rank_reference_clock':C['rank_reference_clock'],'output_eligibility_clock':C['output_eligibility_clock'],'actual_published_available':None,'source_author_helper_population_equal':False,'direction':None,'research_score':None,'future_label':None})
    # Column store for monthly lineages, not copied daily facts.
    mt=pa.Table.from_pylist(monthly);pq.write_table(mt,H/'monthly_volume_inputs_REAL.parquet',compression='zstd')
    put('raw_results.json',outputs);put('new_two_Mom6_inputs.json',new_mom);put('qcut_edges_and_real_integer_checks.json',{'source_profile':C['source_qcut_profile'],'Mom10_edges':binsMom,'Vol3_edges':binsVol,'source_vs_scalar_all2590_each_equal':True,'real_source_vs_ideal_differences':issues,'reference_rows':len(frame),'marginal_valid':{'Mom6m':sum(v is not None for v in mom),'meanvolume':sum(v is not None for v in meanvol)},'float_profile_not_universal_mathematical_stability':True});put('cache_part_read_trace.json',part_log)
    status=Counter(r['status']for r in outputs);assert status['VALID_PROJECT_RAW']>0
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<C['budget']['RSS_max'];assert sum(p.stat().st_size for p in H.iterdir()if p.is_file())<C['budget']['output_bytes_max']
    result={'status':'COMPLETE_REFERENCE_POOL_PARTIAL_OUTPUT_OBS_GATE_PROJECT_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'reference_rows':2590,'output_rows':len(outputs),'output_status_counts':dict(status),'cache_parts_read_once':64,'cache_rows_decoded':total_rows,'cache_bytes_read':total_bytes,'monthly_Fraction_sum_checks':month_oracle_checks,'new_Mom6_vectors':len(new_mom),'source_scalar_qcut_label_differences':0,'source_vs_ideal_label_differences':len(issues),'original_typed_raw_source_body_reads':0,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'field_roles_and_two_clocks_explicit':True,'effects':0,'controller_signoff':None};put('run_result.json',result);say(result);log.close()
if __name__=='__main__':main()
