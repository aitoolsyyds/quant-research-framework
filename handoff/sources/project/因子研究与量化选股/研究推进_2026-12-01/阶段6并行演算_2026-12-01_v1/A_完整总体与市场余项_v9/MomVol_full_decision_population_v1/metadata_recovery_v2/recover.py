"""Recover tail evidence from committed monthly/raw packets, no64part replay."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction as F
from collections import Counter
import json,hashlib,math,resource,os,time
import pandas as pd
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;A=H.parent;V=A.parent;sys.path.insert(0,str(V));from source_qcut import source,scalar_source_reference,exact_math_reference
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def main():
    assert not(H/'started.json').exists(),'NO_REPLAY_WITHOUT_REASON'
    c=json.loads((H/'contract.json').read_text())
    for b in c['inputs'].values():assert sha(b['path'])==b['sha256']
    for b in json.loads((H/'READY.json').read_text())['files'].values():assert sha(b['path'])==b['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'recover.py')]})
    raw=json.loads((A/'raw_results.json').read_text());monthly=pq.read_table(A/'monthly_volume_inputs_REAL.parquet').to_pylist();parent=json.loads((A/'contract.json').read_text());old=pd.read_parquet(parent['prior_vectors']['path']);oldrows={int(r.permaticker):r for _,r in old.iterrows()};assert len(raw)==2590 and len(monthly)==15540
    grouped={}
    for r in monthly:grouped.setdefault(r['native_security_id'],[]).append(r)
    moms=[];means=[];exact_months=0
    for r in raw:
        rr=grouped[r['native_security_id']];assert len(rr)==6;values=[m['volume']for m in rr if m['volume']is not None]
        mean=math.fsum(values)/len(values)if len(values)>=5 else None
        assert mean==r['mean_volume_6calendar_min5'];moms.append(r['Mom6m']);means.append(mean)
        for m in rr:
            if m.get('Fraction_sum_exact')is not None:
                assert float(F(m['Fraction_sum_exact']))==m['source_sum_even_if_incomplete'];exact_months+=1
    catMom,binsMom=source(moms,10);catVol,binsVol=source(means,3);sMom,_=scalar_source_reference(moms,10);sVol,_=scalar_source_reference(means,3);assert catMom==sMom and catVol==sVol
    eMom,_=exact_math_reference(moms,10);eVol,_=exact_math_reference(means,3);ideal=[]
    index={int(r['permaticker']):r for r in __import__('csv').DictReader(Path(parent['source_index']['path']).open())};replayed=[]
    for i,r in enumerate(raw):
        pid=r['native_security_id'];assert catMom[i]==r['catMom']and catVol[i]==r['catVol']
        # Whole2020presence cannotreach24. Valid oldLR proves25months; otherwise
        # only the sourceindex upperbound can provefailure. No age guessing.
        oldLR=pd.notna(oldrows[pid].Mom36m_raw_value);first=index.get(pid,{}).get('source_min_date');upper=None
        if first:y,m=map(int,first[:7].split('-'));upper=max(0,(2020-y)*12+12-m+1)
        gate=True if oldLR else False if upper is not None and upper<24 else None
        assert gate==r['obs24_gate']
        if catVol[i]!=3 or catMom[i]is None:value=None;status='SOURCE_RULE_NULL'
        elif gate is False:value=None;status='SOURCE_OBS_COUNT_LT24'
        elif gate is None:value=None;status='HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE'
        else:value=catMom[i];status='VALID_PROJECT_RAW'
        assert (value,status)==(r['raw'],r['status']);replayed.append({'native_security_id':pid,'raw':value,'status':status,'exact_integer_equal_parent':True})
        if catMom[i]!=eMom[i]or catVol[i]!=eVol[i]:ideal.append({'native_security_id':pid,'source_catMom':catMom[i],'ideal_catMom':eMom[i],'source_catVol':catVol[i],'ideal_catVol':eVol[i]})
    accepted=json.loads(Path(c['accepted_two_class_typed_handoff']['path']).read_text());gridref=next(x['output']for x in accepted['outputs']if x['role']=='output');assert sha(gridref['path'])==gridref['sha256'];grid=pq.read_table(gridref['path']).to_pylist();new=[]
    for pid in [119352,192918]:
        days={str(r['session_date']):r for r in grid if r['native_security_id']==pid};wanted=['2020-06-30','2020-07-31','2020-08-31','2020-09-30','2020-10-30','2020-11-30'];points=[days[x]for x in wanted];assert all(r['input_status']=='VALID_OBSERVATION'for r in points)
        value=points[-1]['closeadj']/points[0]['closeadj']-1;prior=next(r['Mom6m']for r in raw if r['native_security_id']==pid);assert value==prior
        new.append({'native_security_id':pid,'raw':value,'exact_ratio_answer':str(F.from_float(points[-1]['closeadj'])/F.from_float(points[0]['closeadj'])-1),'source_endpoint_rows':points,'evidence_origin':'newlyaccepted2classpacket;rootmatched2020Ccache overlap; no cache reread','ordinary_bar_certificate':None,'targetscore_qualification_separate':True})
    # Reproduce deterministic serialization defect using the same typed-null column.
    obsref=next(x['output']for x in accepted['outputs']if x['role']=='observed_output');obs=pq.read_table(obsref['path'],columns=['candidate_native_security_id']).to_pandas();bad=obs.iloc[[0]].to_dict('records');assert math.isnan(bad[0]['candidate_native_security_id'])
    try:json.dumps(bad,allow_nan=False)
    except ValueError as err:serialized_failure={'actual_reproduced_error':str(err),'field':'candidate_native_security_id','typed_original_value':None,'pandas_row_value':'NaN','does_not_claim_only_possible_field':True}
    else:raise AssertionError('expected serialization failure not reproduced')
    traces=[json.loads(s)for s in (A/'run.log').read_text().splitlines()if s.strip()];assert len(traces)==64 and len({t['part']for t in traces})==64
    assert sum(t['rows_decoded']for t in traces)==1478286 and sum(t['bytes']for t in traces)==66117009
    put('new_two_Mom6_inputs.json',new);put('numeric_tail_replay.json',replayed);put('qcut_edges_and_real_integer_checks.json',{'profile':parent['source_qcut_profile'],'Mom10_edges':binsMom,'Vol3_edges':binsVol,'source_scalar_labels_all_equal':True,'reference_rows':2590,'marginal_valid':{'Mom6m':sum(v is not None for v in moms),'meanvolume':sum(v is not None for v in means)},'source_vs_ideal_differences':ideal});put('cache_part_read_trace_recovered.json',traces);put('serialization_failure_reproduction.json',serialized_failure)
    for b in c['inputs'].values():assert sha(b['path'])==b['sha256']
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1073741824
    result={'status':'NUMERIC_AND_TAIL_EVIDENCE_RECOVERED_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'parent_real_PID':31764,'parent_actual_exit':1,'parent_failure':'ValueError:Out of rangefloat nan JSON metadata serialization atnew_two_Mom6_inputs; no formula mismatch','records_replayed_exactly':len(replayed),'statuses':dict(Counter(r['status']for r in raw)),'marginal_qcut_source_scalar_failures':0,'source_vs_ideal_real_cases':len(ideal),'monthly_exact_sum_checkpoints':exact_months,'cumulative_Ccache_part_reads':64,'additional_Ccache_part_reads':0,'original_typed_source_reads_in_recovery':0,'original_raw_string_ZIP_reads':0,'source_phase_measured_checkpoint_max_RSS':max(t['RSS']for t in traces),'parent_tail_peak_RSS_not_captured_due_exit1':True,'recovery_full_peak_RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'no_oldraw_values_rewritten':True,'controller_signoff':None};put('run_result.json',result);print(json.dumps(result),flush=True)
if __name__=='__main__':main()
