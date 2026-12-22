"""Finalize from C checkpoints and accepted small inputs; zero namespace cache reread."""
from pathlib import Path
from fractions import Fraction as F
import collections,csv,datetime as dt,hashlib,json,math,struct,sys
import pandas as pd
import numpy as np
import pyarrow.parquet as pq
from qcut_reference import qcut_scalar
H=Path(__file__).resolve().parent;A=H.parent/'A_完整总体与市场余项_v9/MomVol_full_decision_population_v1';R=A/'metadata_recovery_v2'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def norm(x):return None if x is None or isinstance(x,float)and math.isnan(x)else x

def source_qcut(values,n):
    result,edges=pd.qcut(pd.Series(values,dtype='float64'),n,labels=False,duplicates='drop',retbins=True)
    return [None if pd.isna(x)else int(x)+1 for x in result],list(map(float,edges))

def main():
    assert read(H/'cache_pass_result.json')['status']=='COMPLETE_SINGLE_SOURCECACHE_PASS';assert pd.__version__=='3.1.1'and np.__version__=='2.5.5'
    c=read(A/'contract.json');rc=read(R/'contract.json');bindings=read(H/'input_bindings.json');assert all(bind(Path(p['path']))==p for p in bindings['metadata'])
    pool=pq.read_table(c['decision_eligible']['path']).to_pylist();ids=[int(r['permaticker'])for r in pool];assert len(ids)==len(set(ids))==2590 and all(r['eligible']for r in pool)
    assert all(r['decision_at']==c['output_eligibility_clock']for r in pool)
    frame=pq.read_table(c['prior_vectors']['path']).to_pylist();vectors={int(r['permaticker']):r for r in frame};assert set(vectors)==set(ids)
    parent=read(Path(c['prior_vectors_manifest']['path']));original=Path(parent['parent_partition']['path']);assert bind(original)['sha256']==parent['parent_partition']['sha256']
    old=pq.read_table(original,columns=['permaticker','source_id','raw_value','quality_status','signal_available_at','latest_input_available_at','label_join_performed']).to_pylist()
    oldkeys={(int(r['permaticker']),r['source_id']):r for r in old};oldIDs={pid for pid in ids if (pid,'OSAP:2026.10:Mom6m')in oldkeys};assert len(oldIDs)==2588
    for pid in oldIDs:
        v=vectors[pid]
        for name,key in [('Mom6m','OSAP:2026.10:Mom6m'),('Mom36m','OSAP:2026.10:LRreversal')]:
            source=oldkeys[(pid,key)];assert norm(v[name+'_raw_value'])==norm(source['raw_value']);assert not source['label_join_performed']
            if norm(source['raw_value'])is not None:assert math.isfinite(source['raw_value'])and pd.Timestamp(source['latest_input_available_at'])<=pd.Timestamp(c['rank_reference_clock'])
    checks=[read(p)for p in sorted((H/'part_checks').glob('bucket_*.json'))];assert len(checks)==64;groups={};presence={};prices={};nonordinary=0
    for part in checks:
        nonordinary+=part['nonordinary_target_rows']
        for pid,ms in part['presence'].items():assert int(pid)not in presence;presence[int(pid)]=set(ms)
        for r in part['groups']:
            # Legacy normal rows have ready=NULL by API design. Exact resolved native
            # states were enforced during source pass; do not treat NULL as preunit.
            assert (r['native_security_id'],r['month'])not in groups
            r=dict(r);r['volume']=float(F(r['exact_sum']))if r['finite']and r['quality']and r['complete']else None
            groups[(r['native_security_id'],r['month'])]=r
        for r in part['new_prices']:prices[(r['native_security_id'],r['month'])]=r
    observed=pq.read_table(A/'monthly_volume_inputs_REAL.parquet').to_pylist();seen=set();monthdiffs=[]
    for r in observed:
        key=(r['native_security_id'],r['month']);seen.add(key);g=groups.get(key)
        if g is None:
            if r['source_rows']!=0 or norm(r['volume'])is not None:monthdiffs.append([key,'absent'])
            continue
        expected_complete=g['complete'];valid=g['finite']and g['quality']and g['ordinary']and expected_complete
        for name,own,other in [('rows',g['source_rows'],r['source_rows']),('expected',g['expected_rows'],r['expected_session_rows']),('volume',g['volume'],norm(r['volume'])),('finite',g['finite'],r['all_source_volume_values_finite_nonnegative']),('quality',g['quality'],r['purpose784_clear']),('complete',g['complete'],r['calendar_source_coverage_complete'])]:
            if own!=other:monthdiffs.append([key,name])
        if g['exact_sum']is not None and F(g['exact_sum'])!=F(r['Fraction_sum_exact']):monthdiffs.append([key,'Fraction sum'])
        digest=hashlib.sha256(b''.join(struct.pack('<q',x)for x in r['source_ordinals'])).hexdigest()
        if digest!=g['ordinals_sha256']:monthdiffs.append([key,'ordinal list'])
        if dt.datetime.fromisoformat(g['latest'])!=r['max_dependency_assumed_available']:monthdiffs.append([key,'clock'])
    assert len(observed)==len(seen)==2590*6
    # Independent accepted new2 input; all observed month-end values must match namespace checkpoints.
    handoff=read(Path(rc['accepted_two_class_typed_handoff']['path']));packetpin=next(r['output']for r in handoff['outputs']if r['role']=='output');assert bind(Path(packetpin['path']))==packetpin
    typed=pq.read_table(packetpin['path']).to_pylist();bykey={(r['native_security_id'],r['session_date'].isoformat()):r for r in typed};assert len(bykey)==1510
    calendar={}
    with Path(c['namespace_calendar']['path']).open()as f:
        for row in csv.DictReader(f):calendar[row['session_date'][:7]]=row['session_date'][:10]
    newIDs=set(ids)-oldIDs;assert newIDs=={119352,192918};newanswers=[];mom={pid:norm(vectors[pid]['Mom6m_raw_value'])for pid in ids}
    for pid in sorted(newIDs):
        points={};bad=[]
        for month in ['2020-06','2020-07','2020-08','2020-09','2020-10','2020-11']:
            point=bykey[(pid,calendar[month])];cachepoint=prices.get((pid,month));valid=point['source_observation_present']and point['closeadj']is not None and math.isfinite(point['closeadj'])and point['closeadj']>0 and point['field_issue_mask']is not None and not(point['field_issue_mask']&800)
            if point['source_observation_present']:
                assert cachepoint is not None and cachepoint['closeadj']==norm(point['closeadj'])and cachepoint['ordinal']==point['parquet_physical_ordinal']and cachepoint['mask']==point['field_issue_mask']
            if not valid:bad.append(month)
            else:
                assert point['published_at']is None and point['available_at']is None and point['assumed_available_at']<=pd.Timestamp(c['rank_reference_clock']);points[month]=point
        value=None if bad else points['2020-11']['closeadj']/points['2020-06']['closeadj']-1
        exact=None if bad else F(points['2020-11']['closeadj'])/F(points['2020-06']['closeadj'])-1
        mom[pid]=value;newanswers.append(dict(native_security_id=pid,raw=value,exact_ratio=str(exact)if exact is not None else None,bad_months=bad))
    means={};meanchecks=[]
    for pid in ids:
        mm=[groups.get((pid,m))for m in c['volume_months']];vals=[g['volume']for g in mm if g is not None and g['volume']is not None];exact=sum((F(x)for x in vals),F(0))/len(vals)if len(vals)>=5 else None
        # Source profile: faithfully rounded sum of monthly float inputs, then divide.
        source=float(sum((F(x)for x in vals),F(0)))/len(vals)if exact is not None else None
        means[pid]=source;meanchecks.append(dict(native_security_id=pid,valid_months=len(vals),exact_mean=str(exact)if exact is not None else None,source_profile_mean=source,ideal_one_round_mean=float(exact)if exact is not None else None))
    mvalues=[mom[pid]for pid in ids];vvalues=[means[pid]for pid in ids];M,Me=source_qcut(mvalues,10);V,Ve=source_qcut(vvalues,3);sm,sme=qcut_scalar(mvalues,10);sv,sve=qcut_scalar(vvalues,3);save('qcut_diagnostic.json',dict(M_labels=sum(a!=b for a,b in zip(M,sm)),V_labels=sum(a!=b for a,b in zip(V,sv)),M_edges=list(zip(Me,sme)),V_edges=list(zip(Ve,sve))));assert M==sm and V==sv and Me==sme and Ve==sve
    actual={r['native_security_id']:r for r in read(A/'raw_results.json')};assert set(actual)==set(ids)
    with Path(c['source_index']['path']).open()as f:index={int(r['permaticker']):r for r in csv.DictReader(f)}
    differences=list(monthdiffs);out=[]
    for i,pid in enumerate(ids):
        lr=norm(vectors[pid]['Mom36m_raw_value']);lower=len(presence.get(pid,set()));lower=max(lower,25)if lr is not None else lower
        start=index.get(pid,{}).get('source_min_date');upper=None
        if start:y,m=map(int,start[:7].split('-'));upper=max(0,(2020-y)*12+13-m)
        if upper is not None:assert lower<=upper
        gate=True if lower>=24 else False if upper is not None and upper<24 else None
        if V[i]!=3 or M[i]is None:raw=None;status='SOURCE_RULE_NULL'
        elif gate is False:raw=None;status='SOURCE_OBS_COUNT_LT24'
        elif gate is None:raw=None;status='HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE'
        else:raw=M[i];status='VALID_PROJECT_RAW'
        got=actual[pid]
        for label,a,b in [('raw',raw,got['raw']),('status',status,got['status']),('catMom',M[i],got['catMom']),('catVol',V[i],got['catVol']),('Mom6m',mom[pid],got['Mom6m']),('meanvol',means[pid],got['mean_volume_6calendar_min5']),('lower',lower,got['observed_month_count_lower_bound']),('upper',upper,got['observed_month_count_upper_bound']),('obs24',gate,got['obs24_gate'])]:
            if a!=b:differences.append([pid,label,a,b])
        assert got['rank_reference_clock']==c['rank_reference_clock']and got['output_eligibility_clock']==c['output_eligibility_clock']
        out.append(dict(native_security_id=pid,catMom=M[i],catVol=V[i],obs24_lower=lower,obs24_upper=upper,gate=gate,raw=raw,status=status))
    counts=dict(collections.Counter(r['status']for r in out));expected={'VALID_PROJECT_RAW':674,'SOURCE_RULE_NULL':1791,'SOURCE_OBS_COUNT_LT24':65,'HOLD_OBS_COUNT_24_INSUFFICIENT_EVIDENCE':60};assert counts==expected
    save('differences.json',dict(count=len(differences),differences=differences));assert not differences,differences[:8]
    save('monthly_and_mean_checks.json',dict(months=15540,observed_month_groups=len(groups),exact_Fraction_group_sums_checked=sum(g['exact_sum']is not None for g in groups.values()),nonordinary_target_rows=nonordinary,all_month_values_quality_ordinals_clocks_equal=True,mean_inputs=meanchecks))
    save('new_two_and_old_input_checks.json',dict(old_native_ids=2588,old_Mom6_and_LR_values_exact=True,old_parent_binding=bind(original),accepted_two_class_packet=packetpin,new_two=newanswers,no_namespace_cache_reread=True))
    save('qcut_result.json',dict(status='PASS_ALL_SOURCE_AND_SCALAR_INTEGER_LABELS',pandas=pd.__version__,numpy=np.__version__,source_profile=c['source_qcut_profile'],Mom10_edges=Me,Vol3_edges=Ve,Mom_valid=sum(x is not None for x in mvalues),volume_valid=sum(x is not None for x in vvalues),labels_compared=5180,label_differences=0,distinct_complete_reference_keys=2590,rank_reference_clock=c['rank_reference_clock'],output_eligibility_clock=c['output_eligibility_clock'],gates_applied_after_ranks=True))
    save('independent_2590_results.json',out)
    # Source qcut fixture boundaries, no A helper import.
    fixtures=[]
    for vals in [[1.,2.,3.,4.,5.,6.],[0.]*20,[None,0.,0.,1.,2.,3.,4.,5.,None],[1.,math.nextafter(1.,2.),2.,3.,4.,5.,6.,7.,8.,9.,10.]]:
        for q in [3,10]:
            a,e=source_qcut(vals,q);b,f=qcut_scalar(vals,q);assert a==b and e==f;fixtures.append(dict(n=len(vals),q=q,pass_equal=True))
    save('qcut_fixture_checks.json',dict(status='PASS_8_SOURCE_SCALAR_FIXTURES',checks=fixtures))
    assert all(bind(Path(p['path']))==p for p in bindings['metadata'])
    save('readback_result.json',dict(status='PASS_COMPLETE2590_SCOPED_RAW_MOMVOL',keys=2590,monthly_keys=15540,statuses=counts,month_differences=0,integer_label_differences=0,old_values_and_two_new_inputs_bound=True,obs24_unknown60_retained=True,namespace_sourcecache_additional_reads=0,original_source_reads=0,root_acceptance='PENDING'))
    print(json.dumps(dict(status='PASS',keys=2590,monthly=15540,labels=5180,statuses=counts,differences=0,additional_namespace_cache_reads=0),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
