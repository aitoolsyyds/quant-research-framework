"""Fixed real cases and explicitly separate perturbations; no outcomes/statistics."""
from pathlib import Path
import hashlib
import json
import sys

sys.dont_write_bytecode=True
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from calculator import NativeHistory, daily_store, VERSION
from reference import reference_value

OUT=Path(__file__).resolve().parent
A=OUT.parent
WORK=A.parent
ROOT=WORK.parent
B=WORK/'B_数据适配'
CTRL=ROOT/'中控/新中控接手_2026-12-01'
STORE=B/'full_daily_v1/store'
PERIODS=['200001','200401','201001','202009','202501','202610']
checks={}


def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def put(name,obj):
    (OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')


def check(name,condition):
    checks[name]=bool(condition)
    if not condition:raise AssertionError(name)


def main():
    # Explicit file receipts only; never hash store buckets or the original GB table.
    frozen={str(p):sha(p) for p in A.rglob('*') if p.is_file() and OUT not in p.parents}
    spec_path=A/'next_batch_specs_v1/specs.json'
    old=json.loads(spec_path.read_text())
    acceptance=CTRL/'A_下一批规格中控验收.json'
    decision=json.loads(acceptance.read_text())
    check('controller_released_source_holds',decision['status']=='PASS_NEXT_BATCH_SPEC_SCOPE')
    specs=old['specs']
    for spec in specs:
        if spec['source_id']=='JKP153:ret_60_12':spec['direction']['sign']=-1
        spec['numeric_acceptance_authority']={'path':str(acceptance),'sha256':sha(acceptance)}
        spec['review_gate']={'state':'RELEASED_BY_CONTROLLER_FOR_NUMERICAL_PREPARATION',
                             'research_effect_execution':False}
    put('accepted_numeric_specs.json',{'source':str(spec_path),'source_sha256':sha(spec_path),
                                      'controller_acceptance':str(acceptance),'specs':specs})
    m=daily_store.load_manifest(STORE)
    check('store_time_acceptance',json.loads((CTRL/'B_全源日线接口中控验收.json').read_text())['status']=='PASS_FULL_DAILY_CONSUMER_WITH_TIME_FIX')
    calendar_path=Path(m['calendar']['path'])
    cal=pd.read_csv(calendar_path).rename(columns={'close':'close_at','open':'open_at'})
    cal['session_date']=pd.to_datetime(cal.session_date)
    cal['close_at']=pd.to_datetime(cal.close_at,utc=True)
    cal['open_at']=pd.to_datetime(cal.open_at,utc=True)
    representative=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/representative_daily_prices.parquet'
    ids=sorted(pq.read_table(representative,columns=['permaticker']).to_pandas().permaticker.unique().tolist())
    check('same_21_representative_ids',len(ids)==21)
    exceptions_path=ROOT/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/rights_dependent_use_exceptions.json'
    exceptions=json.loads(exceptions_path.read_text())
    histories={}; inputs=[]; read_receipts=[]; results=[]
    for pid in ids:
        frame=daily_store.read_security(STORE,int(pid))
        history=NativeHistory(frame,cal,data_through_session='2026-11-27')
        histories[int(pid)]=history
        inputs.append(frame)
        read_receipts.append({'permaticker':int(pid),'security_id':history.sid,
                              'rows':len(frame),'first_date':str(history.frame.date.min().date()),
                              'last_date':str(history.frame.date.max().date()),
                              'bucket':int(pid)%m['bucket_count'],'reader':'daily_store.read_security(full-history)',
                              'native_unique_dates':not history.frame.date.duplicated().any()})
        for period in PERIODS:results.extend(history.calculate(specs,period,exceptions=exceptions))
        print('read and calculated',history.sid,len(frame),flush=True)
    # One targeted rights-crossing numerical case; not a full monthly sweep.
    results.extend(histories[120790].calculate(specs,'202101',exceptions=exceptions))
    real=pd.concat(inputs,ignore_index=True)
    real.attrs={}
    real.to_parquet(OUT/'real_input_21.parquet',index=False)
    put('input_read_receipts.json',read_receipts)
    put('numeric_results.json',results)
    pd.DataFrame(results).to_parquet(OUT/'numeric_results.parquet',index=False)
    check('all_ten_ids_retained',len({r['source_id'] for r in results})==10 and len(results)==21*6*10+10)
    check('nine_units_only_per_security_period',all(max(h.calls.values())==1 for h in histories.values()))
    # Independent Decimal formulas and independent calendar windows on actual
    # source values; compare all cases, including missing and rights holds.
    ref_cache={}; comparisons=[]
    for r in results:
        key=(r['permaticker'],r['period_id'],r['execution_unit'])
        if key not in ref_cache:
            ref_cache[key]=reference_value(r['source_id'],histories[r['permaticker']].frame,
                                            r['period_id'],cal,exceptions)
        ref=ref_cache[key]
        if r['raw_value'] is None:
            ok=ref['raw'] is None and ref['reason']==r['exclusion_reason']
            error=None
        else:
            error=abs(r['raw_value']-ref['raw']) if ref['raw'] is not None else None
            ok=ref['raw'] is not None and np.isclose(r['raw_value'],ref['raw'],rtol=1e-11,atol=1e-12)
            ok=bool(ok and ref['source_row_ids']==r['source_row_ids'] and ref['latest_available_at']==r['latest_input_available_at'])
        comparisons.append({'source_id':r['source_id'],'security_id':r['security_id'],
                            'period_id':r['period_id'],'actual_raw':r['raw_value'],'reference_raw':ref['raw'],
                            'actual_status':r['exclusion_reason'] or 'valid','reference_status':ref['reason'] or 'valid',
                            'absolute_error':error,'pass':bool(ok)})
    put('independent_numeric_comparison.json',comparisons)
    check('independent_all_raw_missing_and_time',all(c['pass'] for c in comparisons))
    valid=[r for r in results if r['quality_status']=='valid']
    check('each_id_has_real_valid_case',all(any(r['source_id']==s['source_id'] for r in valid) for s in specs))
    check('each_id_has_real_missing_case',all(any(r['source_id']==s['source_id'] and r['quality_status']=='excluded' for r in results) for s in specs))
    check('direction_applied_once',all(r['oriented_value']==r['raw_value']*r['direction'] for r in valid if r['direction'] is not None))
    check('stddev_no_direction_or_oriented_score',all(r['direction'] is None and r['oriented_value'] is None for r in results if r['source_id']=='TALIB::STDDEV'))
    check('percentiles_never_fabricated',all(r['percentile_score'] is None for r in results))
    check('no_future_dependency_valid',all(pd.Timestamp(r['latest_input_available_at'])<=pd.Timestamp(r['signal_available_at']) for r in valid))
    check('real_dependent_rights_hold_local',any(r['exclusion_reason']=='UNRESOLVED_DEPENDENT_RIGHTS_WINDOW' for r in results))
    alias_groups={}
    for r in results:
        if r['source_id'] in {'OSAP:2026.10:Mom6m','JKP153:ret_6_1'}:
            alias_groups.setdefault((r['security_id'],r['period_id']),[]).append(r)
    check('mom6_ret6_alias_raw_and_execution_key',all(len(v)==2 and v[0]['raw_value']==v[1]['raw_value'] and v[0]['execution_key']==v[1]['execution_key'] for v in alias_groups.values()))
    # Compact auditable source rows for one valid example per execution unit.
    examples=[];seen=set()
    for r in sorted(valid,key=lambda r:(r['permaticker']!=199059,r['period_id']!='202009')):
        if r['execution_unit'] in seen:continue
        seen.add(r['execution_unit'])
        source=histories[r['permaticker']].rows.loc[pd.to_datetime(r['dependency_dates'])]
        if r['operation']=='CLOSE_HIGH_RATIO':
            selected=source.loc[[source.close.idxmax(),source.index[-1]]].drop_duplicates('source_row_id')
        elif r['operation']=='SAMPLE_SD_MONTH_VOLUME':
            selected=source.iloc[[0,-1]]
        else:selected=source
        fields=['date','source_row_id','closeadj','close','volume','available_at']
        example=dict(r)
        example['selected_source_rows']=selected[fields].to_dict('records')
        example['reference']=ref_cache[(r['permaticker'],r['period_id'],r['execution_unit'])]
        if r['operation']=='SAMPLE_SD_MONTH_VOLUME':
            t=pd.Period(r['period_id'],freq='M')
            example['actual_month_volumes']=histories[r['permaticker']].monthly.loc[pd.period_range(t-35,t,freq='M'),['volume','expected_session_count','observed_session_count']].reset_index().astype(str).to_dict('records')
        examples.append(example)
    put('real_formula_examples.json',examples)
    # Separate perturbations are modifications of saved real input rows. They
    # demonstrate behavior and are never merged into numeric_results.
    original=histories[199059]
    one=lambda spec:next(s for s in specs if s['source_id']==spec)
    perturb=[]
    gap=original.frame.loc[original.frame.date.ne(pd.Timestamp('2020-08-25'))].copy()
    gap.attrs=original.frame.attrs.copy()
    gh=NativeHistory(gap,cal,data_through_session='2026-11-27')
    sd=one('TALIB::STDDEV')
    gap_bad=gh.calculate([sd],'202009')[0]
    gap_reset=gh.calculate([sd],'202010')[0]
    original_oct=original.calculate([sd],'202010')[0]
    check('gap_not_compressed_and_window_reset',gap_bad['exclusion_reason']=='MISSING_EXPECTED_INPUT_ROWS' and gap_reset['quality_status']=='valid' and gap_reset['raw_value']==original_oct['raw_value'])
    perturb.append({'case':'remove_real_2020_08_25_then_rewarm','kind':'modified real fixture,not observed source missingness','excluded':gap_bad,'after_gap_leaves_22_close_window':gap_reset})
    high=one('OSAP:2026.10:High52');mr=one('OSAP:2026.10:MaxRet')
    early_clock=original.profile_clock(pd.Period('2020-09'),False)
    early=original.calculate([high,mr],'202009',clock_overrides={s['execution_unit']:early_clock for s in [high,mr]})
    check('current_month_rejects_first_pair_old_clock',all(r['exclusion_reason']=='INPUT_NOT_AVAILABLE_BY_SCORE' for r in early))
    perturb.append({'case':'old_month_end_plus1s_clock','kind':'counterfactual score clock on real inputs','results':early})
    fields=original.frame.copy();fields.attrs=original.frame.attrs.copy()
    fields['high']=fields.high*100
    fields.loc[fields.date.eq(pd.Timestamp('2020-08-25')),'volume']=np.nan
    fields.loc[fields.date.eq(pd.Timestamp('2020-08-25')),'field_issue_mask']|=1<<4
    fh=NativeHistory(fields,cal,data_through_session='2026-11-27')
    pure=fh.calculate([high,one('OSAP:2026.10:Mom6m')],'202009')
    baseline=original.calculate([high,one('OSAP:2026.10:Mom6m')],'202009')
    check('high52_ignores_daily_high_and_unrelated_bad_volume',all(a['raw_value']==b['raw_value'] for a,b in zip(pure,baseline)))
    badvol=fh.calculate([one('OSAP:2026.10:VolSD')],'202009')[0]
    check('volume_problem_is_local_to_volume_use',badvol['exclusion_reason']=='INVALID_REQUIRED_FIELD')
    perturb.append({'case':'high_times100_and_one_volume_nan','kind':'modified real fixture','price_results':pure,'volume_result':badvol})
    zeros=original.frame.copy();zeros.attrs=original.frame.attrs.copy()
    zmask=zeros.date.dt.to_period('M').eq(pd.Period('2020-07'))
    zeros.loc[zmask,'volume']=0.;zeros.loc[zmask,'zero_volume']=True
    zh=NativeHistory(zeros,cal,data_through_session='2026-11-27')
    zd=zh.calculate([one('OSAP:2026.10:DolVol')],'202009')[0]
    check('zero_month_log_domain_not_minus_infinity',zd['raw_value'] is None and zd['exclusion_reason']=='LOG_DOMAIN_INVALID')
    perturb.append({'case':'whole_required_month_volume_zero','kind':'modified real fixture','result':zd})
    flat=original.frame.copy();flat.attrs=original.frame.attrs.copy()
    needed=pd.to_datetime(next(r for r in valid if r['permaticker']==199059 and r['period_id']=='202009' and r['source_id']=='TALIB::STDDEV')['dependency_dates'])
    flat.loc[flat.date.isin(needed),'closeadj']=100.
    flath=NativeHistory(flat,cal,data_through_session='2026-11-27')
    flat_value=flath.calculate([sd],'202009')[0]
    check('constant_daily_returns_stddev_zero_valid',flat_value['quality_status']=='valid' and flat_value['raw_value']==0.)
    perturb.append({'case':'constant_real_window_prices','kind':'modified real fixture','result':flat_value})
    put('boundary_and_reset_cases.json',perturb)
    check('real_zero_volume_observations_retained',int(real.zero_volume.sum())>0 and len(real)==sum(r['rows'] for r in read_receipts))
    real.loc[real.zero_volume,['permaticker','ticker','date','source_row_id','close','volume','available_at']].head(20).to_csv(OUT/'real_zero_volume_rows.csv',index=False)
    summary=[]
    for spec in specs:
        rs=[r for r in results if r['source_id']==spec['source_id']]
        cs=[c for c in comparisons if c['source_id']==spec['source_id'] and c['absolute_error'] is not None]
        summary.append({'source_id':spec['source_id'],'execution_unit':spec['execution_unit'],
                        'cases':len(rs),'valid':sum(r['quality_status']=='valid' for r in rs),
                        'excluded':sum(r['quality_status']=='excluded' for r in rs),
                        'missing_reasons':pd.Series([r['exclusion_reason'] for r in rs if r['quality_status']=='excluded']).value_counts().to_dict(),
                        'max_abs_reference_error':max((c['absolute_error'] for c in cs),default=None),
                        'status':'PASS_BOUNDED_NUMERIC_AND_TIME','effect_conclusion':'NOT_TESTED'})
    put('per_source_summary.json',summary)
    bound=[spec_path,acceptance,CTRL/'B_全源日线接口中控验收.json',B/'full_daily_v1/daily_store.py',
           B/'full_daily_v1/reader_contract.json',STORE/'manifest.json',Path(m['security_index']),
           B/'frequency_v1/frequency.py',B/'adapter.py',ROOT/'研究框架/sharadar_adapter.py',calendar_path,exceptions_path,representative]
    put('input_manifest.json',{'version':VERSION,'snapshot_id':m['snapshot_id'],'files':{str(p):{'sha256':sha(p),'bytes':p.stat().st_size} for p in bound},
                               'source_store_binding':m['source'],'store_buckets_not_rehashed':True,
                               'real_input_copy':{'path':str(OUT/'real_input_21.parquet'),'sha256':sha(OUT/'real_input_21.parquet'),'rows':len(real)},
                               'selected_periods':PERIODS,'extra_case':{'permaticker':120790,'period':'202101','purpose':'dependent rights local hold'},
                               'representative_ids':ids,'additional_old_securities':[],
                               'source_read_scope':'21 full native histories via accepted buckets;no original stocks scan',
                               'code':{str(p):sha(p) for p in OUT.glob('*.py')},
                               'command':sys.executable+' -B '+str(Path(__file__).resolve())})
    check('frozen_A_and_prior_queues_unchanged',all(sha(p)==h for p,h in frozen.items()))
    check('B_reader_frequency_adapter_unchanged',all(sha(p)==json.loads((OUT/'input_manifest.json').read_text())['files'][str(p)]['sha256'] for p in [B/'full_daily_v1/daily_store.py',B/'frequency_v1/frequency.py',B/'adapter.py']))
    put('validation_result.json',{'status':'PASS','checks':checks,'passed':sum(checks.values()),'total':len(checks),
                                  'cases':len(results),'source_ids':10,'unique_units':9,'full_history_rows':len(real),
                                  'scope':'real bounded scalar formulas/time and perturbations;not qualification/percentile/effect acceptance',
                                  'all_previous_A_file_bindings':frozen})
    print(json.dumps({'status':'PASS','checks':len(checks),'cases':len(results),'rows':len(real),'summary':summary},ensure_ascii=False),flush=True)


if __name__=='__main__':main()
