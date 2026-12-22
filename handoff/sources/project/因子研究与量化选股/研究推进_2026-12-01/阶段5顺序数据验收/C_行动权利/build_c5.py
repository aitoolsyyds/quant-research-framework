"""Stage5 only: source-preserving annotations, interval dispositions, local unit checks."""
from pathlib import Path
from datetime import datetime, timezone
from hashlib import sha256
from bisect import bisect_left, bisect_right
from collections import Counter
import sys,json
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
ROOT=next(p for p in HERE.parents if (p/'总体规划与验收标准.md').exists())
BOARD=ROOT/'因子研究与量化选股'
AUDIT=BOARD/'中控/新中控接手_2026-12-01/stage5_data_audit_v2'
REVIEW=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01'
SOURCE=REVIEW/'rights_support_v1'
sys.path.insert(0,str(HERE/'public_review'))
from action_dispositions import classify
from action_adapter import assess_window,amount,cash_to_snapshot,stock_to_snapshot,fixed_cash_wealth,verified_cash_case

def native_json(value):
    if isinstance(value,np.generic):return value.item()
    raise TypeError(type(value).__name__)

def write_json(name,value):
    # Serialize before opening the final path: numpy bool errors cannot leave an empty PASS receipt.
    text=json.dumps(value,ensure_ascii=False,indent=2,default=native_json,allow_nan=False)+'\n'
    temp=HERE/(name+'.tmp');temp.write_text(text);temp.replace(HERE/name)

def binding(path):
    return {'path':str(path.resolve()),'bytes':path.stat().st_size,'sha256':sha256(path.read_bytes()).hexdigest()}

def main():
    out=HERE/'data';out.mkdir(exist_ok=True)
    dictionary_path=SOURCE/'action_type_unit_contract.csv'
    assert binding(dictionary_path)['sha256']=='e56eb92baeae8af3ff2bc8e7f927bac4af7b10cf688a15e587b180ff65531865'
    defs=pd.read_csv(dictionary_path,dtype=str,keep_default_na=False)
    dictionary=defs.set_index('action').to_dict('index')
    assert len(defs)==len(dictionary)==64
    src=SOURCE/'actions_native_inputs_units_v2.parquet'
    raw=pd.read_parquet(src)
    assert len(raw)==723993 and raw.action.nunique()==64
    signatures=['action','source_unit_mode','allowed_route','official_unittype']
    defs[['record_purpose','not_additive_cash_or_security','row_value_policy','remaining_event_requirement']]=[
        classify(*r,dictionary) for r in defs[signatures].itertuples(index=False,name=None)]
    assert not defs.record_purpose.eq('UNRECOGNIZED_OR_CONTRACT_MISMATCH').any()
    defs.to_csv(out/'action_routes_64.csv',index=False)
    annotated=raw.merge(defs[signatures+['record_purpose','not_additive_cash_or_security','row_value_policy','remaining_event_requirement']],
        on=signatures,how='left',sort=False,validate='many_to_one')
    assert annotated.record_purpose.notna().all()
    annotated['not_additive_cash_or_security']=annotated.not_additive_cash_or_security.astype(bool)
    pd.testing.assert_frame_equal(annotated[raw.columns],raw)
    annotated.insert(0,'source_record_ordinal',np.arange(len(raw),dtype='int64'))
    native=pd.to_numeric(raw.permaticker,errors='raise')
    valid=native.notna() & np.isfinite(native) & native.gt(0) & native.eq(np.floor(native))
    assert (native.isna() | valid).all()
    annotated['native_key_status']=np.where(valid,'NATIVE_CLASS_ID_PRESENT','MISSING_NATIVE_ID_DO_NOT_JOIN')
    annotated['holding_window_cleared']=False
    mask=raw.action.eq('dividend')
    cash_values=[None]*len(raw)
    normalization=['NOT_A_CASH_CONVERSION']*len(raw)
    for i,v in raw.loc[mask,'value'].items():
        try:
            cash_values[i]=str(amount(v))
            normalization[i]='PASS_SAME_SNAPSHOT_CASH_NO_SECOND_SPLIT'
        except ValueError:
            normalization[i]='WAIT_INVALID_DIVIDEND'
    annotated['normalized_cash_snapshot_USD']=cash_values
    annotated['normalization_status']=normalization
    annotated.to_parquet(out/'action_use_dispositions.parquet',index=False)
    back=pd.read_parquet(out/'action_use_dispositions.parquet')
    pd.testing.assert_frame_equal(back,annotated)
    # Preserve all original columns, values, native null IDs, typed units and source ordinal.
    pd.testing.assert_frame_equal(back[raw.columns],raw)
    windows=pd.read_csv(AUDIT/'单位隔离区间.csv',dtype=str,keep_default_na=False)
    assert len(windows)==33770 and not windows.duplicated(['period_id','security_id','horizon_id']).any()
    exceptions=json.loads((REVIEW/'derived/rights_dependent_use_exceptions.json').read_text())
    groups={}
    for native_key,g in raw.assign(source_record_ordinal=np.arange(len(raw),dtype='int64')).loc[valid].groupby('permaticker',sort=False):
        records=[]
        for r in g.sort_values('date',kind='stable').to_dict('records'):
            r['security_id']='SHARADAR:'+str(int(native_key))
            records.append(r)
        groups['SHARADAR:'+str(int(native_key))]=([r['date'] for r in records],records)
    results=[];links=[]
    for w in windows.to_dict('records'):
        dates,records=groups.get(w['security_id'],([],[]))
        rows=records[bisect_left(dates,w['entry_date']):bisect_right(dates,w['exit_date'])]
        result=assess_window(w['security_id'],w['entry_date'],w['exit_date'],rows,dictionary,exceptions)
        results.append({**w,'data_status':result['status'],'blocking_reasons':';'.join(result['blocking_reasons']),
            'all_interval_action_rows':len(rows),'metadata_action_rows':len(result['metadata_actions']),
            'basis_evidence_rows':len(result['basis_evidence_actions']),
            'holding_window_cleared':False,'source_unit_error_kept':True})
        for r in rows:
            links.append({**{k:w[k] for k in ['period_id','security_id','horizon_id','entry_date','exit_date']},
                **{k:r[k] for k in ['source_record_ordinal','date','action','value','source_unit_mode','allowed_route','official_unittype']}})
    result=pd.DataFrame(results);link=pd.DataFrame(links)
    # Existing derived boundary quotes only. Distinguish missing exact marks from
    # entitlement unknowns; never infer zero at an earlier venue departure.
    price_ids=sorted({int(x.split(':')[1]) for x in windows.security_id})
    boundary=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',
        columns=['permaticker','date','open','zero_volume'],filters=[('permaticker','in',price_ids)]).to_pandas()
    boundary['security_id']='SHARADAR:'+boundary.permaticker.astype('int64').astype(str)
    boundary['date']=boundary.date.astype(str)
    assert not boundary.duplicated(['security_id','date']).any()
    for point in ['entry','exit']:
        q=boundary[['security_id','date','open','zero_volume']].rename(columns={
            'date':point+'_date','open':point+'_open','zero_volume':point+'_zero_volume'})
        result=result.merge(q,on=['security_id',point+'_date'],how='left',validate='many_to_one',sort=False)
        result[point+'_quote_present']=result[point+'_open'].notna()
        result[point+'_zero_volume']=result[point+'_zero_volume'].astype('boolean')
    assert len(result)==len(windows)
    result.to_parquet(out/'window_dispositions.parquet',index=False)
    link.to_parquet(out/'all_interval_action_links.parquet',index=False)
    pd.testing.assert_frame_equal(pd.read_parquet(out/'window_dispositions.parquet'),result)
    result.groupby(['period_id','data_status'],dropna=False).agg(windows=('security_id','size'),securities=('security_id','nunique')).reset_index().to_csv(out/'period_impact.csv',index=False)
    reason_counts=Counter(reason for reasons in result.blocking_reasons for reason in set(reasons.split(';')) if reason)
    # Existing, separately verified nominal/economic component evidence; no new labels.
    rights=json.loads((SOURCE/'rights_units_v1.json').read_text())
    case_checks=[]
    for r in rights:
        c={'security_id':r['security_id'],'ticker':r['ticker'],'event':r['economic_event_date'],
           'source_primary':r['source_primary'],'type':r['right_components']['type'],
           'target_factor':r['target_future_split_factor'],'unit_check_status':r['unit_check_status']}
        if r['nominal_cash_USD_per_event_target_share'] is not None:
            value=cash_to_snapshot(r['nominal_cash_USD_per_event_target_share'],r['target_future_split_factor'])
            assert abs(value-amount(r['cash_USD_per_snapshot_target_unit']))<amount('0.00000001')
            c['cash_snapshot']=str(value)
        if r['nominal_receiver_ratio'] is not None:
            value=stock_to_snapshot(r['nominal_receiver_ratio'],r['target_future_split_factor'],r['receiver_future_split_factor'])
            assert abs(value-amount(r['receiver_snapshot_units_per_snapshot_target_unit']))<amount('0.00000001')
            c['receiver_snapshot_units']=str(value)
            c['receiver_security_id']=r['receiver_security_id']
        c['remaining']='CVR_VALUE_REQUIRED' if 'CVR' in r['right_components'] else ('ELECTION_AND_EXACT_HORIZON_MARKS_REQUIRED' if r['right_components']['type']!='cash_right' else 'LOCAL_CASH_ONLY_CASE_NOT_ALL_EVENTS')
        case_checks.append(c)
    # Narrow real boundary sample from already-derived native prices, no raw 45m scan.
    selected=[]
    manifest_path=BOARD/'研究推进_2026-12-01/C_程序规则/status_schema_repair_v1/status_input_manifest.json'
    original_status=json.loads(manifest_path.read_text())
    local_plan_bindings=[]
    for r in rights:
        if r['right_components']['type']!='cash_right':continue
        # Take a fixed original 6m plan whose entry predates the known cash event.
        period={'ATVI':'202309','SPLK':'202402','CTXS':'202208'}[r['ticker']]
        ref=original_status['months'][period]
        plans=pd.read_csv(ref['path'],usecols=['security_id','entry_date','exit_date','period_id','horizon_id'],dtype=str)
        eligible=plans.loc[plans.security_id.eq(r['security_id']) & plans.horizon_id.eq('6m')]
        assert len(eligible)==1
        selected.append((r,eligible.iloc[0].to_dict()))
        local_plan_bindings.append({'period_id':period,**ref,'consumed_columns':list(plans.columns),'sha256_policy':'inherited previously accepted status manifest binding'})
    prices=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',columns=['permaticker','date','open','zero_volume'],
        filters=[('permaticker','in',[int(r['security_id'].split(':')[1]) for r,w in selected])]).to_pandas()
    local_cash=[]
    for r,w in selected:
        quotes=prices.loc[prices.permaticker.eq(int(r['security_id'].split(':')[1])) & prices.date.astype(str).eq(w['entry_date'])]
        assert len(quotes)==1
        dates,records=groups[r['security_id']]
        rows=records[bisect_right(dates,w['entry_date']):bisect_right(dates,r['economic_event_date'])]
        # Only verified cash-only rows and non-distributing metadata; preserve every dividend.
        allowed={'acquisitionby','acquisitioncash','acquisitioncashusd','delisted','tickerchangefrom','tickerchangeto','namechangefrom','namechangeto','dividend','exchangefrom','exchangeto'}
        assert all(x['action'] in allowed for x in rows), sorted({x['action'] for x in rows})
        assert not any(x['security_id']==r['security_id'] and w['entry_date']<=x['event_date']<=w['exit_date'] for x in exceptions)
        dividend=[(x['date'],x['value']) for x in rows if x['action']=='dividend']
        snapshot='sharadar-full-history-2026-12-01-fixed-snapshot'
        primary_binding=binding(Path(r['source_primary']['source_path']))
        assert primary_binding['sha256']==r['source_primary']['source_sha256']
        primary_binding['snapshot_id']=snapshot
        all_rows=records[bisect_left(dates,w['entry_date']):bisect_right(dates,w['exit_date'])]
        entry_quote={'security_id':r['security_id'],'date':w['entry_date'],'open':quotes.iloc[0]['open'],
                     'snapshot_id':snapshot,'price_basis':'single_snapshot_split_adjusted_share_units'}
        # Exact existing daily-store point for the reviewed pre-event unit anchor.
        import datetime as dt
        store=BOARD/'研究推进_2026-12-01/B_数据适配/full_daily_v1/store'
        sm=json.loads((store/'manifest.json').read_text())
        assert sm['status']=='COMPLETE' and sm['data_complete'] is True and sm['snapshot_id']==snapshot
        pid=int(r['security_id'].split(':')[1])
        point_path=store/f'bucket_{pid%64:02d}.parquet'
        point=pq.read_table(point_path,columns=['date','close','closeunadj','source_row_id'],
               filters=[('permaticker','=',pid),('date','=',dt.date.fromisoformat(r['target_quote_date']))]).to_pylist()
        assert len(point)==1
        target_quote={**point[0],'date':str(point[0]['date']),'security_id':r['security_id'],'snapshot_id':snapshot}
        primary_binding['target_quote_source']={'path':str(point_path),'source_row_id':point[0]['source_row_id'],
            'store_manifest':binding(store/'manifest.json'),'hash_policy':'inherit accepted partition hashes'}
        terminal_rows=[x for x in all_rows if x['action']=='acquisitionby']
        assert len(terminal_rows)==1
        terminal=terminal_rows[0]
        primary_binding['native_terminal']={'security_id':r['security_id'],'action':'acquisitionby',
            'date':terminal['date'],'source_record_ordinal':int(terminal['source_record_ordinal']),
            'economic_event_date':r['economic_event_date'],'link_status':'PRIMARY_AND_NATIVE_RELATION_MATCHED',
            'source_action_file':str(SOURCE/'actions_native_inputs_units_v2.parquet'),
            'date_meaning':'official acquired-class last-trade date; distinct from primary completion',
            'scope':'Previously reviewed native/primary cases only; not an all-events chronology certification'}
        arithmetic=verified_cash_case(r['security_id'],w['entry_date'],w['exit_date'],entry_quote,r,dividend,
                         source_binding=primary_binding,target_quote=target_quote,action_rows=all_rows,dictionary=dictionary,exceptions=exceptions)
        local_cash.append({**w,'economic_event_date':r['economic_event_date'],'entry_open':float(quotes.iloc[0]['open']),
            'entry_zero_volume':bool(quotes.iloc[0]['zero_volume']),'dividends':dividend,'action_types':sorted({x['action'] for x in rows}),
            'calculation':arithmetic,'primary':r['source_primary'],'cash_receipt_observed':False,'scope':'DATA_QA_EX_POST_ECONOMIC_ENTITLEMENT_ONLY'})
    write_json('real_numeric_cases.json',{'unit_components':case_checks,'fixed_horizon_cash_cases':local_cash,
        'fixed_plan_bindings':local_plan_bindings,'not_full_labels':True})
    cancellation=json.loads((REVIEW/'derived/BBBYQ_primary_cancellation_right.json').read_text())
    terminal_source=binding(Path(cancellation['source_path']))
    assert terminal_source['sha256']==cancellation['source_sha256']
    terminal=pd.read_csv(SOURCE/'BBBYQ_holding_horizon_support.csv',dtype=str,keep_default_na=False)
    assert terminal.security_id.eq(cancellation['security_id']).all()
    effective=terminal.planned_exit_session.ge(cancellation['economic_event_date'])
    assert effective.eq(terminal.cancellation_effective_by_planned_exit.eq('True')).all()
    assert terminal.missing_mark_imputed_zero.eq('False').all()
    assert terminal.planned_exit_not_truncated_at_universe_exit.eq('True').all()
    write_json('terminal_boundary_checks.json',{'status':'PASS_DATE_BOUNDARY_ONLY_NOT_COMPLETE_WEALTH',
        'primary_zero_evidence':cancellation,'primary_binding':terminal_source,
        'fixed_plans':terminal.to_dict('records'),'planned_exits_before_effective':int((~effective).sum()),
        'plans_after_cancellation':int(effective.sum()),'intermediate_OTC_mark_missing':int(terminal.data_support_status.eq('OTC_INTERMEDIATE_EXIT_MARK_MISSING').sum()),
        'rule':'No zero before actual cancellation date. Post-effective common-zero is an evidenced component; review all other rights. Missing quote is not zero.'})
    special=link.loc[link.action.isin(['mergerfrom','spacunitseparation','spacmerger'])]
    sample_keys=special.drop_duplicates('security_id').head(6)[['period_id','security_id','horizon_id']]
    samples=link.merge(sample_keys,on=['period_id','security_id','horizon_id'],how='inner')
    samples.to_csv(out/'real_multi_action_samples.csv',index=False)
    # Explicit mergerfrom adjacency proof: inspect ALL linked rights, not just same date.
    merger_keys=link.loc[link.action.eq('mergerfrom'),['period_id','security_id','horizon_id']].drop_duplicates()
    merger_links=link.merge(merger_keys,on=['period_id','security_id','horizon_id'],how='inner')
    merger_links.to_csv(out/'mergerfrom_all_window_actions.csv',index=False)
    summary={'status':'PARTIAL_TYPED_ROUTES_AND_LOCAL_UNIT_HORIZON_CHECKS','created_at_utc':datetime.now(timezone.utc).isoformat(),
      'source_rows':len(raw),'output_rows':len(back),'source_action_types':64,'source_units_and_values_changed':False,
      'source_column_full_readback_equal':True,'source_rows_removed':0,'missing_native_rows':int((~valid).sum()),
      'normalized_dividend_status':annotated.loc[mask,'normalization_status'].value_counts().to_dict(),
      'historical_unit_error_windows_before':len(windows),'historical_windows_retained_after':len(result),'securities':windows.security_id.nunique(),
      'data_use_status_counts':result.data_status.value_counts().to_dict(),'blocking_reason_overlapping_windows':dict(reason_counts),
      'full_interval_links':len(link),'new_wealth_labels_generated':0,'holding_windows_automatically_cleared':0,
      'unit_cases':len(case_checks),'real_fixed_cash_cases':len(local_cash),
      'endpoint_coverage':result.groupby(['entry_quote_present','exit_quote_present']).size().rename('windows').reset_index().to_dict('records'),
      'terminal_metadata_windows_with_exact_exit':int((result.blocking_reasons.str.contains('REQUIRED:delisted') & result.exit_quote_present).sum()),
      'terminal_metadata_windows_without_exact_exit':int((result.blocking_reasons.str.contains('REQUIRED:delisted') & ~result.exit_quote_present).sum()),
      'not_bias_free':'Unresolved rights are selective missingness; no efficacy or adoption inference.',
      'stage5_global_acceptance':'NOT_CLAIMED_CONTROLLER_ONLY',
      'factor_or_effect_work_run':False}
    write_json('validation.json',summary)
    inputs=[src,dictionary_path,SOURCE/'rights_units_v1.json',SOURCE/'manifest.json',REVIEW/'derived/rights_dependent_use_exceptions.json',AUDIT/'单位隔离区间.csv',AUDIT/'行动隔离影响统计.json',AUDIT/'非现金元数据隔离样本.json',AUDIT/'MTCH_分拆边界行情样本.json',SOURCE/'BBBYQ_holding_horizon_support.csv',REVIEW/'derived/BBBYQ_primary_cancellation_right.json',manifest_path]
    write_json('input_bindings.json',{'files':[binding(p) for p in inputs],'prices':{'path':str(REVIEW/'derived/prices_boundaries_native.parquet'),'bytes':(REVIEW/'derived/prices_boundaries_native.parquet').stat().st_size,'hash_policy':'inherit frozen manifests; no repeated 73MB hash','columns_read':['permaticker','date','open','zero_volume'],'selected_native_ids':len(price_ids),'scope':'exact endpoint data-availability audit for original33770 isolated windows plus3 cash-only cases'}})
    write_json('data_manifest.json',{'status':summary['status'],'artifacts':[binding(p) for p in out.iterdir() if p.is_file()],
         'entrypoint':str(Path(__file__).resolve()),'consumer_adoption':'NOT_ADOPTED_BY_OLD_RUNS','interface':'public_review/action_adapter.py; action_use_dispositions preserves every source column; window_dispositions preserves full33770 denominator'})
    print(json.dumps(summary,ensure_ascii=False,default=native_json))
if __name__=='__main__':main()
