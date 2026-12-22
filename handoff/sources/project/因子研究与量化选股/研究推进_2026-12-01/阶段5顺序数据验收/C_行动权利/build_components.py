"""Convert existing isolated-window cash/stock components; no full wealth or effects."""
from pathlib import Path
from bisect import bisect_right
import sys,json
import pandas as pd
import numpy as np
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE/'public_review'))
from component_units import convert_component
from build_c5 import ROOT,BOARD,REVIEW,SOURCE,AUDIT,write_json,binding
SNAPSHOT='sharadar-full-history-2026-12-01-fixed-snapshot'

def main():
    dictionary=pd.read_csv(SOURCE/'action_type_unit_contract.csv',dtype=str,keep_default_na=False).set_index('action').to_dict('index')
    actions=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    actions['source_record_ordinal']=np.arange(len(actions),dtype='int64')
    linked=pd.read_parquet(HERE/'data/all_interval_action_links.parquet')
    selected=actions.loc[actions.source_record_ordinal.isin(linked.source_record_ordinal) & actions.action.isin(['acquisitioncash','acquisitionstock','spinoff'])].copy()
    selected['security_id']='SHARADAR:'+selected.permaticker.astype('int64').astype(str)
    prices=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',columns=['permaticker','date','close','closeunadj','open','zero_volume']).to_pandas()
    prices['date']=prices.date.astype(str)
    assert not prices.duplicated(['permaticker','date']).any()
    quotes={}
    for key,g in prices.groupby('permaticker',sort=False):
        g=g.sort_values('date');records=g.to_dict('records')
        for r in records:r.update(security_id='SHARADAR:'+str(int(key)),snapshot_id=SNAPSHOT)
        quotes[int(key)]=([r['date'] for r in records],records)
    basis_actions={int(key):g[['date','action']].to_dict('records') for key,g in actions.loc[actions.action.isin(['split','adrratiosplit']) & actions.permaticker.notna()].groupby('permaticker',sort=False)}
    def anchor(key,day):
        if key is None:return None
        dates,rows=quotes.get(key,([],[]));idx=bisect_right(dates,day)-1
        return None if idx<0 else rows[idx]
    converted=[]
    daily_store=BOARD/'研究推进_2026-12-01/B_数据适配/full_daily_v1/store'
    daily_manifest=json.loads((daily_store/'manifest.json').read_text())
    assert daily_manifest['status']=='COMPLETE' and daily_manifest['data_complete'] is True
    assert daily_manifest['snapshot_id']==SNAPSHOT
    point_reads=[]
    def exact_quote(key,day):
        path=daily_store/f'bucket_{key%64:02d}.parquet'
        import datetime
        table=pq.read_table(path,columns=['permaticker','date','close','closeunadj','source_row_id'],
                            filters=[('permaticker','=',key),('date','=',datetime.date.fromisoformat(day))])
        point_reads.append({'path':str(path),'bytes':path.stat().st_size,'native_id':key,'date':day,'matched_rows':len(table),'large_hash':'inherit B accepted store manifest'})
        if len(table)!=1:return None
        r=table.to_pylist()[0];r['date']=str(r['date']);r.update(security_id='SHARADAR:'+str(key),snapshot_id=SNAPSHOT)
        return r
    for row in selected.to_dict('records'):
        pid=int(row['permaticker']);contra=row['contra_permaticker']
        recv=None if pd.isna(contra) else int(contra)
        row['receiver_security_id']=None if recv is None else 'SHARADAR:'+str(recv)
        target_quote=anchor(pid,row['date']);receiver_quote=anchor(recv,row['date'])
        record={'source_record_ordinal':row['source_record_ordinal'],'security_id':row['security_id'],'date':row['date'],'action':row['action'],
            'source_value':row['value'],'source_unit_mode':row['source_unit_mode'],'receiver_security_id':row['receiver_security_id']}
        try:
            record.update(convert_component(row,dictionary,target_quote,receiver_quote,basis_actions.get(pid,[]),basis_actions.get(recv,[]),snapshot_id=SNAPSHOT),component_status='PASS_COMPONENT_UNIT_CONVERSION_ONLY')
        except ValueError as e:
            error=str(e)
            if 'INTERVENING_SHARE_BASIS_CHANGE' in error or 'MISSING_UNIT_BASIS_QUOTE' in error:
                if error.startswith('TARGET_'):target_quote=exact_quote(pid,row['date'])
                else:receiver_quote=exact_quote(recv,row['date'])
                try:
                    record.update(convert_component(row,dictionary,target_quote,receiver_quote,basis_actions.get(pid,[]),basis_actions.get(recv,[]),snapshot_id=SNAPSHOT),component_status='PASS_COMPONENT_UNIT_CONVERSION_ONLY')
                except ValueError as followup:
                    record.update(component_status='WAIT_SCOPE',missing_reason=str(followup),full_wealth_status='WAIT_COMPLETE_RIGHTS_AND_FIXED_HORIZON')
            else:
                record.update(component_status='WAIT_SCOPE',missing_reason=error,full_wealth_status='WAIT_COMPLETE_RIGHTS_AND_FIXED_HORIZON')
        converted.append(record)
    result=pd.DataFrame(converted)
    if 'missing_reason' not in result:result['missing_reason']=None
    result.to_parquet(HERE/'data/converted_cash_stock_components.parquet',index=False)
    pd.testing.assert_frame_equal(pd.read_parquet(HERE/'data/converted_cash_stock_components.parquet'),result)
    evidence=linked.merge(result[['source_record_ordinal','component_status','component_value','component_unit','missing_reason','receiver_security_id']],on='source_record_ordinal',how='inner',validate='many_to_one')
    # Conditional receiver share mark at the ORIGINAL exact exit; not receipt proof.
    receiver_marks=prices.assign(receiver_security_id='SHARADAR:'+prices.permaticker.astype('int64').astype(str))
    receiver_marks=receiver_marks[['receiver_security_id','date','open','zero_volume']].rename(columns={'date':'exit_date','open':'receiver_exit_open','zero_volume':'receiver_exit_zero_volume'})
    evidence=evidence.merge(receiver_marks,on=['receiver_security_id','exit_date'],how='left',validate='many_to_one')
    evidence['receiver_exit_zero_volume']=evidence.receiver_exit_zero_volume.astype('boolean')
    stock=evidence.action.isin(['acquisitionstock','spinoff'])
    evidence['receiver_fixed_exit_mark_status']=np.where(stock,np.where(evidence.receiver_exit_open.notna(),'EXACT_EXIT_PRICE_CONDITIONAL_COMPONENT_MARK_ONLY','MISSING_EXACT_RECEIVER_EXIT_QUOTE'),'NOT_STOCK_COMPONENT')
    evidence.loc[stock & evidence.component_status.eq('WAIT_SCOPE') & evidence.receiver_exit_open.notna(),'receiver_fixed_exit_mark_status']='WAIT_UNIT_BASIS_EXACT_EXIT_QUOTE_AVAILABLE'
    evidence['conditional_stock_mark_USD_per_snapshot_target_share']=None
    from decimal import Decimal
    vals=[]
    for r in evidence.to_dict('records'):
        if r['action'] in ('acquisitionstock','spinoff') and r['component_status']=='PASS_COMPONENT_UNIT_CONVERSION_ONLY' and pd.notna(r['receiver_exit_open']):
            vals.append(str(Decimal(r['component_value'])*Decimal(str(r['receiver_exit_open']))))
        else:vals.append(None)
    evidence['conditional_stock_mark_USD_per_snapshot_target_share']=vals
    evidence.to_parquet(HERE/'data/component_window_links.parquet',index=False)
    key=['period_id','security_id','horizon_id']
    per_window=evidence.groupby(key,sort=False).agg(components=('component_status','size'),converted_components=('component_status',lambda x:x.eq('PASS_COMPONENT_UNIT_CONVERSION_ONLY').sum()),missing_components=('component_status',lambda x:x.eq('WAIT_SCOPE').sum())).reset_index()
    per_window.to_parquet(HERE/'data/component_window_coverage.parquet',index=False)
    summary={'status':'PARTIAL_COMPONENT_CONVERSION_NOT_COMPLETE_WEALTH','scope':'Existing original33770 isolated windows; not all possible research clocks/universes',
        'cash_unique_windows':len(evidence.loc[evidence.action.eq('acquisitioncash')].drop_duplicates(key)),
        'stock_unique_windows':len(evidence.loc[evidence.action.eq('acquisitionstock')].drop_duplicates(key)),
        'spinoff_unique_windows':len(evidence.loc[evidence.action.eq('spinoff')].drop_duplicates(key)),'component_source_rows':len(result),'component_status_by_action':result.groupby(['action','component_status']).size().rename('rows').reset_index().to_dict('records'),
        'missing_reasons':result.loc[result.component_status.eq('WAIT_SCOPE')].groupby(['action','missing_reason']).size().rename('rows').reset_index().to_dict('records'),
        'window_coverage':per_window.groupby(['converted_components','missing_components']).size().rename('windows').reset_index().to_dict('records'),
        'quotes_read':'Existing73MB derived boundary projection6columns plus precisely filtered event-date B store points; no raw45m rescan/hash/download','exact_event_point_reads':point_reads,'daily_store_manifest':binding(daily_store/'manifest.json'),
        'fixed_exit_stock_marks':evidence.loc[stock].groupby('receiver_fixed_exit_mark_status').size().to_dict(),
        'no_future_anchor':True,'zero_missing_components_filled':0,'full_wealth_windows_released':0,
        'unresolved':'Recipient native class, exact share-basis event anchor, complete holder route/CVR, fixed exit receiver marks/dividends, FX and optional rights remain separate requirements.',
        'output_bindings':[binding(HERE/'data'/n) for n in ['converted_cash_stock_components.parquet','component_window_links.parquet','component_window_coverage.parquet']]}
    write_json('component_conversion_validation.json',summary);print(json.dumps(summary,ensure_ascii=False))
if __name__=='__main__':main()
