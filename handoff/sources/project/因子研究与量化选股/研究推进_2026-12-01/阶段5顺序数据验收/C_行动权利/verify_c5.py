"""Independent readback and Decimal checks of the delivered data scope. No effects."""
from pathlib import Path
from decimal import Decimal
import json,sys
import pandas as pd
import numpy as np
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from build_c5 import SOURCE,AUDIT,REVIEW,binding,write_json

def main():
    raw=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    annotated=pd.read_parquet(HERE/'data/action_use_dispositions.parquet')
    pd.testing.assert_frame_equal(raw,annotated[raw.columns])
    assert annotated.source_record_ordinal.tolist()==list(range(len(raw)))
    assert not annotated.holding_window_cleared.any()
    d=pd.read_parquet(HERE/'data/window_dispositions.parquet')
    old=pd.read_csv(AUDIT/'单位隔离区间.csv',dtype=str,keep_default_na=False)
    key=['period_id','security_id','horizon_id']
    pd.testing.assert_frame_equal(d[old.columns],old)
    assert not d.duplicated(key).any()
    links=pd.read_parquet(HERE/'data/all_interval_action_links.parquet')
    assert links.date.ge(links.entry_date).all() and links.date.le(links.exit_date).all()
    actual=raw.iloc[links.source_record_ordinal.tolist()].reset_index(drop=True)
    for col in ['date','action','value','source_unit_mode','allowed_route','official_unittype']:
        pd.testing.assert_series_equal(links[col].reset_index(drop=True),actual[col],check_names=False)
    assert ('SHARADAR:'+actual.permaticker.astype('int64').astype(str)).eq(links.security_id.reset_index(drop=True)).all()
    # MTCH survivor relation cannot swallow the later rights distribution.
    mtch=links.loc[links.security_id.eq('SHARADAR:197736')]
    merger_keys=mtch.loc[mtch.action.eq('mergerfrom'),key].drop_duplicates()
    full=mtch.merge(merger_keys,on=key,how='inner')
    assert full.action.eq('spinoff').any() or full.action.eq('spinoffdividend').any()
    affected=full.loc[full.action.isin(['spinoff','spinoffdividend']),key].drop_duplicates()
    statuses=d.merge(affected,on=key,how='inner')
    assert statuses.data_status.eq('WAIT_SCOPE').all()
    c=pd.read_parquet(HERE/'data/converted_cash_stock_components.parquet')
    n=0
    for r in c.loc[c.component_status.eq('PASS_COMPONENT_UNIT_CONVERSION_ONLY')].to_dict('records'):
        actual=Decimal(r['component_value']);target=Decimal(r['target_factor'])
        expected=Decimal(r['source_value'])/target
        if r['action'] in ('acquisitionstock','spinoff'):expected*=Decimal(r['receiver_factor'])
        assert abs(actual-expected)<Decimal('1e-20')*max(Decimal(1),abs(expected))
        assert r['target_anchor_date']<=r['date']
        if r['action'] in ('acquisitionstock','spinoff'):assert r['receiver_anchor_date']<=r['date']
        n+=1
    assert c.loc[c.component_status.eq('WAIT_SCOPE'),'component_value'].isna().all()
    # Cross-check converted source terms against previously reviewed real component cases.
    rights=json.loads((SOURCE/'rights_units_v1.json').read_text());real_compare=[]
    for r in rights:
        for action,expected in [('acquisitioncash',r['cash_USD_per_snapshot_target_unit']),('acquisitionstock',r['receiver_snapshot_units_per_snapshot_target_unit'])]:
            if expected is None:continue
            subset=c.loc[c.security_id.eq(r['security_id']) & c.action.eq(action) & c.date.le(r['economic_event_date'])]
            if subset.empty:
                real_compare.append({'security_id':r['security_id'],'action':action,'status':'NO_TYPED_SOURCE_COMPONENT_IN_ISOLATED_SCOPE_PRIMARY_EVIDENCE_SEPARATE'});continue
            point=subset.sort_values('date').iloc[-1]
            error=abs(Decimal(point.component_value)-Decimal(expected))
            assert error <= Decimal('0.0001')*max(Decimal(1),abs(Decimal(expected)))
            real_compare.append({'security_id':r['security_id'],'action':action,'status':'PASS_PREVIOUS_REAL_UNIT_REFERENCE',
                'converted':point.component_value,'reference':expected,'abs_difference':str(error)})
    cash=json.loads((HERE/'real_numeric_cases.json').read_text())['fixed_horizon_cash_cases']
    assert len(cash)==3
    for r in cash:
        result=r['calculation']
        assert result['exit_date']==r['exit_date']>r['economic_event_date']
        expected=Decimal(result['wealth'])/Decimal(str(r['entry_open']))-1
        assert expected==Decimal(result['return'])
        assert binding(Path(result['source_binding']['path']))['sha256']==result['source_binding']['sha256']
    # numpy.bool_ regression and atomic failure preserve a nonempty previous receipt.
    write_json('serialization_regression.json',{'numpy_bool':np.bool_(True),'numpy_count':np.int64(64)})
    previous=(HERE/'serialization_regression.json').read_bytes()
    try:write_json('serialization_regression.json',{'bad':object()})
    except TypeError:pass
    else:raise AssertionError('unsupported object serialized')
    assert (HERE/'serialization_regression.json').read_bytes()==previous
    for name in ['validation.json','input_bindings.json','data_manifest.json','component_conversion_validation.json']:
        assert json.loads((HERE/name).read_text())
    print(json.dumps({'status':'PASS_INDEPENDENT_READBACK_WITHIN_C5_SCOPE','all_source_columns_equal_rows':len(raw),
        'complete_denominator_retained':len(d),'all_linked_source_rows_checked':len(links),'independent_Decimal_components':n,
        'same_interval_MTCH_spinoff_guarded_windows':len(statuses),'real_cash_cases_bound':len(cash),
        'real_component_crosschecks':real_compare,'numpy_json_and_atomic_failure':'PASS',
        'not_a_full_rights_or_factor_acceptance':True},ensure_ascii=False))
if __name__=='__main__':main()
