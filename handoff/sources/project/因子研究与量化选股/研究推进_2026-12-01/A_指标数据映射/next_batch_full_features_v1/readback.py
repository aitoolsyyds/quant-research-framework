"""Independent saved-artifact readback; no kernel imports,labels or source-stock scan."""
from pathlib import Path
import hashlib
import json
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from reader import read_period

HERE=Path(__file__).resolve().parent


def main():
    config=json.loads((HERE/'config.json').read_text())
    canonical=pq.read_table(config['eligibility'],columns=['score_month','permaticker','security_id'],
                            filters=[('score_month','>=',201001),('score_month','<=',202512),('eligible','=',True)]).to_pandas()
    expect={str(k):set(g.security_id) for k,g in canonical.groupby('score_month')}
    cal=pd.read_csv(config['calendar'])
    cal['period_id']=pd.to_datetime(cal.session_date).dt.strftime('%Y%m')
    clocks=pd.to_datetime(cal.groupby('period_id')['close'].last(),utc=True)+pd.Timedelta(seconds=1)
    specs={s['source_id']:s for s in config['specs']}
    totals={sid:{'eligible':0,'raw_valid':0,'scored':0,'reasons':{}} for sid in specs}
    checks={'canonical_489882_qualified_keys':len(canonical)==489882,'all_period_keys_exact':True,
            'all_feature_keys_unique':True,'valid_raw_and_reasons_consistent':True,'direction_once_and_STDDEV_null':True,
            'actual_calendar_scores_and_input_times':True,'percentiles_bounded_monotonic_and_tied':True,
            'all_alias_values_equal':True,'no_future_label_fields_or_join':True,'all_output_bindings':True}
    files=json.loads((HERE/'consumer_interface.json').read_text())['files']
    for f in files:
        month=f['period_id'];d=read_period(month)
        checks['all_output_bindings'] &= hashlib.sha256(Path(f['path']).read_bytes()).hexdigest()==f['sha256']
        checks['all_feature_keys_unique'] &= not d.duplicated(config['output_key']).any()
        checks['no_future_label_fields_or_join'] &= not d.label_join_performed.any() and not any(c in d for c in ['forward_return','label_status','entry_wealth','exit_wealth'])
        checks['actual_calendar_scores_and_input_times'] &= d.signal_available_at.eq(clocks.loc[month]).all()
        for sid,spec in specs.items():
            r=d.loc[d.source_id.eq(sid)].sort_values('security_id')
            checks['all_period_keys_exact'] &= len(r)==len(expect[month]) and set(r.security_id)==expect[month]
            good=r.quality_status.eq('valid')
            checks['valid_raw_and_reasons_consistent'] &= np.array_equal(np.isfinite(r.raw_value),good) and r.loc[good,'exclusion_reason'].eq('').all() and r.loc[~good,'exclusion_reason'].ne('').all()
            checks['actual_calendar_scores_and_input_times'] &= r.loc[good,'latest_input_available_at'].notna().all() and r.loc[good,'latest_input_available_at'].le(r.loc[good,'signal_available_at']).all()
            sign=spec['direction']['sign']
            if sign is None:
                checks['direction_once_and_STDDEV_null'] &= r.direction.isna().all() and r.oriented_value.isna().all() and r.score.isna().all()
            else:
                checks['direction_once_and_STDDEV_null'] &= r.direction.eq(sign).all() and np.allclose(r.oriented_value,r.raw_value*sign,equal_nan=True)
                ordered=r.loc[good].sort_values('oriented_value')
                checks['percentiles_bounded_monotonic_and_tied'] &= r.loc[good,'score'].between(0,1,inclusive='right').all() and r.loc[~good,'score'].isna().all()
                checks['percentiles_bounded_monotonic_and_tied'] &= ordered.score.is_monotonic_increasing and ordered.groupby('oriented_value').score.nunique().le(1).all()
            a=totals[sid];a['eligible']+=len(r);a['raw_valid']+=int(good.sum());a['scored']+=int(r.score.notna().sum())
            for reason,count in r.loc[~good,'exclusion_reason'].value_counts().items():a['reasons'][reason]=a['reasons'].get(reason,0)+int(count)
        left=d.loc[d.source_id.eq('OSAP:2026.10:Mom6m')].sort_values('security_id')
        right=d.loc[d.source_id.eq('JKP153:ret_6_1')].sort_values('security_id')
        for c in ['raw_value','oriented_value','score']:
            checks['all_alias_values_equal'] &= np.allclose(left[c],right[c],equal_nan=True)
        checks['all_alias_values_equal'] &= left.exclusion_reason.tolist()==right.exclusion_reason.tolist()
    checks['all_3429174_records']=sum(x['eligible'] for x in totals.values())==3429174
    checks['all_192_partitions']=len(files)==192
    # The read-only consumer must reject requests outside this contract.
    try:read_period('202601')
    except ValueError:checks['reader_rejects_out_of_scope_period']=True
    else:checks['reader_rejects_out_of_scope_period']=False
    result={'status':'PASS' if all(checks.values()) else 'ISSUES','checks':{k:bool(v) for k,v in checks.items()},
            'passed':sum(bool(v) for v in checks.values()),'total':len(checks),'per_source':totals,
            'scope':'all persisted partitions/key sets/timing/orientation/scores;actual arithmetic separately checked against accepted889 cases'}
    (HERE/'artifact_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(result,ensure_ascii=False,indent=2))
    assert all(checks.values())


if __name__=='__main__':main()
