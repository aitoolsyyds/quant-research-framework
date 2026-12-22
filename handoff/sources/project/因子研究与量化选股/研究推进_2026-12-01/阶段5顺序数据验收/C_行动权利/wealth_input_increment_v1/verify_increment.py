"""Read-only independent denominator, full action linkage, precision and unit checks."""
from pathlib import Path
from bisect import bisect_left,bisect_right
from collections import Counter
from decimal import Decimal
from hashlib import sha256
import ast,json,math
import numpy as np
import pandas as pd
from increment import HERE,WORK,BASE,SOURCE,REVIEW,connect,PLAN_COLS,bind


def main():
    manifest=json.loads((BASE/'C5_manifest.json').read_text())
    for r in manifest['artifacts']:
        assert bind(Path(r['path']))==r
    raw=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    dates={int(k):sorted(g.date.tolist()) for k,g in raw.loc[raw.permaticker.notna()].groupby('permaticker')}
    component=pd.read_parquet(WORK/'components_enriched.parquet')
    unit=pd.read_parquet(WORK/'unit_evidence.parquet')
    assert component.ex_post_only.all() and not component.valuation_price_from_unit_anchor.any()
    num=0
    for r in component.loc[component.status.eq('PASS_COMPONENT_DATA_ONLY')].to_dict('records'):
        source=raw.iloc[r['source_record_ordinal']]
        assert int(source.permaticker)==r['native_id'] and source.action==r['action'] and source.value==r['source_value'] and source.source_unit_mode==r['source_unit_mode']
        expected=Decimal(source.value)/Decimal(str(r['target_factor']))
        if r['action']!='acquisitioncash':
            assert int(source.contra_permaticker)==int(r['receiver_native_id'])
            expected*=Decimal(str(r['receiver_factor']))
        assert abs(Decimal(str(r['component_quantity']))-expected) <= max(Decimal(1),abs(expected))*Decimal('1e-12')
        if pd.notna(r['quantity_low']) and pd.notna(r['quantity_high']):
            assert r['quantity_low']-1e-10<=r['component_quantity']<=r['quantity_high']+1e-10
        num+=1
    # Future ADR guard was added after data build; prove it changes no real units.
    ambiguous_forward_adr=[]
    for r in unit.loc[unit.unit_basis_after_event.eq(True)].to_dict('records'):
        events=ast.literal_eval(r.get('intervening_unit_events_json','[]'))
        pairs={(e['date'],Decimal(e['value'])) for e in events if e['action']=='split'}
        if any(e['action']=='adrratiosplit' and (e['date'],Decimal(e['value'])) not in pairs for e in events):ambiguous_forward_adr.append((r['native_id'],r['event_date']))
    assert not ambiguous_forward_adr
    c=connect();plan_rows=0;links_n=0;recipient_n=0;knownflag_unsafe=0
    progress=json.loads((WORK/'progress.json').read_text())
    assert progress['status']=='COMPLETE_FULL_PLAN_DATA_QA_NOT_LABELS'
    for period,info in sorted(progress['months'].items()):
        for r in info['files']:assert bind(Path(r['path']))==r
        folder=WORK/'months'/period;w=pd.read_parquet(folder/'window_qa.parquet')
        source=pd.read_sql_query('select '+','.join(PLAN_COLS)+' from plans where period_id=? order by security_id,horizon_id',c,params=[period])
        pd.testing.assert_frame_equal(w[PLAN_COLS],source)
        assert not w.formal_return_label_generated.any()
        assert not any('return' in col.lower() and col!='formal_return_label_generated' for col in w.columns)
        expected_counts=[]
        for r in w[['security_id','entry_date','exit_date']].to_dict('records'):
            ds=dates.get(int(r['security_id'].split(':')[1]),[])
            expected_counts.append(bisect_right(ds,r['exit_date'])-bisect_left(ds,r['entry_date']))
        assert np.array_equal(w.action_rows.to_numpy(),np.asarray(expected_counts))
        links=pd.read_parquet(folder/'action_links.parquet');assert not links.duplicated(['security_id','horizon_id','source_record_ordinal']).any()
        if len(links):
            original=raw.iloc[links.source_record_ordinal.astype('int64').tolist()].reset_index(drop=True)
            assert ('SHARADAR:'+original.permaticker.astype('int64').astype(str)).eq(links.security_id.reset_index(drop=True)).all()
            bounds=links.merge(w[['security_id','horizon_id','entry_date','exit_date','wealth_input_status']],on=['security_id','horizon_id'],how='left',validate='many_to_one')
            assert original.date.ge(bounds.entry_date).all() and original.date.le(bounds.exit_date).all()
            flag=original.known_additional_rights_exception.fillna('').ne('') & original.action.isin(['acquisitionby','acquisitioncash','acquisitionstock','mergerto','bankruptcyliquidation'])
            unsafe=flag & bounds.wealth_input_status.str.startswith('PASS')
            knownflag_unsafe+=int(unsafe.sum())
            observed=links.groupby(['security_id','horizon_id']).size().rename('link_count').reset_index()
            check=w[['security_id','horizon_id','action_rows']].merge(observed,on=['security_id','horizon_id'],how='left').fillna({'link_count':0})
            assert check.action_rows.eq(check.link_count).all()
        receiver=pd.read_parquet(folder/'receiver_unit_evidence.parquet') if (folder/'receiver_unit_evidence.parquet').exists() else pd.DataFrame()
        if len(receiver):
            assert receiver.fixed_exit_date.eq(receiver.original_valuation_date).all()
            assert receiver.original_valuation_at.str[:10].eq(receiver.fixed_exit_date).all()
            assert receiver.ex_post_only.all() and not receiver.valuation_price_from_unit_anchor.any() and not receiver.full_wealth_released.any()
            for r in receiver.to_dict('records'):
                row=raw.iloc[int(r['source_record_ordinal'])]
                assert int(row.contra_permaticker)==r['receiver_native_id']
        plan_rows+=len(w);links_n+=len(links);recipient_n+=len(receiver)
    assert plan_rows==1469646 and len(progress['months'])==192 and knownflag_unsafe==0
    primary=[]
    for r in json.loads((SOURCE/'rights_units_v1.json').read_text()):
        if r['right_components']['type']=='cash_right':
            p=r['source_primary'];assert sha256(Path(p['source_path']).read_bytes()).hexdigest()==p['source_sha256'];primary.append(r['security_id'])
    c.close()
    print(json.dumps({'status':'PASS_INCREMENT_DATA_QA_INDEPENDENT_READBACK','frozen_C5_artifacts_unchanged':89,
        'source_plan_rows_and6fields_equal':plan_rows,'months':192,'complete_unique_action_links':links_n,'receiver_rows':recipient_n,
        'reported_basis_component_numeric_checks':num,'ambiguous_forward_ADR_real_cases':len(ambiguous_forward_adr),
        'known_target_terminal_CVR_source_rows_unsafely_passed':knownflag_unsafe,'primary_cash_source_hashes':len(primary),
        'no_formal_labels_scores_effects':True,'no_global_stage5_acceptance_claim':True},ensure_ascii=False))
if __name__=='__main__':main()
