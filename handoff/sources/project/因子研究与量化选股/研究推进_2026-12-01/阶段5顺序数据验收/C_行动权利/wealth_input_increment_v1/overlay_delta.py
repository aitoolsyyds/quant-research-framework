"""Accepted B ordinary-price overlay: exact targeted plan/receiver data QA delta."""
from pathlib import Path
from collections import Counter
import sys,importlib.util,json
import pandas as pd
from increment import HERE,WORK,BOARD,PLAN_COLS,connect,bind,dump


def main():
    b=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收/B_行情资格规模/missing_prices_increment_v1'
    sys.path.insert(0,str(b))
    spec=importlib.util.spec_from_file_location('C5_accepted_B_overlay_reader',b/'reader.py')
    reader=importlib.util.module_from_spec(spec);spec.loader.exec_module(reader)
    mapping=json.loads((b/'mapping_contract.json').read_text())
    histories={};starts={}
    for pid in [641563,641950]:
        h=reader.read_history(pid)
        h['date_key']=pd.to_datetime(h.date).dt.strftime('%Y-%m-%d')
        start=h.attrs['ordinary_scope_start'];starts[pid]=start
        assert h.date_key.ge(start).all()
        assert not h.duplicated('date_key').any()
        histories[pid]=h.set_index('date_key').to_dict('index')
    c=connect();sids=['SHARADAR:641563','SHARADAR:641950']
    plans=pd.read_sql_query('select '+','.join(PLAN_COLS)+' from plans where security_id in (?,?) order by period_id,security_id,horizon_id',c,params=sids)
    assert len(plans)==114 and len(plans.drop_duplicates(['period_id','security_id']))==38
    base_cache={};rows=[];receiver_rows=[]
    for p in plans.to_dict('records'):
        period=p['period_id'];sid=p['security_id'];pid=int(sid.split(':')[1]);start=p['expected_entry_at'][:10];end=p['expected_exit_at'][:10]
        if period not in base_cache:base_cache[period]=pd.read_parquet(WORK/'months'/period/'window_qa.parquet')
        base=base_cache[period].loc[base_cache[period].security_id.eq(sid)&base_cache[period].horizon_id.eq(p['horizon_id'])]
        assert len(base)==1;old=base.iloc[0].to_dict()
        e=histories[pid].get(start);x=histories[pid].get(end)
        eok=e is not None and float(e['open'])>0 and start>=starts[pid]
        xok=x is not None and float(x['open'])>0 and end>=starts[pid]
        reasons=[r for r in old['blocking_reasons'].split(';') if r and r!='MISSING_EXACT_ENTRY_QUOTE']
        if not eok:reasons.append('MISSING_EXACT_ENTRY_QUOTE')
        if reasons:status='WAIT_DATA_OR_KNOWN_RIGHT'
        elif old['economic_action_types']:status='RECORDED_COMPONENTS_ONLY_TOTAL_RIGHTS_UNPROVEN'
        elif xok:status='PASS_QUOTED_NATIVE_WEALTH_INPUT_CONDITIONAL' if old['venue_exit_metadata_rows'] else 'PASS_SAME_SNAPSHOT_QUOTED_WEALTH_INPUT'
        else:status='WAIT_EXACT_EXIT_OR_VERIFIED_SUCCESSOR_RIGHT'
        z={**old,'entry_quote_valid':eok,'exit_native_quote_valid':xok,
            'entry_zero_volume':None if e is None else bool(e['zero_volume']),
            'exit_zero_volume':None if x is None else bool(x['zero_volume']),
            'wealth_input_status':status,'blocking_reasons':';'.join(sorted(set(reasons))),
            'quote_use_status':'PASS_EXACT_ENTRY_AND_NATIVE_EXIT' if eok and xok else 'PARTIAL_ENDPOINT_QUOTES',
            'overlay_version':'B-accepted-missing-prices-v1','ordinary_scope_start':starts[pid],
            'entry_source_row_id':None if e is None else e['source_row_id'],
            'exit_source_row_id':None if x is None else x['source_row_id'],
            'entry_open_observed':None if e is None else e['open'],'exit_open_observed':None if x is None else x['open'],
            'before_quote_use_status':old['quote_use_status'],'before_wealth_input_status':old['wealth_input_status'],
            'feature_availability_used_as_endpoint_gate':False,'unit_preseparation_rows_used':False}
        for col in PLAN_COLS:assert z[col]==p[col]
        rows.append(z)
    for folder in sorted((WORK/'months').iterdir()):
        frame=pd.read_parquet(folder/'receiver_qa.parquet')
        if frame.empty:continue
        for r in frame.loc[frame.receiver_native_id.isin([641563,641950])].to_dict('records'):
            pid=int(r['receiver_native_id']);q=histories[pid].get(r['fixed_exit_date'])
            receiver_rows.append({**r,'receiver_exit_open':None if q is None else q['open'],
                'receiver_exit_zero_volume':None if q is None else bool(q['zero_volume']),
                'receiver_mark_status':'MISSING_EXACT_RECEIVER_EXIT_QUOTE' if q is None else 'EXACT_QUOTED_MARK_COMPONENT_ONLY',
                'period_id':folder.name,'overlay_source_row_id':None if q is None else q['source_row_id'],
                'ordinary_scope_start':starts[pid],'unit_preseparation_rows_used':False})
    out=WORK/'B_overlay_delta';out.mkdir(exist_ok=True)
    d=pd.DataFrame(rows)
    for col in ['entry_zero_volume','exit_zero_volume']:d[col]=d[col].astype('boolean')
    d.to_parquet(out/'window_delta.parquet',index=False)
    pd.DataFrame(receiver_rows).to_parquet(out/'receiver_delta.parquet',index=False)
    pd.testing.assert_frame_equal(pd.read_parquet(out/'window_delta.parquet'),d)
    assert not d.duplicated(['period_id','security_id','horizon_id']).any()
    summary={'status':'PASS_TARGETED_B_OVERLAY_ENDPOINT_QA_NOT_RETURNS','plans':len(d),'security_months':38,
        'native_ids':[641563,641950],'ordinary_starts':starts,'overlay_history_rows':{k:len(v) for k,v in histories.items()},
        'before_quote_use_status':d.before_quote_use_status.value_counts().to_dict(),'after_quote_use_status':d.quote_use_status.value_counts().to_dict(),
        'before_wealth_input_status':d.before_wealth_input_status.value_counts().to_dict(),'after_wealth_input_status':d.wealth_input_status.value_counts().to_dict(),
        'receiver_delta_rows':len(receiver_rows),'preseparation_unit_rows_used':0,'feature_available_at_used_as_price_presence':False,
        'all_original_keys_clocks_unchanged':True,'source_bindings':[bind(b/n) for n in ['manifest.json','run_manifest.json','mapping_contract.json','ordinary_price_overlay.parquet','reader.py']],
        'own_bindings':[bind(out/n) for n in ['window_delta.parquet','receiver_delta.parquet']],
        'no_unrelated_plan_rerun':True,'no_formal_labels':True}
    dump('B_overlay_delta/validation.json',summary);print(json.dumps(summary,ensure_ascii=False))
    c.close()
if __name__=='__main__':main()
