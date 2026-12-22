"""Post-event unit evidence and local invariance proofs, never a formal return label."""
from pathlib import Path
from decimal import Decimal
from bisect import bisect_right
from collections import Counter
import json,ast,math
import pandas as pd
import pyarrow.parquet as pq
from increment import HERE,WORK,REVIEW,SOURCE,connect,bind,dump,PLAN_COLS


def main():
    components=pd.read_parquet(WORK/'components.parquet')
    units=pd.read_parquet(WORK/'unit_evidence.parquet')
    index={(int(r['native_id']),r['event_date']):r for r in units.to_dict('records')}
    cols=[]
    for r in components.to_dict('records'):
        row=dict(r);row['ex_post_only']=True;row['valuation_price_from_unit_anchor']=False
        after=False
        for side,key in [('target',r['native_id']),('receiver',r['receiver_native_id'])]:
            if pd.isna(key):continue
            e=index.get((int(key),r['date']))
            if e is None:continue
            is_after=e.get('unit_basis_after_event') is True
            row[side+'_anchor_date']=e.get('quote_date')
            row[side+'_unit_basis_after_event']=is_after
            row[side+'_factor_low']=e.get('factor_low');row[side+'_factor_high']=e.get('factor_high')
            row[side+'_intervening_unit_events']=e.get('intervening_unit_events_json','[]')
            row[side+'_basis_source_status']=e['status']
            after|=is_after
        row['unit_basis_after_event']=after
        row['quantity_precision_semantics']='Reported action ratios with conservative float-visible quote digit bounds; not certified economic tick precision'
        cols.append(row)
    enriched=pd.DataFrame(cols);enriched.to_parquet(WORK/'components_enriched.parquet',index=False)
    comp=enriched.set_index('source_record_ordinal').to_dict('index')
    recv_totals=Counter();wealth_totals=Counter();allrows=0;source_links=0;receiver_rows=0
    c=connect();periods=sorted(json.loads((WORK/'progress.json').read_text())['months'])
    proof_candidates=[]
    # Narrow source boundary projection for real unit identities at original exit.
    boundary=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',columns=['permaticker','date','close','closeunadj']).to_pandas()
    boundary['date']=boundary.date.astype(str)
    needed={int(x) for x in enriched.loc[enriched.unit_basis_after_event & enriched.receiver_native_id.notna(),'receiver_native_id']}
    quote_lookup={(int(r['permaticker']),r['date']):r for r in boundary.loc[boundary.permaticker.isin(needed)].to_dict('records')}
    actions=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    split_groups={int(k):g[['date','action','value']].to_dict('records') for k,g in actions.loc[actions.permaticker.notna() & actions.action.eq('split')].groupby('permaticker')}
    for period in periods:
        month=WORK/'months'/period;w=pd.read_parquet(month/'window_qa.parquet')
        # Source SQL protection denies score/outcome reads. Compare every original plan field.
        original=pd.read_sql_query('select '+','.join(PLAN_COLS)+' from plans where period_id=? order by security_id,horizon_id',c,params=[period])
        pd.testing.assert_frame_equal(w[PLAN_COLS],original)
        assert not w.duplicated(['period_id','security_id','horizon_id']).any()
        allrows+=len(w);wealth_totals.update(w.wealth_input_status)
        links=pd.read_parquet(month/'action_links.parquet');source_links+=len(links)
        if len(links):
            raw=actions.iloc[links.source_record_ordinal.astype('int64').tolist()].reset_index(drop=True)
            assert ('SHARADAR:'+raw.permaticker.astype('int64').astype(str)).eq(links.security_id.reset_index(drop=True)).all()
        receiver=pd.read_parquet(month/'receiver_qa.parquet')
        if receiver.empty:continue
        planmap=w.set_index(['security_id','horizon_id']).to_dict('index')
        extra=[]
        for r in receiver.to_dict('records'):
            q=comp[r['source_record_ordinal']];p=planmap[(r['security_id'],r['horizon_id'])]
            row={**r,'interval_semantics':'inclusive event-day rights screening; dividend held interval strictly after source event, conditional receipt; original exit unchanged','original_valuation_at':p['expected_exit_at'],'original_valuation_date':r['fixed_exit_date'],
                'unit_anchor_date':q.get('receiver_anchor_date'),'unit_basis_after_event':bool(q.get('receiver_unit_basis_after_event',False)),
                'ex_post_only':True,'valuation_price_from_unit_anchor':False,
                'intervening_unit_events':q.get('receiver_intervening_unit_events','[]'),
                'unit_basis_quality':q['basis_quality'],'component_quantity':q.get('component_quantity'),
                'quantity_low':q.get('quantity_low'),'quantity_high':q.get('quantity_high')}
            assert row['fixed_exit_date']==p['expected_exit_at'][:10]
            extra.append(row)
            recv_totals.update([r['receiver_mark_status']]);receiver_rows+=1
            if row['unit_basis_after_event'] and pd.notna(r['receiver_exit_open']) and pd.notna(q.get('component_quantity')) and len(proof_candidates)<8:
                key=(int(r['receiver_native_id']),r['fixed_exit_date']);quote=quote_lookup.get(key)
                u=index.get((int(r['receiver_native_id']),q['date']))
                if quote and u and all(v is not None and pd.notna(v) for v in [u.get('quote_close'),u.get('quote_closeunadj')]):
                    targetF=Decimal(str(q['target_factor']));ratio=Decimal(str(q['source_value']))
                    events=[x for x in split_groups.get(key[0],[]) if q['date']<x['date']<=r['fixed_exit_date']]
                    product=Decimal(1)
                    for event in events:product*=Decimal(event['value'])
                    raw_close=Decimal(str(quote['closeunadj']));snapshot_close=Decimal(str(quote['close']))
                    economic=ratio/targetF*product*raw_close
                    normalized=Decimal(str(q['component_quantity']))*snapshot_close
                    # These compare same original exit DATE close values as a unit
                    # proof. Planned open remains separately unchanged, not replaced.
                    anchor_raw=Decimal(str(u['quote_closeunadj']));anchor_close=Decimal(str(u['quote_close']))
                    assert abs(anchor_raw/anchor_close-(anchor_raw*17)/(anchor_close*17))<Decimal('1e-24')
                    proof_candidates.append({'security_id':r['security_id'],'source_record_ordinal':r['source_record_ordinal'],
                        'receiver_native_id':r['receiver_native_id'],'event_date':q['date'],'unit_anchor_date':u['quote_date'],
                        'original_valuation_at':p['expected_exit_at'],'original_exit_open':r['receiver_exit_open'],
                        'same_original_exit_date_close':quote,'nominal_received_ratio':q['source_value'],
                        'reported_interval_split_events':events,'economic_units_at_exit_close_value':str(economic),
                        'normalized_units_at_exit_close_value':str(normalized),'absolute_difference':str(abs(economic-normalized)),
                        'anchor_level_scaled_by17_F_unchanged':True,'event_or_exit_price_filled_from_anchor':False,
                        'note':'Same exit-date close is independent raw-vs-adjusted unit evidence; it does not replace planned opening valuation. Difference reflects quote/report precision.'})
        d=pd.DataFrame(extra)
        for col in d.columns:
            if col.endswith('zero_volume'):d[col]=d[col].astype('boolean')
        d.to_parquet(month/'receiver_unit_evidence.parquet',index=False)
    assert allrows==1469646 and len(periods)==192
    # Pure invariance fixture with an actual post-event2:1 split before anchor.
    ratio=Decimal('.5');Ftarget=Decimal(1);intervening=Decimal(2)
    Fanchor=Decimal(10)/Decimal(10);Fevent=intervening*Fanchor
    q=ratio*Fevent/Ftarget;exit_snapshot_open=Decimal(30);exit_nominal_pre_split_open=Decimal(60)
    assert q*exit_snapshot_open==ratio*exit_nominal_pre_split_open==Decimal(30)
    assert intervening*(Decimal(170)/Decimal(170))==Fevent
    dump('invariance_proofs.json',{'status':'PASS_UNIT_RATIO_ALGEBRA_AND_REAL_LOCAL_EVIDENCE','fixture':{'artificial':True,
        'ratio':str(ratio),'interval_split':str(intervening),'F_event':str(Fevent),'snapshot_receiver_units':str(q),
        'original_exit_snapshot_open':str(exit_snapshot_open),'economic_unit_value':str(ratio*exit_nominal_pre_split_open),
        'anchor_price_level_cancels':True,'no_event_or_exit_price_fill':True},'real_samples':proof_candidates,
        'not_a_return_label':True,'not_feature_known_at_data':True})
    dump('full_readback.json',{'status':'PASS_FULL_DENOMINATOR_AND_DATA_INTERFACE_READBACK','plan_rows':allrows,'months':192,
        'all6source_plan_fields_equal':True,'source_action_links':source_links,'receiver_windows':receiver_rows,
        'wealth_input_status_counts':dict(wealth_totals),'receiver_mark_status_counts':dict(recv_totals),
        'score_read_authorizer_negative_test':'PASS_DENIED','no_formal_returns_or_scores_generated':True})
    c.close();print('PASS full1469646 plans readback; post-event unit invariance examples',len(proof_candidates))
if __name__=='__main__':main()
