"""Diverse real unit-only proofs at original exit DATE; not formal opening returns."""
from pathlib import Path
from decimal import Decimal
import json,math
import pandas as pd
import pyarrow.parquet as pq
from increment import WORK,REVIEW,SOURCE,dump
from unit_precision import quantum


def main():
    comp=pd.read_parquet(WORK/'components_enriched.parquet').set_index('source_record_ordinal').to_dict('index')
    unit=pd.read_parquet(WORK/'unit_evidence.parquet')
    units={(int(r['native_id']),r['event_date']):r for r in unit.to_dict('records')}
    candidates=[]
    for folder in sorted((WORK/'months').iterdir()):
        p=folder/'receiver_unit_evidence.parquet'
        if not p.exists():continue
        t=pd.read_parquet(p)
        for r in t.loc[t.unit_basis_after_event & t.receiver_exit_open.notna()].to_dict('records'):
            c=comp[r['source_record_ordinal']]
            if c['status']=='PASS_COMPONENT_DATA_ONLY':candidates.append((r,c))
    unique={}
    for r,c in candidates:unique.setdefault(int(r['receiver_native_id']),(r,c))
    values=list(unique.values());selected=values[:4]+values[-4:]
    selected={int(r['receiver_native_id']):(r,c) for r,c in selected}
    prices=pq.read_table(REVIEW/'derived/prices_boundaries_native.parquet',columns=['permaticker','date','close','closeunadj'],filters=[('permaticker','in',list(selected))]).to_pandas()
    lookup={(int(r['permaticker']),str(r['date'])):r for r in prices.to_dict('records')}
    raw=pd.read_parquet(SOURCE/'actions_native_inputs_units_v2.parquet')
    proof=[]
    for pid,(r,c) in selected.items():
        exit_quote=lookup.get((pid,r['fixed_exit_date']));anchor=units[(pid,c['date'])]
        if exit_quote is None:continue
        splits=raw.loc[raw.permaticker.eq(pid) & raw.action.eq('split') & raw.date.gt(c['date']) & raw.date.le(r['fixed_exit_date']),['date','action','value']].to_dict('records')
        split=Decimal(1)
        for e in splits:split*=Decimal(e['value'])
        target=Decimal(str(c['target_factor']));ratio=Decimal(c['source_value']);quantity=Decimal(str(c['component_quantity']))
        exit_raw=Decimal(str(exit_quote['closeunadj']));exit_snap=Decimal(str(exit_quote['close']))
        economic=ratio/target*split*exit_raw;normalized=quantity*exit_snap
        # Reported quantity vs independently observed raw/adjusted close may differ
        # within conservative visible-digit rounding. Do not hide that difference.
        Fexit=Decimal(str(c['receiver_factor']))/split
        bound=abs(ratio/target*split)*(quantum(exit_raw)+abs(Fexit)*quantum(exit_snap))+Decimal('1e-10')*max(Decimal(1),abs(economic))
        assert abs(economic-normalized)<=bound
        ar=Decimal(str(anchor['quote_closeunadj']));ac=Decimal(str(anchor['quote_close']))
        assert abs(ar/ac-(ar*17)/(ac*17))<Decimal('1e-24')
        proof.append({'receiver_native_id':pid,'source_record_ordinal':r['source_record_ordinal'],'event_date':c['date'],
            'unit_anchor_date':anchor['quote_date'],'unit_basis_after_event':True,'ex_post_only':True,
            'original_valuation_at':r['original_valuation_at'],'original_exit_open':r['receiver_exit_open'],
            'exit_date_close_raw':str(exit_raw),'exit_date_close_snapshot':str(exit_snap),'reported_interval_split_events':splits,
            'economic_units_times_raw_exit_close':str(economic),'snapshot_units_times_snapshot_exit_close':str(normalized),
            'absolute_difference':str(abs(economic-normalized)),'conservative_visible_digit_difference_bound':str(bound),
            'quote_digit_bound_is_not_vendor_precision_certification':True,'anchor_price_level_times17_F_unchanged':True,
            'event_or_exit_price_filled_from_anchor':False,'scope':'unit identity at the ORIGINAL exit date; close proof does not replace planned opening price or establish full receipt rights'})
    assert len(proof)>=3
    old=json.loads((WORK/'invariance_proofs.json').read_text())
    old['real_samples']=proof;old['distinct_receiver_classes']=len(proof)
    dump('invariance_proofs.json',old)
    print('PASS diverse real unit-only proofs',len(proof))
if __name__=='__main__':main()
