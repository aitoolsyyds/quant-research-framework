"""Eligibility metadata only: actual arbitrary-date v2 predicates; no stock quote body."""
from pathlib import Path
import sys,json,hashlib,importlib.util,datetime,collections
sys.dont_write_bytecode=True
import pandas as pd,pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parents[1];BOARD=P.parent
U=P/'C_程序规则/delayed_universe_v1';sys.path.insert(0,str(U));from universe import HistoricalUniverse
h=HistoricalUniverse();frames={};bindings={}
def ref(p):
 p=Path(p);st=p.stat();return {'path':str(p),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()if st.st_size<16*1024**2 else None,'binding_rule':'small metadata SHA; larger original data inherited prior frozen binding, no full hash'}
for p in h.source_paths+[U/'universe.py',U/'legacy_v2_rule.py',U/'input_interface.json']:bindings[str(p)]=ref(p)
end='2020-12-31T21:00:00+00:00';signal='2021-01-04T21:00:00+00:00'
for name,clock in [('bar_date',end),('decision_date',signal)]:
 frame=h.query_at(clock,period_id='202012');assert len(frame)==21052 and frame.security_id.nunique()==21052
 frames[name]=frame;pq.write_table(pa.Table.from_pandas(frame,preserve_index=False),H/(name+'_qualification.parquet'),compression='zstd')
frame=frames['bar_date'];eligible=frame.loc[frame.eligible].copy();assert not eligible.eligibility_unknown.any();eligible[['security_id','permaticker']].sort_values('permaticker').to_csv(H/'eligible_native_ids_20201231.csv',index=False)
# Independent canonical v2.1 month file projection, qualification only, not quote/factor body.
p=Path(h.interface['datasets']['eligibility']);pf=pq.ParquetFile(p);names=pf.schema_arrow.names
print('canonical qualification columns',names[:10])
cols=[x for x in ['score_month','security_id','eligible']if x in names];assert len(cols)==3
parts=[];read_groups=[]
for rg in range(pf.metadata.num_row_groups):
 g=pf.metadata.row_group(rg);meta=g.column(names.index('score_month'));s=meta.statistics
 if s and s.has_min_max and not(str(s.min)<='202012'<=str(s.max)):continue
 t=pf.read_row_group(rg,columns=cols).to_pandas();parts.append(t.loc[t.score_month.astype(str).eq('202012')]);read_groups.append(rg)
canonical=pd.concat(parts,ignore_index=True);assert len(canonical)==21052
canon=set(canonical.loc[canonical.eligible,'security_id']);now=set(eligible.security_id);assert canon==now
cal=h.calendar.loc[h.calendar.session_date.eq('2020-12-31')].iloc[0];nextrow=h.calendar.loc[h.calendar.session_date.gt('2020-12-31')].iloc[0];assert pd.Timestamp(end)==cal['close']and nextrow.session_date=='2021-01-04'and pd.Timestamp(signal)==nextrow['close']
after=set(frames['decision_date'].loc[frames['decision_date'].eligible,'security_id'])
summary={'status':'EXACT_METADATA_POOL_REPRODUCED_NO_QUOTES_READ','source_namespace_classes':21052,'bar_date':'2020-12-31','pool_asof':end,'price_assumed_available_at':signal,'decision_date':'2021-01-04','decision_clock':signal,'recommended_pool':'same source-date 20201231 historical pool; signal delivery next session close; decision-date pool separately diagnosed, root freezes choice','eligible_bar_date':len(now),'eligible_decision_date':len(after),'decision_added':sorted(after-now),'decision_removed':sorted(now-after),'canonical_v2_1_month_keys_match':True,'canonical_qualification_rows':len(canonical),'canonical_qualification_RG_read':read_groups,'eligibility_reason_counts':dict(frame.eligibility_reason.value_counts()),'unknown_classes':int(frame.eligibility_unknown.sum()),'eligible_paired_event_classes':int(eligible.venue_has_paired_history_events.sum()),'eligible_no_paired_backcast_classes':int((~eligible.venue_has_paired_history_events).sum()),'eligible_transition_uncertain':int(eligible.transition_adjacent_session_uncertainty.sum()),'eligible_buckets':sorted(set(int(i)%64 for i in eligible.permaticker)),'strict_known_at_proven':False,'assumptions':h.interface['membership_assumptions'],'missing_quote_rule':'retain every eligible native row incl noquote/invalid/unavailable; whole+valid denominator; no label-based filtering or fill','stock_quote_body_reads':0,'qualification_metadata_projection_only':True,'bindings':bindings,'canonical_qualification_file':ref(p),'calendar_endpoint':{'close':str(cal['close']),'next_strict_session':nextrow.session_date,'next_close':str(nextrow['close'])}}
(H/'pool_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2,default=str)+'\n');print(json.dumps({k:summary[k]for k in ['status','eligible_bar_date','eligible_decision_date','canonical_v2_1_month_keys_match','unknown_classes','eligible_paired_event_classes','eligible_transition_uncertain','stock_quote_body_reads']},ensure_ascii=False))
