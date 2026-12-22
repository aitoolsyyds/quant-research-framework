"""Local new-cache checks only, no original facts/quality source reads."""
import json,sys,collections
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
import pandas as pd
P=Path(__file__).resolve().parent;DATA=P.parent;BASE=DATA.parent;RUN=BASE.parent;BOARD=RUN.parent;sys.path.insert(0,str(DATA))
from signed_input_gate import require
from asof_input import available_history
C=json.loads((DATA/'input_contract.json').read_text());gate=require(C)
receipt=json.loads((DATA/'read_receipt.json').read_text());assert receipt['status']=='COMPLETE_SHARED_INPUT_WAIT_INDEPENDENT_INPUT_ACCEPTANCE'
overlay={r['parquet_physical_ordinal']:r for r in pq.read_table(P/'identity_context_overlay.parquet').to_pylist()}
old=pq.read_table(BASE/'D_财报计算扩展_v1/shared33_cache_v1/selected33.parquet').to_pylist();oldary={r['parquet_physical_ordinal']:r for r in old if r['dimension']=='ARY'}
oldq={r['parquet_physical_ordinal']:r for r in pq.read_table(BASE/'D_财报共享算子扩展_v4/quality_extension_v1/quality108.parquet').to_pylist()};matched=[];factrows=0;qrows=0;pairs=collections.Counter();valuecounts={f:collections.Counter()for f in C['numeric_fields']};local={};targetids={'SHARADAR:107345','SHARADAR:108317','SHARADAR:108939'};localq={}
for name in sorted((DATA/'facts').glob('*.parquet')):
 f=pq.read_table(name);q=pq.read_table(DATA/'quality'/name.name);assert len(f)==len(q);assert all(str(f.schema.field(x).type)=='decimal256(76, 18)'for x in C['numeric_fields']);factrows+=len(f);qrows+=len(q)
 qs={r['parquet_physical_ordinal']:r for r in q.to_pylist()};assert len(qs)==len(q)
 for r in f.to_pylist():
  ordinal=r['parquet_physical_ordinal'];assert r['identity_resolution']==overlay[ordinal]['identity_resolution_original'];r['identity_resolution']=overlay[ordinal]['identity_resolution_active'];quality=qs[ordinal];assert r['dimension']=='ARY'
  for field in C['numeric_fields']:
   code=quality[field];domain=quality['domain__'+field];pairs[str(code)+':'+str(domain)]+=1
   if code==0:assert r[field]is not None and r[field].is_finite()
   if code in (1,2,3):assert r[field]is None
   valuecounts[field]['NULL'if r[field]is None else'ZERO'if r[field]==0 else'NEGATIVE'if r[field]<0 else'POSITIVE']+=1
  if ordinal in oldary:
   a=oldary[ordinal]
   for field in ['ticker','dimension','date','reportperiod','fiscalperiod','revenue','rnd']:assert r[field]==a[field]
   for field in ['revenue','rnd']:
    assert quality[field]==oldq[ordinal][field]and quality['domain__'+field]==oldq[ordinal]['domain__'+field]
   matched.append(ordinal)
  if r['resolved_security_id']in targetids:local.setdefault(r['resolved_security_id'],[]).append(r);localq[ordinal]=quality
assert factrows==qrows==receipt['counters']['selected_ARY_rows']and sum(pairs.values())==factrows*3
# Actual small input selection through accepted1.1, no ratios/growth/ranks.
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived';master=pd.read_csv(meta/'security_master_native.csv',dtype=str,keep_default_na=False);sessions=pd.read_csv(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz').rename(columns={'close':'close_at'});notices=pd.read_csv(meta/'financial_nonreliance_notices.csv',dtype=str,keep_default_na=False);cards={x['source_field']:x for x in gate['units']};packets=[]
for sid,rows in local.items():
 for clock in ['2016-01-04T21:00:00+00:00','2021-01-04T21:00:00+00:00']:
  out=available_history(pd.DataFrame(rows,dtype=object),localq,master,sessions,pd.Timestamp(clock),notices,cards,C['numeric_fields'])
  for r in out['selected']:assert pd.Timestamp(r['assumed_available_at'])<=pd.Timestamp(clock)
  packets.append({'security_id':sid,'clock':clock,'selected_count':len(out['selected']),'status_counts':dict(collections.Counter(x['status']for x in out['selected'])),'rows':out['selected']})
(P/'real_input_packets.json').write_text(json.dumps({'status':'RAW_INPUT_SELECTION_NOT_FEATURES','packets':packets,'formula_values':0,'original_source_body_reads':0},ensure_ascii=False,indent=2,default=str)+'\n')
(P/'postcheck.json').write_text(json.dumps({'status':'PASS_LOCAL_INPUT_READBACK_WAIT_CONTROLLER','fact_rows':factrows,'quality_rows':qrows,'numeric_slots':factrows*3,'numeric_enum_domain_counts':pairs,'numeric_sign_NULL_counts':valuecounts,'old108_ARY_total':len(oldary),'old108_common_ARY_rows':len(matched),'old108_common_ordinals':sorted(matched),'old108_not_in_selected_pool_ordinals':sorted(set(oldary)-set(matched)),'old108_common_numeric_comparisons':len(matched)*2,'old108_common_quality_enum_domain_comparisons':len(matched)*4,'native_asof_real_packet_count':len(packets),'actual_publication_unknown_retained':True,'new_predictor_values':0,'originalsource_body_rereads':0},ensure_ascii=False,indent=2)+'\n');print('POSTCHECK_PASS',factrows,len(matched),'commonARYrows',len(packets),'nativeasofpackets')
