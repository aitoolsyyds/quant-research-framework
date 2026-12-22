from pathlib import Path
from types import ModuleType
from collections import Counter
import io,json,gzip,csv,hashlib,os,sys,resource,shutil,bisect,time,traceback
import pandas as pd
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent;R=P.parents[1];M=R/'中控/新中控接手_2026-12-01';U=P.parent/'C_程序规则/delayed_universe_v1';Q=R/'研究数据/Sharadar研究适用性审查_2026-12-01';reads=[];cache={};projected={};start=time.time();pa.set_cpu_count(2);pa.set_io_thread_count(2)
def sha(b):return hashlib.sha256(b).hexdigest()
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def rd(p,cat='code_control',pin=None):
 p=Path(p)
 if p not in cache:
  st=p.stat();raw=p.read_bytes();after=p.stat();assert(st.st_size,st.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
  if pin:assert(len(raw),sha(raw))==(pin['bytes'],pin['sha256'])
  cache[p]=raw;reads.append(dict(path=str(p),bytes=len(raw),sha256=sha(raw),mtime_ns=st.st_mtime_ns,category=cat,opens=1))
 return cache[p]
months=['201001','201801','202012','202512'];scope=json.loads(rd(M/'正式样本计算范围_v1.json'));iface=json.loads(rd(U/'input_interface.json'));bindings=json.loads(rd(U/'input_bindings.json'));entry=json.loads(rd(Q/'review_batch_v2_1/batch_interface_v2_1.json'));calpath=Path(entry['calendar']['path']);data=Path(iface['data']['path']);before=data.stat();assert before.st_size==iface['data']['bytes']
names=['security_master_native.csv','exchange_intervals_vendor_reconstruction.csv','sic_intervals_vendor_reconstruction.csv','listing_life_boundaries.csv','exchange_chain_issues.json','sic_chain_issues.json','paired_historical_events.csv'];metapaths=[Q/'derived'/n for n in names]
fields={'security_master_native.csv':{'permaticker','ticker','category','isdelisted','lastpricedate'},'exchange_intervals_vendor_reconstruction.csv':{'ticker','start_date','end_date_inclusive','exchange'},'sic_intervals_vendor_reconstruction.csv':{'ticker','start_date','end_date_exclusive','sic_code'},'listing_life_boundaries.csv':{'ticker','prior_unit_tickers','listed_dates','initiated_dates','last_trade_exit_dates','common_unit_separation_dates','start_evidence'},'paired_historical_events.csv':{'ticker','event_family','pair_valid','date','from_value','to_value'}}
# Reuse accepted bounded Parquet metadata/range reader definitions only.
genv={'__file__':str(P/'A_四ID决策资格单RG投影_v34/project.py'),'__name__':'A60_range_defs'};exec(compile(rd(P/'A_四ID决策资格单RG投影_v34/project.py'),'<accepted range reader>','exec'),genv)
columns=['period_id','permaticker','eligible','eligibility_unknown','decision_date','decision_at','strict_known_at_proven','label_availability_filters_membership']
source=None;meter=None
try:
 source=data.open('rb');meter=genv['Guarded'](source,before.st_size,2*2**20,4*2**20);md,footer=genv['footer'](meter);proofs=[]
 for month in months:
  candidates=[]
  for i in range(md.num_row_groups):
   st=md.row_group(i).column(md.schema.to_arrow_schema().names.index('period_id')).statistics
   if st and st.has_min_max and str(st.min)==str(st.max)==month:candidates.append(i)
  assert len(candidates)==1,(month,candidates)
  proofs.append(genv['proof'](md,candidates[0],columns,month,21052,4*2**20))
 exact_total=sum(p['total_compressed_bytes'] for p in proofs);source_budget=sum(p.stat().st_size for p in metapaths)+calpath.stat().st_size+exact_total+meter.counts['FOOTER']
 assert source_budget+1093601<=32*2**20,(source_budget,'NO_DATA_READ_IF_OVER32MIB')
 plan=dict(status='PRE_BODY_EXACT_KEY_READSET',source_snapshot='fixed2026-12-01 approved conditional v2.1',qual_parquet=dict(iface['data'],mtime_ns=before.st_mtime_ns,frozen_SHA_not_recomputed=True),footer=footer,rowgroups=proofs,columns=columns,qualification_metadata=[dict(path=str(p),bytes=p.stat().st_size,sha256=bindings[str(p)]['sha256'],projected_fields=sorted(fields.get(p.name,set()))) for p in metapaths],calendar=dict(path=str(calpath),bytes=calpath.stat().st_size),compressed_key_and_metadata_read_upper=source_budget,cumulative_with_failed_v1=source_budget+1093601,cap=32*2**20,forbidden_value_columns=True,priority='MONTH56_REFERENCE5_61_MONTHLY_FIRST;daily grid date axis only, not qualified at everydaily endpoint',price_financial_factor_label_reads=0)
 save('exact_key_readset_prebody.json',plan);print('PLAN',source_budget,'cap',32*2**20,'RG',[p['row_group'] for p in proofs],flush=True)
 calraw=rd(calpath,'calendar_keys',bindings.get(str(calpath)));cal=pd.read_csv(io.BytesIO(calraw),compression='gzip');cal['open']=pd.to_datetime(cal['open'],utc=True);cal['close']=pd.to_datetime(cal['close'],utc=True)
 # Read only accepted identity/date/event metadata, retain necessary projected fields and physical CSV line.
 def csvproject(path):
  path=Path(path);raw=rd(path,'qualification_keys',bindings[str(path)]);rows=[]
  for line,r in enumerate(csv.DictReader(io.StringIO(raw.decode('utf-8-sig'))),2):
   assert set(fields[path.name])<=set(r),('HEADER_MISSING',path.name,set(fields[path.name])-set(r))
   rows.append({**{k:r[k] for k in fields[path.name]},'_source_line':line,'_source_path':str(path)})
  projected[path.name]=rows;return rows
 for p in metapaths:
  if p.suffix=='.json':rd(p,'qualification_keys',bindings[str(p)])
 # Pin actual rule/module, temporary standard import alias restored.
 oldalias=sys.modules.get('legacy_v2_rule');rule=ModuleType('legacy_v2_rule');exec(compile(rd(U/'legacy_v2_rule.py'),str(U/'legacy_v2_rule.py'),'exec'),rule.__dict__);sys.modules['legacy_v2_rule']=rule
 module=ModuleType('A60_accepted_universe');module.__file__=str(U/'universe.py');exec(compile(rd(U/'universe.py'),module.__file__,'exec'),module.__dict__);module.read_csv=csvproject
 original_text=Path.read_text;original_csv=pd.read_csv
 def cached_text(p,*a,**kw):return cache[p].decode() if p in cache else original_text(p,*a,**kw)
 Path.read_text=cached_text
 pd.read_csv=lambda p,*a,**kw:cal.copy() if Path(p)==calpath else original_csv(p,*a,**kw)
 try:universe=module.HistoricalUniverse()
 finally:
  Path.read_text=original_text;pd.read_csv=original_csv
  if oldalias is None:sys.modules.pop('legacy_v2_rule',None)
  else:sys.modules['legacy_v2_rule']=oldalias
 # Owned projected input checkpoint before date queries; no price/amount values present.
 own=gzip.compress(json.dumps(dict(tables=projected,small_json={p.name:json.loads(cache[p]) for p in metapaths if p.suffix=='.json'}),ensure_ascii=False,separators=(',',':')).encode(),mtime=0);assert len(own)<6*2**20;(H/'qualification_projected_owned.json.gz').write_bytes(own)
 # Four existing delayed-date blocks,8 allowed columns only, one filehandle one pass.
 meter.phase='BODY';meter.ranges=[tuple(x) for p in proofs for x in p['allowed_ranges']];pf=pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False);known={}
 for month,pr in zip(months,proofs):
  t=pf.read_row_group(pr['row_group'],columns=columns,use_threads=False);rows=t.to_pylist();assert len(rows)==21052 and set(r['period_id'] for r in rows)=={month};known[month]={r['permaticker']:r for r in rows};print('QUAL_RG',month,pr['row_group'],len(rows),flush=True)
 ids=[int(r['permaticker']) for r in universe.master];assert len(set(ids))==len(ids)==21052
 dates=cal.session_date.astype(str).tolist();records=[];month_grid=[];all_days=set()
 for month in months:
  chosen=[i for i,d in enumerate(dates) if d.replace('-','')[:6]==month];assert chosen
  for i in chosen:
   records.append(dict(bar_date=dates[i],period_id=month,bar_close=cal.iloc[i]['close'].isoformat(),assumed_ready=cal.iloc[i+1]['close'].isoformat(),reference_date=dates[i],output_qualification_date=dates[i+1]))
  end=chosen[-1];all_days.add(dates[end]);all_days.add(dates[end+1]);month_grid.append(dict(period_id=month,last_session=dates[end],canonical_at=(cal.iloc[end]['close']+pd.Timedelta(seconds=1)).isoformat(),primary_decision_at=cal.iloc[end+1]['close'].isoformat(),decision_date=dates[end+1]))
 querydates=sorted(all_days);eligible=[];unknown=[];counts=[];sample_ids={};buffers={}
 for day in querydates:
  frame=universe.query_at(day);assert frame.permaticker.astype(int).tolist()==ids and len(frame)==21052
  e=frame.eligible.to_numpy(dtype=bool);u=frame.eligibility_unknown.to_numpy(dtype=bool);eligible.append(e);unknown.append(u)
  good=[ids[i] for i in np.flatnonzero(e)];priority=[n for n in [107345,108317,108939] if n in good];pick=priority+[n for n in sorted(good) if n not in priority][:max(0,4-len(priority))];sample_ids[day]=pick
  counts.append(dict(date=day,namespace=21052,eligible=int(e.sum()),unknown=int(u.sum()),conditional_not_strictPIT=True,rank_output_pool_not_automatically_equal=True))
  for mg in month_grid:
   if mg['decision_date']==day:
    k=known[mg['period_id']];assert all(bool(k[n]['eligible'])==bool(e[i]) and bool(k[n]['eligibility_unknown'])==bool(u[i]) for i,n in enumerate(ids));assert all(not r['label_availability_filters_membership'] for r in k.values());assert {r['decision_date'] for r in k.values()}=={day}
  print('DATE',day,'eligible',int(e.sum()),'unknown',int(u.sum()),flush=True)
 em=np.stack(eligible);um=np.stack(unknown);np.savez_compressed(H/'qualification_axes_bits.npz',native_ids=np.array(ids,dtype=np.int64),dates=np.array(querydates,dtype='U10'),eligible=np.packbits(em,axis=1,bitorder='little'),unknown=np.packbits(um,axis=1,bitorder='little'))
 cmap={c['date']:c for c in counts};dailykeys=None;monthkeys=sum(cmap[m['decision_date']]['eligible'] for m in month_grid)
 expected=dict(daily_output_security_keys=dailykeys,daily_allpool_component_keys=None,monthly_output_security_keys=monthkeys,monthly_allpool_component_keys=monthkeys*230,first61_allpool_component_keys=monthkeys*61,first61_sample_component_keys=sum(len(sample_ids[x['decision_date']]) for x in month_grid)*61,pilot_daily_sample_keys=None,pilot_monthly_sample_keys=sum(len(sample_ids[x['decision_date']]) for x in month_grid)*230,counts_are_eligibility_keys_not_finite_values=True)
 save('grid_and_counts.json',dict(daily_grid=records,monthly_grid=month_grid,full_namespace_date_counts=counts,sample_policy='Up to4 IDs per output eligibilitydate, original3 regression IDs preferred wheneligible, then ascendingnativeID; no numeric/finiteness selection',sample_ids=sample_ids,expected_keys=expected,reference_scope='Full21052 namespace evaluated by original v2 rules each explicitdate. Required earlier rank-DAG-node dates beyond these endpoint months must be enumerated by source dependency planner, not silently substitute endpointpool.',calendar_pin=next(x for x in reads if x['path']==str(calpath)),sourceclock='Primary monthly and daily calculation inputs usable at assumednextsessionclose; canonicalmonthend+1sec supplied as comparison grid only; all actualpub remain unknown. Final per-sourcegrid adoption pending B47/controller.'))
 save('source_read_receipt.json',dict(source_opens=1,qual_read_ranges=meter.events,physical_read_counts=meter.counts,all_metadata_sources=reads,forbidden_prices_finance_factorlabels=0,full_delayed_parquet_hash_recomputed=False,before_after_equal=(before.st_size,before.st_mtime_ns)==(data.stat().st_size,data.stat().st_mtime_ns)))
 actual=meter.counts['FOOTER']+meter.counts['BODY']+sum(x['bytes'] for x in reads if x['category'] in ['calendar_keys','qualification_keys']);assert actual+1093601<=32*2**20
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024);assert rss<=2**30
 save('result.json',dict(status='PASS_PILOT_ENDPOINT_QUALIFICATION_GRID_WITH_PENDING_WARMUP_DEPENDENCY_SCOPE',PID=os.getpid(),actual_exit=0,months=months,unique_qual_dates=len(querydates),daily_grid_rows=len(records),full_namespace=21052,expected_keys=expected,key_calendar_quality_actual_read_bytes=actual,cumulative_with_failed_v1=actual+1093601,control_cached_read_bytes=sum(x['bytes'] for x in reads if x['category']=='code_control'),RSS_peak_bytes=rss,seconds=time.time()-start,prices_finance_factorlabels_read=0,factor_calls=0,free_disk_bytes=shutil.disk_usage(H).free))
 print('COMPLETE',os.getpid(),actual,expected,flush=True)
except Exception:
 save('failure.json',dict(PID=os.getpid(),traceback=traceback.format_exc(),reads=reads,qual_read_counts=meter.counts if meter else{},qual_events=meter.events if meter else[],factor_calls=0,no_auto_source_reopen=True));raise
finally:
 if source:source.close()
