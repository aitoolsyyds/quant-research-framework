"""Footer-only physical budget. No Parquet body calls on any quote file."""
from pathlib import Path
import sys,json,hashlib,csv,collections,datetime,math
sys.dont_write_bytecode=True
import pyarrow.parquet as pq,pandas as pd
H=Path(__file__).resolve().parent;P=H.parents[1];S5=P/'阶段5顺序数据验收';pool=json.loads((H/'pool_summary.json').read_text());descriptor=S5/'G2_既有行情注册适配_v1/source_descriptor.json';desc=json.loads(descriptor.read_text());specs=json.loads((H.parent/'C_Qlib_Formulaic接入设计_v1/scope_inventory_81.json').read_text());future=[x for x in specs if x['source_id']in pool.get('unused',[]) ]
# Exact26 CS IDs from accepted full81 inventory, excluding all held outside533.
future=[x for x in specs if x['source_id'].startswith('FORMULAIC')and x['cross_section_same_date_required']];assert len(future)==26
needs=[]
for x in future:
 w=x['calendar_window'];n=w.get('complete_daily_rows_under_floor_all_temporal_windows_candidate');assert type(n)is int and n>0
 needs.append({'source_id':x['source_id'],'exact_formula':x['exact_formula'],'fields':x['required_fields'],'operators':x['operators'],'history_sessions_candidate':n,'window_parameters':x['parameters']['window_parameters'],'nested_cross_section_requirement':'every intermediate same-date rank/scale must use full eligible pool of its own date before later time operator; no fixed endpoint-only pool','industry_required':x['industry_required'],'local_gates_unchanged':x['local_gates'],'window_status':'candidate history under explicit integer/floor model; unresolved source operator conventions remain held until scoped contract'})
maxn=max(x['history_sessions_candidate']for x in needs);cal=pd.read_csv(P.parent/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz',usecols=['session_date','close']);ds=cal.session_date.tolist();idx=ds.index('2020-12-31');future_start=ds[idx-maxn+1]
ids=[int(x['permaticker'])for x in csv.DictReader((H/'eligible_native_ids_20201231.csv').open())];buckets={i%64 for i in ids};assert buckets==set(range(64))
mandatory={'ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at','bar_close_at'}
cols033=sorted(mandatory|{'open','close'});future_fields=sorted(set(f.split('.')[1]for x in future for f in x['required_fields']));cols26=sorted(mandatory|set(future_fields)|{'zero_volume'})
plans={name:{'groups':[],'compressed':0,'uncompressed':0,'decoded_rows':0,'footer_allowance':0,'files':set(),'empty_groups_skipped':0}for name in ['033_one_date','26_candidate_history']}
stats_before=[]
def datestring(x):return str(x)[:10]
for part in desc['parts']:
 path=Path(part['path']);st=path.stat();assert st.st_size==part['bytes']and st.st_mtime_ns==part['mtime_ns'];stats_before.append({'path':str(path),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'kind':part['kind'],'bucket':part.get('bucket')})
 f=pq.ParquetFile(path,memory_map=False,pre_buffer=False);meta=f.metadata;names=f.schema_arrow.names;bycol={n:i for i,n in enumerate(names)}
 assert all(n in bycol for n in cols26+cols033)
 for name,lower,cols in [('033_one_date','2020-12-31',cols033),('26_candidate_history',future_start,cols26)]:
  plan=plans[name];chosen=[]
  for rg in range(meta.num_row_groups):
   g=meta.row_group(rg)
   if g.num_rows==0:plan['empty_groups_skipped']+=1;continue
   datecol=g.column(bycol['date']);s=datecol.statistics
   if s and s.has_min_max and(datestring(s.max)<lower or datestring(s.min)>'2020-12-31'):continue
   # For future nested ranks, full21052 namespace (all buckets) needed, not endpoint2590 only.
   if name=='033_one_date'and part['kind']=='typed':
    candidates=[p for p in ids if p%64==part['bucket']];ps=g.column(bycol['permaticker']).statistics
    if ps and ps.has_min_max and not any(ps.min<=p<=ps.max for p in candidates):continue
   comp=sum(g.column(bycol[c]).total_compressed_size for c in cols);uncomp=sum(g.column(bycol[c]).total_uncompressed_size for c in cols)
   row={'path':str(path),'kind':part['kind'],'bucket':part.get('bucket'),'row_group':rg,'physical_rows_decoded_upper':g.num_rows,'columns':cols,'compressed_column_chunk_bytes':comp,'uncompressed_column_chunk_bytes':uncomp,'date_min':datestring(s.min)if s and s.has_min_max else None,'date_max':datestring(s.max)if s and s.has_min_max else None,'file_bytes':st.st_size,'mtime_ns':st.st_mtime_ns};plan['groups'].append(row);plan['compressed']+=comp;plan['uncompressed']+=uncomp;plan['decoded_rows']+=g.num_rows;chosen.append(rg)
  if chosen:
   plan['files'].add(str(path));plan['footer_allowance']+=2*65536+meta.serialized_size+8
for pathst in stats_before:
 st=Path(pathst['path']).stat();assert st.st_size==pathst['bytes']and st.st_mtime_ns==pathst['mtime_ns']
# Source SHA identity reuse from accepted archive closure; do not rehash typed big files.
archive=P.parent/'研究数据/研究清洗云端归档_2026-12-01_v1/A_有效数据归档/closure_manifest_v2.json';archive_obj=json.loads(archive.read_text());
(H/'source_stat_footer_binding.json').write_text(json.dumps({'descriptor':{'path':str(descriptor),'bytes':descriptor.stat().st_size,'sha256':hashlib.sha256(descriptor.read_bytes()).hexdigest()},'source_stats_before_after_equal':True,'parts':stats_before,'inherited_hash_evidence':str(archive),'note':'No data rehash or stock row projection performed. Archive exact file hashes retained by original closure; runner must bind same accepted descriptor and stat before/after.'},ensure_ascii=False,indent=2)+'\n')
summary={}
for name,p in plans.items():
 p['files']=sorted(p['files']);p['target_start']='2020-12-31'if name=='033_one_date'else future_start;p['target_end']='2020-12-31';p['column_count']=len(cols033 if name=='033_one_date'else cols26);p['group_count']=len(p['groups']);p['file_count']=len(p['files']);p['compressed_projection_plus_footer_bytes']=p['compressed']+p['footer_allowance'];p['proposed_metered_file_read_cap_bytes']=math.ceil((2*p['compressed']+p['footer_allowance'])/(1024**2))*1024**2;p['proposed_decoded_row_cap']=p['decoded_rows'];p['reader_policy']='one bounded stream per actual selected RG with pre_buffer=False, no pandas full-source concat; explicit empty-RG skip from accepted A adapter; CountedIO actual metering/checkpoint, cap failure preserves checkpoint'
 summary[name]={k:v for k,v in p.items()if k not in ['groups','files']}
 (H/(name+'_physical_RG_plan.json')).write_text(json.dumps(p,ensure_ascii=False,indent=2)+'\n')
(H/'future26_window_requirements.json').write_text(json.dumps({'source_count':26,'max_candidate_sessions':maxn,'candidate_start':future_start,'endpoint':'2020-12-31','fields_union':future_fields,'requirements':needs,'not_authorization_to_read_or_compute':True,'membership_rows_model':'full21052 per actual dependency date; emit eligible and reasons per date; no source-price availability or labels in membership filter','historical_eligibility_qa_required_before_future_execution':'reconstruct all dependency dates using same v2 predicates; candidate timestamp/source-date policy frozen first; unknown/transition/backcast flags retained'},ensure_ascii=False,indent=2)+'\n')
(H/'budget_summary.json').write_text(json.dumps({'status':'FOOTER_ONLY_BUDGET_PROPOSAL_WAIT_ROOT','plans':summary,'source_parts_footer_inspected':len(stats_before),'actual_stock_body_reads':0,'actual_stock_RG_decodes':0,'source_blob_hash_calls':0,'pool_classes':2590,'source_namespace':21052,'future26_max_candidate_sessions':maxn,'future26_start':future_start,'old64MiB_estimate_feasible':plans['033_one_date']['compressed_projection_plus_footer_bytes']<=64*1024**2,'limitations':['projected compressed chunk sum/footer is concrete input plan, not measured actual file read bytes','metered cap includes2x chunk estimate+footer allowance; actual CountedIO must enforce and report','raw/OHLCV fields do not resolve returns definition/PIT/operator ambiguities','future26 full history budget is optional shared extraction proposal, not execution permission']},ensure_ascii=False,indent=2)+'\n');print(json.dumps({'max_sessions':maxn,'start':future_start,'plans':summary,'price_body_reads':0},ensure_ascii=False))
