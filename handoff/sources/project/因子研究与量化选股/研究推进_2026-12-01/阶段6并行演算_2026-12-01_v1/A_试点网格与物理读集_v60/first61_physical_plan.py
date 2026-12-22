from pathlib import Path
import json,hashlib,io,os,sys,resource,shutil
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent;S=P.parent/'阶段5顺序数据验收';reads=[]
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p):
 b=Path(p).read_bytes();reads.append(dict(path=str(p),bytes=len(b),sha256=sha(b),kind='public_control'));return b
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
g=json.loads(read(H/'grid_and_counts.json'));result=json.loads(read(H/'result.json'));desc=json.loads(read(S/'G2_既有行情注册适配_v1/source_descriptor.json'));factory=json.loads(read(P/'B_D46真实供给工厂_v39/active_factory_plan.json'));month=json.loads(read(P/'C_REAL月窗与市场56共享接入_v45/plan.json'))
# Own qualification bitmap only, no new source keys or economic values.
with np.load(H/'qualification_axes_bits.npz',allow_pickle=False) as z:
 ids=z['native_ids'];dates=z['dates'].tolist();bits=z['eligible'];row=dates.index('2021-01-04');col=np.flatnonzero(ids==197642);assert len(col)==1;assert bool((bits[row,col[0]//8]>>(col[0]%8))&1)
samples=[dict(period_id=m['period_id'],decision_at=m['primary_decision_at'],native_ids=g['sample_ids'][m['decision_date']],sources='ALL61') for m in g['monthly_grid']]
extra=dict(period_id='202012',decision_at='2021-01-04T21:00:00+00:00',native_id=197642,source_ids=month['long11'],reason='Original accepted11 long-history fixedcase regression; extra keys not universe expansion')
targets=sorted(set(n for x in samples for n in x['native_ids'])|{197642});buckets={n%64 for n in targets};parts=[p for p in desc['parts'] if p['kind']=='typed' and p['bucket'] in buckets]
columns=['ticker','date','permaticker','source_row_id','field_issue_mask','lastupdated','available_at','high','low','close','closeadj','closeunadj','volume']
env={'__file__':str(P/'A_四ID决策资格单RG投影_v34/project.py'),'__name__':'A60_footer_only'};exec(compile(read(P/'A_四ID决策资格单RG投影_v34/project.py'),'<range metadata>','exec'),env)
physical=[];footbytes=0;compressed=0;physrows=0
for part in parts:
 path=Path(part['path']);before=path.stat();assert(before.st_size,before.st_mtime_ns)==(part['bytes'],part['mtime_ns'])
 with path.open('rb') as stream:
  meter=env['Guarded'](stream,before.st_size,4*2**20,0);md,fp=env['footer'](meter);assert meter.counts['BODY']==0
  footbytes+=meter.counts['FOOTER'];names=md.schema.to_arrow_schema().names;assert set(columns)<=set(names)
  chosen=[]
  for rg in range(md.num_row_groups):
   group=md.row_group(rg);ps=group.column(names.index('permaticker')).statistics;ds=group.column(names.index('date')).statistics
   own=[n for n in targets if n%64==part['bucket']]
   if ps and ps.has_min_max and not any(int(ps.min)<=n<=int(ps.max) for n in own):continue
   if ds and ds.has_min_max and (str(ds.max)[:10]<'1997-12-31' or str(ds.min)[:10]>'2025-12-31'):continue
   chunks=[]
   for c in columns:
    cc=group.column(names.index(c));st=min(x for x in [cc.dictionary_page_offset,cc.data_page_offset] if x is not None and x>0);chunks.append(dict(column=c,offset=st,compressed_bytes=cc.total_compressed_size))
   total=sum(c['compressed_bytes'] for c in chunks);compressed+=total;physrows+=group.num_rows;chosen.append(dict(row_group=rg,rows=group.num_rows,date_min=None if not ds or not ds.has_min_max else str(ds.min),date_max=None if not ds or not ds.has_min_max else str(ds.max),chunks=chunks,compressed_bytes=total))
  physical.append(dict(source=part,row_groups=chosen,footer_read_bytes=meter.counts['FOOTER'],selected_native_ids=own,full_frozen_checksum_not_recomputed=True))
 assert(path.stat().st_size,path.stat().st_mtime_ns)==(before.st_size,before.st_mtime_ns)
 print('FOOTER',part['bucket'],len(chosen),'metadata',fp['physical_footer_read'],flush=True)
# Quarantine is never silently opened. The accepted adapter normally inspects it; selected-ID overlay intersection must be established from its tiny identity maps before any price body.
aux={k:desc.get(k) for k in ['overlay_identity','preunit_candidates','availability_model_id']};auxparts=[p for p in desc['parts'] if p['kind']!='typed']
plan=dict(status='EXACT_TYPED_RG_COLUMN_PRICE_READ_PROPOSAL_NO_BODY_READ',first_sources=factory['families']['MONTH56']['source_ids']+factory['families']['REFERENCE5']['source_ids'],source_count=61,remaining_sources=466,samples=samples,extra_regression=extra,sample_component_keys=g['expected_keys']['first61_sample_component_keys']+11,fullpool_expected_keys=g['expected_keys']['first61_allpool_component_keys'],fullpool_security_month_keys=10142,output_reference_pools='Complete masks for8 endpoint/decision dates; first61 requires FF3date/RF routes not cross-sectional rank, no reference shrink to samples',input_range=['1997-12-31','2025-12-31'],not_all_months_finite=True,logical_columns=columns,physical_parts=physical,selected_typed_files=len(parts),selected_row_groups=sum(len(p['row_groups']) for p in physical),physical_decode_rows_upper=physrows,compressed_numeric_price_projection_bytes=compressed,price_body_reads_this_task=0,auxiliary_identity=aux,quarantine_parts_stat_only=auxparts,quarantine_rule='Before futurebody, project tiny overlay_identity/preunit_candidates key columns and prove selected-IDintersection; no eager quarantineread for empty intersection. If nonempty, add explicit quarantine RG/column compressed budget; current price readset does not silently include it.',public_reference_inputs=factory['families']['REFERENCE5']['inputs'],reference_policy='FF3booldate, fixed monthlyRFpercent/100/21 distinct accepted routes, metadata pins retained; no rawRFvalue read now',reader=str(S/'G2_既有行情注册适配_v1/legacy_stocks.py'),availability_policy='assumed_model with exact model_id, actualtimestamps NULL; stocks.close split vs closeadj distribution vs closeunadj nominal no extraadjustment',clock_policy='Conservative primary nextsessionclose for this4anchorpilot matches old202012 Jan4; earlymonthend+1sec lag-only grid comparison only until per-sourceB48/controller contract adopted',old202012='Oldfixedpacket18c4bc... dates/IDs/version frozen. Newdate/symbolprojection is a different inputmanifest, compare3originalIDs+ALXN11 only after sameversion,calendar,price/quality lineage matches; do not assume equivalence.',open_items=['B48 formal-date61 request/clock/seed contract pending','Tiny identity-map key projection and possible quarantine budget must be attached before futureactualprice read','Compressedread bytes computed fromtypedfooter only; actual range reader must prevent prefetch outside allowlist and meter actual bytes','RF research_use_notbefore/actualpubNULL and FF3family pins enforced by original guards','Keep 11long earliestmonths sourceNULL legitimately; source minhistory/zero-return/minobs not weakened'],footer_metadata_read_bytes_this_addendum=footbytes)
save('first61_exact_price_readset.json',plan)
free=shutil.disk_usage(H).free
storage=dict(free_disk_bytes=free,reserve_bytes=8*2**30,pilot_new_output_cap=64*2**20,A60_output_cap=8*2**20,no_deletion=True,available_after_reserve_and_pilot=free-8*2**30-64*2**20,full60860980152byte_daily_plan_fits=False,measurement_proposal='On next authorized numericpilot, report actual prepared+raw+state+axis+clock+locator/checkpoint bytes separately, compression walltime/RSS and exact dtype roundtrip; compare dictionary/sharedaxes and Parquet block codec on identical complete rows. No assumed ratio, no externalstorage claim.',pilot_layout='4endpoint×4native×61 +11ALXNkeys=987, shared native/date axes, state enum andUTCintegerclock separate; float64hex/exactnative raw retained. Never downcast to fit.',remaining466='Daily84dates calendar axis only; date-by-date full qualification and historical rank-DAG warmupnodes not yet materialized. Finance/report-asof source readset andrecursive seed decision remain nextfamily tasks, not removed fromgoal.')
save('pilot_storage_and_gaps.json',storage);save('footer_metadata_ledger.json',dict(public_reads=reads,typed_footer_bytes=footbytes,price_financial_value_body_bytes=0,numeric_data_chunks_read=0,method='stat/frozenSHA reuse + exactParquet trailer/footer only, eachselectedfile onehandle',PID=os.getpid()))
print('PLAN61',os.getpid(),'samplekeys',plan['sample_component_keys'],'fullkeys',plan['fullpool_expected_keys'],'price_projection',compressed,'files',len(parts),'groups',plan['selected_row_groups'],'footer',footbytes,flush=True)
