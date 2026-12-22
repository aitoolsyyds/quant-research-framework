import hashlib,json,sys
from decimal import Decimal
from pathlib import Path
sys.dont_write_bytecode=True
import pandas as pd
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent;D5=RUN/'阶段5顺序数据验收/D_财报持仓';PROD=RUN/'阶段5顺序数据验收/全局公共清洗有界扩展_v2/production'
def pin(f):
 b=Path(f).read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
sample=D5/'real_boundary_samples.json';data=json.loads(sample.read_text())['fundamentals'];oldmanifest=json.loads((D5/'output_manifest.json').read_text());oldpin=next(x for x in oldmanifest['files']if x['path']==str(sample));assert pin(sample)['sha256']==oldpin['sha256']
master=pd.read_csv(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv',dtype=str,keep_default_na=False);m=master.loc[master.ticker.eq('AAPL')];assert len(m)==1
requests=[('ARY','2019-09-28')]+[('ARQ',d)for d in ['2018-12-29','2019-03-30','2019-06-29','2019-09-28']];chosen=[]
for dim,end in requests:
 rows=[(i,r)for i,r in enumerate(data)if r['ticker']=='AAPL'and r['dimension']==dim and r['reportperiod']==end and r['date']<='2020-02-03'];assert rows;date=max(r['date']for i,r in rows);rows=[(i,r)for i,r in rows if r['date']==date];assert len(rows)==1;i,r=rows[0];assert Decimal(r['ebt'])>0 and r['taxexp']!='';chosen.append({'json_index':i,'security_id':m.security_id.iloc[0],'raw_key':{k:r[k]for k in ['ticker','dimension','date','reportperiod','fiscalperiod']},'positive_ebt':True,'taxexp_present':True,'unit_currency':'originalrawsourcefullamount, USDmetadatasnapshot; currenttypedunitmustrecheck','snapshot_row_hash':hashlib.sha256(json.dumps(r,sort_keys=True).encode()).hexdigest()})
metadata_bytes=0;checkpoint_pins=[]
for f in sorted((D5/'scan_parts').glob('fundamentals_*.json')):
 metadata_bytes+=f.stat().st_size;d=json.loads(f.read_text());matches=[]
 for c in chosen:
  at=[i for i,r in enumerate(d['samples'])if all(r[k]==v for k,v in c['raw_key'].items())]
  if at:c['old_source_rg']=d['row_group'];c['checkpoint_sample_index']=at[0];c['checkpoint']=str(f);matches.append(c['raw_key'])
 if matches:checkpoint_pins.append(pin(f))
assert all('old_source_rg'in c for c in chosen);rgs={c['old_source_rg']for c in chosen};state=PROD/'state.json';spec=PROD/'spec.json';s=json.loads(state.read_text());assert s['status']=='COMPLETE';selected=[]
fact_cols=['ebt','taxexp','ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','parquet_physical_ordinal','source_row_group','source_row_offset','native_security_id','native_key_state','revision_state','history_use_restriction','public_date'];qfields=['ebt','taxexp','ticker','dimension','date','reportperiod','fiscalperiod'];qcols=['parquet_physical_ordinal']+[c for f in qfields for c in [f,'domain__'+f]]
for part in s['committed_parts']:
 if not any(r['rg']in rgs for r in part['source_ranges']):continue
 for kind,cols in [('facts',fact_cols),('quality',qcols)]:
  ref=part[kind];f=PROD/ref['path'];st=f.stat();assert st.st_size==ref['bytes']and st.st_mtime_ns==ref['mtime_ns'];pf=pq.ParquetFile(f);names=pf.schema_arrow.names;assert set(cols)<=set(names)
  factpf=pq.ParquetFile(PROD/part['facts']['path']);gnames=factpf.schema_arrow.names
  for rg in range(pf.num_row_groups):
   stats=factpf.metadata.row_group(rg).column(gnames.index('source_row_group')).statistics
   if stats and not any(stats.min<=x<=stats.max for x in rgs):continue
   meta=pf.metadata.row_group(rg);selected.append({'kind':kind,'part_id':part['part_id'],'path':str(f),'accepted_ref':ref,'row_group':rg,'physical_rows':meta.num_rows,'columns':cols,'compressed_projection_bytes':sum(meta.column(names.index(c)).total_compressed_size for c in cols),'uncompressed_projection_bytes':sum(meta.column(names.index(c)).total_uncompressed_size for c in cols)})
summary={k:{'row_groups':sum(x['kind']==k for x in selected),'physical_rows':sum(x['physical_rows']for x in selected if x['kind']==k),'compressed_projection_bytes':sum(x['compressed_projection_bytes']for x in selected if x['kind']==k)}for k in ['facts','quality']}
write('reuse_inventory.json',{'status':'POSITIVE_EBT_PRESENT_IN_ACCEPTED_SMALL_SAMPLE_NOT_CURRENT_TYPED_PACKET','sample':pin(sample),'sample_rows':len(data),'oldmanifest':pin(D5/'output_manifest.json'),'chosen5':chosen,'matching_checkpoints':checkpoint_pins,'checkpoint_metadata_bytes_read':metadata_bytes,'no_original_source_body_reads':True,'no_currenttyped_body_reads':True,'source_sample_scope':'7namedtickerselectionfromoldstage5QC, notunbiasedeffectpopulation'})
write('proposed_extraction_plan.json',{'status':'PROPOSED_WAIT_CONTROLLER_BEFORE_ANY_TYPED_BODY_READ','purpose':'tax_pi positivefiniteprogrambranchcasefrompreexistingacceptedrawsample; notperformance','preferred':'UseexistingcurrenttypedcommittedfactsandqualityinonlyidentifiedoldsourceRGs; rawsampleislocatornotnewtypedacceptance. NoMR/ARTsubstitution.','fixed_case':{'security_id':m.security_id.iloc[0],'ticker':'AAPL','period_id':'202001','decision_at':'2020-02-03T21:00:00+00:00','annual_report':'2019-09-28','quarter_reports':[r['raw_key']['reportperiod']for r in chosen if r['raw_key']['dimension']=='ARQ']},'native_source_roles':['PI=ebt','TAX=taxexp'],'source_RG_candidates':sorted(rgs),'state':pin(state),'spec':pin(spec),'projections':selected,'footer_summary':summary,'budget_proposal':{'actual_file_read_bytes':67108864,'RSS_bytes':1073741824,'Arrow_threads':2,'batch_rows':8192,'selected_rows_cap':10,'expected_selected_rows':5,'fact_physical_rows_cap':summary['facts']['physical_rows'],'quality_physical_rows_cap':summary['quality']['physical_rows']},'current_gaps':['OldsampleJSONretainsrawPK/jsonindex/checkpointRG,butnotphysicalordinal/currentperfieldquality; notsilentlypromotedcurrenttypedinput.','Afterapproval,oneprojectioneachfacts+quality, filterfiveexactPKs, preservelatestinvalid andsourceNULL; bindnativeID/sourceordinal/enum/domain andunitbeforeanyfactorcomputation.','Actualhistoricalreportingcurrency/FXandfullCompustatPIhelperremainunproved; useexplicitnativeEBTprojectbranchonly.'],'no_extraction_run':True,'no_factor_value_computed':True})
print(json.dumps({'status':'PLAN_ONLY','sample_rows':len(data),'positive_target_rows':len(chosen),'source_rgs':sorted(rgs),'footer_summary':summary,'metadata_bytes':metadata_bytes},ensure_ascii=False))
