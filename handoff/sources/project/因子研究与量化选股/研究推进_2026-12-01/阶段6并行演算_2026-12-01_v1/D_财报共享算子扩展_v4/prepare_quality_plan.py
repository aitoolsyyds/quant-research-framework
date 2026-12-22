import json,sys,hashlib
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
ROOT=Path.cwd();RUN=ROOT/'因子研究与量化选股/研究推进_2026-12-01';P=RUN/'阶段6并行演算_2026-12-01_v1/D_财报共享算子扩展_v4';P.mkdir(exist_ok=False)
CACHE=P.parent/'D_财报计算扩展_v1/shared33_cache_v1';OLD=P.parent/'D_共享财报公式组_v2'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
refs=json.loads((CACHE/'source_refs.json').read_text());oldplan=json.loads((OLD/'field_quality_read_plan.json').read_text());schema=pq.ParquetFile(CACHE/'selected33.parquet').schema_arrow
num=[f.name for f in schema if str(f.type).startswith('decimal')];assert len(num)==33
controls=oldplan['control_fields'];fields=sorted(num+controls);oldords={r['parquet_physical_ordinal']for r in refs if r['dimension']=='ARY'};oldfields=set(oldplan['numeric_fields']+controls)
groups={}
for ref in refs:
 b=ref['quality_sidecars']['quality'];g=groups.setdefault(b['path'],{'binding':b,'targets':[]})
 remaining=sorted(set(fields)-(oldfields if ref['parquet_physical_ordinal']in oldords else set()))
 g['targets'].append({'ordinal':ref['parquet_physical_ordinal'],'dimension':ref['dimension'],'needed_fields':remaining})
rows=comp=uncomp=rgs=0
for path,g in groups.items():
 f=pq.ParquetFile(path);st=Path(path).stat();assert st.st_size==g['binding']['bytes']and st.st_mtime_ns==g['binding']['mtime_ns'];cols=['parquet_physical_ordinal']+sum(([x,'domain__'+x]for x in sorted({x for t in g['targets']for x in t['needed_fields']})),[]);g['columns']=cols;g['row_groups']=[]
 for i in range(f.num_row_groups):
  rg=f.metadata.row_group(i);stats=rg.column(f.schema.names.index('parquet_physical_ordinal')).statistics
  if any(stats.min<=t['ordinal']<=stats.max for t in g['targets']):
   cs=[rg.column(f.schema.names.index(x))for x in cols];meta={'RG':i,'physical_rows':rg.num_rows,'ordinal_min':stats.min,'ordinal_max':stats.max,'projected_compressed_bytes':sum(c.total_compressed_size for c in cs),'projected_uncompressed_bytes':sum(c.total_uncompressed_size for c in cs)};g['row_groups'].append(meta);rows+=rg.num_rows;comp+=meta['projected_compressed_bytes'];uncomp+=meta['projected_uncompressed_bytes'];rgs+=1
plan={'status':'WAIT_CONTROLLER_AUTHORIZATION_NOT_READ','purpose':'one shared field-quality extension for all108accepted cached records; all33cached numeric+5controls','cache':{'path':str(CACHE/'selected33.parquet'),'sha256':sha(CACHE/'selected33.parquet')},'source_refs':{'path':str(CACHE/'source_refs.json'),'sha256':sha(CACHE/'source_refs.json')},'numeric_fields':num,'control_fields':controls,'reused_quality':{'path':str(OLD/'quality12.parquet'),'sha256':sha(OLD/'quality12.parquet'),'rows':12,'fields':sorted(oldfields),'slots':204},'required_slots':108*38,'new_slots':108*38-204,'groups':list(groups.values()),'part_count':len(groups),'RG_count':rgs,'physical_quality_rows':rows,'projected_compressed_bytes':comp,'projected_uncompressed_bytes':uncomp,'budgets':{'physical_quality_rows':rows,'file_read_bytes':64*1024**2,'RSS_bytes':1024**3,'Arrow_threads':2,'selected_rows':108},'source_fact_reads':0,'rawZIP_reads':0,'scope':'quality only; no factor production before required field quality approved'}
(P/'quality_extension_plan.json').write_text(json.dumps(plan,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:plan[k]for k in ['status','part_count','RG_count','physical_quality_rows','projected_compressed_bytes','projected_uncompressed_bytes','new_slots']}));print('sha256',sha(P/'quality_extension_plan.json'))
