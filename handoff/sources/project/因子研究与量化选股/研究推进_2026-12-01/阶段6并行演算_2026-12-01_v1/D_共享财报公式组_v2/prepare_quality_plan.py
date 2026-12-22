import sys,json,hashlib
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
ROOT=Path.cwd();RUN=ROOT/'因子研究与量化选股/研究推进_2026-12-01';P=RUN/'阶段6并行演算_2026-12-01_v1/D_共享财报公式组_v2';P.mkdir(exist_ok=False)
S=RUN/'阶段6计算正确性验收/A_全533候选分批规格修订_v2';sys.path.insert(0,str(S));from read_specs import effective_specs
allrows={r['source_id']:r for r in effective_specs()};names=['GPlag','OPLeverage','OperProfRDLagAT','CapTurnover','salecash','saleinv','salerec','sgr','quick','ChInv','DelCOA','DelLTI','DelSTI','rd_sale','SurpriseRD'];ids=['OSAP:2026.10:'+n for n in names];assert set(ids)<=set(allrows)
CACHE=P.parent/'D_财报计算扩展_v1/shared33_cache_v1';refs=[r for r in json.loads((CACHE/'source_refs.json').read_text())if r['dimension']=='ARY'];assert len(refs)==12
num=sorted({f.split('.',1)[1]for sid in ids for f in allrows[sid]['required_fields']if f.startswith('fundamentals.')}-{'date','dimension','fiscalperiod','reportperiod'})
controls=['ticker','dimension','date','reportperiod','fiscalperiod'];fields=sorted(set(num+controls));columns=['parquet_physical_ordinal']+sum(([f,'domain__'+f]for f in fields),[]);groups={}
for r in refs:
 b=r['quality_sidecars']['quality'];entry=groups.setdefault(b['path'],{'binding':b,'ordinals':[],'row_groups':[]});entry['ordinals'].append(r['parquet_physical_ordinal'])
rows=compressed=uncomp=0;count=0
for path,g in groups.items():
 f=pq.ParquetFile(path);assert set(columns)<=set(f.schema_arrow.names)
 for i in range(f.num_row_groups):
  rg=f.metadata.row_group(i);j=f.schema.names.index('parquet_physical_ordinal');stats=rg.column(j).statistics
  if any(stats.min<=x<=stats.max for x in g['ordinals']):
   meta=[rg.column(f.schema.names.index(c))for c in columns];g['row_groups'].append({'RG':i,'physical_rows':rg.num_rows,'ordinal_min':stats.min,'ordinal_max':stats.max,'projected_compressed_bytes':sum(c.total_compressed_size for c in meta),'projected_uncompressed_bytes':sum(c.total_uncompressed_size for c in meta)});rows+=rg.num_rows;compressed+=sum(c.total_compressed_size for c in meta);uncomp+=sum(c.total_uncompressed_size for c in meta);count+=1
x={'status':'PROPOSED_BOUNDED_FIELD_QUALITY_READ_WAIT_SCOPE','purpose':'only12ARYcachedrecords for15registeredannualformulaIDs; avoidrowmaskblanketrejection andunknownNULLdefault0','source_ids':ids,'numeric_fields':num,'control_fields':controls,'columns':columns,'part_count':len(groups),'RG_count':count,'physical_quality_rows':rows,'projected_compressed_bytes':compressed,'projected_uncompressed_bytes':uncomp,'budgets':{'quality_physical_rows':100000,'file_read_bytes':32*1024**2,'RSS_bytes':1024**3,'Arrow_threads':2,'selected_quality_rows':12},'groups':list(groups.values()),'new_fact_source_read':0,'raw_ZIP_read':0,'no_formula_run_before_quality_pass':True,'quality_states':'G1 enum0VALID,1SOURCE_NULL,2EMPTY_STRING,3NOT_APPLICABLE,4..12explicitbad;domainbits separate; no blanketstatus bit assumptions','no_old_outputs_modified':True}
(P/'field_quality_read_plan.json').write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');(P/'scope.json').write_text(json.dumps({'status':'SOURCE_CONTRACT_AND_FIELD_QUALITY_PREFLIGHT','formula_ids':ids,'source_matrix':str(S/'read_specs.py'),'cache':str(CACHE/'selected33.parquet'),'no_effects_labels_or_IC':True},ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:x[k]for k in ['status','part_count','RG_count','physical_quality_rows','projected_compressed_bytes','projected_uncompressed_bytes','numeric_fields']}))
