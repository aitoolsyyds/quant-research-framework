"""Metadata/footer-only proposal; no source body readers or production writer."""
import hashlib,json,math,sys
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=BASE.parent;BOARD=RUN.parent
PROD=RUN/'阶段5顺序数据验收/全局公共清洗有界扩展_v2/production'
def pin(f):f=Path(f);return dict(path=str(f),bytes=f.stat().st_size,sha256=hashlib.sha256(f.read_bytes()).hexdigest())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
statepin=pin(PROD/'state.json');specpin=pin(PROD/'spec.json');state=json.loads(Path(statepin['path']).read_text());assert state['status']=='COMPLETE'and state['committed_rows']==3240442
controls=['ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated'];numeric=['revenue','revenueusd','rnd'];lineage=['parquet_physical_ordinal','source_row_group','source_row_offset','native_security_id','native_key_state','row_issue_mask','revision_state','history_use_restriction','public_date'];facts=controls+numeric+lineage;quality=['parquet_physical_ordinal']+[x for f in controls+numeric for x in [f,'domain__'+f]]
files=[];total={k:0 for k in ['facts_rows','quality_rows','facts_RGs','quality_RGs','facts_compressed','quality_compressed','facts_uncompressed','quality_uncompressed']}
for part in state['committed_parts']:
 item={'part_id':part['part_id'],'source_ranges':part['source_ranges']}
 for kind,cols in [('facts',facts),('quality',quality)]:
  accepted=part[kind];path=PROD/accepted['path'];stat=path.stat();assert (stat.st_size,stat.st_mtime_ns)==(accepted['bytes'],accepted['mtime_ns'])
  f=pq.ParquetFile(path);assert set(cols)<=set(f.schema_arrow.names);rginfo=[]
  for i in range(f.num_row_groups):
   rg=f.metadata.row_group(i);chunks=[rg.column(j)for j in range(rg.num_columns)if rg.column(j).path_in_schema in cols];assert len(chunks)==len(cols)
   comp=sum(c.total_compressed_size for c in chunks);uncomp=sum(c.total_uncompressed_size for c in chunks)
   rginfo.append({'rg':i,'rows':rg.num_rows,'projected_compressed_bytes':comp,'projected_uncompressed_bytes':uncomp});total[kind+'_rows']+=rg.num_rows;total[kind+'_compressed']+=comp;total[kind+'_uncompressed']+=uncomp;total[kind+'_RGs']+=1
  item[kind]={'path':str(path),'accepted_sha256_NOT_REHASHED':accepted['sha256'],'bytes':stat.st_size,'mtime_ns':stat.st_mtime_ns,'row_groups':rginfo,'columns':cols,'schema_projection':{name:str(f.schema_arrow.field(name).type)for name in cols}}
  f.close()
 files.append(item)
assert total['facts_rows']==total['quality_rows']==3240442 and total['facts_RGs']==total['quality_RGs']==528
assert pin(PROD/'state.json')==statepin and pin(PROD/'spec.json')==specpin
# Generous explicit ceiling includes footer/file-read overhead; actual bytes still counted.
estimate=total['facts_compressed']+total['quality_compressed'];cap=math.ceil((estimate*1.35+24*1024**2)/(16*1024**2))*(16*1024**2)
write('shared_cohort_projection_plan.json',{'status':'PROPOSED_NOT_AUTHORIZED_NO_SOURCE_BODY_READ','version':'D.cohort3-metadata-plan.21','only_requested_uses':['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'],'numeric_fields':numeric,'facts_columns':facts,'quality_columns':quality,'state':statepin,'spec':specpin,'files':files,'footer_totals':total,'budgets':{'actual_fact_plus_quality_read_bytes_cap':cap,'physical_fact_rows_cap':3300000,'physical_quality_rows_cap':3300000,'threads':2,'RSS_bytes':1073741824,'batch_rows':4096,'source_raw_string_ZIP_reads':0,'payload_file_rehashes':0,'selected_ARY_rows_cap':3240442,'cache_on_disk_bytes_cap':536870912,'materialized_monthly_panel':False,'each_fact_file_and_each_quality_file_max_opens':1},'selection':{'dimensions':['ARY'],'source_date_max':'2020-12-31','reportperiod_max':'2020-12-31','history_lower_bound':'all accepted ARY history available; no arbitrary13-calendar-year cutoff before row-lag completeness is known','financial_universe':'all direct native financial classes that can join canonical qualified class union in 201412,201512,201612,201712,201812,201912 and202001..202012; eligible membership not current survivors','missing_date_or_identity':'preserve separate unavailable/unresolved records, not usable facts','controls_and_lineage':'preserved; latest invalid never backfill old; MR/ARQ/ART not substituted'},'reuse':{'existing108':'retain prior pinned cache as independent common-cell comparator; cannot replace fullcohort; source pass single union, no per-factor scans','eligibility':'existing canonical 192-month native资格 plus conditional backcast flags; no raw price read','quality':'same-pass wide field enums/domain for selected physicalordinals, no blanket rowmask elimination'},'execution_gate':'controller adopts exact source-role/version/cohort/time definitions and pins this plan before any body decode; first signed actualStage5 guards, state/spec/acceptedstat check; output cache must receive input acceptance before factor calculations','not_authorized':['body/RG scan','fullhistoricalfactorpanel','label/return/IC','extra FX or debt fields','new download'],'scope':'one202012 target, fivehistoricalrankcohorts and12annualpublicationcohorts only; not full2010..2025 production'})
print(json.dumps({'status':'FOOTER_ONLY_PLAN','totals':total,'read_cap':cap,'parts':len(files),'columns':len(facts),'quality_columns':len(quality)}))
