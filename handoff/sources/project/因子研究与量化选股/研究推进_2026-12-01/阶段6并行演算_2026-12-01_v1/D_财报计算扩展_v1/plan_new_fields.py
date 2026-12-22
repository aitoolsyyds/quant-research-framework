"""Footer-only proposed shared projections. Authorization required before body."""
import json,hashlib,math
from pathlib import Path
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;RUN=P.parents[1];PROD=RUN/'阶段5顺序数据验收/全局公共清洗有界扩展_v2/production'
cov=json.loads((P/'financial_coverage_169.json').read_text());state=json.loads((PROD/'state.json').read_text());assert state['status']=='COMPLETE'
controls=['ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','parquet_physical_ordinal','row_issue_mask']
allnumeric=sorted({f for r in cov['rows']for f in r['numeric_financial_fields']});options={'ANNUAL_PROFIT6_SHARED':sorted({'assets','revenue','cor','sgna','rnd','gp'}),'ALL_DECLARED33_SHARED':allnumeric};totals={k:{'fields':controls+v,'physical_rows':0,'RGs':0,'projected_compressed_bytes':0,'projected_uncompressed_column_bytes':0}for k,v in options.items()};details=[]
for part in state['committed_parts']:
 f=PROD/part['facts']['path'];assert(f.stat().st_size,f.stat().st_mtime_ns)==(part['facts']['bytes'],part['facts']['mtime_ns']);footer=pq.ParquetFile(f)
 for i in range(footer.num_row_groups):
  rg=footer.metadata.row_group(i);byname={rg.column(j).path_in_schema:rg.column(j)for j in range(rg.num_columns)};entry={'path':str(f),'part_id':part['part_id'],'RG':i,'physical_rows':rg.num_rows,'options':{}}
  for key,t in totals.items():
   assert set(t['fields'])<=set(byname);compressed=sum(byname[n].total_compressed_size for n in t['fields']);uncomp=sum(byname[n].total_uncompressed_size for n in t['fields']);t['physical_rows']+=rg.num_rows;t['RGs']+=1;t['projected_compressed_bytes']+=compressed;t['projected_uncompressed_column_bytes']+=uncomp;entry['options'][key]={'compressed_bytes':compressed,'uncompressed_column_bytes':uncomp}
  details.append(entry)
for key,t in totals.items():
 numeric=set(options[key]);covered=[r for r in cov['rows']if set(r['numeric_financial_fields'])<=numeric];t.update(selected_ids=[107345,108317,108939],fixed_decision='2021-01-04T21:00:00+00:00',dimensions=['ARY']if key=='ANNUAL_PROFIT6_SHARED'else['ARY','ARQ','ART'],output_rows_cap=10000,physical_rows_cap=3300000,worker_RSS_cap=1073741824,Arrow_CPU_threads=2,Arrow_IO_threads=2,covered_declared_IDs=[r['source_id']for r in covered],local_formula_or_role_gaps_retained=[r['source_id']for r in covered if r['disposition']in ['CORE_AUTHOR_INPUT_BINDING_GAP','SOURCE_CLOCK_AND_NONFINITE_BRANCH_CONTRACT_REQUIRED']],original_source_body_read_this_plan=0)
 # Previous9-column pass used109633895 filebytes vs79843387 projected compressed;
 # reserve actual metadata overhead and additional64MiB, rounded to64MiB budget.
 estimate=t['projected_compressed_bytes']+(109633895-79843387)+64*1024**2
 t['proposed_actual_file_read_cap']=max(256*1024**2,math.ceil(estimate/(64*1024**2))*64*1024**2)
 t['budget_estimate_limit']='compressed+previousmetadataoverhead+64MiB reserve; actual wrapper mustcountfile-read/RSS andstopcap; notprovenactualIO orpeak'
 t['execution_status']='WAIT_CONTROLLER_NEW_COLUMNS_AUTHORIZATION'
 t['selected_cache_reuse']='oneunionpass,cacheallselectedrows and fields once; allformula/natives/periodbranches reuse; noone-scan-perindicator'
 t['does_not_certify']='declaredfieldcoveragenotNIQ/corebindingclosure,not166formulascomplete,notTTM/YTD/quarterequivalence,notall533completion'
x={'status':'PROPOSED_SHARED_FIELD_PACKETS_NO_BODY_READ','recommended_first':'ANNUAL_PROFIT6_SHARED','alternative_for_longer_shared_reuse':'ALL_DECLARED33_SHARED','source':'existingCOMPLETE typed177parts,notraw','scope_reason':'singleexistingassetcache cannotcover revenue/cost/profit/RD/investmentotherfields; batchreadsharedfields aftersource contracts,avoid169rescans','options':totals,'all_RG_details':'new_fields_footer_groups.json','units':'UsefrozenperfieldDecimal256/scale0currencyroles andnullabletypes; no ×1e6 orUSDassumption; noFX/historicalcurrencycertification','rawbodyreads':0,'new_field_body_reads':0,'max_source_read_passes_each_approved_option':1,'A_C_original_frozen_files_modified':False}
(P/'new_fields_projection_plan.json').write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n');(P/'new_fields_footer_groups.json').write_text(json.dumps({'status':'FOOTER_ONLY','groups':details},ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:{n:t[n]for n in ['physical_rows','RGs','projected_compressed_bytes','projected_uncompressed_column_bytes','proposed_actual_file_read_cap']}for k,t in totals.items()}))
