"""Actual guard + footer-only physical I/O plan. ZERO Parquet data body reads."""
import sys,json,hashlib,importlib.util
from pathlib import Path
from dataclasses import asdict
from datetime import date,datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
RUN=P.parents[1];STAGE=RUN/'阶段5顺序数据验收';BOARD=RUN.parent
sys.path.insert(0,str(STAGE/'A_阶段5统一入口收尾_v1'))
from reader import Stage5Reader
import pandas as pd
import pyarrow.parquet as pq
import pyarrow.dataset as ds
CANDIDATE=STAGE/'A_阶段5统一入口收尾_v1/effective_data_use_registry_candidate.json'
APPROVAL=BOARD/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'
NATIVE=STAGE/'D_财报持仓/reader_increment_v1/reader.py'
def binding(path):
 path=Path(path);return {'path':str(path.resolve()),'bytes':path.stat().st_size,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}
def write(name,obj):(P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2,default=str)+'\n')
registry=json.loads(CANDIDATE.read_text());rows=[r for r in registry if r['source_id']in ['OSAP:2026.10:AssetGrowth','JKP153:at_gr1']]
assert len(rows)==2 and all(x['numerical_validation_data_readiness_proposal']['status']=='PROPOSED_DATA_READY_FOR_SCOPED_NUMERIC_VALIDATION_AFTER_STAGE5_SIGNOFF'for x in rows)
reader=Stage5Reader();identity=reader.guard_identity();approval={'path':str(APPROVAL.resolve()),'sha256':binding(APPROVAL)['sha256']};probes=[]
for r in rows:
 source=r['source_id'];role='at'if source.startswith('OSAP')else'AT';fields=next(x['actual_fields']for x in r['stage6_required_validation_conditions']['explicit_input_bindings']if x['input']==role)
 d=reader.read_for_use(source,role,purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=approval);assert d.allowed
 probes.append({'source_id':source,'role':role,'fields':fields,'actual_decision':asdict(d)})
 denied=reader.check_use(source,'AT_NATIVE_PROJECT',purpose='stage6_numeric_validation',**identity,binding={'fields':fields},stage5_approval=approval);assert not denied.allowed and denied.code=='UNKNOWN_ROLE'
 probes.append({'source_id':source,'role':'AT_NATIVE_PROJECT','actual_decision':asdict(denied)})
write('guard_evidence.json',{'status':'PASS_ACTUAL_METADATA_GUARD_ONLY','identity':identity,'approval':approval,'probes':probes,'Parquet_body_reads':0,'code':binding(STAGE/'B_阶段5用途消费门槛_v1/use_guard.py')})
write('source_field_mapping.json',{'status':'NATIVE_DIRECT_BRANCH_MAPPING_NOT_AUTHOR_EQUIVALENCE','registry_binding':binding(CANDIDATE),'source_rows':rows,'normalized_assets_contract':reader.field_contracts('fundamentals',['assets']),'financial_native_reader':binding(NATIVE),'native_kernel':binding(STAGE/'D_财报持仓/repair_v1/financial_interface.py'),'roles_are_source_exact':True,'helper_support':'positive/zero direct AT only; missing/negative direct AT invokes no guessed fallback; helper leaves/FX/Compustat source-preparer remain unsupported unless separately certified'})
first3=[107345,108317,108939];masters=pd.read_csv(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv',dtype=str,keep_default_na=False)
chosen=masters.loc[masters.security_id.isin(['SHARADAR:'+str(i)for i in first3])]
assert len(chosen)==3;tickers=sorted(chosen.ticker.tolist());coverage=pd.read_csv(STAGE/'D_财报持仓/financial_ticker_coverage.csv',dtype=str,keep_default_na=False);cover=coverage.loc[coverage.ticker.isin(tickers)&coverage.dimension.isin(['ARY','ARQ'])].to_dict('records')
prod=STAGE/'全局公共清洗有界扩展_v2/production';state=json.loads((prod/'state.json').read_text());spec=json.loads((prod/'spec.json').read_text());assert state['status']=='COMPLETE'
cols=['ticker','dimension','date','reportperiod','fiscalperiod','lastupdated','assets','parquet_physical_ordinal','row_issue_mask']
expr=ds.field('ticker').isin(tickers)&ds.field('dimension').isin(['ARY','ARQ'])&(ds.field('date')<=date(2021,1,4))
all_rgs=[];qualified=[]
for part in state['committed_parts']:
 f=prod/part['facts']['path'];stat=f.stat();assert(stat.st_size,stat.st_mtime_ns)==(part['facts']['bytes'],part['facts']['mtime_ns'])
 footer=pq.ParquetFile(f);fragment=ds.ParquetFileFormat().make_fragment(str(f),filesystem=ds.dataset(str(f)).filesystem)
 candidates={int(rg.id)for fr in fragment.split_by_row_group(filter=expr,schema=footer.schema_arrow)for rg in fr.row_groups}
 for i in range(footer.num_row_groups):
  rg=footer.metadata.row_group(i);names=footer.schema_arrow.names
  colmeta=[rg.column(j)for j,n in enumerate(footer.schema.names)if n in cols]
  record={'path':str(f.resolve()),'part_id':part['part_id'],'row_group':i,'physical_rows':rg.num_rows,'projected_compressed_bytes':sum(x.total_compressed_size for x in colmeta),'projected_uncompressed_column_bytes':sum(x.total_uncompressed_size for x in colmeta),'fields_present':[c for c in cols if c in names],'not_pruned_by_footer':i in candidates,'source_ranges':part['source_ranges']}
  all_rgs.append(record)
  if i in candidates:qualified.append(record)
raw=BOARD/'研究数据/Sharadar全历史_2026-12-01/clean/fundamentals.parquet';rawf=pq.ParquetFile(raw)
plan={'version':'D.financial-first3-read-plan.2','status':'WAIT_SCOPE_PHYSICAL_ROW_BUDGET_EXCEEDED','real_body_read_authorized':False,'selected_native_ids':first3,'selected_metadata':chosen[['security_id','ticker','currency']].to_dict('records'),'selection_basis':'unchanged existing first3 of202012 canonical cohort; no outcome reselection','anchor_period':'202012','signal_decision_at':'2021-01-04T21:00:00+00:00','required_financial_dimensions':['ARY','ARQ'],'required_fields':cols,'source_role_bindings':{'OSAP:2026.10:AssetGrowth':'at','JKP153:at_gr1':'AT'},'source_availability_model':'AR.date -> strict next XNAS session close, actual published_at/available_at NULL; KHC/nonreliance selected-fact kernel retained','budgets':{'maximum_physical_decode_rows':100000,'maximum_input_bytes':128*1024**2,'maximum_output_rows':10000},'requested_route':'current COMPLETE typed financial facts + existing1.1 native semantic kernel; do not invoke unbounded NativeFinancialReader.read before scope approval','footer_evidence':{'raw_RGs':rawf.num_row_groups,'raw_RG_rows':[rawf.metadata.row_group(i).num_rows for i in range(rawf.num_row_groups)],'typed_parts':len(state['committed_parts']),'typed_RGs':len(all_rgs),'candidate_RGs':len(qualified),'candidate_physical_rows':sum(x['physical_rows']for x in qualified),'public_API_predicates':'only scalar =/>=/<=/>/<; IN is not supported by frozen public API','union_predicate_is_footer_ideal_lower_bound':True,'actual_scalar_calls_if_unmodified_reader':6,'physical_rows_upper_six_scalar_calls':6*sum(x['physical_rows']for x in qualified),'candidate_projected_compressed_bytes':sum(x['projected_compressed_bytes']for x in qualified),'candidate_projected_uncompressed_column_bytes':sum(x['projected_uncompressed_column_bytes']for x in qualified),'actual_body_reads':0,'projection_bytes_are_footer_estimates_not_RSS':'row bound fails regardless of compact dictionary encoded bytes'},'existing_ticker_coverage_metadata':cover,'candidate_RG_file':'footer_candidate_rowgroups.json','state':binding(prod/'state.json'),'spec':binding(prod/'spec.json'),'missing_capability':'Frozen public API has scalar AND predicates only, no batch IN/OR. Even the ideal one-pass union fails the row budget. No existing direct native ticker->physical-row-group locator; coverage CSV supplies counts/time extents, no ordinals. Typed stats contain wide mixed ticker/date ranges. NativeReader predicates are logical only, not <=100k physical guarantee.','safe_next_options':['Controller may authorize a specific larger once-only identity/control projection to build a reusable locator, with actual byte/row budget; not run here','Controller may supply already accepted source ordinal locator from prior QC; then compute exact permitted typed RG union, preserve same first3','Do not switch securities or read raw RG/allbody to make the present budget appear satisfied'],'formula_and_output_status':'No actual financial features/scoring/labels produced; monthly adapter tested only artificial records with actual metadata guard'}
if plan['footer_evidence']['candidate_physical_rows']<=100000:plan['status']='PROPOSED_WITHIN_ROW_BUDGET_WAIT_CONTROLLER'
write('footer_candidate_rowgroups.json',{'status':'FOOTER_ONLY','predicate':str(expr),'groups':all_rgs})
write('bounded_read_plan.json',plan)
print(json.dumps({'actual_guard_probes':len(probes),'physical_rows':plan['footer_evidence']['candidate_physical_rows'],'RGs':len(qualified),'projected_bytes':plan['footer_evidence']['candidate_projected_compressed_bytes'],'status':plan['status'],'real_body_reads':0}))
