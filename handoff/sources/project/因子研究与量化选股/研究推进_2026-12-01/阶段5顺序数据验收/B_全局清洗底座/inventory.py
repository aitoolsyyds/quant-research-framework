"""Metadata/code-evidence inventory only,no newfullsource scan ordata materialization."""
import json,hashlib,sys,datetime,shutil,platform
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq,pyarrow as pa
sys.dont_write_bytecode=True
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');BOARD=ROOT/'因子研究与量化选股';SOURCE=BOARD/'研究数据/Sharadar全历史_2026-12-01';STAGE=BOARD/'研究推进_2026-12-01/阶段5顺序数据验收';B=BOARD/'研究推进_2026-12-01/B_数据适配';D=STAGE/'D_财报持仓';C=STAGE/'C_行动权利';OUT=Path(__file__).resolve().parent

def read(p):return json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(name,value):(OUT/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')

def main():
 dictionary=pd.read_csv(SOURCE/'field_dictionary.csv',keep_default_na=False);assert len(dictionary)==426 and not dictionary.duplicated(['table','indicator']).any()
 definitions=dictionary.set_index(['table','indicator']).to_dict('index');package=read(SOURCE/'package_manifest.json');rawmembers={r['path']:r for pack in package for r in pack['members'] if r['path'].startswith('raw/')}
 # Shared evidence actually read;large parquet coverage is footer metadata,not rowvalue scans.
 paths=[ROOT/'AGENTS.md',BOARD/'AGENTS.md',ROOT/'总体规划与验收标准.md',Path('/Users/LOCAL_USER/.codex/AGENTS.md'),SOURCE/'field_dictionary.csv',SOURCE/'package_manifest.json',SOURCE/'dedup_manifest.json',SOURCE/'deduplicate.py',
 B/'full_daily_v1/daily_store.py',B/'full_daily_v1/build_daily.py',B/'full_daily_v1/store/manifest.json',B/'full_daily_v1/reader_contract.json',B/'full_daily_v1/time_regression_validation.json',
 STAGE/'B_行情资格规模/manifest.json',STAGE/'B_行情资格规模/cleaning_qualification_size_contract.json',STAGE/'B_行情资格规模/delayed_size_v1/manifest.json',STAGE/'B_行情资格规模/delayed_size_v1/reader.py',STAGE/'B_行情资格规模/missing_prices_increment_v1/manifest.json',STAGE/'B_行情资格规模/missing_prices_increment_v1/reader.py',
 D/'interface_contract.json',D/'repair_v1/interface_contract.json',D/'repair_v1/financial_interface.py',D/'reader_increment_v1/reader.py',D/'reader_increment_v1/reader_contract.json',D/'reader_increment_v1/reader_input_manifest.json',D/'coverage_and_status.json',D/'field_demand.json',D/'scan_plan.json',D/'scan_receipt.json',D/'source_footers.json',
 C/'data_manifest.json',C/'validation.json',C/'build_c5.py',C/'public_review/action_adapter.py',BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1/batch_interface.json',
 BOARD/'中控/新中控接手_2026-12-01/新流程阶段标准_v2.json']
 bindings={str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns} for p in paths}
 demand={r['field'] for r in read(D/'field_demand.json')};controls={'ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated'};numeric_demand=demand-controls;assert len(numeric_demand)==54
 aux=set(read(D/'coverage_and_status.json')['auxiliary_numeric_fields']);numeric_QA=numeric_demand|aux;assert len(numeric_QA)==60
 reused_outputs=[B/'full_daily_v1/store/bucket_00.parquet',B/'full_daily_v1/store/quarantine.parquet',C/'data/action_use_dispositions.parquet',BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1/actions_native_inputs_units_v2.parquet',STAGE/'B_行情资格规模/delayed_size_v1/vendor_size_delayed_panel.parquet',STAGE/'B_行情资格规模/missing_prices_increment_v1/ordinary_price_overlay.parquet']
 footprints=[]
 for p in reused_outputs:
  f=pq.ParquetFile(p);footprints.append({'path':str(p),'bytes':p.stat().st_size,'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'schema':{c.name:str(c.type) for c in f.schema_arrow},'inspection':'footeronly'})
 put('existing_output_footers.json',footprints)
 reader_paths={'stocks':[str(B/'full_daily_v1/daily_store.py'),str(STAGE/'B_行情资格规模/missing_prices_increment_v1/reader.py')], 'daily':[str(STAGE/'B_行情资格规模/delayed_size_v1/reader.py'),str(B/'full_vendor_size_v1/reader.py')], 'fundamentals':[str(D/'reader_increment_v1/reader.py'),str(D/'repair_v1/financial_interface.py')], 'actions':[str(C/'public_review/action_adapter.py'),str(C/'build_c5.py')], 'holdings':[str(D/'repair_v1/financial_interface.py')], 'holdings_ticker':[str(D/'coverage_and_status.json')], 'tickers':[str(BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv')]}
 batch_for={'descriptions':'G1_METADATA','tickers':'G1_METADATA','metrics':'G1_METADATA','sp500':'G1_METADATA','stocks':'G2_REGISTER_EXISTING_STOCKS','actions':'G3_C_SEMANTICS','events':'G3_C_SEMANTICS','insiders':'G3_C_SEMANTICS','daily':'G4_DAILY_FUNDS','funds':'G4_DAILY_FUNDS','fundamentals':'G5_FINANCIAL','holdings':'G6_HOLDINGS','holdings_investor':'G6_HOLDINGS','holdings_ticker':'G6_HOLDINGS'}
 tables=[];fields=[];physical=set()
 for source in sorted((SOURCE/'clean').glob('*.parquet')):
  table=source.stem;f=pq.ParquetFile(source);a=read(source.with_suffix('.audit.json'));bindings[str(source.with_suffix('.audit.json'))]={'sha256':sha(source.with_suffix('.audit.json')),'bytes':source.with_suffix('.audit.json').stat().st_size,'mtime_ns':source.with_suffix('.audit.json').stat().st_mtime_ns}
  assert f.metadata.num_rows==a['rows_after'] and source.stat().st_size==a['parquet_bytes'] and f.schema_arrow.names==a['columns']
  assert all(pa.types.is_string(c.type) for c in f.schema_arrow)
  member=rawmembers['raw/'+table+'.zip'];assert member['sha256']==a['source_sha256'];raw=SOURCE/('raw/'+table+'.zip');assert raw.exists() and raw.stat().st_size==member['bytes']
  rowcount=f.metadata.num_rows;state='NO_FULL_TYPED_MATERIALIZATION';newrows=rowcount
  if table=='stocks':state='EXISTING_ALL_ROW_TYPED_SHARDS_PLUS_QUARANTINE_AND_OPTIN_OVERLAY';newrows=0
  if table=='actions':state='EXISTING_ALL_ROW_SEMANTIC_ANNOTATIONS_PARTIAL_PHYSICAL_TYPES';newrows=rowcount
  if table=='fundamentals':state='ON_DEMAND54_NUMERIC_PLUS_CONTROLS;FULL60_NUMERIC_QA;NO_FULL_TYPED_OUTPUT'
  if table=='daily':state='FILTERED_MARKETCAP_CHECKPOINT_AND_SCOREDIAGNOSTIC_OUTPUT_ONLY'
  if table=='holdings':state='UNIT_VALIDATOR_AND_PIT_HOLD;NO_FULL_TYPED_OUTPUT'
  if table=='holdings_ticker':state='SOURCEWIDE_QA_ONLY;NO_FULL_TYPED_OUTPUT'
  if table=='tickers':state='STOCKS21052_NATIVE_SUBSET_MASTER;NO_FULL74722_TYPED_CATALOG'
  table_row={'table':table,'source_archive_zip':str(raw),'source_parquet':str(source),'rows':rowcount,'fields':len(f.schema_arrow),'row_groups':f.num_row_groups,'parquet_bytes':source.stat().st_size,'mtime_ns':source.stat().st_mtime_ns,'current_schema':'ALL_STRING','current_state':state,'type_materialized_all_rows':table=='stocks','common_protocol_complete':False,'new_source_rows_to_type_or_finalize':newrows,'new_source_bytes_to_read':0 if table=='stocks' else source.stat().st_size,'reused_implementation':reader_paths.get(table,[]),'batch':batch_for[table], 'archive_audit':{'exact_duplicate_rows_removed':a['exact_duplicate_rows_removed'],'conflicting_key_groups_preserved':a['conflicting_key_groups_preserved'],'missing_key_rows':a['missing_key_rows'],'primary_keys':a['primary_keys'],'date_ranges':a['date_ranges'],'normalization':a['normalization']},'hash_evidence':'archive SHA reused fromaudit/package;new stat/footer equality only;no data hash rerun','archive_parquet_sha256_reported':a['parquet_sha256'],'source_raw_sha256_reported':a['source_sha256']}
  tables.append(table_row)
  for order,col in enumerate(f.schema_arrow):
   key=(table,col.name);physical.add(key);d=definitions[key];unit=d['unittype'];name=col.name
   desired='string';norm=name;conversion='identity';canonunit=unit
   if unit.startswith('date '):desired='date32'
   elif unit=='Y/N':desired='bool'
   elif name=='permaticker':desired='int64_exact_positive'
   elif name=='rownum' or name.endswith('holders') or name.endswith('holdings'):desired='int64_exact_nonnegative'
   elif unit!='text':desired='decimal256(76,18)_exact_or_null_with_reason'
   if table in ['stocks','funds'] and name in ['open','high','low','close','volume','closeadj','closeunadj']:desired='float64_reuse_accepted_price_kernel'
   if unit=='USD millions':norm=name+'_USD';conversion='Decimal*1000000_once';canonunit='USD'
   if unit=='unit thousands':norm=name+'_source_units';conversion='Decimal*1000_once';canonunit='vendor_security_units_not_necessarily_common_shares'
   if unit=='percent':norm=name+'_vendor_percent';canonunit='vendor_percent_scale_not_assumed_ratio';conversion='identity_no_divide100_without_scale_contract'
   if table=='actions' and name=='value':desired='string_raw_plus_nullable_decimal256_and_action_role';norm='value_raw';conversion='action_type_contract_only_no_blanket_scale';canonunit='row_specific_action_role_from_C'
   if table=='events' and name=='eventcodes':desired='string_raw_plus_list<string>_validated_dictionary';norm='eventcodes_raw'
   type_full=table=='stocks';runtime='NONE';material='NONE';typedrows=0;numericqa=False;nullstatus='NOT_FULL_FIELD_NORMALIZED';quality='ARCHIVE_KEY_PARSE_ONLY'
   if table=='stocks':runtime='ALL10_SOURCE_COLUMNS_TYPED';material='64BUCKETS+1289TYPED_QUARANTINE;1234OPTINORDINARY_OVERLAY';typedrows=rowcount;nullstatus='ACCEPTED_PRICE_PARSE_FLAGS;NEW_COMMON_NULL_REASON_PROTOCOL_NOT_INTEGRATED';quality='FIELD_ISSUE_MASK+ZERO_VOLUME+SESSION+AVAILABILITY'
   elif table=='actions':runtime='ALL_ROWS_ACTION_SEMANTICS;VALUE_NUMERIC_COMPANION';material='723993ANNOTATED_SOURCE_ROWS';quality='NATIVE_KEY_STATUS+ROLE+UNIT+MISSING_ROUTE_FLAGS';nullstatus='SOURCE_STRINGS_PRESERVED;NUMERIC_COMPANION_NULLS;NO_FULL_DATE32_COMMON_NULLS'
   elif table=='fundamentals':
    numericqa=name in numeric_QA
    runtime='APPROVED_NATIVE_READER54_NUMERIC' if name in numeric_demand else ('SCANNED_AUX_NUMERIC_ONLY' if name in aux else ('SOURCE_KEYS_AND_AR_DATE_CONTROLS' if name in {'ticker','dimension','date','reportperiod','fiscalperiod','lastupdated'} else 'NO_APPROVED_FIELD_NORMALIZER_COVERAGE'))
    material='ONLY_BOUNDED_CACHE_AND_DIAGNOSTICS;NO_WHOLE_SOURCE_TYPED';quality='FULL60NUMERIC_QA' if numericqa else ('FULL_DATE_DIMENSION_STRUCTURAL_QA' if name in {'date','reportperiod','dimension','fiscalperiod'} else 'ARCHIVE_QA_ONLY');nullstatus='FINITE_DECIMAL_ON_DEMAND_NOT_ALL_FIELD_OUTPUT' if name in numeric_demand else 'NO_FULL_CANONICAL_NULL_OUTPUT'
   elif table=='daily' and name in {'ticker','date','lastupdated','marketcap'}:runtime='CANONICAL_AND_DELAYED_MARKETCAP_SELECTION_ONLY';material='532028OLD_INTERVAL_CELLS+480540NEW_DATE_ROWS+489677DELAYED_KEYS;NOT40M';quality='PURPOSE_SPECIFIC_SIZE_QA';nullstatus='SELECTED_ME_PURPOSE_NULL_REASONS_ONLY'
   elif table=='holdings':runtime='APPROVED_NORMALIZE_HOLDINGS_UNIT_METHOD_NO_PUBLIC_TIME';quality='EXISTING_STRICT_ARCHIVE_AUDIT_ONLY'
   elif table=='holdings_ticker':runtime='FULL_SOURCE_STATS_ONLY_NO_NORMALIZEDOUTPUT';quality='EXISTING_D_SOURCEWIDE_QA'
   elif table=='tickers':runtime='21052STOCKS_NATIVE_MASTER_SUBSET';material='SOURCE_STRINGS_IN_STOCKS_MASTER_CSV';quality='STOCKS_ID_MAPPING_SCOPE_ONLY'
   time_role='NON_TEMPORAL_FIELD'
   if name in {'date','transactiondate','calendardate','reportperiod','lastupdated','firstadded','firstpricedate','lastpricedate','firstquarter','lastquarter','dateexercisable','expirationdate'}:time_role={'lastupdated':'SNAPSHOT_REVISION_DATE_NOT_PUBLIC_AT','firstpricedate':'FIRST_SOURCE_OBSERVATION_NOT_IPO','reportperiod':'FISCAL_PERIOD_END_NOT_PUBLIC_AT','calendardate':'STANDARD_CALENDAR_PERIOD_NOT_PUBLIC_AT','transactiondate':'TRANSACTION_EVENT_DATE_NOT_FILING_DATE'}.get(name,'TABLE_SPECIFIC_DATE_ONLY_NOT_AUTOMATIC_AVAILABILITY')
   fields.append({'table':table,'source_field':name,'source_column_index':order,'source_file':str(source),'source_rows':rowcount,'current_physical_type':str(col.type),'official_unit':unit,'official_description':d['description'],'source_primary_key':d['isprimarykey']=='Y','normalized_field':norm,'proposed_type':desired,'proposed_canonical_unit':canonunit,'unit_conversion':conversion,'retain_source':'immutable archive string bysource_file_id+rowordinal;rawref resolvesverbatim;action/eventvariant alsoinline','null_protocol':'EMPTY_ONLY_FOR_TEXT_KEEP_LITERAL_NA;STRICT_NUMERIC_DATE_BOOL_WITH_REASON','time_role':time_role,'actual_available_at':'NULL_IF_SOURCE_HAS_NO_VERIFIED_PUBLIC_TIMESTAMP','assumed_available_at':'EXPLICIT_MODEL_COLUMN_ONLY;legacyB/DnextcloseNOTactual','existing_type_full_all_rows':type_full,'existing_type_materialized_rows':typedrows,'existing_runtime_processing':runtime,'existing_materialized_scope':material,'existing_null_handling':nullstatus,'existing_numeric_full_source_QA':numericqa,'existing_date_full_parse':'YES_TYPED' if table=='stocks' and desired=='date32' else 'ON_DEMAND_OR_ARCHIVE_RANGE_ONLY','existing_units':'ACCEPTED_PRICE_UNITS' if table=='stocks' else ('APPROVED_ACTION_ROLE_PARTIAL' if table=='actions' else ('D_NATIVE_FIELD_CARD' if table=='fundamentals' and name in numeric_demand else 'DICTIONARY_ONLY_OR_PURPOSE_SUBSET')),'existing_stable_key':'STOCKS_NATIVE_EXACT_WITH_LOCAL_ISOLATION' if table=='stocks' else ('ACTION_NATIVE_NULLS_RETAINED' if table=='actions' else ('ON_DEMAND_NATIVE_EXACT' if table=='fundamentals' and name in demand else 'SOURCE_PRODUCT_KEY_ONLY')),'existing_duplicate_detection':'SOURCE_ARCHIVE_KEY_CHECK_PASS_REUSED;NO_NEW_DEDUP','existing_quality_flags':quality,'existing_reader_paths':reader_paths.get(table,[]),'uniform_qc_protocol_complete':False,'general_typed_output_complete':table=='stocks','remaining_rows_to_normalize_or_finalize':newrows,'remaining_batch':batch_for[table],'remaining_gap':'REGISTER_EXISTING_ANDADD_METADATA_VIEW;NO_PRICE_RESCAN' if table=='stocks' else 'ALL_ROW_COMMON_TYPES_NULL_DATE_UNIT_ROWREF_AND_QC_NOT_MATERIALIZED'})
 assert len(tables)==14 and len(fields)==303 and len(physical)==303
 pd.DataFrame(fields).to_csv(OUT/'field_coverage_303.csv',index=False);put('field_coverage_303.json',fields);pd.DataFrame([{k:v for k,v in r.items() if not isinstance(v,(dict,list))} for r in tables]).to_csv(OUT/'table_coverage_14.csv',index=False);put('table_coverage_14.json',tables)
 extra=dictionary.loc[[ (r.table,r.indicator) not in physical for r in dictionary.itertuples()]].copy();assert len(extra)==123;extra.to_csv(OUT/'dictionary_support_123.csv',index=False)
 batch=[]
 for ident in ['G1_METADATA','G2_REGISTER_EXISTING_STOCKS','G3_C_SEMANTICS','G4_DAILY_FUNDS','G5_FINANCIAL','G6_HOLDINGS']:
  group=[r for r in tables if r['batch']==ident];batch.append({'batch':ident,'tables':[r['table'] for r in group],'source_rows':sum(r['rows'] for r in group),'fields':sum(r['fields'] for r in group),'new_source_rows':sum(r['new_source_rows_to_type_or_finalize'] for r in group),'source_bytes_upper_bound':sum(r['new_source_bytes_to_read'] for r in group),'row_groups_to_read_once':0 if ident=='G2_REGISTER_EXISTING_STOCKS' else sum(r['row_groups'] for r in group),'status':'PROPOSED_NOT_STARTED'})
 put('implementation_batch_volumes.json',batch)
 summary={'status':'INVENTORY_COMPLETE_IMPLEMENTATION_NOT_STARTED','tables':14,'physical_fields':303,'dictionary_rows':426,'support_definitions_notphysical':123,'source_rows':sum(r['rows'] for r in tables),'source_parquet_bytes':sum(r['parquet_bytes'] for r in tables),'archive_schema_allstring_fields':303,'existing_full_price_typed_original_fields':10,'existing_full_price_typed_rows_including_quarantine':45635360,'remaining_full_typed_source_tables':13,'remaining_source_rows_to_type_or_finalize':sum(r['new_source_rows_to_type_or_finalize'] for r in tables),'remaining_source_bytes_once_upper_bound':sum(r['new_source_bytes_to_read'] for r in tables),'remaining_original_fields_without_all_row_physical_type_output':293,'uniform_protocol_complete_tables':0,'D_supported_on_demand_numeric_fields':54,'D_full_QA_numeric_fields':60,'D_total_numeric_source_fields':sum(r['table']=='fundamentals' and r['official_unit']!='text' and not r['official_unit'].startswith('date ') for r in fields),'raw_scan_this_task':0,'GB_hashes_this_task':0,'disk_free_bytes_metadata_only':shutil.disk_usage(OUT).free,'not_a_global_cleaning_completion':True}
 put('inventory_summary.json',summary);put('input_bindings.json',{'small_files':bindings,'large_sources':'table_coverage_14.json stat/footer andinheritedSHA only','no_new_big_hash':True})
 assert all(sha(p)==v['sha256'] and Path(p).stat().st_mtime_ns==v['mtime_ns'] for p,v in bindings.items())
 put('inventory_checks.json',{'status':'PASS_METADATA_AND_EVIDENCE_INVENTORY','14table_footer_rows_bytes_schema_vs_archiveaudit':True,'14rawzip_bytes_andauditSHA_vs_package_record':True,'303physicalfield_unique_complete_dictionary_matches':True,'123supportdefinitions_explicitly_preserved':True,'all14archive_duplicate0_conflict0_missingkey0_reused':all(r['archive_audit']['exact_duplicate_rows_removed']==0 and r['archive_audit']['conflicting_key_groups_preserved']==0 and r['archive_audit']['missing_key_rows']==0 for r in tables),'evidence_files_unchanged':True,'no_data_values_recomputed':True,'new_scans':0})
 print(json.dumps(summary,ensure_ascii=False))
if __name__=='__main__':main()
