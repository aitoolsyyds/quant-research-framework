"""G4 configuration-only handoff,usingtheexistingA schema/kernel;no rawbodyreads."""
import copy,hashlib,importlib.util,json,sys
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent;STAGE=OUT.parents[1];SHARED=STAGE/'全局公共清洗实现_v1';ROOT=STAGE.parents[2];SOURCE=ROOT/'因子研究与量化选股/研究数据/Sharadar全历史_2026-12-01'
# Stageis.../研究推进.../阶段5...,itsgrandparentisboard,projectrootisparents[2].
TABLES=('daily','funds')
def load(name,path):
 s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(name,value):(OUT/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')

PRICE_BASES={
 'open':('USD/fund_share_split_stockdividend_adjusted','SPLIT_AND_STOCK_DIVIDEND_ADJUSTED_NOT_CASH_OR_SPINOFF'),
 'high':('USD/fund_share_split_stockdividend_adjusted','SPLIT_AND_STOCK_DIVIDEND_ADJUSTED_NOT_CASH_OR_SPINOFF'),
 'low':('USD/fund_share_split_stockdividend_adjusted','SPLIT_AND_STOCK_DIVIDEND_ADJUSTED_NOT_CASH_OR_SPINOFF'),
 'close':('USD/fund_share_split_stockdividend_adjusted','SPLIT_AND_STOCK_DIVIDEND_ADJUSTED_NOT_CASH_OR_SPINOFF'),
 'volume':('fund_trading_units_split_stockdividend_adjusted','SPLIT_AND_STOCK_DIVIDEND_ADJUSTED_VOLUME_NOT_CASH_OR_SPINOFF'),
 'closeadj':('USD/fund_share_split_stockdividend_cashdividend_spinoff_adjusted','SPLITS_STOCKDIVIDENDS_CASHDIVIDENDS_SPINOFFS_ADJUSTED'),
 'closeunadj':('USD/event_date_nominal_fund_share','UNADJUSTED_NOMINAL')}

def configuration():
 """ReturnonlytwoTableSpecs;authorized=False isintentional,no production dispatch."""
 base=load('approved_shared_G4_schema',SHARED/'schema_config.py').configuration()
 dictionary=pd.read_csv(SOURCE/'field_dictionary.csv',keep_default_na=False).set_index(['table','indicator'])
 result={}
 for table in TABLES:
  spec=copy.deepcopy(base[table]);footer=pq.ParquetFile(spec['source_path']);names=footer.schema_arrow.names
  if names!=[f['name']for f in spec['fields']]:raise ValueError('sharedfieldorder differssourcefooter')
  for index,field in enumerate(spec['fields']):
   name=field['name'];official=dictionary.loc[(table,name)];kind='text'if name=='ticker'else'date'if name in ('date','lastupdated')else'decimal'
   field.update(kind=kind,source_field_index=index,normalized_field=name,normalized_physical_type='decimal256(76,18)'if kind=='decimal'else'date32'if kind=='date'else'utf8',source_parquet_type=str(footer.schema_arrow.field(name).type),source_unit=official.unittype,normalized_unit=official.unittype,scale_power10=0,conversion_confirmed=True,currency_basis='not_monetary',decimal_precision=76,decimal_scale=18,normalization_status='G4_CONFIG_FIXTURE_VALIDATED_PENDING_CONTROLLER_ADOPTION',domain_contract_ref=str(OUT/'field_contracts.json')+'#'+table+'.'+name,metadata_contract=None,not_applicable=False,allowed_codes=None,unit_evidence={'dictionary':str(SOURCE/'field_dictionary.csv'),'table':table,'indicator':name,'title':official.title,'description':official.description,'unittype':official.unittype},null_policy={'SOURCE_NULL':1,'EMPTY_STRING':2,'nonempty_NA_numeric':'INVALID_NUMERIC,neverzero','literal_NA_ticker':'preserveexacttext','no_global_whitespace_case_or_unicode_fold':True},raw_ref={'source_file_id':spec['source_file_id'],'namespace':'frozen_input_Parquet_physical_ordinal_notCSV','source_field':name,'csv_logical_ordinal':None},adjustment_basis='NOT_A_PRICE_FIELD',unit_conversion_reason='identity_preserves_source_unit',purpose_rules={'storage_preserves_zero_negative_andinvalidraw_reference':True,'rules_declarative_not_enforced_by_convert':True})
   if table=='daily'and name in ('ev','marketcap'):
    assert official.unittype=='USD millions'
    field.update(normalized_unit='USD',scale_power10=6,currency_basis='USD_explicit_source_dictionary_not_ticker_currency_inference',unit_conversion_reason='officialdailyfieldunitUSDmillions;exactpower10conversiononce',economic_scope='VENDOR_REPORTED_SNAPSHOT_NOT_CERTIFIED_CLASS_OR_COMPANY_ME'if name=='marketcap'else'VENDOR_REPORTED_ENTERPRISE_VALUE_SNAPSHOT',purpose_rules={'storage_preserves_signed_finite_values':True,'strict_historical_vintage_verified':False,'marketcap_positive_for_size_use':name=='marketcap','negative_ev_not_globally_invalid':name=='ev','no_filing_release_inferred_from_price_date':True,'rules_declarative_not_enforced_by_convert':True})
   elif table=='daily'and kind=='decimal':
    assert official.unittype=='ratio';field.update(normalized_unit='ratio',currency_basis='dimensionless_not_USD',economic_scope='VENDOR_PROVIDED_VALUATION_RATIO_NOT_RECOMPUTED',purpose_rules={'negative_ratios_retained':True,'zero_not_imputed_by_cleaner':True,'denominator_and_vintage_not_certified':True,'rules_declarative_not_enforced_by_convert':True})
   if table=='funds'and name in PRICE_BASES:
    unit,basis=PRICE_BASES[name];field.update(normalized_unit=official.unittype if name=='volume'else unit,unit_semantic_status='SOURCE_NUMERIC_VOLUME_BASIS_ONLY_NO_SHARECOUNT_SCALE_INFERENCE'if name=='volume'else'SOURCE_DOCUMENTED_PRICE_BASIS',adjustment_basis=basis,currency_basis='USD_explicit_USD_per_share_dictionary'if name!='volume'else'not_monetary_volume_units',unit_conversion_reason='sourceadjustmentbasisretained;noadditionaladjustmentorintegerrounding',purpose_rules={'no_second_split_dividend_or_spinoff_adjustment':True,'ordinary_stock_pool_allowed':False,'zero_volume_observation_retained':name=='volume','volume_may_be_fractional_after_adjustment':name=='volume','positive_required_for_price_use':name!='volume','nonnegative_required_for_volume_use':name=='volume','storage_not_execution_or_total_return_certification':True,'rules_declarative_not_enforced_by_convert':True})
   if name in ('date','lastupdated'):
    field.update(time_role='PRICE_OBSERVATION_DATE_NOT_PUBLICATION'if name=='date'else'SOURCE_REVISION_SYNC_DATE_NOT_PUBLICATION_OR_HISTORICAL_RELEASE',actual_published_at=None,actual_available_at=None,assumed_available_at=None,availability_model_id=None)
  spec.update(version='G4-config-v1',authorized=False,configuration_status='CONFIG_ONLY_NO_BUILD_AUTHORIZATION',fields=spec['fields'],unit_version='G4-dictionary-exactscale-basis-v1',entity_kind='security',security_subtype='fund'if table=='funds'else'stock_valuation_observation',candidate_keys=['ticker','date'],published_at=None,available_at=None,assumed_available_at=None,availability_model_id=None,csv_logical_ordinal=None,purpose='typedsourcefundOHLCVonly;notordinaryequity/returns/execution'if table=='funds'else'vendorsnapshotvaluationfactsandratios;notOHLCV/exactME/strictPIT',native_rule={'lookup_metadata_table_context':'funds'if table=='funds'else'stocks','source_join':'exactunalteredticker','native_key':'exactpositiveASCIIint64permaticker;notcompanyCIK','unmatched_or_ambiguous':'retainrow/nativeNULL,neverguessaliases/shareclasses','alias_expansion':'noneunlessseparatelyboundapprovedtable-scopedresolution','runtime_support':'currentclean_batchdoesnotimplementdaily/fundsnativebranch;requiresAadoptionorneutralNULL/OUT_OF_SCOPE'},entity_rule={'ordinary_stock_pool_allowed':False if table=='funds'else'ONLY_SEPARATE_HISTORICAL_ELIGIBILITY_CONTRACT_NOT_THIS_DATASET','no_current_exchange_or_survival_filter':True},clock_rule={'date_and_lastupdated':'date32only;neverautoconverttopublictimestamp','published_at':None,'available_at':None,'assumed_available_at':None,'availability_model_id':None,'model_use':'separateexplicitmodelcontractonly;notdefaultnextsession'},duplicate_policy={'candidate_keys':['ticker','date'],'surrogate':'snapshot/table/fileid/parquetphysicalordinal','preserve_all_source_rows':True,'candidate_key_conflicts':'flagall;nocommonDISTINCT,latestgoodfallbackorcollapse'},legacy_consumer_rule={'raw_source_strings_retrievable_byphysicalref':True,'do_not_redirect_old_daily_million_consumers_to_normalized_USD_column':True,'no_double_million_conversion':True,'funds_not_stock_action_rights_inheritance':True})
  result[table]=spec
 return result

def main():
 specs=configuration();paths=[SHARED/'schema_config.py',SHARED/'kernel.py',SOURCE/'field_dictionary.csv',OUT.parent/'field_coverage_303.json',OUT.parent/'table_coverage_14.json']
 fields=[];footers={}
 for table,spec in specs.items():
  p=Path(spec['source_path']);f=pq.ParquetFile(p);assert p.stat().st_size==spec['source_bytes']and p.stat().st_mtime_ns==spec['source_mtime_ns'];assert f.metadata.num_rows==spec['source_rows'];assert len(spec['fields'])==10
  fields.extend([{'table':table,**field}for field in spec['fields']]);footers[table]={'path':str(p),'rows':f.metadata.num_rows,'row_groups':f.num_row_groups,'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns,'fields':f.schema_arrow.names,'source_reported_SHA256':spec['source_file_id'],'body_read':False}
  paths.append(SOURCE/'clean'/f'{table}.audit.json')
 put('table_config.json',specs);put('field_contracts.json',fields);pd.DataFrame(fields).to_csv(OUT/'20字段配置.csv',index=False);put('source_footers.json',footers)
 put('input_bindings.json',{'files':{str(p):{'sha256':sha(p),'bytes':p.stat().st_size,'mtime_ns':p.stat().st_mtime_ns}for p in paths},'source_data_bindings':'source_footers.json stat/footer+priorreportedhash,notnewbodyhash','original_data_RG_reads':0})
 put('task_scope.json',{'version':'G4-config-v1','scope':'daily/fundsonly20fields;configurationgenerator+artificialkerneltests','production_kernel_owner':'A;BdoesnotwriteAorcatalog','stage':5,'authorized_full_build':False,'original_RG_reads':0,'other_tables':'stocksreuseandmetricsG1notconfiguredagain'})
 print({'status':'GENERATED_PENDING_FIXTURE_TESTS','tables':list(specs),'fields':len(fields),'source_RG_reads':0})
if __name__=='__main__':main()
