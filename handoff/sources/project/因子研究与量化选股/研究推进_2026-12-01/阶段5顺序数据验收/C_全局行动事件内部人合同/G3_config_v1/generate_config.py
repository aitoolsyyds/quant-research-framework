"""Generate three domain configs from A's schema_config; never read source bodies."""
import hashlib,importlib.util,json,re
from pathlib import Path
import pyarrow.parquet as pq
D=Path(__file__).resolve().parent;C=D.parent;STAGE=C.parent;A=STAGE/'全局公共清洗实现_v1';TABLES=('actions','events','insiders')
def read(p):return json.loads(p.read_text())
def ref(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def load(name,path):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def build_configuration():
 shared=load('G3_A_schema_config',A/'schema_config.py').configuration()
 contracts={(v['table'],v['source_field']):v for v in read(C/'field_contracts.json')['fields'] if v['physical_present']}
 tables=read(C/'table_contracts.json')['tables'];books=read(C/'metadata_codebooks.json');specs={};footers=[]
 for table in TABLES:
  spec=shared[table];src=Path(spec['source_path']);st=src.stat()
  with pq.ParquetFile(src) as footer:
   names=footer.schema_arrow.names
   assert names==tables[table]['physical_columns'] and footer.metadata.num_rows==spec['source_rows']
   assert (st.st_size,st.st_mtime_ns)==(spec['source_bytes'],spec['source_mtime_ns'])
   assert all(str(f.type)=='string' for f in footer.schema_arrow)
   footers.append({'table':table,'path':str(src),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'fields':names,'rows':footer.metadata.num_rows,'row_groups':footer.num_row_groups,'source_file_id_inherited':spec['source_file_id'],'body_read':False})
  fs=[];base={f['name']:f for f in spec['fields']}
  for name in names:
   c=contracts[table,name];f=base[name].copy();logical=c['logical_type_contract'];kind='text'
   if 'decimal' in logical or name=='rownum':kind='decimal'
   elif 'date32' in logical:kind='date'
   elif logical=='nullable_boolean':kind='bool'
   f.update(kind=kind,normalization_status='G3_CONFIG_ONLY_NOT_MATERIALIZED',decimal_precision=76,decimal_scale=0 if name=='rownum' else 18,source_unit=c['source_unit'],normalized_unit=c['source_unit'],scale_power10=0,conversion_confirmed=True,currency_basis='NOT_MONETARY_NO_CURRENCY_ASSUMED',not_applicable=False,allowed_codes=None,metadata_contract=c,logical_output_type='decimal256(76,0)' if name=='rownum' else 'decimal256(76,18)' if kind=='decimal' else 'date32' if kind=='date' else 'bool' if kind=='bool' else 'string',source_physical_type='string',normalized_field_alias=c['normalized_field_proposal'],required_source_key=name in spec['candidate_keys'],raw_locator='source_file_id + parquet_physical_ordinal;source_row_group/source_row_offset;CSV ordinal NULL',missing_rules={'source_null':'SOURCE_NULL/normalized NULL;row retained','empty_string':'EMPTY_STRING/normalized NULL;raw remains resolvable','NA':'literal valid text/code where applicable;not a generic null token','N/A':'no global NA conversion;numeric/date invalid preserved via raw+status;role-specific missing requires evidence','whitespace':'not trimmed;source text preserved;numeric/date invalid flagged'},unit_interpretation_status='NON_NUMERIC' if kind!='decimal' else 'SOURCE_REPORTED_UNITS_ONLY',semantic_constraints=[],semantic_notes=c['semantic_notes'])
   if c['source_unit'] in ('USD/share','USD'):
    f['currency_basis']='USD_PER_FIELD_DICTIONARY_REPORTED_INSTRUMENT_NOT_SPLIT_ADJUSTED_STOCK'
   if name in ('sharesownedbeforetransaction','transactionshares','sharesownedfollowingtransaction'):
    f.update(normalized_unit='reported security units',unit_interpretation_status='INSTRUMENT_DEPENDENT_NOT_UNIVERSAL_COMMON_SHARES')
   if table=='actions' and name=='action':f['allowed_codes']=[r['indicator'] for r in books['actiontypes']]
   if table=='actions' and name=='value':
    f.update(currency_basis='ACTION_ROLE_DEPENDENT_NOT_GLOBAL_USD',normalized_unit='source reported action-dependent numeric',unit_interpretation_status='REQUIRES_EXACT_ACTION_ROLE_UNIT',conversion_confirmed=False,action_unit_selector={'selector_field':'action','codebook':[{k:r[k] for k in ['indicator','unittype','description']} for r in books['actiontypes']],'unknown_action':'retain reported decimal;no inferred cash/ratio/zero-right','runtime_selection':'not performed by kernel.convert;reuse accepted action domain contract downstream'},semantic_constraints=['no generic x1e6','no prefix/action-role conflation','acquisitionof/mergerfrom market capitalization is not cash per share','spinoff/separation adjacent rights retained','unknown value never defaults to zero or no rights'])
   if table=='insiders' and name=='securityadcode':f['allowed_codes']=['D','DA','DD','N','NA','ND']
   if table=='insiders' and name=='directorindirect':f['allowed_codes']=['D','I']
   if table=='insiders' and name=='transactioncode':f['allowed_codes']=['P','S','V','A','D','F','I','M','C','E','H','O','X','G','L','W','Z','J','K','U']
   if table=='insiders' and name=='transactionvalue':
    f.update(currency_basis='UNIT_CONFLICT_USD_MILLIONS_FIELD_DICTIONARY_VS_USD_OVERVIEW',normalized_unit='SOURCE_REPORTED_NUMBER_UNIT_CONFLICT',unit_interpretation_status='UNIT_CONFLICT_NOT_CANONICAL_USD',conversion_confirmed=False,semantic_constraints=['no USD amount output','no x1e6 until conflict resolved','valid lexical Decimal does not settle units'],unit_evidence_conflict={'field_dictionary':'USD millions to1decimal','official_overview':'USD','resolution':'preserve source numeric and raw;do not rescale'})
   if table=='events' and name=='eventcodes':
    f.update(allowed_codes=[r['indicator'] for r in books['eventcodes']],code_semantics='single exact known token can be recognized;any other full text preserved with UNKNOWN_CODE_PRESERVED including unprofiled multi-code grammar',semantic_constraints=['no guessed delimiter/int conversion','unknown or compound text has unresolved code semantics','structured filing event metadata,not news/sentiment alpha','not actual published_at'])
   if table=='insiders' and name in ('officertitle','securitytitle'):
    f.update(derived_list_contract={'delimiter':';','codes':re.findall(r'\[([A-Za-z0-9]+)\]',c['source_description']),'status':'DOCUMENTED_BUT_NOT_SPLIT_BY_KERNEL','raw_text_is_canonical_output':True},semantic_constraints=['do not use kernel id_list space-split for semicolon codes','unknown list elements preserved as text;semantic list materialization not implemented'])
   if table=='insiders' and name=='formtype':f['semantic_constraints']=['preserve RESTATED prefix as raw text','restated revision timing unavailable;no historical vintage certification','do not infer acceptance time from filing date']
   if table=='insiders' and name=='rownum':
    f.update(unit_interpretation_status='LOCAL_FILING_OWNER_ROW_IDENTIFIER_NOT_NATIVE_ID',semantic_constraints=['nonnegative integer required for semantic row identity','negative exact decimal retained and QC observed_numeric_negative;must be flagged by consumer','fractional input PRECISION_LOSS;raw remains resolvable','raw and normalized candidate-key collision checks separate'],candidate_key_use='raw key retained;normalized key usable only after nonnegative and collision QA',kernel_domain_gap='kernel.convert enforces exact integral scale0,not nonnegative row constraint')
   fs.append(f)
  spec.update(fields=fs,version='C-G3-actions-events-insiders-config-v1',authorized=False,configuration_ready=True,production_authorization='NOT_GRANTED_BY_THIS_CONFIG',normalization_status='CONFIG_READY_NOT_FULL_TABLE_PROFILE_OR_MATERIALIZATION',entity_kind='structured_corporate_action' if table=='actions' else 'issuer_structured_filing_event' if table=='events' else 'issuer_owner_reported_instrument_transaction',native_entity_rule={'native_security_id':None,'candidate_native_security_id':None,'native_key_state':'UNRESOLVED_NO_PHYSICAL_NATIVE_ID','issuer_id':None,'investor_id':None,'owner_id':None,'ticker_role':'source-security reference;actions target/receiver depends exact action;events issuer;insiders issuer reference not necessarily transacted instrument','no_name_only_join':True,'no_stock_only_universal_mapping':True,'native_kernel_support':'clean_batch currently leaves these tables OUT_OF_SCOPE;consumer must not relabel that as known native identity'},published_at=None,available_at=None,assumed_available_at=None,availability_model_id=None,time_contract=read(C/'time_and_identity_contract.json')['time'][table+'_time_contract'],proposed_time_model_status='NOT_FROZEN_NOT_MATERIALIZED;actual and assumed columns stay separate',unit_version='C-G3-source-reported-no-global-rescale-v1',purpose='typed source structured facts only;not executable rights,canonical transactionUSD,historicalvintage signals,newsalpha or returns',source_product_key_policy='retain original candidate-key lexemes and full source ordinal;no dedup or normalized-key substitution',raw_preservation_contract='A immutable source binding + physical locator;original lexeme resolvable even typed NULL/status;no CSV ordinal claim',candidate_keys=tables[table]['candidate_source_key'],unsupported_kernel_semantics=['exact action role/unit routing','list-token semantic validation','event multi-code grammar','rownum nonnegative row flag','native/issuer/owner identity resolution','actual/assumed availability derivation'])
  specs[table]=spec
 return specs,footers

def configuration():
 return build_configuration()[0]

if __name__=='__main__':
 specs,footers=build_configuration();fields=[dict(table=t,**f) for t in TABLES for f in specs[t]['fields']]
 assert len(fields)==33 and all(f['name']!='issuername' for f in fields)
 (D/'table_specs.json').write_text(json.dumps(specs,ensure_ascii=False,indent=2)+'\n');(D/'field_configs.json').write_text(json.dumps(fields,ensure_ascii=False,indent=2)+'\n');(D/'footer_binding.json').write_text(json.dumps(footers,ensure_ascii=False,indent=2)+'\n')
 bindings={str(p):ref(p) for p in [A/'schema_config.py',A/'kernel.py',C/'field_contracts.json',C/'table_contracts.json',C/'metadata_codebooks.json',C/'time_and_identity_contract.json',C/'input_bindings.json']}
 (D/'input_bindings.json').write_text(json.dumps({'metadata_and_code':bindings,'official_dictionary_and_cached_docs':'inherited parent input_bindings.json;no external fetch','large_input_hashes':'inherited A/audit source_file_id;footer/stat only;no rehash or row reads'},ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({'status':'CONFIG_GENERATED_NOT_PRODUCTION','tables':list(specs),'physical_fields':len(fields),'source_body_reads':0}))
