"""Holdings-only schema overlay. Metadata/footer reads only; public kernel is unchanged."""
import copy
import csv
import hashlib
import json
import sys
from pathlib import Path
import pyarrow.parquet as pq
sys.dont_write_bytecode = True
P = Path(__file__).resolve().parent
DOMAIN = P.parent
STAGE = DOMAIN.parent
BOARD = STAGE.parents[1]
COMMON = STAGE/'全局公共清洗实现_v1'
DATA = BOARD/'研究数据/Sharadar全历史_2026-12-01'
TABLES = {'holdings':6,'holdings_ticker':29,'holdings_investor':29}
VERSION = 'D.holdings-config.1'
CODES = ['SHR','FND','CLL','PUT','WNT','DBT','PRF','UND']

def binding(path):
    path = Path(path)
    return {'path':str(path.resolve()),'bytes':path.stat().st_size,'sha256':hashlib.sha256(path.read_bytes()).hexdigest()}

def load_json(path):
    return json.loads(Path(path).read_text())

def configuration():
    # Reuse A's exact schema shape/source binding, not a parallel configuration engine.
    sys.path.insert(0,str(COMMON))
    import schema_config
    base = schema_config.configuration()
    domain = {(f['table'],f['field']):f for f in load_json(DOMAIN/'field_contracts_176.json')['fields'] if f['table'] in TABLES}
    dictionary_path = BOARD/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv'
    with dictionary_path.open(encoding='utf-8-sig') as f:
        dictionary = {(r['table'],r['field']):r for r in csv.DictReader(f)}
    specs, footers = {}, {}
    for table, count in TABLES.items():
        spec = copy.deepcopy(base[table])
        path = Path(spec['source_path'])
        pf = pq.ParquetFile(path)
        names = pf.schema_arrow.names
        assert len(names)==count and names==[f['name'] for f in spec['fields']]
        assert all(str(f.type)=='string' for f in pf.schema_arrow)
        assert set(names)=={n for t,n in domain if t==table}
        assert pf.metadata.num_rows==spec['source_rows'] and pf.num_row_groups==spec['source_row_groups']
        assert path.stat().st_size==spec['source_bytes'] and path.stat().st_mtime_ns==spec['source_mtime_ns']
        footers[table] = {'path':str(path),'rows':pf.metadata.num_rows,'row_groups':pf.num_row_groups,'bytes':path.stat().st_size,'mtime_ns':path.stat().st_mtime_ns,'fields':[{'name':f.name,'arrow_type':str(f.type)}for f in pf.schema_arrow],'existing_source_sha256_not_rehashed':spec['source_file_id'],'body_reads':0}
        for field in spec['fields']:
            name = field['name']
            d = domain[table,name]
            official = dictionary[table,name]
            assert d['source_unit']==official['unit']==field['source_unit']
            numeric = d['normalized_type'] in ('exact_decimal_string_nullable','int64_nullable')
            kind = 'decimal' if numeric else 'date' if d['normalized_type']=='date32_nullable' else 'text'
            power = {'1':0,'1000':3,'1000000':6,'0.01':-2}.get(d['unit_scale_literal'])
            if power is None:
                raise ValueError('Unproved scale: '+table+'.'+name)
            field.update({
                'kind':kind,'decimal_precision':76,'decimal_scale':18,
                'proposed_type_contract':'decimal256(76,18)_exact_or_null_with_reason' if numeric else 'date32_nullable' if kind=='date' else 'string',
                'normalized_unit':d['canonical_unit'],'scale_power10':power,
                'conversion_confirmed':True,'currency_basis':d['currency_basis'] or 'NOT_MONETARY_NOT_ASSUMED_USD',
                'unit_role':d['semantic_role'],'not_applicable':False,
                'allowed_codes':CODES if name=='securitytype' else None,
                'metadata_contract':d,'normalization_status':'PROPOSED_HOLDINGS_CONFIG_NOT_PRODUCTION_AUTHORIZED',
                'storage_type':'decimal256(76,18)' if numeric else 'date32' if kind=='date' else 'string',
                'null_policy':{'source_null':'NULL+SOURCE_NULL','empty_string':'NULL+EMPTY_STRING','literal_NA':'PRESERVE_TEXT; INVALID_NUMERIC_OR_DATE_IN_NON_TEXT','invalid_nonfinite_overprecision':'NULL+kernel_reason;retain_source_reference','zero':'PRESERVE_ZERO_NEVER_FILL','negative':'PRESERVE_PARSED_NEGATIVE;SEMANTIC_USE_REQUIRES_NONNEGATIVE_CHECK'},
                'unit_evidence':d['official_definition_reference'],
                'domain_constraints':d['validation_or_usage_constraints'],
                'domain_validation_status':'DECLARED_NOT_ENFORCED_BY_KERNEL_CONVERT',
                'semantic_count_int64_target':d['normalized_type']=='int64_nullable',
                'semantic_count_constraint':'INTEGER_AND_NONNEGATIVE_AND_LE_INT64_MAX_REQUIRED_FOR_COUNT_USE' if d['normalized_type']=='int64_nullable' else None,
                'precision_contract':d['precision_contract'],
                'security_type_family':d['security_type_family'],
                'semantic_qualifiers':d['semantic_qualifiers']})
        spec.update({
            'version':VERSION,'base_schema_version':schema_config.VERSION,'authorized':False,
            'configuration_status':'EXECUTABLE_CONFIG_ONLY_PENDING_CONTROLLER_AND_A_ADOPTION',
            'entity_kind':'investor_portfolio_summary' if table=='holdings_investor' else 'security_type_position' if table=='holdings' else 'underlying_ticker_security_type_summary',
            'native_entity_rules':{
                'native_security_id':None,'candidate_native_security_id':None,'investorid_role':'STICKY_INVESTOR_IDENTIFIER_STRING_NOT_SECURITY_ID',
                'ticker_role':'UNDERLYING_OR_SECURITY_LABEL_NOT_UNIQUE_DERIVATIVE_CONTRACT',
                'cusip_rule':'NOT_PRESENT_IN_THESE64_FIELDS;NOT_PERMANENT_UNIQUE_SECURITY_BRIDGE',
                'securitytype_rule':'PRESERVE_EXACT_SOURCE_CODE;UNKNOWN_ISOLATE_PURPOSE_NOT_DELETE_FACTS',
                'native_key_state':'UNRESOLVED_SECURITY_ID_NOT_FABRICATED',
                'kernel_clean_batch_support':'CURRENT_KERNEL_HAS_NO_HOLDINGS_ENTITY_BRANCH;A_MUST_ADOPT_THESE_RULES_BEFORE_PRODUCTION'} ,
            'published_at':None,'available_at':None,'assumed_available_at':None,'availability_model_id':None,
            'time_contract':{'date':'REPORTING_QUARTER_END_NOT_PUBLICATION','datemrs':'NOT_PRESENT;EVEN_IF_FUTURE_METADATA_HAS_IT_NOT_ASSUMED_ACTUAL_RELEASE','published_at':None,'assumed_available_at':None,'lag45_rule':'13F_REPORTING_DELAY_IS_NOT_A_PUBLICATION_RECEIPT;DO_NOT_SET_DATE_PLUS45','revision':'PUBLICATION_AMENDMENT_ID_AND_AS_PUBLISHED_VINTAGE_UNKNOWN;FIXED_SNAPSHOT_FACTS_ONLY'},
            'unit_version':'D.holdings-unit-source-million-thousand-percent.1',
            'purpose':'STORE_NATIVE_REPORTED_FACTS_ONLY;NO_NEW_FACTOR_OR_RETURN',
            'purpose_eligibility':{'storage':'KEEP_ALL_FACTS_WITH_QC_AND_SOURCE_LOCATOR','historical_signal':'WAIT_PUBLICATION_AND_REVISION_EVIDENCE','holdings_source_uses_count':3,'prior_three_use_hold':'RETAINED;NOT_RELEASED_BY_SCHEMA_CONFIG'},
            'source_locator_contract':{'raw_token':'ORIGINAL_PARQUET_SOURCE_REFERENCE_REQUIRED;DO_NOT_OVERWRITE','identity':['source_snapshot_id','source_file_id','parquet_physical_ordinal','field_name'],'ordinal':'ONLY_REAL_READER_OBSERVED_ZERO_BASED_PARQUET_ORDINAL','source_row_group':'ONLY_REAL_READER_OBSERVED','source_row_offset':'ONLY_REAL_READER_OBSERVED','original_csv_line':None,'conflicting_keys':'KEEP_ALL_ROWS_PLUS_CONFLICT_QA;NO_LAST_ROW_WINS'},
            'table_domain_gates_pending':['COUNT_INTEGRAL_NONNEGATIVE_INT64_RANGE','NEGATIVE_AMOUNT_OR_QUANTITY_PURPOSE_ISOLATION','QUARTER_END_NOT_JUST_VALID_DATE','INVESTOR_ID_FORMAT_SIX_CHAR_PRESERVE_SOURCE','SOURCE_REPORTING_RESOLUTION_FLAG_NOT_TRUNCATE','HOLDINGS_ENTITY_NATIVE_RULES_IN_COMMON_READER']})
        specs[table] = spec
    assert sum(len(s['fields']) for s in specs.values())==64
    return specs, footers

def main():
    specs, footers = configuration()
    paths = [COMMON/'schema_config.py',COMMON/'kernel.py',DOMAIN/'field_contracts_176.json',DOMAIN/'table_contracts.json',DOMAIN/'issues.json',DOMAIN/'metadata_conflict_evidence.json',STAGE/'B_全局清洗底座/table_coverage_14.json',STAGE/'B_全局清洗底座/field_coverage_303.json',STAGE/'A_全局元数据合同/field_contracts.json',BOARD/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv']
    # schema_config.configuration reads all archive audits as metadata; bind them, never source bodies.
    paths += sorted((DATA/'clean').glob('*.audit.json'))
    paths += [DATA/'source_docs'/n for n in ('docs_holdings.html','docs_holdings-ticker.html','docs_holdings-investor.html')]
    files = {'table_specs.json':specs,'field_specs_64.json':[{'table':t,'physical_field_order':i,**f}for t,s in specs.items()for i,f in enumerate(s['fields'])], 'footer_bindings.json':footers,'input_bindings.json':{'version':VERSION,'files':[binding(p)for p in paths],'raw_body_reads':0,'source_hash_policy':'existing audit hashes; footer,size,mtime checked; no raw GB hashing'}}
    for name,obj in files.items():
        (P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'version':VERSION,'tables':list(specs),'fields':64,'raw_body_reads':0,'production_authorized':False}))
if __name__=='__main__':
    main()
