"""Bind all demanded source IDs to raw-fact reader; never infer factor values."""
import json
from collections import Counter
import pandas as pd
from reader import P,BASE,BOARD,VERSION,CONTROLS

def write(name,data):(P/name).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
def main():
 entries=json.loads((BASE/'entry_demand.json').read_text());fields={x['field']:x for x in json.loads((BASE/'field_demand.json').read_text())};qc=pd.read_csv(BASE/'field_dimension_summary.csv');output=[];flat=[]
 definitions={
 'GROSS_CAPX':('LOCAL_HOLD','Net acquisition/disposal incl.intangibles is not certified gross CAPX; no abs/sign inversion.','Independent gross acquisition field or explicitly approved distinct native-net-capex version.'),
 'NI_NIX_SCOPE':('LOCAL_HOLD','Parent/common/discontinued/extraordinary scope and netincdis sign do not certify author NI/IB/NIX.','Primary reconciliation or approved explicitly named native-income version; direct native values remain readable.'),
 'COMMON_BOOK_EQUITY':('LOCAL_HOLD','Native total equity is not certified common book equity or preferred/deferred-tax author fallback.','Purpose-specific common-equity components and author ordered-branch binding.'),
 'ME_ENTITY_SCOPE':('WAIT_RELATED_DATA_CONTRACT','Native marketcap/EV does not establish companyME/classME; no class summation.','Controller-approved B size/entity contract and matching units/time.'),
 'SHARE_UNIT_AND_FREQUENCY':('LOCAL_HOLD','Source filing-time split-adjusted basic/weighted shares and class entitlement are not interchangeable monthly SHROUT or per-share bases.','Explicit native class/ADR/weighted-vs-basic/time alignment; no extra split.'),
 'LEASE_DEBT_VERSION':('LOCAL_VERSION_HOLD','Native debt includes operating leases; exact author DLTT+DLC scope not certified.','Adopt named native lease-inclusive version or certify decomposition; no blind lease subtraction.'),
 'HISTORICAL_CURRENCY':('LOCAL_CONVERSION_HOLD','Snapshot currency and native fxusd do not prove full historical reporting-currency identity.','Specific conversion/pair currency contract; native currency amounts and rate can be read unchanged.'),
 'HOLDINGS_PIT':('WAIT_SCOPE','13F quarter end is not public date; actual source has no filing/amendment vintage; history starts2013-06.','Actual public-date/revision-vintage mapping. No +45day invention; no extension into2010-2013.')}
 for e in entries:
  native=sorted({f.split('.')[1]for f in e['required_table_fields']if f.startswith('fundamentals.')});numeric=[f for f in native if f not in CONTROLS];bindings=[];issues=[]
  for b in e['input_bindings']:
   actual=b['actual_fields'];fin=[f.split('.')[1]for f in actual if f.startswith('fundamentals.')];holdings=[f for f in actual if f.startswith('holdings')]
   if not fin and not holdings:continue
   tags=[];fs=set(fin)
   if holdings:tags.append('HOLDINGS_PIT')
   if 'capex'in fs:tags.append('GROSS_CAPX')
   if fs & {'netinc','netinccmn','netincdis'}:tags.append('NI_NIX_SCOPE')
   if 'equity'in fs:tags.append('COMMON_BOOK_EQUITY')
   if fs & {'marketcap','ev'} or any(f.startswith('daily.marketcap')for f in actual):tags.append('ME_ENTITY_SCOPE')
   if fs & {'sharesbas','shareswa','sharefactor','eps','dps','price'}:tags.append('SHARE_UNIT_AND_FREQUENCY')
   if fs & {'debt','debtc','debtnc'}:tags.append('LEASE_DEBT_VERSION')
   if 'fxusd'in fs:tags.append('HISTORICAL_CURRENCY')
   issues+=tags
   bindings.append({'author_input':b['input'],'exact_source_fields':actual,'raw_financial_fields_ready':[f for f in fin if f not in CONTROLS],'metadata_fields':[f for f in fin if f in CONTROLS],'reader_route':'NativeFinancialReader.read; explicit native security, AR dimension and decision_at','native_fact_use':'READY_DIRECT_RAW_FACTS'if fin else'NO_FINANCIAL_FACT_FOR_THIS_INPUT','author_use_disposition':'LOCAL_BRANCH_REVIEW'if tags else'BASE_DATA_READY_FOR_STEP6_NATIVE_VERSION_IMPLEMENTATION','blocked_equivalences':[{'id':t,'status':definitions[t][0],'reason':definitions[t][1],'closure':definitions[t][2]}for t in tags],'ordered_alternative_policy':'These are scoped source-equivalence/branch issues. Do not turn all listed alternatives into mandatory fields. Raw direct branch remains readable; conditional fallbacks must be specified in step6.','original_mapping_note':b.get('note','')})
  holdings='HOLDINGS'in e['input_review_domains'];issues=sorted(set(issues));disposition='WAIT_HOLDINGS_CORE_PIT'if holdings else('LOCAL_AUTHOR_USE_ISOLATION_WITH_NATIVE_FACTS_READY'if issues else'NATIVE_BASE_DATA_READY_NO_LOCAL_SEMANTIC_HOLD')
  templates=[{'security_id':'CALLER_EXACT_NATIVE_CLASS_ID','dimension':d,'fields':numeric,'decision_at':'CALLER_TIMEZONE_AWARE_DECISION_CLOCK','history_count':'CALLER_EXPLICIT_NUMBER_OF_REAL_FISCAL_PERIODS','request_id':e['source_id']+':'+d}for d in ['ARY','ARQ','ART']]
  result={'source_id':e['source_id'],'financial_base_data_status':'READY_DIRECT_NATIVE_FACT_READER','entry_disposition':disposition,'local_issue_ids':issues,'ready_native_fields':numeric,'required_controls':sorted(set(native)&CONTROLS),'field_use_bindings':bindings,'reader_module':str(P/'reader.py'),'reader_version':VERSION,'approved_kernel_version':'D5.financial-interface.1.1','request_templates':templates,'template_scope':'Three separate native reporting views. Not instructions to merge or compute factor; caller selects author-relevant fiscal cadence/TTM in step6. No author availability lag substituted for actual filing delay.','other_domain_dependencies':[d for d in e['input_review_domains']if d not in ['FINANCIAL','HOLDINGS']],'all_required_table_fields':e['required_table_fields'],'source_version':e['source_version'],'source_evidence':e['source_evidence'],'history_acceptance_boundary':'Reader checks caller-requested raw fiscal history only. Full formula/window numeric acceptance stays step6.','native_coverage_boundary':'Actual requested class/date/field may return missing/no source/not yet available/latest invalid/gap with source references; readiness never guarantees100% security-month coverage.'}
  output.append(result);flat.append({'source_id':e['source_id'],'financial_base_data_status':result['financial_base_data_status'],'entry_disposition':disposition,'ready_native_fields':'|'.join(numeric),'local_issue_ids':'|'.join(issues),'reader_version':VERSION,'reader_module':result['reader_module']})
 write('all_413_use_bindings.json',output);pd.DataFrame(flat).to_csv(P/'all_413_use_bindings.csv',index=False)
 fieldmap=[]
 for f,c in fields.items():
  role='filing_or_fiscal_metadata'if f in CONTROLS else ('per_share_or_share_entitlement'if f in ['eps','dps','sharesbas','shareswa','sharefactor','price']else('valuation_entity_scope_not_certified_company_or_class'if f in ['marketcap','ev']else('row_FX_rate_not_historical_currency_proof'if f=='fxusd'else'issuer_reported_total_amount')))
  fieldmap.append({**c,'field_role':role,'reader_value_route':'metadata_envelope'if f in CONTROLS else'finite Decimal string; source value unchanged','bridge_policy':'direct_native_only; no assets-only bridge expansion','AR_dimension_coverage':qc.loc[qc.table.eq('fundamentals') & qc.field.eq(f) & qc.dimension.isin(['ARY','ARQ','ART'])].to_dict('records'),'uses':[e['source_id']for e in output if f in e['ready_native_fields']or f in e['required_controls']]})
 write('all_58_field_routes.json',fieldmap)
 summary={'status':'READY_NATIVE_READER_WITH_EXPLICIT_LOCAL_AUTHOR_USE_HOLDS','source_ID_count':len(output),'distinct_ID_count':len({r['source_id']for r in output}),'financial_nonholdings_entries':sum('HOLDINGS_PIT'not in r['local_issue_ids']for r in output),'entry_dispositions':dict(Counter(r['entry_disposition']for r in output)),'issue_entry_counts_overlapping':{t:sum(t in r['local_issue_ids']for r in output)for t in definitions},'issue_definitions':{t:{'state':v[0],'reason':v[1],'closure':v[2]}for t,v in definitions.items()},'no_blanket_partial_substitute':True,'step6_authorized':False,'native_data_readiness_not_original_author_equivalence':True}
 write('use_disposition_summary.json',summary);print(json.dumps(summary,ensure_ascii=False))
if __name__=='__main__':main()
