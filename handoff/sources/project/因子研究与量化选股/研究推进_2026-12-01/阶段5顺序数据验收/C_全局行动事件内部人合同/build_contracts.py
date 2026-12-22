"""Metadata/footers/code-receipt contract assembly only. No paid-table value reads."""
from pathlib import Path
from hashlib import sha256
from datetime import datetime,timezone
import csv,json
import pyarrow.parquet as pq
from bs4 import BeautifulSoup
HERE=Path(__file__).resolve().parent
ROOT=next(p for p in HERE.parents if (p/'总体规划与验收标准.md').exists())
B=ROOT/'因子研究与量化选股';SRC=B/'研究数据/Sharadar全历史_2026-12-01'
RESOURCE=B/'研究数据/Sharadar全量资源交付复核_2026-12-01'
C=B/'研究推进_2026-12-01/阶段5顺序数据验收/C_行动权利'
RIGHTS=B/'研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1'
TABLES=['actions','events','insiders']

def write(name,value):
    (HERE/name).write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
def bind(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}
def code_ref(p,token):
    lines=p.read_text().splitlines()
    hits=[i+1 for i,x in enumerate(lines) if token in x]
    return {'path':str(p.resolve()),'line':hits[0] if hits else None,'token':token}

# logical name/type/note. Decimal width/scale is selected only after a later
# authorized profile; contracts never parse/convert current table values.
RULES={
 'actions':{
 'date':('action_date','date32','行动类型定义的日期：可能ex-date、生效日或末次交易日；不能统一称公告日'),
 'action':('action_type','dictionary_code<string>','actiontypes71项字典；64类既存数据路由可复用，未观测或新码保留并标unknown'),
 'ticker':('source_security_ticker','string','供应商证券标签；保留复用ticker的后缀；不是历史可路由ticker/issuerID'),
 'name':('source_issuer_name','string','描述名称不是issuer主键；保留原文，不能靠名称模糊连接'),
 'value':('action_value_reported','nullable_decimal_with_role_specific_interpretation','只有按确切action+官方单位+角色才能解释，不能全列USD/现金/同一share基准'),
 'contraticker':('source_counterparty_ticker','string','对手证券角色依action而变；N/A可代表不适用/未列示，不能解释成没有领取权益'),
 'contraname':('source_counterparty_name','string','对手名称/领取路线等含义依action描述；不是稳定主键')},
 'events':{
 'ticker':('source_issuer_reference_ticker','string','为事件所属发行人的证券参考ticker；同发行人多类股不等于多份独立新闻'),
 'date':('sec_filing_date','date32','SEC8-K申报日，不是经济事件发生日、公告精确时刻或供应商到达时刻'),
 'eventcodes':('event_codes_text','string_with_optional_derived_code_list','37项两位码按字符串；原字段多码语法/分隔符尚无本地元数据保证，不先猜语法')},
 'insiders':{
 'ticker':('source_issuer_reference_ticker','string','发行人参考证券ticker，不保证等于每行持有/交易的衍生或优先证券类股'),
 'date':('sec_filing_date','date32','Form3/4/5申报日，不能以较早transactiondate作为信号可用时间'),
 'formtype':('form_type_raw','string_with_derived_base_and_restatement_flag','3/4/5；后续重述前置RESTATED；具体拼接语法待profile，保留原行不覆盖历史'),
 'ownername':('source_owner_name','string','自然人或法人姓名，不是CIK、全局investorID或13F投资者ID；同名不能自动合并'),
 'officertitle':('officer_role_codes','list<dictionary_code>','官方声明分号分隔，多角色并存；CEO与DivCEO不同，CCO/CRO含多种展开意义'),
 'isdirector':('is_director','nullable_boolean','只将明确Y/N映射True/False；空白未知，不填False'),
 'isofficer':('is_officer','nullable_boolean','只将明确Y/N映射True/False；不以title覆盖source flag'),
 'istenpercentowner':('is_ten_percent_owner','nullable_boolean','类别层面10%标志，不是流通股比例数值；空白未知'),
 'transactiondate':('transaction_date','nullable_date32','实际报告交易日期；无交易或未知可空，不能用filingdate填补'),
 'securityadcode':('security_acquisition_disposition_code','dictionary_code<string>','D/DA/DD为衍生品；N/NA/ND为非衍生品；NA是合法取得代码不是缺失'),
 'transactioncode':('transaction_code','dictionary_code<string>','P/S包含公开或私下买卖；A赠予授予等不是公开买入；此处D与securityadcode的D不同'),
 'sharesownedbeforetransaction':('units_owned_before_reported','nullable_decimal','原申报证券单位，可能期权/优先/普通等；不能统一成复权普通股shares'),
 'transactionshares':('transaction_units_reported','nullable_decimal','可分数份额；数量及方向分别保留，不凭负号/NA单一字段推断公开买入'),
 'sharesownedfollowingtransaction':('units_owned_after_reported','nullable_decimal','并非每行都可强制before±transaction=after；多腿、共同持有、衍生转换需语义'),
 'transactionpricepershare':('transaction_price_per_reported_unit','nullable_decimal','文档USD/share；share为报告证券单位，不等于股票行情split-adjustedshare'),
 'transactionvalue':('transaction_value_reported','nullable_decimal_unit_conflict','字段元数据USDmillions且1位小数，概要页USD冲突；不在公共层直接输出USD金额'),
 'securitytitle':('reported_security_type_codes','list<dictionary_code>','官方分号分隔多类型码，如Com;ClA、Opt等；类型码不是稳定instrument/classID'),
 'directorindirect':('ownership_directness_code','dictionary_code<string>','D/I为直接/间接，不是board director；缺失不推断直接持有'),
 'natureofownership':('ownership_vehicle_description','nullable_string','信托/基金/其他载体描述，不是可独立全局合并的投资者ID'),
 'dateexercisable':('exercisable_date','nullable_date32_with_raw_term','适用且可获得的行权日期；非日期条款保留原字符串，不硬转成filingdate'),
 'priceexercisable':('exercise_price_reported','nullable_decimal','官方单位USD，合约/证券基准需securitytitle；不直接与split-adjustedclose比较'),
 'expirationdate':('expiration_date','nullable_date32_with_raw_term','到期日可以晚于filingdate，是已申报条款而非未来观测；非日期条款不得伪造日期'),
 'rownum':('source_filing_owner_row_number','exact_integral_identifier','原owner/filingdate内记录号构成候选键；Decimal精确整数检查，不float截断、不当全局ID'),
 'issuername':('issuer_name_source','absent_documented_nullable_string','元数据明确notpopulated；本快照物理列不存在，只有可选空列/缺失原因，不补造观察名称')}}


def main():
    metadata=list(csv.DictReader((SRC/'field_dictionary.csv').open(encoding='utf-8-sig')))
    actual_dictionary=list(csv.DictReader((RESOURCE/'字段与类型.csv').open(encoding='utf-8-sig')))
    assert len(actual_dictionary)==303
    descriptions={(r['table'],r['indicator']):r for r in metadata}
    resource=json.loads((RESOURCE/'resource_review_manifest_v1.json').read_text())
    archived={r['table']:r for r in resource['table_records']}
    fields=[];tables={};footer_receipts=[]
    for table in TABLES:
        path=SRC/'clean'/(table+'.parquet');pf=pq.ParquetFile(path)
        schema=pf.schema_arrow;physical=schema.names
        documented=[r['indicator'] for r in metadata if r['table']==table]
        assert set(RULES[table])==set(documented)
        assert set(physical)==set(r['field'] for r in actual_dictionary if r['table']==table)
        audit=json.loads((SRC/'clean'/(table+'.audit.json')).read_text())
        assert pf.metadata.num_rows==audit['rows_after']==archived[table]['rows_from_footer_now']
        assert physical==audit['columns']
        footer_receipts.append({'table':table,'path':str(path.resolve()),'bytes':path.stat().st_size,'rows':pf.metadata.num_rows,
            'schema':{f.name:str(f.type) for f in schema},'hash_inherited_from_audit':audit['parquet_sha256'],'row_values_scanned_this_task':False})
        for field in documented:
            normalized,logical,note=RULES[table][field];d=descriptions[(table,field)]
            categorical=field in ['ticker','action','contraticker','formtype','securityadcode','transactioncode','directorindirect','eventcodes','securitytitle','officertitle']
            numeric='decimal' in logical or field=='rownum'
            dates='date32' in logical
            missing={'raw_empty_string':'preserve raw; normalizednull with RAW_EMPTY except required-key field flagged KEY_MISSING; never drop row',
                'implicit_pandas_na_conversion':False,'literal_NA':'preserve; ticker or securityadcode may be a valid literal',
                'literal_N_A':'do not universally convert; action counterparty non-applicability is role-specific and never proves0right',
                'other_tokens':'not profiled in this metadata-only task; retain and flag UNKNOWN_OR_NON_DATE_TERM rather than silently coerce'}
            missing['documented_context']=('Required source key: only blank/missing is a key defect; preserve row and literalNA' if d['isprimarykey']=='Y' else
                'Optional/role-dependent field: absent value is not automatically0/False/no-right; use source description and parsed role')
            if table=='insiders' and field in ['transactiondate','dateexercisable','expirationdate','priceexercisable']:
                missing['documented_context']='Where a transaction/option term is applicable and available; absent ornon-date term remains distinguishable, not defaultfilingdate/0'
            if table=='insiders' and field in ['officertitle','securitytitle']:
                missing['documented_context']='Metadata explicitly allowsblank when title not reported or role not applicable; do not replaceblank with anempty observedset or inferno ownership'
            if field=='issuername':missing={'physical_absence':'ABSENT_DOCUMENTED_UNPOPULATED_FIELD','normalized_value':None,'do_not_backfill_source_name_from_current_metadata':True}
            if numeric:parse='Exact Decimal from raw decimal/scientific lexeme, finite check; preserve sign/scale/source lexeme. No float coercion, arbitrary fixed scale, round-to-integer, or value fill. Later full lexical profile selects Decimal128/256 capacity; overflow is retained in exception ledger.'
            elif dates:parse='Strict real GregorianYYYY-MM-DD -> date32, raw retained. Blankoptionalnullable; invalid date/non-date contract term is tagged, not substituted. Never localize day-only source as actualUTCmidnight publication.'
            elif logical=='nullable_boolean':parse='ExactY/N->True/False; unexpected tokens retained as unknown; raw remains unchanged.'
            elif field in ['officertitle','securitytitle']:parse='Literal semicolon list per field metadata; preserve order/raw and unknown codes; do not force a single label.'
            elif field=='eventcodes':parse='Keep entire raw text; two-digit code strings map37-code dictionary after list grammar/delimiter is actually profiled. No int conversion or guessed splitting.'
            else:parse='Preserve source string exactly; optional display normalization never replaces raw or source key. Dictionary unknowns remain explicit.'
            if field=='rownum':parse+=' Require exact nonnegative integral value before cast; validate normalized-key collisions separately.'
            item={'table':table,'source_field':field,'physical_present':field in physical,'source_physical_type':str(schema.field(field).type) if field in physical else None,
                'normalized_field_proposal':normalized,'logical_type_contract':logical,'source_description':d['description'],
                'source_unit':d['unittype'],'source_primary_key_claim':d['isprimarykey']=='Y','semantic_notes':note,
                'parse_contract':parse,'missing_contract':missing,'raw_preservation':'immutable original clean string plus source_artifact_id+ordinal; or explicit raw shadow column chosen by B. Do not lose raw lexeme when normalizing.',
                'validation_status':'CONTRACT_ONLY_NOT_FULL_COLUMN_PROFILE_OR_MATERIALIZATION',
                'availability_rule_ref':table+'_time_contract','role_or_securitytype_dependent':table=='actions' and field in ['date','value','ticker','name','contraticker','contraname'] or table=='insiders' and field in ['securityadcode','transactioncode','securitytitle','transactionshares','transactionpricepershare','transactionvalue','sharesownedbeforetransaction','sharesownedfollowingtransaction','priceexercisable'],
                'field_unit_conflict':field=='transactionvalue' and table=='insiders'}
            fields.append(item)
        tables[table]={'physical_fields':len(physical),'documented_fields':len(documented),'physical_columns':physical,
            'documented_missing':sorted(set(documented)-set(physical)),'rows_prior_audit':audit['rows_after'],
            'candidate_source_key':audit['primary_keys'],'prior_key_conflict_groups':audit['conflicting_key_groups_preserved'],
            'prior_missing_key_rows':audit['missing_key_rows'],'prior_exact_duplicate_rows_removed':audit['exact_duplicate_rows_removed'],
            'key_semantics':'Source-row lookup candidate only, not a globally complete economic-event/filing/instrument identity. Preserve same-day multi-rights, multiple codes, multiple owners/legs and restatements. No new dedup without lineage.',
            'date_ranges_prior_valid_casts':audit['date_ranges'],'prior_date_range_not_a_full_semantic_date_parse_assertion':True,
            'full_typed_materialization_status':'ACTIONS_PARTIAL_SPECIALIZED_PROJECTIONS_ONLY' if table=='actions' else 'NOT_FOUND_IN_REVIEWED_EVIDENCE',
            'population_policy':'all source rows retained before purpose-specific ordinary-stock eligibility; do not trim other classes/funds or unmapped references from common foundation'}
    write('field_contracts.json',{'version':'C_three_table_semantics_proposal_v1','status':'DELIVERABLE_CONTRACT_ONLY_WAIT_B_PROTOCOL_AND_CONTROLLER','fields':fields,'coverage':{'actual':33,'documented_absent':1,'contract_records':34}})
    with (HERE/'source_to_normalized_mapping.csv').open('w',encoding='utf-8-sig',newline='') as f:
        names=['table','source_field','physical_present','source_physical_type','normalized_field_proposal','logical_type_contract','source_unit','source_primary_key_claim','semantic_notes','parse_contract','validation_status']
        w=csv.DictWriter(f,fieldnames=names);w.writeheader();w.writerows({k:r[k] for k in names} for r in fields)
    write('table_contracts.json',{'tables':tables,'key_reconciliation':'Raw-key and normalized-key uniqueness are separate tests; raw audit0conflicts does not prove0canonical-ID/date/rownum collisions after normalization.'})
    codebooks={k:[r for r in metadata if r['table']==k] for k in ['actiontypes','eventcodes']}
    write('metadata_codebooks.json',{'metadata_only':True,'actiontypes_count':71,'eventcodes_count':37,**codebooks})
    footer_path=HERE/'footer_and_prior_stats.json';write(footer_path,{'footer_only_now':True,'receipts':footer_receipts,'statistics_inherited_not_recomputed':True})
    docs={}
    for table in TABLES:
        p=SRC/'source_docs'/f'docs_{table}.html';soup=BeautifulSoup(p.read_text(),'html.parser');text=soup.get_text(' ',strip=True)
        a=text.find({'actions':'Corporate Actions (','events':'Material Corporate Events (','insiders':'Insiders ('}[table]);b=text.find('Interaction',a)
        docs[table]={'source':bind(p),'overview_and_field_table_text':text[a:b],'observed_available_at_per_record_in_source':False}
    write('official_local_evidence.json',{'docs':docs,'descriptions_metadata_field_transactionvalue':descriptions[('insiders','transactionvalue')],
        'insider_page_unit':'USD','conflict_preserved_not_silently_resolved':True})
    time={
      'observed_fields_not_created':['published_available_at','SEC_acceptance_timestamp','original_accession','revision_available_at','insider_owner_CIK'],
      'source_snapshot_observed_at':'Use archived download completion timestamp as snapshot ingestion evidence ONLY; never assign it as historical row publication.',
      'actions_time_contract':{'source_date':'type-specific action effective/ex-dividend/warehouse last-trade date; not announcement timestamp',
          'delivery_schedule_doc':'17:30and23:30 America/New_York daily; reportinglag<1day is descriptive, not row receipt evidence',
          'feature_model_policy':'No blanket effect-date->published_available_at conversion. Only separately approved per-action as-of lag assumptions with source vintage limitations; terminal terms/marketcap/expostunits remain not historicalknown_at features.',
          'expost_reuse':'Existing C wealth units and later unit anchors only for ex-postfixed-snapshot QA; never feed historical predictors'},
      'events_time_contract':{'source_date':'SEC8-K filing DATE, not economic event date or precise release time','delivery_schedule_doc':'daily19:00ET, lag<1day',
          'candidate_model':'first actual session close on/after filing_date+2calendar days inAmerica/New_York, after latest possible filingday+reportedlag. PROPOSED_ONLY, not measured/guaranteed availability or vintage restoration.'},
      'insiders_time_contract':{'source_date':'SEC3/4/5 filing DATE; transactiondate and exercise/expiry dates are different observations',
          'delivery_schedule_doc':'daily02:00ET, lag<1day','candidate_model':'same explicit+2calendar-day/session-close model may be proposed; cannot use transactiondate as availability. RESTATED revision timing/vintage remains unresolved despite lag.'},
      'required_model_fields':['available_at_model','availability_policy_id','availability_basis=assumed','calendar_version','timezone=America/New_York thenUTC','source_vintage_limitation'],
      'model_status':'PROPOSAL_FOR_B_AND_CONTROLLER_NOT_FROZEN_NOT_MATERIALIZED','no_automatic_plus45day_rule':'Generic financial filing template does not apply here; no newmodeltime values computed.'}
    write('time_and_identity_contract.json',{'time':time,'identity':{
       'ticker':'provider source security label; retain recycled suffix; not asserted historical route code',
       'provider_security_class_id':'optional strict nativepermaticker reference with explicit mapping source/status; missingnative does not delete source row',
       'issuer_id':'distinct fromsecurity_class_id; CIK absent inthese rows; do not invent fromticker/name',
       'insider_owner':'ownername is rawname only. Optional source-scoped grouping reference is not a globally certified owner/investor identity.',
       'investor_id':'13F/holdings_investor IDs are a different namespace; no name-only bridge',
       'reported_instrument':'insider securitytitle/DA-DD/NA-ND maydescribe options/preferred/units/ADR; issuer ticker/native reference is not automatically that instrument ID',
       'funds_and_issuers':'actions coversstocks/funds/fundamentals; native mapping must respect source entity namespace, not just a21kstock-only lookup'}})
    reuse=[
      {'source':code_ref(SRC/'deduplicate.py',"all_varchar=true"),'reuse':'strictCSV all-string/nativeblank preservation and inherited counts/keys/CRC receipts','limit':'Do not execute/re-hash/rewrite here; typed domains not validated; no original CSVrecord ordinal output; DISTINCT without explicit rowlocator prevents asserting rawline lineage'},
      {'source':code_ref(RIGHTS/'build_action_unit_contract.py','for action,n'),'reuse':'exact action officialunit+role router and64observed type contract','limit':'value_numeric float helper not a canonical Decimal;71dictionary types vs64observed; per-role omissions/invalid lexemes need separate statuses'},
      {'source':code_ref(C/'build_c5.py',"annotated.insert(0,'source_record_ordinal'"),'reuse':'full723993-row raw-column preservation/readback and action-reference ordinal','limit':'ordinal inderived actions artifact, not certified rawZIP CSVline; existing action native map incomplete for fullglobalpopulation'},
      {'source':code_ref(C/'public_review/action_adapter.py','def iso_day'),'reuse':'strict ISOcalendar date check','limit':'optionaldate/term strings need nullable/exception wrapper; no date-onlyUTCpublication claim'},
      {'source':code_ref(C/'public_review/action_adapter.py','def native_id'),'reuse':'strictASCII positive nativeclassID syntax','limit':'not rawticker/issuerID/ownername/rownum or13Finvestor namespace'},
      {'source':code_ref(C/'public_review/action_adapter.py','def amount'),'reuse':'finite-value checks and Decimal lexical idea','limit':'nonnegative monetary-right helper is NOT universal insider signedquantity parser; no fixedsharebasis assumption'},
      {'source':code_ref(C/'wealth_input_increment_v1/consumer.py','def read_window_qa'),'reuse':'ex-postpurpose boundary and exact plan scope pattern','limit':'not a feature-availability loader; no generic engine duplication'},
      {'source':code_ref(C/'wealth_input_increment_v1/unit_precision.py','class UnitResolver'),'reuse':'case-specific reported actionproduct/quote-precision provenance pattern','limit':'financial unit QA only; never applysplitF to every insider transaction or treat future unit anchor as historic feature'},
      {'source':code_ref(C/'wealth_input_increment_v1/verified_zero_right_delta_v1/zero_right.py','def assess'),'reuse':'provenright vsmissingquote semantic distinction','limit':'boundBBBYQcommon case; no generic bankrupt=>0 rule'},
      {'source':code_ref(B/'研究数据/Sharadar研究适用性审查_2026-12-01/validate_cases.py',"known_additional_rights_exception="),'reuse':'raw/sourcefield preservation only','limit':'legacysecuritywide acquisitionprefix CVR annotation includesbuyer rows. Use exact action+dated target-right exception; do not globally gate pastbuyer features.'}]
    write('reuse_inventory.json',{'no_code_executed_from_legacy':True,'entries':reuse,'events_insiders':'No reviewed existing full-tabletyped semantic materialization/availability/revision receiver accepted; only string archive/statistics'} )
    issues=[
      {'id':'INS-UNIT-001','status':'WAIT_LOCAL_UNIT_RESOLUTION','scope':'insiders.transactionvalue directUSD normalization/threshold metrics','fact':'specificfieldmetadata USDmillions1decimal vs localpage overviewUSD','safe_now':'rawreported Decimal+UNIT_CONFLICT; no unconditionalx1e6 or assumedUSD','remaining':'B/controller freeze source-consistent unit after focused evidence/authorized numerical check; this task performs none'},
      {'id':'INS-ABSENT-001','status':'EXPLICIT_ALLOWED_SOURCE_ABSENCE','scope':'insiders.issuername','fact':'24documented/23physical;metadata saysnotpopulated','safe_now':'optionalNULL with ABSENT_DOCUMENTED_UNPOPULATED_FIELD, no currentname backfill as source observation'},
      {'id':'EVT-GRAMMAR-001','status':'WAIT_MATERIALIZATION_PROFILE','scope':'events.eventcodes list parser','fact':'two-digitcodebook37known; exactrawlist grammar not established inreviewed metadata','safe_now':'rawtext+dictionaryreference; no guessed split/delete unknowncode'},
      {'id':'EVT-HISTORY-001','status':'ANNOTATED_RANGE_DIFFERENCE','scope':'events before2004','fact':'officialoverview historyJan2004, priorvalidcastminimum1993-11-08','safe_now':'retain pre2004 records and coverageflag; no clipping/rewriting; semantics/history completeness unproven'},
      {'id':'TIME-VINTAGE-001','status':'MODEL_TIME_ONLY_IF_EXPLICITLY_APPROVED','scope':'events/insiders/actions historicalfeatures','fact':'source dates and schedule do not supply actualrecord published_available_at or point-in-time versions','safe_now':'observedpublishedtimeNULL; assumedmodelclock separate; no transactiondate->availability or restatement backfill'},
      {'id':'LINEAGE-001','status':'ARTIFACT_ROW_NAMESPACE_AVAILABLE_RAW_CSV_ORDINAL_UNPROVEN','scope':'all3tables','fact':'oldstringarchive has no rawCSVordinal column; DISTINCT output cannot certify physicalCSVposition','safe_now':'immutableartifactID+actualartifactordinal; rawCSVordinal only capture on futureauthorizedrawparse or verifycrosswalk'},
      {'id':'BASE-MATERIALIZATION-001','status':'PENDING_B_UNIFIED_IMPLEMENTATION','scope':'all33actualfields + optionaldocumentedslot','fact':'oldstructuralcounts/keys do not prove semantictypedfulltable coverage; actionstage-specific routes are not universalfullbase','safe_now':'33fieldrawpreserving contract, no fulltablevalue scan or newfinancialvalues'},
      {'id':'IDENTITY-001','status':'PURPOSE_SCOPED_MAPPING_REQUIRED','scope':'issuer/security/owner/investor/instrument joins','fact':'rawticker/ownername/securitytitle are not one interchangeablestableID','safe_now':'separateoptionalreferences withmappingstate; no name-onlydedup/currenttickerhistoricalrouting'},
      {'id':'TOKEN-NA-001','status':'REQUIRED_GUARD_IN_B_PARSER','scope':'tickers/securityadcode/units','fact':'NA is avalidsecurityadcode andcanbevalidticker; N/Aunittype isliteralmetadata','safe_now':'disableimplicitNA conversion; field-role-specific missingrules and bad-token ledger'}]
    write('issues_and_unverified.json',{'issues':issues,'stage5_global_pass':False,'B_source_of_truth':'B owns common implementation protocol; C supplies semantic constraints, not a parallelframework'})
    shared={'status':'PROPOSED_INTEGRATION_CONTRACT_NOT_NEW_LOADER','required_trace_fields':['source_snapshot_id','source_table','source_artifact_id','source_artifact_row_ordinal','raw_csv_record_ordinal_if_actually_observed','parser_version','field_parse_status','unit_status','identity_mapping_status'],
        'raw_policy':'Reuse immutableall-stringclean source viaverifiedartifact-rowreference; ifrewriting/reordering, retainlocator or rawshadows. Rawdecodedcellstrings are not identical to originalserializedCSVquoting/bytes; rawZIP remainsbyteevidence.',
        'rowid_policy':'source_artifact_id+ordinal unique; rowordinal scope must be named. CSVlogicalrecord index excludesheader and isnotphysicaltextlinewhenquotednewlines exist. Never claimoldderivedordinal israwCSVline.',
        'no_global_nulls':['NA','N/A','None','null','0','False'],
        'null_semantics':['RAW_EMPTY','NOT_APPLICABLE_BY_ACTION_OR_SECURITY_TYPE','ABSENT_DOCUMENTED_FIELD','INVALID_LEXEME','UNKNOWN_CODE','UNIT_CONFLICT'],
        'decimal_policy':'Exactsourcelexeme -> Decimal variableprecision; sourceunit/currency separate; raw0 remains0but a roundedreported0 isnot proven0economictransaction; no genericfloatloss/fill or value=shares*pricehardgate.',
        'key_policy':'Preserve source candidatekeys and alllegalmulti-line filings/rights. Test raw and canonical keycollisions separately; storeconflicts, no silentdedup.',
        'next_B_acceptance_checks':['33physicalfields with rawroundtriplink;issuername permittedabsence','native/optionalblank/tokenNA guards','allfields invalid/missing/code/unitprofiles bypurpose','candidate/canonicalkeyconflict and legalduplicatehistories','raw-rowlineage/recordboundaries underchunking','date/modelclock/revisionsemantics separated','transactionvalueunit conflict resolved or normalizedUSDleftunsupported'],
        'derived_field_specs_pending_B':[
            {'field':'events.event_code_tokens','type':'nullable_list<string>','guard':'delimitergrammaractuallyprofiled, known37dictionarytokens; emptyraw != provennoevents'},
            {'field':'insiders.form_base_code/is_restated','type':'derivedcode/nullablebool','guard':'actualRESTATEDlexicalgrammarprofiled; revisiontimestampremainsunknown'},
            {'field':'insiders.transaction_value_usd','type':'nullable_decimal','guard':'unitconflictresolvedandversionbound; not silentlyvalue_reported*1e6'},
            {'field':'actions.action_value_role/unit/currency','type':'dictionarymetadata','guard':'exactaction-specific role and unit; numericDecimalisnotitselfpayout'}],
        'this_task_did_not':['scanrawpaidtablevalues','derivefinancialvalues','rewritefulltables','newfactors/returns','externalmodel','newtask/delegation','writeB/A/controllerstate']}
    write('B_integration_contract.json',shared)
    inputs=[SRC/'field_dictionary.csv',RESOURCE/'字段与类型.csv',RESOURCE/'resource_review_manifest_v1.json',SRC/'primary_keys.json',SRC/'deduplicate.py',
       RIGHTS/'action_type_unit_contract.csv',RIGHTS/'build_action_unit_contract.py',RIGHTS/'action_unit_contract_verification.json',
       C/'validation.json',C/'wealth_input_increment_v1/post_event_units_v2/wealth_input_interface.json',C/'wealth_input_increment_v1/verified_zero_right_delta_v1/interface_addendum.json']
    inputs += [SRC/'clean'/(t+'.audit.json') for t in TABLES]+[SRC/'source_docs'/('docs_'+t+'.html') for t in TABLES]
    write('input_bindings.json',{'metadata_and_code':[bind(p) for p in inputs],'large_sources':footer_receipts,'large_hashes_inherited_not_recomputed':True,
        'paytable_value_reads_this_task':0,'external_calls':0})
    # Actual output coverage validation; nofinancialtablevalue test isperformed.
    assert len(fields)==34 and sum(r['physical_present'] for r in fields)==33
    assert sum(r['source_field']=='issuername' and not r['physical_present'] for r in fields)==1
    assert len({(r['table'],r['source_field']) for r in fields})==34
    for table in TABLES:assert set(r['source_field'] for r in fields if r['table']==table)==set(RULES[table])
    assert len(codebooks['actiontypes'])==71 and len(codebooks['eventcodes'])==37
    validation={'status':'PASS_METADATA_CONTRACT_COVERAGE_ONLY_WAIT_B_IMPLEMENTATION_AND_CONTROLLER','actual_field_coverage':'33/33','documented_absent_slots':1,
        'records':34,'tables':{t:{'actual':tables[t]['physical_fields'],'documented':tables[t]['documented_fields']} for t in TABLES},
        'field_dictionary303read':True,'official_pages3read':True,'footer_schemas3checked':True,'codebooks':{'actiontypes':71,'observedactionrouter':64,'eventcodes':37},
        'new_raw_data_scans':0,'new_semantic_materialized_rows':0,'new_financial_values':0,'code_execution':'metadata-onlycontractbuilder; nolegacydownload/audit/rewritefunctionimported',
        'unverified':'Fullsemanticprofiling/materialization, eventcodesdelimiter, rowlevelpublication/vintages, USDnormalizationconflict, rawCSVlinecrosswalk',
        'formal_project_state_modified':False,'created_at_utc':datetime.now(timezone.utc).isoformat()}
    write('validation.json',validation)
    write('task_record.json',{'scope':'Fresh same-stage3table semantic/reusecontract only','status':'DELIVERED_WAIT_CONTROLLER',
        'author':'C execution chat','root_governance':'LatestuserAGENTSreplaceprior; thisdirectory is persistenttechnicalrecord, not rotatingtelemetry or projectformalstate',
        'no_Beacon_integration_claim':True,'expected_consumer':'B unifiedprotocol owner','no_parallel_loader_created':True})
    print(json.dumps(validation,ensure_ascii=False))
if __name__=='__main__':main()
