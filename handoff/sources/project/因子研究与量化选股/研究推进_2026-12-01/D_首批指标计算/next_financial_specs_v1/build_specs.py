"""Definition-only financial batch: local frozen text/metadata, no real data or outcome I/O."""
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
import csv
import hashlib
import json
import re
import sys
sys.dont_write_bytecode=True

OUT=Path(__file__).resolve().parent
P=OUT.parents[2]
PROJECT=P.parent
A=P/'研究推进_2026-12-01/A_指标数据映射'
CAT=P/'资料整理/全量因子指标目录_2026-12-01'
AUX=CAT/'literature/sources/jkp/src/jkp/data/aux_functions.py'
SHARED=CAT/'literature/primary153_definition_closeout/shared_definition_contracts.json'
FIELDS=P/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv'
D=OUT.parent
IDS=['JKP153:gp_at','JKP153:gp_atl1','OSAP:2026.10:OPLeverage','JKP153:ocf_at',
 'JKP153:oaccruals_at','JKP153:oaccruals_ni','JKP-EXT251:debt_at','JKP153:sale_gr1',
 'JKP153:saleq_gr1','JKP153:at_gr1','JKP153:capx_gr1','JKP153:capx_gr2']
INPUTS=[A/'support_matrix.json',A/'queue_v1/execution_queue.json',A/'queue_v1/expression_registry.json',A/'queue_v1/batch_plan.json',
 CAT/'osap/osap_331_source_cards_v1.0.0.json',CAT/'literature/jkp153_root_reviewed_v3.json',
 CAT/'literature/extension/jkp_extension251_complete_cards.json',SHARED,AUX,
 CAT/'literature/sources/jkp/src/jkp/data/resources/themes/themes.csv',FIELDS,
 D/'factor_specs.json',D/'calculator.py',D/'input_interface.json',
 P/'研究框架/sharadar_adapter.py',P/'研究框架/sharadar_assets.py']


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def load(p):return json.loads(Path(p).read_text())
def dump(name,v):(OUT/name).write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def source_ref(p,start,end):
 lines=Path(p).read_text().splitlines();assert 0<start<=end<=len(lines)
 return {'path':str(Path(p).resolve()),'sha256':sha(p),'line_start':start,'line_end':end,'excerpt':'\n'.join(f'{i+1}: {lines[i]}' for i in range(start-1,end))}
def line_of(p,token):
 found=[i for i,line in enumerate(Path(p).read_text().splitlines(),1) if token in line]
 assert found,(p,token)
 return found[0]


def main():
 before={str(p):sha(p) for p in INPUTS}
 matrix={r['source_id']:r for r in load(A/'support_matrix.json')};queue={r['source_id']:r for r in load(A/'queue_v1/execution_queue.json')}
 assert len(matrix)==1153 and len(IDS)==12 and set(IDS)<=matrix.keys() and set(IDS)<=queue.keys()
 primary={r['catalog_id']:r for r in load(CAT/'literature/jkp153_root_reviewed_v3.json')}
 extension={r['catalog_id']:r for r in load(CAT/'literature/extension/jkp_extension251_complete_cards.json')}
 osap={r['source_id']:r for r in load(CAT/'osap/osap_331_source_cards_v1.0.0.json')}
 cards={**primary,**extension,**osap};shared={r['id']:r for r in load(SHARED)}
 with (CAT/'literature/sources/jkp/src/jkp/data/resources/themes/themes.csv').open() as f:
  themes={r['characteristic']:{**r,'csv_line':i} for i,r in enumerate(csv.DictReader(f),2)}
 assert sha(AUX)=='be9719da9df3dd2443ffef90fe9571361ee5b340e00cfc1b0a285ca86dc49d57'
 with FIELDS.open(encoding='utf-8-sig',newline='') as f:
  fields={r['field']:{'table':r['table'],'unit':r['unit'],'description':r['description'],'path':str(FIELDS.resolve()),'line':i} for i,r in enumerate(csv.DictReader(f),2) if r['table']=='fundamentals'}
 # This is a proposed native AR branch, explicitly separate from author monthly merged accounting.
 common={
  'status':'DRAFT_DEFINITION_AND_IMPLEMENTATION_PLAN_ONLY','numeric_acceptance':False,'effects_read_or_run':False,
  'source_universe':'source IDs remain from immutable 1153 directory; no author performance used for selection',
  'security_scope':'approved conditional historical Nasdaq common equity; no present-survivor or Nasdaq100 substitution',
  'identity':{'native_id':'SHARADAR:<permaticker>','fact_owner_key':'direct native fact lineage only; inherited issuer_key partition is not a certified legal-company ID',
   'no_automatic_cross_class_bridge':True,'missing_class_fact':'local HOLD_NO_DIRECT_ENTITY_FACT; never splice another class from current relatedtickers'},
  'scope_of_values':'entity financial totals/ratios tagged to a verified native fact lineage, not per-share amounts, market equity or portfolio returns',
  'score_clock':'proposed inherited monthly last New York exchange session close UTC +1 second; not a newly authorized experiment',
  'availability':'reuse available_after: AR filing date -> close of first exchange session strictly after it; every selected fact and continuity record available by score; an assumption, not measured vendor delivery',
  'primary_dimensions':'ARY only except saleq_gr1 ARQ income-statement single-quarter revenue; ART is never a single quarter',
  'future_TTM_branch':'separate explicit version only: four consecutive fiscal quarters, same lineage/fiscal calendar/currency, finite single-quarter flows; no missing-quarter sum; stocks use end-of-last-quarter level, not sum; ART needs same-field/same-vintage equivalence acceptance before substitution',
  'MR':'MRY/MRQ/MRT retained only as audit context if encountered later; forbidden for historical backward-fill',
  'derived_metadata':'permaticker/fact_owner_key/available_at/currency_metadata_at_snapshot/source_vintage_id come from explicit native adapters and receipts, not falsely asserted raw fundamentals columns; lastupdated is refresh metadata, never first disclosure',
  'vintage':'select latest available actual fiscal period first; reject selected duplicate available vintages or invalid required values; never silently fall back to older facts because the latest is missing',
  'annual_continuity':'actual fiscal-year identifiers consecutive, report-end adjacent gaps 350..380 days, no fiscal calendar change; not adjacent arbitrary rows or 12-row shifts',
  'quarter_continuity':'YYYY-Qn consecutive fiscal indices 4*year+quarter, adjacent actual ends 70..110 days, same quarter one FY apart with end gap350..380; proposed strict native guard differs from author monthly-grid count',
  'currency_and_scale':'same documented reporting currency and monetary scale for all selected inputs; snapshot currency is not proof of historical constancy; no mix of USD/filing currency or raw units/millions and no unnecessary FX conversion of same-currency ratios',
  'nonreliance':'reuse selected-fact dependency gate; unknown notices cause local selected-version review, not a permanent ticker/price ban. Asset-specific KHC overlay may alter Assets only, never GP/revenue/NI/OCF without concept-specific evidence.',
  'missingness':'no general zero fill/ffill/interpolate. Monthly reuse of an already-known fact is explicit as-of carry, not fabrication of missing fiscal periods. Known provider-imputed zeros retained with warning; cannot equate to a reported economic zero.',
  'staleness':'primary plan follows existing AssetGrowth as-of carry until superseded; expose fact age. Do not silently import author max18-month or choose a new cutoff by outcomes; any new staleness rule needs controller freeze.',
  'direction':'retain source original, theme component and effective-theme direction layers independently; author effective direction is subtheme_sign*theme_sign*factor_sign; use source-based native proposal once only after controller freeze; no score generated here',
  'native_vs_author':'JKP author monthly grid, count>h, annual/quarter merge and +4month/max18 public-date model are not silently reproduced by fiscal AR branch; OSAP +6month/carry also remains distinct',
  'unavailable_not_global_blocks':['class/company ME certification','analyst estimates','option observations','securities lending','industry or size attribution when not used']}

 config={
 'gp_at':dict(family='profitability',formula='GP_f / Assets_f',fields=['gp','revenue','cor','assets'],guards='Assets>0; GP finite, negative GP allowed; direct GP preferred, otherwise Revenue-CoR only when both present; no invented CoR',history=1,ops=['same_fact_ratio','ordered_gp_helper'],shared=['RAW_HELPER_PATHS','SAFE_DIV_1'],ranges=[(4788,4813),(6234,6239)],status='READY_NATIVE_PLAN_PENDING_REAL_NUMERIC_ACCEPTANCE',holds=[]),
 'gp_atl1':dict(family='profitability',formula='GP_f / Assets_(f-1)',fields=['gp','revenue','cor','assets'],guards='prior Assets>0; current GP finite, negative GP allowed; same GP helper; two consecutive FYs',history=2,ops=['lagged_fiscal_ratio','ordered_gp_helper'],shared=['RAW_HELPER_PATHS','SAFE_DIV_4'],ranges=[(6392,6411),(4788,4813)],status='READY_NATIVE_PLAN_PENDING_REAL_NUMERIC_ACCEPTANCE',holds=[]),
 'OPLeverage':dict(family='operating_cost_leverage',formula='(CoR_f + SGNA_f[missing->0]) / Assets_f',fields=['cor','sgna','assets'],guards='Assets>0; CoR must be finite/present; only missing SGNA can become 0 under this explicit source version; never fill CoR; no abs(cost)',history=1,ops=['same_fact_ratio','authorized_component_zero'],shared=[],ranges=[],status='READY_NATIVE_PLAN_WITH_DECLARED_SOURCE_ZERO_POLICY',holds=['H_VENDOR_ZERO_PROVENANCE']),
 'ocf_at':dict(family='cash_flow',formula='NCFO_f / Assets_f [direct-OANCF-like branch only]',fields=['ncfo','assets'],guards='Assets>0; NCFO finite including zero/negative; missing CFO HOLD, do not proxy NI+DP or free cash flow',history=1,ops=['same_fact_ratio','direct_cfo_branch'],shared=['RAW_HELPER_PATHS','SAFE_DIV_3'],ranges=[(4924,4945),(6805,6811)],status='READY_DIRECT_CFO_NATIVE_PLAN_PENDING_REAL_NUMERIC_ACCEPTANCE',holds=['H_CFO_FIELD_SCOPE']),
 'oaccruals_at':dict(family='operating_accruals',formula='(NI_EX_f - CFO_f) / Assets_f [source cash-flow branch]',fields=['netinc','netinccmn','netincdis','ncfo','assets'],guards='Assets>0; NI_EX/CFO finite, negative accrual allowed; no blind NetInc-NetIncDis; two FYs retained for author count>12 history distinction; balance-sheet fallback not yet supported',history=2,ops=['approved_income_scope_helper','accrual_cashflow_branch','same_fact_ratio'],shared=['RAW_HELPER_PATHS','SAFE_DIV_1','RAW_GRID_AND_SOURCE'],ranges=[(4883,4940),(6273,6278)],status='LOCAL_HOLD_INCOME_SEMANTICS',holds=['H_NI_NIX_SCOPE']),
 'oaccruals_ni':dict(family='operating_accruals',formula='(NI_EX_f - CFO_f) / abs(NI_INCL_f)',fields=['netinc','netinccmn','netincdis','ncfo'],guards='abs(NI_INCL)>0; negative NI_INCL allowed; NI_EX/CFO finite; no epsilon or zero-profit .01 replacement; same two-FY gate as OACC numerator',history=2,ops=['approved_income_scope_helper','accrual_cashflow_branch','absolute_nonzero_ratio'],shared=['RAW_HELPER_PATHS','SAFE_DIV_2','RAW_GRID_AND_SOURCE'],ranges=[(4883,4940),(6273,6278)],status='LOCAL_HOLD_INCOME_SEMANTICS',holds=['H_NI_NIX_SCOPE']),
 'debt_at':dict(family='book_debt_leverage',formula='VendorDebtIncludingLeases_f / Assets_f [explicit native branch]',fields=['debt','debtc','debtnc','assets'],guards='Assets>0; Debt>=0 finite, reported/vendor-zero provenance separate; debt missing is not zero; never total Liabilities or ME substitution',history=1,ops=['same_fact_ratio','documented_debt_scope'],shared=['RAW_HELPER_PATHS','SAFE_DIV_1'],ranges=[(4790,4798),(6260,6266)],status='READY_NATIVE_DEBT_PLAN_THEME_DIRECTION_SOURCE_RESOLVED',holds=['H_DEBT_SCOPE','H_VENDOR_ZERO_PROVENANCE']),
 'sale_gr1':dict(family='revenue_growth',formula='Revenue_f / Revenue_(f-1) - 1',fields=['revenue'],guards='prior Revenue>0; current Revenue>=0, zero current valid -1; two consecutive actual FYs; missing/negative inputs excluded, no REVT fallback invented',history=2,ops=['consecutive_fiscal_growth'],shared=['GROWTH','RAW_HELPER_PATHS'],ranges=[(4960,4978),(6144,6163),(6210,6214)],status='READY_NATIVE_PLAN_PENDING_REAL_NUMERIC_ACCEPTANCE',holds=['H_VENDOR_ZERO_PROVENANCE']),
 'saleq_gr1':dict(family='quarter_revenue_growth',formula='SingleQuarterRevenue_(Y,Q) / SingleQuarterRevenue_(Y-1,Q) - 1',fields=['revenue'],guards='prior same-quarter revenue>0; current>=0; five consecutive fiscal-quarter records; all record availability known. Endpoint amounts only enter formula; intermediate missing amounts are not invented. YTD/ART cannot substitute.',history=5,ops=['fiscal_quarter_index','single_quarter_flow','same_quarter_yoy'],shared=['QTR_FLOW','QUARTERLY_SALES_GROWTH'],ranges=[(3909,3950),(6750,6759)],status='READY_ARQ_PLAN_SINGLE_QUARTER_BASIS_REQUIRES_NUMERIC_ACCEPTANCE',holds=['H_QUARTER_BASIS']),
 'at_gr1':dict(family='asset_investment_growth',formula='Assets_f / Assets_(f-1) - 1',fields=['assets'],guards='prior Assets>0; current Assets>=0; exact existing D AssetGrowth selection/vintage/currency/nonreliance and two-FY rules for native alias branch',history=2,ops=['delegate_accepted_asset_growth_if_exact_binding'],shared=['GROWTH','RAW_HELPER_PATHS'],ranges=[(4960,4978),(6144,6154),(6210,6214)],status='CONDITIONAL_NATIVE_RAW_ALIAS_TO_ACCEPTED_ASSETGROWTH_NO_RECOMPUTE_AUTHORIZED',holds=['H_ALIAS_CONFIG_EQUALITY']),
 'capx_gr1':dict(family='capital_investment_growth',formula='GrossCAPX_f / GrossCAPX_(f-1) - 1',fields=['capex'],guards='prior gross CAPX>0; current gross CAPX>=0, zero current gives -1; one-year growth not CAGR. Author helper itself only guards lag, not negative current CAPX; native nonnegative gross-flow domain is distinct. Vendor net Capex is not gross CAPX; no abs() or sign flip approved.',history=2,ops=['approved_gross_capx_helper','consecutive_fiscal_growth'],shared=['GROWTH'],ranges=[(4960,4978),(6144,6163),(6210,6214)],status='LOCAL_HOLD_GROSS_CAPX_VS_VENDOR_NET_FLOW',holds=['H_CAPX_NET_GROSS_SIGN','H_VENDOR_ZERO_PROVENANCE']),
 'capx_gr2':dict(family='capital_investment_growth',formula='GrossCAPX_f / GrossCAPX_(f-2) - 1',fields=['capex'],guards='prior gross CAPX>0; current gross CAPX>=0, zero current gives -1; three consecutive FY records, finite endpoint amounts required, intermediate FY metadata cannot be missing; not annualized. Author helper does not itself remove negative current CAPX. Same gross/net/sign HOLD as capx_gr1.',history=3,ops=['approved_gross_capx_helper','consecutive_fiscal_growth'],shared=['GROWTH'],ranges=[(4960,4978),(6740,6747)],status='LOCAL_HOLD_GROSS_CAPX_VS_VENDOR_NET_FLOW',holds=['H_CAPX_NET_GROSS_SIGN','H_VENDOR_ZERO_PROVENANCE'])}
 specs=[];excerpts=[]
 for sid in IDS:
  key=sid.split(':')[-1];c=config[key];card=cards[sid];row=matrix[sid];q=queue[sid]
  if sid.startswith('OSAP'):
   original=card['definition']['precise_implementation_formula'];direction=card['definition']['direction'];src=Path(card['sources']['implementation']['local_path']);assert sha(src)==card['sources']['implementation']['sha256'];refs=[source_ref(src,28,53)];version=card['sources']['implementation']['commit'];author_timing=card['availability']['author_assumption_and_limits']
   direction_variants=[dict(id='OSAP_SignalDoc',sign=int(direction['Sign']),standalone_direction=True,basis='frozen source-card direction')];selected_direction=int(direction['Sign'])
  else:
   original=card['formula']['catalog_version_expression'];direction=card['direction'];refs=[source_ref(AUX,x,y) for x,y in c['ranges']];version=card['source_version'];author_timing='JKP shared PUBLIC_DATE_MODEL + ANNUAL_QUARTER_MERGE; monthly-grid counts and original helper fallbacks retained in author definition, not claimed reproduced by native AR branch'
   direction_variants=[]
   if 'original_expected_sign' in direction:direction_variants.append(dict(id='original_factor_details',sign=int(direction['original_expected_sign']),standalone_direction=True,basis='frozen source card original_expected_sign; workbook row '+str(card['source_locator'].get('factor_details_row'))))
   theme=direction.get('current_theme_factor_sign',direction.get('current_author_theme_sign'))
   if theme is not None:direction_variants.append(dict(id='current_theme_component_factor',sign=int(theme),standalone_direction=False,basis='component factor_sign alone is NOT the final direction'))
   tr=themes[key];effective=int(tr['subtheme_sign'])*int(tr['theme_sign'])*int(tr['factor_sign'])
   direction_variants.append(dict(id='current_effective_theme_v1.0',sign=effective,standalone_direction=True,components={x:int(tr[x]) for x in ['subtheme_sign','theme_sign','factor_sign']},basis='author load_themes product, aux_functions.py:10047,10073',theme_csv_line=tr['csv_line']))
   selected_direction=int(direction.get('original_expected_sign',effective))
   assert selected_direction==effective,(sid,'actual direction disagreement requires local HOLD before default')
   refs.append(source_ref(AUX,10040,10075))
  excerpts.extend([{'source_id':sid,**ref} for ref in refs])
  monetary=[{'field':'fundamentals.'+f,**fields[f]} for f in c['fields']]
  defs={'source_id':sid,'name_zh':row['name'],'source_version':version,'economic_type':c['family'],
    'selection_reason':'available accounting dependencies and distinct economic/window type; no historical return/IC/t-stat used',
    'catalog_membership':{'in_1153':True,'A_support_status':row['data_support_status'],'A_queue_batch':q['recommended_batch'],'A_execution_units':q['execution_units']},
    'author_definition':{'expression':original,'direction_metadata':direction,'direction_variants':direction_variants,'availability':author_timing,
      'shared_contract_ids':c['shared'],'shared_contracts':[shared[x] for x in c['shared']], 'code_evidence':refs},
    'proposed_native_version':'Sharadar_native_'+key+('_ARQ_' if key=='saleq_gr1' else '_ARY_')+'definition_plan_v1',
    'native_expression':c['formula'],'raw_unit':'dimensionless decimal financial ratio/growth, not percent; native financial totals in same reporting currency units',
    'native_dimension':'ARQ' if key=='saleq_gr1' else 'ARY','ART_policy':'not used in this primary branch; distinct TTM version only after explicit four-quarter/vintage mapping',
    'minimum_independent_reports':c['history'],'history_unit':'consecutive fiscal quarters' if key=='saleq_gr1' else 'actual fiscal annual reports',
    'input_fields':monetary,'metadata_fields':['permaticker','ticker','dimension','date','reportperiod','fiscalperiod','currency_metadata_at_snapshot','available_at','fact_owner_key','source_vintage_id','source_path'],
    'guards':c['guards'],'readiness':c['status'],'local_hold_ids':c['holds'],'operators':c['ops'],
    'score_direction_default':selected_direction,
    'direction_resolution':'source layers preserved; final theme direction uses full author product and matches original sign where available; controller still freezes native definition before scoring, no efficacy claim',
    'scope':'direct native entity facts; financial totals, never split-adjust as per-share values; no class/company ME dependency',
    'author_equivalence':False,'numerically_validated':False,'effects_evaluated':False,
    'source_vs_native_differences':['AR filing-time assumption instead of author fixed public-date model','actual fiscal periods instead of expanded-month row shifts','no automatic annual/quarter/TTM merged value or author helper fallback not supported here','native class/lineage, reporting currency and local nonreliance gates instead of implied global source identities'],
    'representative_real_acceptance_plan':{'status':'PLAN_NOT_EXECUTED','native_examples':['SHARADAR:199059/AAPL','SHARADAR:198508/MSFT','SHARADAR:196754/NVDA','SHARADAR:165518/KHC'],
      'identity_basis':'native IDs previously observed in accepted first-pair sources; new-field coverage not checked in this task','periods':'at least 3 distinct score months spanning two actual fiscal updates; one pre-disclosure and one after conservative availability; no final-effect access needed',
      'independent_reference':'trace original field values/currency/vintage and use Decimal formula outside production kernel; compare values and exclusion sets; no same-function-twice verification',
      'edge_cases':['normal values','zero/negative denominator and allowed negative numerator','missing required field/quarter','future AR and MR rejected','selected duplicate vintage','currency/fiscal-calendar change','known concept-specific nonreliance versus unrelated fact remains usable'],
      'scope_specific':c['guards'],'data_loading':'future separately dispatched bounded extraction only, no raw-data or numeric run authorized here'}}
  specs.append(defs)
 dump('specs.json',dict(version='next_financial_specs_v1',status='DRAFT_PENDING_CONTROLLER_DEFINITION_ACCEPTANCE',source_id_count=12,common_contract=common,specs=specs))
 dump('source_code_evidence.json',excerpts)
 dump('real_numeric_acceptance_plan.json',{'status':'PLAN_NOT_EXECUTED','per_source':[{**s['representative_real_acceptance_plan'],'source_id':s['source_id'],'native_version':s['proposed_native_version']} for s in specs],'stop_before_effects':True,'new_real_data_read_authorized_by_this_file':False})
 issues=[
  dict(id='H_NI_NIX_SCOPE',severity='HIGH_LOCAL_FORMULA_HOLD',status='OPEN',sources=['JKP153:oaccruals_at','JKP153:oaccruals_ni'],fact='JKP NI_EX is coalesce IB, NI-XIDO, PI-TAX-minority; NIX differs. Sharadar netinc is parent profit before preferred dividends; netinccmn is common; netincdis is loss(income) from disposal.',evidence=[source_ref(AUX,4883,4930),{**fields['netinc']},{**fields['netinccmn']},{**fields['netincdis']}],impact='Cannot identify NI_EX or NIX by subtracting a similarly named field; do not emit real accrual values under source name until scoped.',owner='controller coordinates concept review; next financial implementer after acceptance',closure='explicit signed discontinued/extraordinary/noncontrolling/preferred-dividend bridge with primary field examples, or approve separately named native measure; no blind netinc-netincdis'),
  dict(id='R_DIRECTION_COMPONENT_CONFUSION_RESOLVED',severity='RESOLVED_DEFINITION_RECORD',status='CLOSED_LOCALLY_BY_PINNED_SOURCE',sources=['JKP153:oaccruals_at','JKP153:oaccruals_ni','JKP-EXT251:debt_at'],fact='Initial card-level comparison of original sign -1 versus factor_sign +1 was incomplete. Author load_themes multiplies subtheme_sign*theme_sign*factor_sign. All three effective directions are -1; accrual original expected signs agree.',evidence=[source_ref(AUX,10040,10075),{'path':str((CAT/'literature/sources/jkp/src/jkp/data/resources/themes/themes.csv').resolve()),'rows':[107,108,279]}],impact='No unresolved direction conflict remains for these selected sources; component +1 is not an independently executable opposite-signed factor. Metadata layers remain separate.',owner='D definition task; controller acceptance pending',closure='Observed fixed source product resolves issue; source cards and A matrix remain unchanged; no effect-dependent flip performed'),
  dict(id='H_CAPX_NET_GROSS_SIGN',severity='HIGH_LOCAL_FORMULA_HOLD',status='OPEN',sources=['JKP153:capx_gr1','JKP153:capx_gr2'],fact='Sharadar capex is net inflow/outflow including acquisition AND disposal; original CAPX growth denominator is positive gross capital expenditure convention.',evidence=[{**fields['capex']},source_ref(AUX,4960,4978)],impact='Neither abs(capex) nor -capex proves gross author CAPX; sign flip loses disposal/netting semantics',owner='controller/CFO field reviewer',closure='identify a supported gross CAPX source or approve separately named net-investment growth; validate amount/sign and provider-zero provenance on bounded real samples'),
  dict(id='H_DEBT_SCOPE',severity='MEDIUM_SOURCE_EQUIVALENCE_AND_SCORE_HOLD',status='OPEN',sources=['JKP-EXT251:debt_at'],fact='Author DEBT uses sum_sas(DLTT,DLC). Vendor Debt includes capital AND operating leases. Theme component factor_sign +1 is not final direction; full product -1 is source-resolved.',evidence=[source_ref(AUX,4790,4798),source_ref(AUX,6260,6266),{**fields['debt']}],impact='explicit lease-inclusive native ratio can be planned, but no automatic equivalence to author debt amount',owner='controller',closure='accept lease-inclusive native version or review matching source components; inherited effective direction -1 still needs native experiment freeze; do not use Liabilities/ME'),
  dict(id='H_QUARTER_BASIS',severity='MEDIUM_LOCAL_INPUT_ACCEPTANCE',status='OPEN_UNVERIFIED',sources=['JKP153:saleq_gr1'],fact='ARQ is documented quarterly but no new real single-quarter revenue values checked; YTD/ART cannot be treated as single quarter.',evidence=[{**fields['dimension']},{**fields['revenue']},source_ref(AUX,3909,3950),source_ref(AUX,6750,6759)],impact='native ARQ plan exists, real calculation waits for single-quarter and fiscal-continuity checks',owner='next bounded input/numeric task',closure='verify real ARQ income-quarter basis, five fiscal records, availability and FY-change exclusions'),
  dict(id='H_CFO_FIELD_SCOPE',severity='LOW_NATIVE_BRANCH_LIMIT',status='OPEN_UNVERIFIED',sources=['JKP153:ocf_at'],fact='Vendor NCFO includes continuing and discontinued operating activities. Only direct-CFO native branch is planned; author NI/working-capital fallback omitted.',evidence=[{**fields['ncfo']},source_ref(AUX,4924,4945)],impact='missing NCFO remains local missing, not NI+DP substitute',owner='next numeric reviewer',closure='bounded real cash-flow statement reconciliation and explicit native branch acceptance'),
  dict(id='H_VENDOR_ZERO_PROVENANCE',severity='MEDIUM_DATA_WARNING_NOT_GLOBAL_BLOCK',status='OPEN_UNVERIFIED',sources=['OSAP:2026.10:OPLeverage','JKP-EXT251:debt_at','JKP153:sale_gr1','JKP153:capx_gr1','JKP153:capx_gr2'],fact='Metadata explicitly says some unavailable financial items are vendor-imputed as zero. A zero token alone cannot establish reported economic zero.',evidence=[{**fields[x]} for x in ['cor','sgna','revenue','debt','capex']],impact='retain field-specific warning; do not fabricate origin or make every financial factor globally fail',owner='future input adapter/numeric task',closure='carry origin known/unknown flags; independently check representative zeros, reject only uses needing unproved distinction'),
  dict(id='H_ALIAS_CONFIG_EQUALITY',severity='LOW_ALIAS_NOT_YET_ACCEPTED',status='OPEN_PENDING_CONTROLLER_ALIAS_CHECK',sources=['JKP153:at_gr1'],fact='Proposed strict ARY native branch can use already-accepted AssetGrowth raw values only when every input/code/universe/time/missing/nonreliance rule matches; author JKP is still distinct.',evidence=[{'path':str((D/'factor_specs.json').resolve()),'locator':'factors.AssetGrowth'},{'path':str((D/'calculator.py').resolve()),'locator':'calculate_one/bound_features AssetGrowth branch'}],impact='do not rebuild 192 months merely for a new source ID; do not call native reuse author replication',owner='controller',closure='approve exact native configuration fingerprint and branch identity; preserve both source IDs and source direction metadata'),
  dict(id='R_BEACON_INTERFACE_UNVERIFIED',severity='RECORDING_CAPABILITY_GAP',status='OPEN_NOT_A_RESEARCH_DATA_BLOCK',sources=IDS,fact='Current enabled tool inventory exposes no Beacon-named project tool. Actual Beacon version/project capability was not verified; no external records were written.',evidence=[{'method':'enabled ALL_TOOLS name/description search for Beacon','matches':0}],impact='task evidence and issues recorded locally; controller remains sole formal acceptance record',owner='controller/tooling owner',closure='verify supported Beacon project interface before any migration or external write; no claim automatic record/interception is active')]
 dump('issues.json',issues)
 # No whole-factor aliases claimed merely from economic names or shared low-level arithmetic.
 aliases={'whole_factor_aliases':[],'conditional_native_alias':[{'source_id':'JKP153:at_gr1','existing_native_factor':'AssetGrowth','decision':'PROPOSED_EXACT_CONFIG_REUSE_ONLY','requires':['same assets input snapshot and code binding','same v2 eligibility and native keys','same score clock and availability','same two-FY selection/currency/zero/notice rules','same raw and direction representation'],'author_equivalence':False}],
  'not_aliases':[{'members':['JKP153:gp_at','JKP153:gp_atl1'],'reason':'current versus beginning assets denominator'}, {'members':['JKP153:sale_gr1','JKP153:saleq_gr1'],'reason':'annual total versus same fiscal single quarter'}, {'members':['JKP153:capx_gr1','JKP153:capx_gr2'],'reason':'one versus two actual fiscal years, neither annualized'}, {'members':['JKP153:oaccruals_at','JKP153:oaccruals_ni'],'reason':'assets versus absolute NIX, different denominator guards'}, {'members':['factor_sign_component:+1','effective_theme_direction:-1'],'reason':'different metadata layers, not opposing standalone factor versions; author source product must be applied once; no silent overwrite or double orientation'}],
  'cache_policy':'Only exact expression + selected fact set + source snapshot + unit/currency + time/version/missing policy equality permits raw cache reuse; primitive sharing is not factor deduplication.'}
 dump('dependency_alias_plan.json',aliases)
 operators=[
  {'id':'available_after','action':'REUSE_EXACT_ACCEPTED_FUNCTION','source':source_ref(P/'研究框架/sharadar_adapter.py',12,25),'limits':'date-only conservative session-after filing rule; not true vendor timestamp'},
  {'id':'fiscal_annual_validation','action':'REUSE_GUARDS_AS_PATTERN_NOT_CALL_ASSET_FORMULA','source':source_ref(P/'研究框架/sharadar_adapter.py',60,101),'new_work':'parameterize required independent FY count and dependent fields; one-report ratios must not inherit an unnecessary two-FY requirement'},
  {'id':'concept_scoped_reliability','action':'REUSE_PATTERN_WITH_CONCEPT_SCOPE','source':source_ref(P/'研究框架/sharadar_assets.py',7,38),'new_work':'fact+concept vintage keys and local hold; never apply Assets numeric overlay to another concept'},
  {'id':'native_keys_and_shared_score_export','action':'REUSE_ACCEPTED_D_BOUNDARY_AFTER_NUMERIC_ACCEPTANCE','source':{'path':str((D/'calculator.py').resolve()),'sha256':sha(D/'calculator.py'),'functions':['guard','score_features']},'new_work':'new financial registry versions require explicit extension in a new module, not edits to frozen D registry'},
  {'id':'asof_financial_fact_selector','action':'NEW_PLANNED','signature':'select_facts(fact_rows, native_key, required_fields, dimension, fiscal_rule, score_clock, concept_notices) -> selected_facts|local_HOLD','guards':['no MR','all selected availability known','latest fiscal period before value-quality fallback','duplicate vintage','currency/scale/lineage']},
  {'id':'same_fact_ratio_and_lagged_ratio','action':'NEW_SMALL_NUMERIC_OPERATORS_PLANNED','signature':'safe_ratio(numerator, denominator, denominator_mode, numerator_domain) -> raw|reason','guards':['source-specific nonzero/positive/abs modes','finite values','no epsilon','no universal abs or zero fill']},
  {'id':'consecutive_fiscal_growth','action':'NEW_GENERALIZED_FROM_ACCEPTED_ASSET_RULE','signature':'fiscal_growth(field, horizon_fy, consecutive_periods, known_at) -> ratio_minus_one|reason','guards':['two reports for1FY, three reports for2FY','not CAGR','do not shift calendar-expanded rows']},
  {'id':'single_quarter_flow_and_ttm','action':'NEW_PLANNED_NOT_MERGED_WITH_ARY','signature':'single_quarter(...); complete_four_quarter_sum(...)','guards':['no ART as single quarter','only documented YTD conversion','explicit FY/currency continuity','Q4 YTD fallback distinct from strict native4Q version']},
  {'id':'approved_income_scope_helper','action':'HOLD_NO_IMPLEMENTATION_UNTIL_H_NI_NIX_SCOPE_RESOLVED','guards':['keep NI_EX/NIX/parent/common/discontinued distinct','no guessed sign of netincdis']},
  {'id':'approved_gross_capx_helper','action':'HOLD_NO_IMPLEMENTATION_UNTIL_H_CAPX_NET_GROSS_SIGN_RESOLVED','guards':['no abs or blind sign flip','net acquisition/disposal is not gross capital expenditure']},
  {'id':'native_financial_output','action':'NEW_SCHEMA_PLAN','columns':['source_id','native_definition_version','direction_version','period_id','security_id','fact_owner_key','raw_value','oriented_value','source_representation','signal_available_at','latest_input_available_at','selected_fiscalperiods','selected_reportperiods','input_vintage_refs','currency','unit','quality_status','exclusion_reason','warning_flags'],'forbidden':['forward_return','label_status','future_exit','outcome_selected_weights']}]
 dump('implementation_plan.json',dict(status='PLAN_ONLY_NOT_FACTOR_EXECUTION',operators=operators,order=['resolve concept/sign H_LOCAL items independently','new bounded ARY/ARQ field adapter and selected-fact provenance','independent real numeric examples per spec','controller accepts exact definitions and config aliases','new frozen effect contract only after numeric acceptance'],economic_selection_not_return_selection=True))

 # A small number of explicit artificial arithmetic/calendar examples only.
 examples=[]
 def eg(name,inputs,expected,assertion):
  assert assertion;examples.append({'kind':'EXPLICIT_ARTIFICIAL_NOT_REAL_RESEARCH','name':name,'inputs':inputs,'expected':expected,'passed':True})
 eg('current_vs_beginning_assets',{'gp':'40','current_assets':'200','prior_assets':'160'},{'gp_at':'0.2','gp_atl1':'0.25'},Decimal(40)/200==Decimal('.2') and Decimal(40)/160==Decimal('.25'))
 eg('signed_accrual_and_absolute_profit_denominator',{'NI_EX':'10','CFO':'16','Assets':'200','NIX':'-8'},{'oacc_at':'-0.03','oacc_ni':'-0.75','note':'symbolic approved income concepts only, no vendor mapping claimed'},(Decimal(10)-16)/200==Decimal('-.03') and (Decimal(10)-16)/abs(Decimal(-8))==Decimal('-.75'))
 eg('annual_revenue_zero_negative_denominator',{'current':'90','prior':'100','invalid_prior':['0','-5']},{'raw_growth':'-0.1','invalid_prior':'HOLD'},Decimal(90)/100-1==Decimal('-.1') and not Decimal(0)>0 and not Decimal(-5)>0)
 eg('quarter_continuity_and_TTM_distinct',{'same_quarter_values':['50','60'],'quarters':[10,20,30,40],'missing_quarter':[10,20,None,40]},{'yoy':'0.2','TTM':100,'missing_q':'HOLD_NO_COMPLETE_TTM'},Decimal(60)/50-1==Decimal('.2') and sum([10,20,30,40])==100 and None in [10,20,None,40])
 eg('book_debt_zero_not_missing',{'debt':'0','assets':'100','missing_debt':None},{'reported_zero_ratio':'0','missing_debt':'HOLD_NOT_ZERO'},Decimal(0)/100==0 and None != 0)
 eg('fiscal_identifiers_not_two_arbitrary_rows',{'years':[2020,2022],'valid_years':[2021,2022]},{'gap':'HOLD','adjacent':'eligible_for_other_checks'},2022-2020!=1 and 2022-2021==1)
 sessions=['2018-02-16','2018-02-20','2018-02-21'];filing='2018-02-16';after=next(x for x in sessions if x>filing)
 eg('date_only_filing_holiday_calendar',{'illustrative_sessions':sessions,'filing':filing},{'available':'2018-02-20T21:00:00+00:00','before_this':'not usable','note':'explicit miniature mechanism list, not observed vendor delivery'},after=='2018-02-20')
 eg('capex_abs_loses_economic_sign',{'source_net_outflow':'-30','source_net_inflow':'30'},{'abs_equal':True,'gross_CAPX_equivalence':False,'decision':'HOLD'},abs(Decimal(-30))==abs(Decimal(30)))
 dump('illustrative_checks.json',dict(status='PASS_8_ARTIFICIAL_EXAMPLES_ONLY',examples=examples,real_factors_generated=False,labels_or_IC_generated=False))

 # Static definition completeness is separate from program/numeric/efficacy acceptance.
 assertions=[]
 def ck(name,ok):
  assert ok,name;assertions.append(dict(check=name,passed=True))
 ck('twelve_existing_1153_source_ids',len(specs)==12 and len(set(IDS))==12 and set(IDS)<=matrix.keys())
 ck('all_in_queue',set(IDS)<=queue.keys())
 ck('no_market_equity_analyst_option_lending_dependencies',all(not any(t in str(s['input_fields']).lower() for t in ['marketcap','analyst','borrow','option']) for s in specs))
 ck('source_formula_time_and_guard_present',all(s['author_definition']['expression'] and s['author_definition']['code_evidence'] and s['guards'] and s['minimum_independent_reports']>0 for s in specs))
 ck('actual_field_dictionary_locators',all(f['table']=='fundamentals' and f['line']>0 for s in specs for f in s['input_fields']))
 ck('different_period_denominator_versions_preserved',all(k in IDS for k in ['JKP153:gp_at','JKP153:gp_atl1','JKP153:capx_gr1','JKP153:capx_gr2']))
 ck('direction_layers_preserved_and_full_source_product_used',all([v['sign'] for v in s['author_definition']['direction_variants']]==[-1,1,-1] and s['score_direction_default']==-1 for s in specs if s['source_id'] in ['JKP153:oaccruals_at','JKP153:oaccruals_ni']))
 ck('no_whole_factor_alias_claim_without_config_acceptance',not aliases['whole_factor_aliases'])
 ck('actual_single_quarter_not_annual_or_art',next(s for s in specs if s['source_id']=='JKP153:saleq_gr1')['native_dimension']=='ARQ')
 ck('no_real_numeric_acceptance_claim',all(not s['numerically_validated'] and not s['effects_evaluated'] and not s['author_equivalence'] for s in specs))
 ck('all_local_holds_registered',all(h in {x['id'] for x in issues} for s in specs for h in s['local_hold_ids']))
 ck('readonly_input_files_unchanged',before=={str(p):sha(p) for p in INPUTS})
 dump('validation.json',dict(status='PASS_DEFINITION_PACKAGE_NOT_NUMERIC_OR_EFFECT_ACCEPTANCE',checks=len(assertions),passed=len(assertions),details=assertions,artificial_examples=8,real_data_loaded=False,real_factors_generated=False,labels_or_effects_read=False))
 records=[dict(timestamp_utc=datetime.now(timezone.utc).isoformat(),local_date='2026-12-01',actor='D Codex child',project=str(PROJECT),task='next_financial_specs_v1',action=action,result=result,formal_state_owner='controller REF_REDACTED',evidence=evidence) for action,result,evidence in [
  ('scope_registered','definition-only,12 dependency-selected IDs; no raw/real numeric/effect work',['specs.json']),
  ('source_and_dictionary_review','identified local concept/capex/debt/quarter/zero/alias issues; closed initial sign-layer confusion by load_themes source product',['issues.json','source_code_evidence.json']),
  ('records_tool_capability_check','no Beacon named tool in current enabled tool inventory; actual version/capabilities unverified, local evidence only',['issues.json:R_BEACON_INTERFACE_UNVERIFIED']),
  ('static_and_illustrative_validation','12 static checks and8 artificial examples pass; no actual financial numbers loaded',['validation.json','illustrative_checks.json']),
  ('stage_handoff','draft definitions and local HOLDs await controller acceptance; no automatic factor execution',['specs.json','implementation_plan.json'])]]
 with (OUT/'work_record.jsonl').open('a') as stream:stream.write(''.join(json.dumps(r,ensure_ascii=False)+'\n' for r in records))
 dump('future_input_binding_plan.json',{'status':'NOT_BOUND_NO_REAL_DATA_READ','logical_table':'fundamentals','primary_dimensions':['ARY','ARQ'],'required_fields':sorted({f['field'] for spec in specs for f in spec['input_fields']}),'existing_asset_extract_limit':'Accepted ARY_assets input establishes Assets-related semantics only; do not assume it contains new GP/Revenue/NCFO/CoR/SGNA/Debt/Capex fields.','future_task':'After controller definition acceptance, owner binds exact approved full-resource snapshot and extracts bounded direct-native AR facts to a new financial table. No new purchase, download or scan is authorized by this plan.','data_paths_hashes':'future input-owner/controller receipt; no guessed new dataset binding'})
 dump('source_manifest.json',dict(status='DRAFT_DEFINITION_PACKAGE_PENDING_CONTROLLER_ACCEPTANCE',command=f'python3 -B "{OUT}/build_specs.py"',source_id_count=12,selection_basis='dependencies and economic/window diversity, never return outcomes',read_scope='A existing support/queue; frozen OSAP/JKP definition cards/shared contracts/source text; field metadata; accepted AssetGrowth code/config only',forbidden_work_not_done=['real raw financial scan','real numeric factor generation','labels','IC','return groups','backtest','new chats/delegation','A/B/C/controller writes','old D edits'],recording='local task evidence; Beacon availability/version unverified; controller remains formal state owner',consumed_source_code=[dict(path=path,sha256=hash_value) for path,hash_value in sorted({(e['path'],e['sha256']) for e in excerpts})],inputs=[dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=before[str(p)]) for p in INPUTS],outputs={f.name:dict(bytes=f.stat().st_size,sha256=sha(f)) for f in OUT.iterdir() if f.is_file() and f.name!='source_manifest.json'}))
 print(json.dumps(dict(status='DRAFT_DEFINITION_PACKAGE_PENDING_CONTROLLER_ACCEPTANCE',source_ids=12,static_checks=len(assertions),artificial_examples=8,local_issue_count=len(issues),real_data_loaded=False),ensure_ascii=False))

if __name__=='__main__':main()
