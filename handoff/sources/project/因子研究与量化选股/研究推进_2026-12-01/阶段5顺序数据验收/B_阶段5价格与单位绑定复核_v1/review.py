"""Metadata/code-only review. Never reads original or cleaned data bodies."""
from pathlib import Path
import json,csv,hashlib,sys,platform
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;S=H.parent;BOARD=S.parents[1];ROOT=BOARD.parent
C=S/'C_阶段5最终用途门槛复核_v1';REG=S/'A_用途合同/final_stage5_registry_v1/effective_data_use_registry.json'
OSAP=next((BOARD/'数据备份/OSAP_2026.10/公式源码/解压源码').glob('CrossSection-*'))/'Signals/pyCode'
B=BOARD/'研究推进_2026-12-01/B_数据适配';M=BOARD/'中控/新中控接手_2026-12-01'
paths=set()
def read(p):
 p=Path(p).resolve()
 if p.suffix not in {'.json','.py','.csv','.md'}:raise RuntimeError('metadata/code only')
 paths.add(p);return p.read_text()
def load(p):return json.loads(read(p))
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def main():
 registry=load(REG);gates=load(C/'use_gates.json');index=load(C/'1153_use_review_index.json');g=next(x for x in gates if x['id']=='USE-GATE-01')
 ids=g['scope_ids'];ready=g['ready_proposal_ids'];assert len(ids)==23 and len(ready)==5
 byid={r['source_id']:r for r in registry};assert all(i in byid for i in ids)
 dictionary=BOARD/'研究数据/Sharadar全历史_2026-12-01/field_dictionary.csv'
 d=list(csv.DictReader(read(dictionary).splitlines()))
 new_spec_path=S/'全局公共清洗多表扩展_v3/production/tables/daily/spec.json';sp=load(new_spec_path)
 for f in sp['fields']:
  if f['name'] in ['ev','marketcap']:assert f['normalized_unit']=='USD' and f['scale_power10']==6
 # Source files are identified explicitly, not by guessed nearest predictor name.
 files={
 'EarningsConservatism':'Placebos/ZZ1_EarningsValueRelevance_EarningsTimeliness_EarningsConservatism.py',
 'EarningsTimeliness':'Placebos/ZZ1_EarningsValueRelevance_EarningsTimeliness_EarningsConservatism.py',
 'EarningsValueRelevance':'Placebos/ZZ1_EarningsValueRelevance_EarningsTimeliness_EarningsConservatism.py',
 'FailureProbability':'Placebos/ZZ2_FailureProbability_FailureProbabilityJune.py',
 **{n:'Placebos/ZZ1_betaRR_betaCC_betaRC_betaCR_betaNet.py' for n in ['betaCC','betaCR','betaRC','betaRR','betaNet']},
 'DivYield':'Placebos/DivYield.py','DivYieldAnn':'Placebos/DivYieldAnn.py'}
 source={}
 for id in ids:
  name=id.split(':')[-1];p=OSAP/files.get(name,'Predictors/'+name+'.py');source[name]=(p,read(p).splitlines())
 extra=[OSAP/'DataDownloads/CRSPMonthly.py',OSAP/'DataDownloads/CRSPDaily.py',OSAP/'DataDownloads/CRSPDistributions.py',
 B/'size_adapter_v1/adapter.py',B/'size_adapter_v1_1/adapter.py',B/'full_vendor_size_v1/build_panel.py',
 S/'B_行情资格规模/interfaces.py',S/'B_行情资格规模/delayed_size_v1/build_panel.py',S/'B_行情资格规模/missing_prices_increment_v1/reader.py',
 S/'全局公共清洗多表扩展_v3/unified_reader.py']
 for p in extra:read(p)
 receipts=[M/'D5_七条用途与原始股价中控验收_v1.json',M/'G4_daily全表清洗中控验收_v1.json',M/'B5_缺价映射增量中控验收_v1.json']
 for p in receipts:load(p)
 # Read context metadata only; histories/bars/checkpoints/panels never opened.
 contract=load(S/'B_全局清洗底座/G4_config_v1/daily_fields.json') if (S/'B_全局清洗底座/G4_config_v1/daily_fields.json').exists() else None
 initial=[bind(p) for p in sorted(paths)];save('input_bindings_before.json',initial)
 save('scope.json',dict(stage=5,only='price/unit effective binding overlay draft; original registry unchanged',ids=ids,priority_ready_ids=ready,source_data_body_reads=0,source_RG_reads=0,factor_values_computed=0,external_models_invoked=0,no_next_stage_authorization=True,source_version='OSAP 9f053398c4995651d822e90d81526d0644c6f3e5',status='DRAFT_PENDING_CONTROLLER_ADOPTION'))
 # role, permitted candidate fields, local disposition, unresolved source requirement
 plan={
 'Price':('absolute_nominal_month_endpoint',['stocks.closeunadj'],'DIRECT_INPUT_WITH_ENDPOINT_TIME_CONDITION','Change prc role to explicitly requested closeunadj, not default close or monthlybar.close. Preserve exact source endpoint, aware signal time, field6 quality, positive finite value; canonical monthend+1sec must not replace unavailable monthend by prior date. BA signed-quote flag absent, formula abs permits unsigned close candidate; project Nasdaq scope differs author fullsample.'),
 'High52':('same_security_adjusted_ratio',['stocks.close'],'CONDITIONAL_ADJUSTED_WINDOW_CONTRACT','Source already computes abs(prc)/cfacpr. Use split/stockdividend adjusted close as candidate P only; never divide again by cfacpr. Confirm relative adjustment event scope and common future scaling cancellation, exact monthly last-nonmissing/max/partial-window and endpoint availability semantics. No fixedsnapshot level called nominal.'),
 'TrendFactor':('adjusted_ratio_PLUS_nominal_filter_PLUS_estimation_inputs',['stocks.close','stocks.closeunadj'],'HELD_ORIGINAL_ESTIMATION_INPUTS','Adjusted daily P feeds MA/P; nominal monthly abs(prc)>=5 must bind closeunadj. Source estimation also uses NYSE size breakpoints and three-exchange training returns/ME before shifted coefficients. Current historical Nasdaq-only qualification is not this author estimation universe. Price role correction does not close these historical estimator inputs; no silent Nasdaq-only replacement.'),
 'DolVol':('monthly_nominal_endpoint_times_nominal_volume_millions',['stocks.closeunadj','stocks.volume'],'HELD_MONTHLY_VOLUME_UNIT_BRIDGE','Author monthly vol is divided1e6 in CRSPMonthly. Need source-equivalent monthly nominal volume in million shares paired with nominal month endpoint; summing fixedsnapshot adjusted daily volume then multiplying endpoint close is not invariant across intramonth splits. Nominal volume conversion/aggregation and endpoint timing not verified.'),
 'Illiquidity':('daily_dollar_volume_pair_AND_historical_return',['stocks.close','stocks.volume','stocks.closeunadj'],'HELD_DAILY_VOLUME_AND_RETURN_WINDOW','Daily CRSP vol has no monthly1e6 transform. Same-day adjusted price/reciprocally adjusted volume may preserve turnover ONLY with verified multiplier/reciprocity and same unit. Never pair closeunadj with adjusted volume silently. Historical daily return windows need own C-scoped rights/availability, source12-month/zero/inf rules; future C planQA not blanket release.'),
 'BMdec':('nominal_price_times_same_class_endpoint_shares',['stocks.closeunadj'],'HELD_ME_ENTITY_UNITS','Bind December endpoint nominal price with same class/time reported share unit; author monthly shrout converted to millions, ME millionUSD. Native sharesbas/sharefactor proxy or vendor daily marketcap not automatically source ME; preserve D financial/helper holds.'),
 'DivYield':('event_cash_per_share_over_nominal_price',['stocks.closeunadj'],'HELD_DIVIDEND_AND_ME_SOURCE_ROLES','Use original event divamt/time/type semantics, announcement-known status and exact per-share basis at relevant endpoints. No future C QA as feature; no arbitrary rescaling historical dividends. Source mve size quartile scope still unresolved.'),
 'DivYieldAnn':('event_cash_per_share_over_nominal_price',['stocks.closeunadj'],'HELD_DIVIDEND_SOURCE_ROLES','Nominal denominator candidate does not supply original cash-event per-share units, event knowledge or source month observation rules; historical action input needs scoped approval.'),
 'DivYieldST':('frequency_lagged_cash_per_share_over_nominal_price',['stocks.closeunadj'],'HELD_DIVIDEND_FREQUENCY_AND_UNITS','Need original distcd/frequency-lagged cash events and denominator-compatible share units. Do not infer missingdividends as zero beyond author explicit branches or from unknown rights.'),
 'sfe':('forecast_EPS_over_lagged_nominal_price',['stocks.closeunadj'],'HELD_FORECAST_INPUTS','Needs IBES forecast/statpers/fiscal target/coverage, same EPS share andcurrency basis as December denominator; price alone not sufficient.'),
 'EarningsConservatism':('income_over_nominal_price_times_endpoint_shares',['stocks.closeunadj'],'HELD_FINANCIAL_ME_AND_FUTURE_DEPENDENCY','Same-class nominal ME in author millionUSD must match income unit and entity; source includes future2month returns in regression, so actual availability follows all dependencies. D financial/entity holds unchanged.'),
 'EarningsTimeliness':('income_over_nominal_price_times_endpoint_shares',['stocks.closeunadj'],'HELD_FINANCIAL_ME_AND_FUTURE_DEPENDENCY','Same-class nominal ME and income units/entities jointly required; source future2month return dependency delays availability; no early score from period end. Dholds remain.'),
 'EarningsValueRelevance':('income_and_change_over_nominal_ME',['stocks.closeunadj'],'HELD_FINANCIAL_ME_AND_FUTURE_DEPENDENCY','Income andchange denominator nominal ME must share currency/entity/date; source future2month regression dependencies and annual10year window not released by price route.'),
 'GrAdExp':('NO_ACTIVE_PRC_INPUT_AUXILIARY_SIZE_FILTER',[],'CONDITIONAL_AUXILIARY_ME_ONLY','Active predictor has no prc consumption: it computes from xad and filters by mve_c. Do not impose a prc field substitution merely because original symbol map lists it. Existing ME/entity/financial gates still apply.'),
 'FailureProbability':('nominal_price_cap_PLUS_nominal_ME',['stocks.closeunadj'],'HELD_FINANCIAL_AND_ME_INPUTS','Nominal price is clipped at15 before log; fixedsnapshot adjusted close changes absolute cap. Same-class price*shares units and financial numerators must be joined separately, not vendor reportME by name. D/source helper/time limits remain.'),
 'VolMkt':('monthly_nominal_turnover_over_same_ME',['stocks.closeunadj','stocks.volume'],'HELD_MONTHLY_VOLUME_ME_JOINT_UNITS','Source monthly vol andshrout are both in millions; ratio may cancel common unit scale only when numerator/ME entity andbasis exactly match. Intramonth volume conversion and classME are not established by global daily USD.'),
 'EarningsStreak':('IBES_PRICE_NOT_CRSP_PRC',[],'HELD_WRONG_DENOMINATOR_SOURCE','Active code reads IBES_EPS_Adj.price together with actual/meanest, not CRSP prc. No automatic closeunadj replacement; must preserve same IBES adjustment/currency/per-share andannouncement contract. Existing source map does not prove this feed available.'),
 'REV6':('forecast_revision_over_lagged_nominal_price',['stocks.closeunadj'],'HELD_FORECAST_AND_EPS_BASIS','Original IBES forecast revision and lagged nominal price require exact EPS share/currency/date basis and all7 revision values; no price-only release.')
 }
 for n in ['betaCC','betaCR','betaRC','betaRR','betaNet']:
  plan[n]=('daily_turnover_PLUS_nominal_filters_AND_MARKET_INDEX',['stocks.close','stocks.volume','stocks.closeunadj'],'HELD_MARKET_AGGREGATE_AND_JOINT_UNITS','Source daily illiquidity uses1e6 multiplier; monthly nominal price filters5..1000 and price*shrout weights are separate roles. MarketCapitalization is monthlyMarket.usdval divided July1962 market value (fallback first if missing), not stock daily.marketcap. Preserve source market/universe, return innovations andnested time-window requirements; no perstock cap substitution.')
 rows=[]
 for id in ids:
  n=id.split(':')[-1];role,fields,status,condition=plan[n];p,lines=source[n]
  anchors=[]
  tokens=['prc','cfacpr','shrout','vol','MarketCapitalization','usdval','surp','mve_c']
  for i,l in enumerate(lines,1):
   if any(t in l for t in tokens) and not l.lstrip().startswith('#'):
    anchors.append(dict(line=i,text=l.strip()[:220]))
  # preserve concise evidence references; never duplicate the full definition catalog
  row=dict(source_id=id,original_source_version=byid[id]['original_source_version'],was_one_of_5_ready_proposals=id in ready,input_role=role,proposed_price_fields=fields,disposition=status,scope='THIS_PRICE_UNIT_BINDING_ONLY_NOT_FULL_FACTOR_READINESS',required_conditions=condition,source_code=bind(p),source_line_anchors=anchors[:12],preserve_existing_D_C_holds=True,stage6_numeric_validation='NOT_RUN_NOT_AUTHORIZED',effective=False,controller_adoption_required=True)
  rows.append(row)
 assert set(plan)=={i.split(':')[-1] for i in ids}
 assert 'cfacpr' in '\n'.join(source['TrendFactor'][1]) and not any('prc' in l and not l.lstrip().startswith('#') for l in source['GrAdExp'][1])
 assert "df[\"price\"]" in '\n'.join(source['EarningsStreak'][1])
 save('price_use_binding_overlay_draft.json',dict(version='B-price-unit-overlay-draft-v1',base_registry=bind(REG),upstream_use_gates=bind(C/'use_gates.json'),status='DRAFT_NOT_EFFECTIVE',entries=rows,global_registry_mutated=False,no_original_definitions_replaced=True))
 save('five_ready_review.json',[r for r in rows if r['source_id'] in ready])
 monetary=[x['source_id'] for x in registry if any(f in x['original_fields'] for f in ['daily.ev','daily.marketcap'])]
 assert len(monetary)==125
 save('daily_money_use_index.json',dict(source_registry=bind(REG),source_ids=monetary,entries=125,existing_ready_proposal_count=sum('PROPOSED_DATA_READY' in next(y for y in index if y['source_id']==i)['current_proposal'] for i in monetary),purpose='References only; no copied factor definitions; same unit route guard across existing daily monetary consumers'))
 price_units=[r for r in d if r['table']=='stocks' and r['indicator'] in ['close','closeadj','closeunadj','volume']]
 money_units=[r for r in d if r['table']=='daily' and r['indicator'] in ['ev','marketcap']]
 save('field_basis_evidence.json',dict(dictionary=bind(dictionary),stock_fields=price_units,daily_fields=money_units,new_daily_spec=bind(new_spec_path),new_monetary_fields=[{k:f[k] for k in ['name','source_unit','normalized_unit','scale_power10','currency_basis']} for f in sp['fields'] if f['name'] in ['ev','marketcap']]))
 save('money_handoff_contract_draft.json',dict(status='DRAFT_NOT_PRODUCTION_ADOPTED',routes=[
 dict(version='legacy-raw-daily-million-v1',input='frozen original daily marketcap / selected source_marketcap_millions',input_unit='USD millions',scale_to_output_power10=6,output_unit='USD',existing_output='vendor_reported_marketcap_snapshot_USD',change='NONE; old correct builder retains source binding'),
 dict(version='common-daily-USD-v3',input='global cleaned daily.ev/marketcap',input_unit='USD',source_to_normalized_already_power10=6,additional_scale_to_USD=0,output_unit='USD',change='No direct handoff into million-expecting old builder; explicit new version adapter needed'),
 dict(version='existing-size-panels-USD',input='canonical/delayed vendor_reported_marketcap_snapshot_USD',input_unit='USD',additional_scale_to_USD=0,change='keep canonical and192bound delayedclock selection separate; no double multiply')],
 forbidden=['unversioned daily.marketcap unit inference by samecolumnname','common USD passed as source_marketcap_millions','double1e6','global date/lastupdated interpreted actual availability','calling vendor snapshot exact company/classME'],
 historical_selection='retain sourceordinal/snapshot/actual publicationNULL, separate modeled clock if approved, latestavailable first then quality/staleness; no fallback oldergood',
 note='Only source normalization scale6 and consumer handoff scale0 are different stages; not an existing output fault'))
 save('rolling_price_input_contract_draft.json',dict(status='DRAFT_PENDING_SCOPED_VALIDATION',
 identity='same native class, same snapshot, no asof external ID guess',
 raw_nominal='closeunadj source endpoint in USD/event-date share; explicit reader fields=(closeunadj,), actualendpoint retained, not generic monthlybar.close',
 adjusted_ratio='close only as adjustedP candidate; no second cfacpr; do not substitute closeadj (adds cash/spinoff). Source event-scope equivalence must be checked',
 asof_basis='For fixedsnapshot homogeneous-degree0 ratios, demonstrate postscore adjustment contributes a common positive multiplicative constant across whole same-security window and cancels. Otherwise need source endpoint basis re-expression or held. An absolute price threshold never cancels.',
 optional_endpoint_reexpression='Potential contract only: C_snapshot(s)*P_nominal(t)/C_snapshot(t), for s<=t, all same validnative/snapshot; prove it removes only common future scale and matches source eventbasis beforeadoption. No implementation/numeric validation claimed',
 dollar_volume='same-row adjustedprice*reciprocallyadjustedvolume invariant only if scale proven; nominalprice*adjustedvolume forbidden without rebasing. Monthly sumvolume and endpoint price do not commute with changing intra-month factors',
 clock='old approved ordinary_asof uses assumed firststrictnextsessionclose, not measured delivery; all requestedendpoint/return/model inputs must beavailable<=signal. Global actualNULL is not automaticPIT. Source exactmonthend may be unavailable atcanonical+1sec; hold then, no silentearlierdate',
 gaps='retain source observation grid and source minobs/missing branches; do not confuse source partialwindow allowances with completebar policy or silentlycompress gaps',
 stage6_checks=['exact endpoint and before/at available boundary','split/reverse split/stockdividend inside andafterwindow','cashdividend/spinoff eventbasis comparison','futureappend common-scale cancellation plus nominalthreshold stability','same-day pricevolume reciprocal/unit proof andmonthly crosssplit counterexample','zero/nonfinite/missing denominator andsource partialwindows','TrendFactor historical training universe/NYSEthreshold/ME andcoefficient lag dependencies','historical daily return rights/window Cscope, not futureplanQA'],
 stage6_can_start_now=False))
 save('summary.json',dict(status='PASS_METADATA_REVIEW_WITH_LOCAL_HELD_DRAFTS',price_entries=23,five_previous_ready=5,disposition_counts={k:sum(r['disposition']==k for r in rows) for k in sorted(set(r['disposition'] for r in rows))},daily_money_entries=125,whole_registry_reclassified=False,proposal536_not_signed=True,source_data_body_reads=0,source_RG_reads=0,new_factor_values=0,external_models=0))
 after=[bind(p) for p in sorted(paths)];save('input_bindings_after.json',after);assert initial==after,'metadata drift: affected review not frozen'
 save('environment.json',dict(python=sys.version,executable=sys.executable,platform=platform.platform(),command='PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python '+str(Path(__file__).resolve()),libraries='stdlib only',no_production_import=True,at_utc=datetime.now(timezone.utc).isoformat()))
 print(json.dumps(dict(status='PASS_METADATA_DRAFT',entries=23,ready_review=5,unit_guard_entries=125,bound_inputs=len(initial))))
if __name__=='__main__':main()
