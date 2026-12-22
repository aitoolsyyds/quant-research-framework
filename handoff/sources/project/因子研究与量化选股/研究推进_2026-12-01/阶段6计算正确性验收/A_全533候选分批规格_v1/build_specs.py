from pathlib import Path
import json,hashlib,re,csv,collections,subprocess,datetime,sys
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究'); R=ROOT/'因子研究与量化选股'; P=R/'研究推进_2026-12-01'; C=R/'资料整理/全量因子指标目录_2026-12-01'; M=R/'中控/新中控接手_2026-12-01'
O=P/'阶段6计算正确性验收/A_全533候选分批规格_v1'; O.mkdir(parents=True,exist_ok=True)
INPUTS={}
def h(b):return hashlib.sha256(b).hexdigest()
def read(p):
 p=Path(p);b=p.read_bytes();INPUTS[str(p)]={'sha256':h(b),'bytes':len(b)};return json.loads(b)
def textread(p):
 p=Path(p);b=p.read_bytes();INPUTS[str(p)]={'sha256':h(b),'bytes':len(b)};return b.decode()
def dump(name,x): (O/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def index(f,key,container=None):
 p=C/f;d=read(p); a=d[container] if container else d
 return {x[key]:(x,str(p),i) for i,x in enumerate(a)}
registry_path=P/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/effective_data_use_registry_candidate.json'
reg=read(registry_path); receipt=read(M/'阶段5总体中控验收_v1.json'); assert INPUTS[str(registry_path)]['sha256']==receipt['registry_sha256']=='cae2a69813cb315e29838a335873832489f6001018b473bf2fabd9e863028a77'
assert INPUTS[str(M/'阶段5总体中控验收_v1.json')]['sha256']=='ea8374f88fc918db0b8a2ed8e484c10b118e783f01d66fbfd597cbe9a273ce84'
# Controller context is read, never modified.
for context_name in ['推进状态.json','问题台账.json']:
 context_dir=O/'context_snapshot';context_dir.mkdir(exist_ok=True);snap=context_dir/context_name
 if not snap.exists():snap.write_bytes((M/context_name).read_bytes())
 read(snap)
ta_controller=read(M/'TA代表数值限制独立中控复现_v1.json')
mp={x['source_id']:x for x in read(P/'A_指标数据映射/support_matrix.json')}
idx={'OSAP':index('osap/osap_331_source_cards_v1.0.0.json','source_id'), 'JKP153':index('literature/jkp153_root_reviewed_v3.json','catalog_id'),'JKP-EXT251':index('literature/extension/jkp_extension251_complete_cards.json','catalog_id'),'QLIB':index('composite/qlib_feature_families.json','id','records'),'TALIB':index('technical/talib_catalog_all_v3.json','id','records'),'FORMULAIC101':index('literature/formulaic101/formulaic101_complete.json','catalog_id')}
ta40=index('technical/publication_40_v3.json','id','records');ta4=index('technical/publication_remaining_v4.json','id','records');tamin=index('root_definition_closeout/talib136_publication_values.json','id');conflicts=read(C/'technical/VERSION_CONFLICTS_v4.json');globalsettings=textread(C/'technical/GLOBAL_SETTINGS_v4.md');candle=textread(C/'technical/CANDLE_HELPERS_v4.md')
read(C/'literature/primary153_definition_closeout/primary153_static_supplements.json');read(C/'literature/primary153_definition_closeout/ordered_field_expression_paths.json')
rsi=textread(C/'technical/sources/pinned/ta_codegen/input/rsi/rsi.c'); assert 'outReal[outIdx] = 50.0' in rsi
BATCHES=[
 ('G00','依赖门槛与独立算子基准',[], '固定价格角色/单位、月端点/会话网格、AR/MR/年季TTM、asof、行业快照、缺失分段、dtype及容差；逐算子人工边界先行'),
 ('G01','直接变换与源端点', ['G00'],'点值/两端点/短期月价和收益，禁止默认跨来源等同'),
 ('G02','会计点值/年度与季度滞后', ['G00'],'独立报告版本、作者fallback/符号/安全除法、财年变更与修订，不能以月延展行代替报告数'),
 ('G03','量价窗口/复合收益', ['G00','G01'],'交易月/会话窗，源缺月与缺值差异、权利链与reset'),
 ('G04','TA点值与有限窗口', ['G00'],'显式输入角色、参数、源码Lookback、零/负/NA及数学误差域'),
 ('G05','TA递推/复合平滑', ['G04'],'初始种子与中断重置必须先逐点核对'),
 ('G06','TA蜡烛/离散模式', ['G04'],'11项candle设置和离散真值表，不能当独立alpha'),
 ('G07','TA Hilbert/滤波与高条件数', ['G05'],'配置及数值条件分开；复杂算子专属容差预审'),
 ('G08','Qlib精确表达式族', ['G00','G04'],'全部column/参数变体、Ref/rolling最小有效数和输出顺序'),
 ('G09','Formulaic嵌套/截面表达式', ['G00','G03','G04'],'rank/tie/ddof/argmax/fractional窗/缺失和截面先冻结，held不回流'),
 ('G10','回归/季节性/混合窗口', ['G01','G02','G03'],'回归样本门槛、退化/长预热/月份位置与来源guard逐项')]
profiles={
 'EXACT':{'comparison':'keys/missing masks/branches/integer/categorical/time exact; Decimal intermediates exact where rational finite; no epsilon ties'},
 'FLOAT64_DIRECT':{'atol_proposed':1e-12,'rtol_proposed':1e-10,'rule':'abs(a-b)<=atol+rtol*abs(oracle); finite values only; masks and denominator guards exact','basis':'proposal for ordinary well-conditioned float64 arithmetic; must pre-register conditioning/error budget before execution; not blanket source guarantee'},
 'FLOAT64_STATEFUL':{'atol_proposed':1e-10,'rtol_proposed':1e-8,'rule':'initialization/seed/reset/branch exact first; only finite value error thereafter','basis':'provisional, require window/recursion-depth/condition-number error budget before execution; no result-driven widening'},
 'SPECIALIST_PENDING':{'atol_proposed':None,'rtol_proposed':None,'rule':'Hilbert/spectral/ill-conditioned operator-specific error analysis and independent oracle required before comparison; no generic pass threshold'}}
shared={
 'version':'stage6-spec-contract.1','scope':'metadata specifications only; no real feature value or score generated',
 'data_acceptance':str(M/'阶段5总体中控验收_v1.json'),
 'identity':'historical Nasdaq ordinary security-class canonical identity; no current ticker/issuer bridge assumed; retain source variants and vendor snapshot restrictions',
 'clock':'use stage5 accepted assumed clock only within its original scope; max of all input dependency times <= score; actual publication unknown stays NULL. Lagged monthend+1sec and current/delayed routes distinct; no future label read',
 'calendar':'pin approved calendar, universe/snapshot/reader hashes in each execution registration; do not infer history from current membership',
 'financial':'source dimension AR/MR, annual/quarter/TTM, currency/entity role and sequential public-date/assumed clock frozen before execution; no restatement backfill or conversion of carried monthly rows into reports',
 'gap_statuses':{'WAIT_CONFIG':'formula/parameter/operator convention not yet fixed','WAIT_DATA':'pinned formula requires missing history/field/grid/asof or a retained stage5 local use hold','WAIT_SOURCE_PIN':'required implementation version unbound','SCHEDULED_NUMERIC_NOT_RUN':'data route accepted; numerical implementation/independent comparison pending'},
 'no_automatic_equivalence':'calculation key includes exact expression/params/source version/dtype/basis/grid/clock/missing/universe/industry. Equality must be proven for dedup; never merge source claims. Current per-ID keys conservative, no cross-source merge authorized.',
 'oracle_independence':'separate codepath without production function or shared rolling helper; Decimal/Fraction/fsum/hand truth-table on artificial cases first. TA frozen C is source-conformance oracle, not mathematical oracle. Qlib/Formulaic require independent operators as well.',
 'tolerance_profiles':profiles,
 'tolerance_change':'controller preregistration before real values; cannot widen based on observed failure. Dtype float64 must be explicit; float32 requires separate budget. Near-zero denominator follows source branch exact; no blanket epsilon replacement. Rank ties judged on frozen input values; intermediate-rounding tie differences reported, not epsilon merged.',
 'ta_settings':{'commit':'092329eef3c36a7d7894cede70d8c685e0673516','unstable':0,'auto_stabilization':'OFF','compatibility':'DEFAULT required explicit native readback; MetaStock alternative not adopted','candle_defaults':str(C/'technical/CANDLE_HELPERS_v4.md'),'bar_unit':'session bars in baseline proposal, never calendar days','NaN':'nonfinite input is outside validated raw-C signal use; raw outputs diagnostic only. Any project segmentation wrapper requires explicit separate project policy version, cannot claim raw C NaN equivalence'},
 'SMA_known_issue':{'id':'QR-STAGE6-SMA-CANCELLATION-001','fixture':'[1e16]+60 ones, period30, outputordinal30','source_C':0.03333333333333333,'exact_mean':1,'effect':'source conformance does not imply mathematical accuracy; stable implementation/version or bounded valid domain requires separate evidence; never tolerance-widen PASS'},
 'TA_controller_evidence':{'path':str(M/'TA代表数值限制独立中控复现_v1.json'),'status':ta_controller['status']},
 'RSI_flat_rule':{'flat':50,'default_period':14,'minimum_bars':15,'evidence':str(C/'technical/sources/pinned/ta_codegen/input/rsi/rsi.c')+' lines137/188'},
 'forbidden':'no new factor version, no actual factor numeric run, scores, labels, IC, groups, backtest/effect; old results only source evidence not new acceptance'}
dump('shared_acceptance_contract.json',shared)
specs=[];dest=[];variants=[];gaps=[]
def jstr(x):return json.dumps(x,ensure_ascii=False,sort_keys=True)
def tokens(s):return sorted(set(re.findall(r'\b([A-Za-z_][A-Za-z_0-9]*)\s*\(',s)))
for row in reg:
 sid=row['source_id']; ready=row['numerical_validation_data_readiness_proposal']['status'].startswith('PROPOSED_DATA_READY'); fam=sid.split(':')[0];d={'source_id':sid,'concept_family':row['concept_family'],'original_cohort':row['original_cohort'],'original_source_version':row['original_source_version'],'stage5_status':row['numerical_validation_data_readiness_proposal'],'stage5_blockers':row['original_definition_data_use_blockers'],'destination':'NUMERIC_SPEC_SCHEDULED_NOT_EXECUTED' if ready else 'RETAIN_ORIGINAL_HOLD_OR_REFERENCE_NO_NUMERIC_EXECUTION','spec_ref':f'numerical_specs.json#{sid}' if ready else None}
 dest.append(d)
 if not ready: continue
 card,path,n=idx[fam][sid]; mapping=mp[sid]; cond=row['stage6_required_validation_conditions']; formula=cond['fixed_source_formula']; formula_s=jstr(formula); fields=row['original_fields']; finance=any(f.startswith('fundamentals.') for f in fields); ta_pub=ta4.get(sid,ta40.get(sid)); gap=[]
 direction=None; params={}; minimum=None; window=cond['source_window_notes']; rawfreq=None; units=None; missing=None; clock=None; supplied_tests=None
 if fam=='OSAP':
  dc=card['definition'];direction=dc.get('direction');minimum=dc.get('window_and_minimum');units=dc.get('units');missing=dc.get('missing_cleaning_and_discrepancy');rawfreq=card['availability']['timing_family'];clock=card['availability'];supplied_tests=card.get('signal_specific_test')
 elif fam in ('JKP153','JKP-EXT251'):
  direction=card.get('direction');minimum=card.get('minimum_observations');units=card.get('unit');missing=card.get('missing_policy');clock=card.get('availability');params={'source_guard_details':card['formula'].get('guard_details',{}),'code_refs':card['formula'].get('code_refs',[])};rawfreq='annual/quarterly report inputs plus monthly evaluation' if finance else 'daily source to source-specified monthly market characteristics';supplied_tests=card.get('specialized_tests_proposed_not_run')
 elif fam=='TALIB':
  params={'parameters':card['parameters'],'settings_ref':'shared_acceptance_contract.json#ta_settings'}; lb=card['lookback'];mn=lb.get('default_minimum_bars_static_simple_expression_only');extra=tamin.get(sid)
  if extra:mn=extra[0]['minimum_input_bars'];params['evaluated_default_inputs']=extra[0]['default_inputs']
  minimum={'minimum_input_bars_default':mn,'exact_rule':lb['minimum_input_rule'],'lookback_source':lb.get('exact_definition'),'static_evaluation_evidence':{'path':extra[1],'record_index':extra[2]} if extra else None}
  if sid=='TALIB::RSI': mn=15
  if mn is None:gap.append(('WAIT_CONFIG','TA_DEFAULT_LOOKBACK_EVALUATION','evaluate pinned source Lookback under explicit settings, not an unknown formula'))
  if sid=='TALIB::SMA': minimum['minimum_input_bars_default']=30;gap.append(('WAIT_CONFIG','SMA_CANCELLATION_ADOPTION','source-vs-math accuracy domain/stable implementation disposition per QR-STAGE6-SMA-CANCELLATION-001'))
  if sid=='TALIB::RSI':minimum['minimum_input_bars_default']=15;params['pinned_flat_output']=50
  direction='tool output; no source universal alpha direction';rawfreq='daily completed session bars baseline; alternate bar frequency is new explicit config';units=card.get('output_units');missing=card.get('missing_and_cleaning');clock=card.get('information_timing');supplied_tests=card.get('tests')
  if 'inReal' in str(card.get('inputs')):gap.append(('WAIT_CONFIG','TA_INPUT_SERIES_ROLES','bind inReal/paired series and basis before execution; do not silently substitute close for both pair inputs'))
 elif fam=='QLIB':
  direction=card.get('direction');minimum=card.get('history_rule');units=card.get('units');missing=card.get('cleaning');rawfreq=card.get('frequency');clock=card.get('research_profile');supplied_tests=card.get('numeric_acceptance');params={'all_formula_variants':card['formula_variants']};gap.append(('WAIT_CONFIG','QLIB_OPERATOR_MINOBS','pin exact operators/min_periods/ddof/zero-denominator semantics, no blanket fullN claim'))
 elif fam=='FORMULAIC101':
  direction=card.get('direction');minimum=card.get('minimum_history');units=card.get('unit');missing=card.get('missing_policy');rawfreq='daily completed session input; paper baseline';clock=card.get('availability');supplied_tests=card.get('numeric_acceptance');params={'window_parameters':card.get('window_parameters'),'fractional_windows':card.get('fractional_windows'),'preserved_numeric_constants':card['mathematical_definition'].get('source_numeric_constants_preserved')};gap.append(('WAIT_CONFIG','FORMULAIC_OPERATOR_CONVENTIONS','freeze only applicable rank/ddof/argmax/floor/missing/power semantics and eligible cross-section; preserve held ambiguities'))
 # Formula/inputs drive computational batch; source family alone only identifies actual library operator architecture.
 ops=card.get('operators_used') or tokens(formula_s);low=formula_s.lower();stateful=bool(re.search(r'(ema|wilder|smma|rma|macd|atr|recursive|smooth|递推|平滑)',low));regression=bool(re.search(r'(regression|regress|ols|resid|slope|standardized_unexpected|season|回归|季节)',low))
 if fam=='TALIB':
  stateful=stateful or card['initialization_and_warmup'].get('stability') in ('Initial Unstable Period','Path-Dependent')
  cat=card.get('category',''); category_evidence={'source_category':cat,'source_state_metadata':card['initialization_and_warmup'].get('stability'),'formula_operators':ops}
  if 'Pattern' in cat or 'candlestick' in cat.lower():batch='G06'
  elif 'Cycle' in cat or 'hilbert' in low:batch='G07'
  elif stateful:batch='G05'
  else:batch='G04'
 elif fam=='QLIB':batch='G08';category_evidence={'formula_operators':ops,'variants':len(card['formula_variants'])}
 elif fam=='FORMULAIC101':batch='G09';category_evidence={'AST_operators':ops,'window_parameters':card['window_parameters']}
 elif regression:batch='G10';category_evidence={'formula_operators':ops,'formula_window':window,'inputs':card.get('inputs',card.get('definition',{}).get('required_inputs'))}
 elif finance:batch='G02';category_evidence={'fundamentals_fields':[f for f in fields if f.startswith('fundamentals.')],'formula_operators':ops,'window':window}
 elif re.search(r'(prod|std|stdev|sd\b|rolling|sum|mean|volatility|corr|max|min|lag|复合|标准差)',low) or re.search(r'(月|month|year|年|日|day|bar|期)',jstr(window),re.I):batch='G03';category_evidence={'formula_operators':ops,'source_window':window}
 else:batch='G01';category_evidence={'formula_operators':ops,'source_window':window}
 if fam in ('OSAP','JKP153','JKP-EXT251'):
  scoring={'baseline':'monthly source evaluation after all dependency inputs available','daily':'not default; carried annual report may repeat unchanged, monthly return lookbacks must not silently become daily','weekly':'not default; requires explicit regrid contract, source month/fiscal windows retained','monthly':'source baseline; freshness and delayed/current clock must be verified separately'}
 else:scoring={'baseline':'raw daily completed session outputs; numerical validation does not authorize score/rank direction','daily':'appropriate source bar grid; only after input close availability','weekly':'optional sampling existing daily outputs; weekly bars change formula and require separate configuration','monthly':'optional sampling existing daily outputs with approved decision clock; recomputing on monthly bars is different definition'}
 if finance:window_unit='fiscal annual/quarterly/TTM distinct reports and explicit source lag; evaluation months not independent financial observations'
 elif fam in ('TALIB','QLIB','FORMULAIC101'):window_unit='input bars on pinned daily trading-session grid; no fill of missing sessions or calendar-day substitution'
 else:window_unit='source window retained verbatim; distinguish daily sessions, trading months and endpoint lags, no valid-row compression'
 profile='SPECIALIST_PENDING' if batch=='G07' else 'FLOAT64_STATEFUL' if batch in ('G05','G10') or regression else 'FLOAT64_DIRECT'
 if batch=='G06':profile='EXACT'
 oracle={'common_ref':'shared_acceptance_contract.json#oracle_independence','method':'independent Decimal/Fraction direct formula and explicit endpoint/mask truth-table; fsum/log-product separate reference where applicable','profile':profile,'pre_registration_required':True,'tests':['constant/zero/negative/near-zero denominator and source-allowed branches','minimum history minus1/exact minimum/plus1','true missing input versus missing grid row; no fabricated warmup','future dependency excluded, revision asof selection and distinct entity preserved','source mask and output dates/order exact; no comparison of valid-only compressed arrays']}
 if fam=='TALIB':oracle['method']='pinned C output for source conformance plus independent recurrence/direct-sum or candle truth-table for mathematical correctness; same C implementation cannot self-certify';oracle['tests']+=['default and nondefault parameter lookback/seed/unstable/compatibility/candle readback','NaN source behavior vs separately versioned project gap wrapper','large dynamic range cancellation and tiny/subnormal values']
 elif fam=='QLIB':oracle['method']='all expression variants expanded, independent primitive operator loop/Decimal sums/OLS closed form; compare composition without sharing production rolling/rank helpers';oracle['tests']+=['all output column/parameter variants and Ref boundary alignment','constant-series regression/correlation, rank ties on frozen operands']
 elif fam=='FORMULAIC101':oracle['method']='independent AST evaluator built from separate primitive truth tables plus hand-derived tiny panels; no reuse production rank/corr/window code';oracle['tests']+=['cross-sectional ties/universe/industry labels at decision time','conditional inactive branch, signedpower negative base, argmax tie/index','nested warmup derived per AST; card full-history candidate is not author min_obs']
 elif finance:oracle['tests']+=['distinct fiscal reports, changed fiscal year end, AR/MR revision/no future backfill','ordered fallback helper/postfilter/TTM vs YTD cancellation and mixed currency role']
 # Stable conservative identity, deliberately not deduplicating approximate cross-source versions.
 key_payload={'source_id':sid,'source_version':row['original_source_version'],'formula':formula,'params':params,'fields':fields,'dtype':'exact Arrow Decimal inputs, explicit float64 calculation policy pending preregistration','basis':row.get('price_role_patch',row.get('effective_field_routes')),'clock':clock,'window':window,'missing':missing,'universe':row.get('universe')}
 spec={'source_id':sid,'concept_family':row['concept_family'],'original_cohort':row['original_cohort'],'stage5_data_ready':True,'stage6_numerical_acceptance':'NOT_RUN_THIS_TASK','source_version':row['original_source_version'],'source_evidence':{'path':path,'record_index':n,'card_sha256':h(jstr(card).encode()),'mapping_evidence_paths':mapping.get('evidence_paths')},'batch':batch,'classification_evidence':category_evidence,'exact_formula':formula,'parameters_and_guards':params,'direction_raw_vs_signed':direction,'required_fields':fields,'field_units_roles_and_readers':{'effective_readers':row['effective_readers'],'field_routes':row.get('effective_field_routes'),'foundation_routes':row.get('normalized_foundation_routes'),'price_role_patch':row.get('price_role_patch'),'money_reference_guard':row.get('money_reference_guard')},'input_frequency':rawfreq,'scoring_frequency_applicability':scoring,'window':window,'window_unit':window_unit,'minimum_history_source_rule':minimum,'input_units':units,'source_missing_zero_branches':missing,'source_clock':clock,'clock_gate_ref':'shared_acceptance_contract.json#clock','source_endpoint_policy':row.get('source_endpoint_policy'),'source_window_policy':row.get('source_window_policy'),'industry_or_entity_requirement':{'bindings':[b for b in cond['explicit_input_bindings'] if re.search(r'(ind|sic|sector|issuer|ME|mkt|market)',str(b.get('input','')),re.I)],'rule':'use source role and time-valid map only; individual ME cannot replace market aggregate; not all strings matching industry are verified requirements'},'source_full_contract':card,'publication_override':ta_pub[0] if ta_pub else None,'existing_source_numeric_tests_not_executed':supplied_tests,'reusable_operator_modules':ops,'calculation_key_proposal':h(jstr(key_payload).encode()),'dedup_status':'PER_SOURCE_REGISTRATION_KEY_NOT_FINAL_EXECUTION_KEY_NO_CROSS_SOURCE_EQUALITY_CLAIM','local_gates':[{'status':a,'code':b,'missing_item':c,'owner':'stage6 implementer + controller independent acceptance'} for a,b,c in gap],'oracle':oracle,'inherited_local_holds':row.get('original_definition_data_use_blockers'),'stage6_conditions_preserved':cond}
 if fam=='TALIB':spec['authoritative_formula_resolution']={'priority':['pinned definition_c and code lines','publication override same commit','catalog formula exposition'],'source_commit':shared['ta_settings']['commit'],'settings_ref':'shared_acceptance_contract.json#ta_settings','source_C_ref':card.get('source'),'publication_ref':{'path':ta_pub[1],'record_index':ta_pub[2]} if ta_pub else None,'rules':'source conformance and mathematical correctness are separate pass conditions; stale installed package cannot override pinned C'}
 if sid.endswith(':High52'):spec['explicit_boundary']='source monthly last-nonmissing adjusted close -> monthly max -> rowmax lags0..11 permits available partial window; no complete12-month requirement. Pin startup and lag-row existence in executable source oracle.'
 if sid.endswith(':Price'):spec['explicit_boundary']='retain author mthprc/mthprcdt selected endpoint; legal monthprice date may precede monthend, unavailable target cannot be replaced arbitrarily by prior day; nominal closeunadj role.'
 if sid.endswith(':AssetGrowth') or sid.endswith(':at_gr1'):spec['cross_source_non_equivalence']='Do not merge AssetGrowth with at_gr1: source lag/missing and annual report availability differ; awaiting controller accepted D detailed formula spec, no new common formula adopted.'
 # Additional microbatches from actual formula and input rules, not expected returns.
 full_demand=jstr({'window':window,'minimum':minimum,'inputs':card.get('inputs',card.get('definition',{}).get('required_inputs')),'formula':formula})
 quarterly=bool(re.search(r'(quarter|季度|单季|YTD|TTM|qtrs)',full_demand,re.I))
 spec['fiscal_grid_requirement']={'quarterly_or_TTM_explicit_in_source':quarterly,'annual_or_mixed_source_rule':window,'distinct_reports_only':finance,'period_end_not_available_time':True}
 if finance:subtype='financial_quarter_TTM_or_mixed' if quarterly else 'financial_annual_report'
 elif fam=='FORMULAIC101':subtype='cross_section_nested' if set(ops)&{'rank','indneutralize','scale'} else 'temporal_nested'
 elif fam=='QLIB':subtype='regression' if regression else 'rolling' if len(ops)>0 else 'pointwise'
 elif fam=='TALIB':subtype=card.get('category','source_category_unassigned')
 else:subtype='source_monthly_market_window'
 spec['implementation_subbatch']={'key':batch+':'+subtype,'basis':'actual source formula/input/window and library category','module_dependency_candidates':ops,'dependency_reuse_not_equality':True}
 spec['execution_registration_required']=['exact source/contract hashes','approved calendar/universe and reader release hashes','parameters + output field variants','explicit dtype and conditioning/error budget','reproducible independent oracle + primitive boundary cases','clock/grid/missing roles and field units','local configuration gates closure evidence']
 specs.append(spec)
 for a,b,c in gap:gaps.append({'source_id':sid,'status':a,'code':b,'missing_item':c,'owner':'stage6 implementer/controller','blocks':'only the affected calculation/variant; not stage5 normalization'})
 if fam=='QLIB':
  for v in card['formula_variants']:variants.append({'source_id':sid,**v,'dedup_demonstration':'none yet; expression equality alone insufficient without basis/grid/clock/missing/universe/source settings','numeric_status':'NOT_RUN'})
assert len(specs)==533 and len(dest)==1153 and len({x['source_id'] for x in dest})==1153
for b,title,deps,goal in BATCHES:
 pass
plan=[]
for b,title,deps,goal in BATCHES:
 items=[x for x in specs if x['batch']==b]; plan.append({'batch':b,'title':title,'predecessors':deps,'acceptance_focus':goal,'count':len(items),'source_ids':[x['source_id'] for x in items],'run_permission':'NO_REAL_VALUES_IN_THIS_DELIVERY','representatives': [x['source_id'] for x in items[:3]],'entry_gate':'shared contract and item local gates resolved; registered dtype/params/window/masks/clock/oracle/tolerance','exit_gate':'independent artificial tests then separately authorized representative real values; no alpha-effect claim'})
representatives=['OSAP:2026.10:Mom12m','OSAP:2026.10:AssetGrowth','JKP153:at_gr1','TALIB::SMA','TALIB::RSI','QLIB::BETA','FORMULAIC101:001']
plan_obj={'version':'stage6-full533-plan.1','controller_acceptance':None,'full_target':533,'all_catalog_destinations':1153,'not_independent_alphas':True,'selection_basis':'actual formula/operator/input dependencies, no expected return prioritization','gates_first':'G00 before every representative; source-specific operator closure before representative run','representative_sequence':[{'source_id':s,'exists_in_ready533':s in {x['source_id'] for x in specs},'purpose':'validate a distinct computational/temporal class, never replace remainder533','special_local_gate':next((x['local_gates'] for x in specs if x['source_id']==s),[])} for s in representatives],'batches':plan}
dump('numerical_specs.json',specs);dump('all1153_destinations.json',dest);dump('batch_plan.json',plan_obj);dump('configuration_gap_ledger.json',gaps);dump('qlib_variant_inventory.json',variants)
# Snapshot actual native read receipt without pretending it validated inputs or numeric results.
job='a65e0efb-cbc5-49f5-a67d-117fbb20f603'
result=json.loads(subprocess.check_output(['python3','/Users/LOCAL_USER/.codex/skills/local-agent-router/scripts/dispatch.py','result','--job',job],text=True));assert result['status']=='completed' and result['result']['native_session_id']=='723cdd6a-4526-46f5-86de-a55922c71d1d';trace=result['result']['tool_trace'];assert len(trace)==1 and trace[0]['tool']=='Read' and trace[0]['completed'] and not trace[0]['is_error'];dump('native_review_receipt.json',result)
dump('review_disposition.json',{'native_scope':'public policy markdown only, no paid rows/registry/private samples','review_result':'MATERIAL_POLICY_PRECISIONS_ADOPTED_NOT_NUMERICAL_ACCEPTANCE','adopted':['separate WAIT_CONFIG WAIT_DATA WAIT_SOURCE_PIN with per-ID reason/owner','calculation-key criteria global across source groups','G00 conventions before representative classes','tolerance preregistration + provisional complex profiles, seed exact','independent oracles for Qlib/Formulaic as well as TA','source minimum/history ambiguity kept local; momentum forms not presumed equal','maxdependency <= score, calendar/universe and all533/620 coverage checks'],'qualified':['reviewer called data-ready field presence only: stage5 actually accepted scoped data cleaning/use contracts, stronger than schema existence but still not formula numerics','no automatic min_obs assignment for High52: source rowmax partial allowed; executable startup verified later','formulaic warmup25 full-row candidate retained as derived not author effective min_obs'],'not_covered':'reviewer did not read source cards, C sources, input rows or actual numeric outputs; RSI50 and SMA cancellation separately from controller evidence'})
counts=collections.Counter(x['batch'] for x in specs);family=collections.Counter(x['source_id'].split(':')[0] for x in specs);st=collections.Counter(x['stage5_status']['status'] for x in dest)
validation={'status':'PASS_STATIC_COVERAGE_AND_BINDINGS_ONLY','total1153':len(dest),'unique1153':len({x['source_id'] for x in dest}),'ready533':len(specs),'held_reference620':len(dest)-len(specs),'original_candidate795':sum('candidate' in str(x['original_cohort']).lower() for x in dest),'stage5_status_counts':dict(st),'source_group_counts':dict(family),'batch_counts':dict(counts),'microbatch_counts':dict(collections.Counter(x['implementation_subbatch']['key'] for x in specs)),'configuration_gap_records':len(gaps),'ids_with_local_config_gates':len({g['source_id'] for g in gaps}),'qlib_variant_records':len(variants),'all_formula_present':all(x['exact_formula'] for x in specs),'all_source_cards_matched':True,'ready_set_equality':{x['source_id'] for x in specs}=={x['source_id'] for x in reg if x['numerical_validation_data_readiness_proposal']['status'].startswith('PROPOSED_DATA_READY')},'held_never_in_spec':not({x['source_id'] for x in dest if x['destination'].startswith('RETAIN')} & {x['source_id'] for x in specs}),'factor_numeric_runs':0,'paid_source_body_reads':0,'controller_signoff':None}
# Count original groups by their exact stored labels rather than assumptions.
validation['original_cohort_counts']=dict(collections.Counter(jstr(x['original_cohort']) for x in dest));dump('coverage_validation.json',validation)
with (O/'specs_index.csv').open('w',newline='') as f:
 w=csv.DictWriter(f,fieldnames=['source_id','concept_family','batch','input_frequency','window_unit','local_gate_codes','numeric_acceptance']);w.writeheader()
 for x in specs:w.writerow({'source_id':x['source_id'],'concept_family':x['concept_family'],'batch':x['batch'],'input_frequency':x['input_frequency'],'window_unit':x['window_unit'],'local_gate_codes':'|'.join(g['code'] for g in x['local_gates']),'numeric_acceptance':'NOT_RUN'})
# Pin all source metadata used; these are small metadata files, never raw market data.
script=O/'build_specs.py';assert script.exists();INPUTS[str(script)]={'sha256':h(script.read_bytes()),'bytes':script.stat().st_size};reviewinput=O/'review_input/public_policy_review.md';INPUTS[str(reviewinput)]={'sha256':h(reviewinput.read_bytes()),'bytes':reviewinput.stat().st_size}
dump('input_manifest.json',{'files':INPUTS,'python':sys.version,'source_data_body_reads':0,'kind':'source cards/definitions/contracts only','registry_version':receipt['registry_version'],'stage5_receipt_sha256':INPUTS[str(M/'阶段5总体中控验收_v1.json')]['sha256']})
print(json.dumps(validation,ensure_ascii=False,indent=2))
