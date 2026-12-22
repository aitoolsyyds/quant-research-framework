from pathlib import Path
import json,hashlib,re,collections,csv
O=Path(__file__).resolve().parent; BASE=O.parent/'A_全533候选分批规格_v1';R=O.parents[2];M=R/'中控/新中控接手_2026-12-01';D=O.parent/'D_财报代表数值基准_v1';I={}
def sha(b):return hashlib.sha256(b).hexdigest()
def read(p):
 p=Path(p);b=p.read_bytes();I[str(p)]={'sha256':sha(b),'bytes':len(b)};return json.loads(b)
def txt(p):
 p=Path(p);b=p.read_bytes();I[str(p)]={'sha256':sha(b),'bytes':len(b)};return b.decode()
def dump(n,v):(O/n).write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n')
manifest=read(BASE/'manifest.json');base_bindings={}
for n,v in manifest['files'].items():
 p=BASE/n;b=p.read_bytes();assert sha(b)==v['sha256'] and len(b)==v['bytes'],n
 base_bindings[n]=v
specs=read(BASE/'numerical_specs.json');old={s['source_id']:s for s in specs};dest=read(BASE/'all1153_destinations.json');plan=read(BASE/'batch_plan.json');oldg=read(BASE/'configuration_gap_ledger.json');d=read(D/'factor_specs.json');ds={x['source_id']:x for x in d['sources']};dr=read(M/'财报代表人工数值基准中控验收_v1.json');dm=read(D/'manifest.json');assert dr['manifest_sha256']==I[str(D/'manifest.json')]['sha256'];assert dr['full_numeric_count_increment']==0
# Accepted D metadata is attached, not an invocation of D's numeric oracle.
read(D/'source_evidence.json');read(D/'input_bindings.json')
osaproot=R/'数据备份/OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode';sourcepath=osaproot/'Predictors/ReturnSkew.py';src=txt(sourcepath);reqpath=osaproot/'requirements.txt';req=txt(reqpath);assert 'pl.len().alias("ndays")' in src and '.skew().alias("ReturnSkew")' in src and '>= 15' in src
# Deliberately scan narrow executable-contract prose; do not treat unreviewed paper/performance prose as a formula blocker.
pattern=re.compile(r'TODO|待核|待定|未明确|未逐项|\bunknown\b|\bunspecified\b|待冻结|未给|未规定|需另冻|未全面|待.{0,16}(?:复核|核)',re.I)
scanned_fields=['minimum_history_source_rule','source_missing_zero_branches','input_frequency','parameters_and_guards','source_full_contract.open_issues','source_full_contract.open_operator_issues','source_full_contract.window','source_full_contract.missing_policy','source_full_contract.definition.missing_cleaning_and_discrepancy']
def nested(obj,path):
 for part in path.split('.'):
  if not isinstance(obj,dict):return None
  obj=obj.get(part)
 return obj
evidence=[];patches={}
def patch(sid):
 return patches.setdefault(sid,{'source_id':sid,'replace':{},'append_local_gates':[],'reasons':[],'base_record_sha256':sha(json.dumps(old[sid],ensure_ascii=False,sort_keys=True).encode())})
def gate(sid,status,code,missing,evidence_ref):
 p=patch(sid)
 if code not in [g['code'] for g in p['append_local_gates']]:p['append_local_gates'].append({'status':status,'code':code,'missing_item':missing,'owner':'stage6 scoped implementer; controller independent acceptance','evidence':evidence_ref,'blocks':'only affected calculation/variant and specific use; stage5 data readiness unchanged'})
for s in specs:
 sid=s['source_id']
 for f in scanned_fields:
  value=nested(s,f);v=json.dumps(value,ensure_ascii=False);matches=[m.group(0) for m in pattern.finditer(v)]
  if not matches:continue
  e={'source_id':sid,'json_path':f,'original_value':value,'matched_markers':matches,'prior_gate_codes':[g['code'] for g in s['local_gates']],'interpretation':'detected executable-contract uncertainty; not exhaustive semantic proof','disposition':'D_resolved_source_branch_with_native_mapping_gate' if sid in ds else 'explicit_registration_review_gate'};evidence.append(e)
  if sid not in ds:
   gate(sid,'WAIT_EXECUTION_REGISTRATION','SOURCE_GUARD_MINOBS_REVIEW',f'Freeze actual per-item guard/minobs/missing specification at {f}; preserve source branch, no generic safe_div/fullN assumptions. A marker indicates review required, not all item data held.',f'unresolved_text_evidence.json#{sid}/{f}')
# Translate source timing-family labels into concrete input/evaluation grids; source raw label retained.
frequency_map={
 'price':'daily completed-session price/volume facts where required; build the source-specified trading-month endpoints or monthly return panel before monthly evaluation; exact role/lag per item',
 'annual':'annual fiscal-report observations on source preparation grid, expanded to source monthly availability anchors; repeated monthly rows are not independent annual reports',
 'quarterly':'quarterly fiscal-report observations; preserve single-quarter/YTD/TTM distinction from source; evaluate on monthly availability anchors after dependencies available',
 'daily_monthly':'daily session return/price observations grouped in calendar trading month; monthly output only after source inputs and approved current/delayed clock available',
 'regression_monthly':'source monthly observations for monthly regression/evaluation; daily leaves only where explicit source requires; freeze sample count, lags and regression endpoint'}
for s in specs:
 sid=s['source_id'];f=s['input_frequency']
 if f in frequency_map:
  p=patch(sid);p['replace']['input_frequency']=frequency_map[f];p['replace']['source_timing_family_label']=f;p['reasons'].append('timing_family is not an executable frequency value; concrete input/grid description plus universal exact registration required')
# ReturnSkew: exact requirements from original source, unresolved library version/conventions not invented.
sid='OSAP:2026.10:ReturnSkew';p=patch(sid);p['replace'].update({'batch':'G11','implementation_subbatch':{'key':'G11:monthly_daily_return_skew_moments','basis':'source group_by permno/time_avail_m pl.len and ret.skew, not direct endpoint','module_dependency_candidates':['calendar_month_group','row_count','finite_valid_count','central_moment_2_3','skew'],'dependency_reuse_not_equality':True},'window_unit':'one source calendar trading month of daily-return rows; not a fixed15-session rolling window','minimum_history_source_rule':{'source_row_filter':'ndays=pl.len() counting all rows; require ndays>=15','effective_nonnull_returns':'report separately; no source rule n_valid>=15 invented','skew_operator':'pl.col(ret).skew() without explicit bias argument; exact Polars release/default and null/nonfinite/zero-variance behavior must be pinned','ddof':'not inherited from generic stddev rule; confirm skew moment normalization/bias correction from pinned implementation before execution'},'moment_operator_contract':{'source_method':'Polars Expr.skew() no explicit arguments','confirmed_source_filter':'group row count >=15, not validret count >=15','source_null_statement':'source comment says ignores nulls; null-vs-NaN/infinity and low valid-count output still require pinned library specification','bias':'DEFAULT_UNPINNED; no true/false silently adopted','ddof':'NOT_ASSIGNED_FROM_GENERIC_STDDEV; skew-specific moment/bias rule pending','source_environment':next(x for x in req.splitlines() if x.startswith('polars>')),'version_status':'requirements lower bound >=1.21.0 does not pin actual execution version','fixture_requirements':['14rows vs15rows with different nonnull counts','15rows allnull/constant/onevalid/twovalid','null vs NaN vs infinity','biased vs adjusted moment formulas on known finite asymmetric vector','month boundary and score maxdependency clock']}});p['reasons'].append('correct mislabeled G01 direct endpoint to dedicated monthly skew/moment group')
gate(sid,'WAIT_SOURCE_PIN','RETURN_SKEW_POLARS_VERSION','Pin actual compatible Polars version for original default call; requirements >=1.21.0 alone is not exact version',str(reqpath)+'#L7')
gate(sid,'WAIT_CONFIG','RETURN_SKEW_MOMENT_MISSING_CONVENTIONS','Before execution resolve bias/moment normalization, null vs nonfinite, zero variance/low valid count; retain ndays rowcount>=15 separate from valid count',str(sourcepath)+'#L55-L67')
# Reuse both accepted D source contracts, retaining native helper and time-model limitations.
for sid,dspec in ds.items():
 assert sid in old;p=patch(sid);p['replace']['accepted_artificial_source_branch_contract']={'spec':dspec,'path':str(D/'factor_specs.json'),'controller_receipt':str(M/'财报代表人工数值基准中控验收_v1.json'),'acceptance_scope':dr['status'],'not_accepted':dr['not_accepted'],'real_body_integrated':False}
 if sid=='JKP153:at_gr1':
  p['replace']['minimum_history_source_rule']={'formula':'at_x_t/at_x_(t-12)-1','lag':'12 complete calendar months within entity/currency source monthgrid','denominator_guard':'lag>0','count_guard':'source expanded calendar-grid ordinal count>12, not13 independent reports/nonnull values','upstream':dspec['upstream'],'annual_quarter':dspec['annual_quarter'],'public_model':dspec['public_model'],'source_branch_status':'accepted artificial primitive/reading conditions only; native helper integration unverified'}
  p['replace']['input_frequency']='annual and quarterly report branches computed separately on complete fiscal datadate calendar-month grid; quarterly asset balances are not TTM sums; author public_date monthly merge then monthly evaluation'
 else:
  p['replace']['minimum_history_source_rule']={'formula':dspec['formula'],'lag':dspec['lag'],'denominator_branch':dspec['denominator_branch'],'preparer':dspec['preparer'],'source_branch_status':'accepted artificial primitive/reading conditions only; native report/model mapping unverified'}
  p['replace']['input_frequency']='annual report observations expanded to original modeled monthly availability (+6 months then12 carry); exact12 calendar-month lag, not arbitrary consecutive fiscal reports'
 p['reasons'].append('adopt D accepted per-source artificial branch/count/model specification, not real native helper equivalence')
 gate(sid,'WAIT_EXECUTION_BINDING','FINANCIAL_NATIVE_SOURCE_MODEL_MAPPING','Bind actual requested reports/vintages/entity/currency, original availability model and per-source preprocessing/helper leaves. Native assets alone is not full author at_x/cohort proof; no automatic latest2annual alias.',str(D/'factor_specs.json')+'#'+sid)
# All533 require a concrete execution record; no no-gates=>ready shortcut. This is not533 new data holds.
universal={'schema_version':'stage6-execution-registration-gate.2','scope_source_ids':[x['source_id'] for x in specs],'count':533,'mandatory':True,'status':'EXECUTION_REGISTRATION_REQUIRED_FOR_ALL533','does_not_replace_stage5_readiness':True,'no_local_gates_meaning':'No local gap was listed by v1 extractor; does NOT mean all source guards, defaults, input grid or implementation validated','known_gap_list_exhaustive':False,'requirements':{'guard':'resolve actual formula helper/fallback/postfilter/denominator branches per selected version; no blanket mode','minimum_history':'concrete parameter-specific first output/minobs and effective row-vs-valid observation counts; derive or cite with evidence','frequency':'explicit daily session/month/fiscal grid and scoring schedule; source timing family label alone insufficient','input_binding':'actual fields/units/price roles, entity, reader release, calendar/universe versions; accepted stage5 scope retained','operators':'applicable dtype/defaults/seed/bias/ddof/rank/NaN conventions and dependency closure','numerical':'independent oracle, source-conformance vs mathematical-correctness criteria, preregistered error budget and conditioning','clock':'maxdependency availability <= decision; actual NULL separate from scoped assumed model','outputs':'exact variant/column identity and missing masks, no source claims merged by approximate formulas'},'runtime_enforcement':'metadata gate only; no execution program newly implemented or validated here','closure':'scoped implementer submits registration and controller reviews evidence before corresponding real value run'}
# Build overlay only; do not rewrite 18MB v1 specs/1153 registry.
for p in patches.values():p['previous_values']={k:old[p['source_id']].get(k) for k in p['replace']}
overlay={'version':'stage6-533-targeted-overlay.2','base_path':str(BASE),'base_manifest_sha256':I[str(BASE/'manifest.json')]['sha256'],'base_specs_sha256':I[str(BASE/'numerical_specs.json')]['sha256'],'controller_acceptance':None,'patches':list(patches.values()),'universal_execution_gate_ref':'execution_registration_gate.json','unchanged':'source IDs/versions, original cohorts, exact_formula, original source cards, stage5 statuses and held destinations unchanged','local_gap_exhaustiveness':'not exhaustive; all533 registration remains mandatory'}
dump('spec_overlay.json',overlay);dump('unresolved_text_evidence.json',evidence);dump('execution_registration_gate.json',universal)
newcounts=collections.Counter(s['batch'] for s in specs);newcounts['G01']-=1;newcounts['G11']+=1
batches={'version':'stage6-batch-overlay.2','base_plan':str(BASE/'batch_plan.json'),'base_plan_sha256':I[str(BASE/'batch_plan.json')]['sha256'],'reassignments':[{'source_id':'OSAP:2026.10:ReturnSkew','before':'G01','after':'G11','reason':'monthly daily-return skew/moment aggregation, not direct endpoint'}],'new_batches':[{'batch':'G11','title':'月内日收益偏度/高阶矩窗口','count':1,'source_ids':['OSAP:2026.10:ReturnSkew'],'predecessors':['G00','G03'],'execution_gate':['RETURN_SKEW_POLARS_VERSION','RETURN_SKEW_MOMENT_MISSING_CONVENTIONS'],'oracle':'independent hand central moments with correct bias rule after source pin, rowcount/validcount boundary truth table; no values calculated here'}],'effective_counts':dict(newcounts),'total533':sum(newcounts.values()),'G01_empty':'retain historical batch identity but no current ID; no computation to run'}
dump('batch_plan_overlay.json',batches)
prior_no_gates={s['source_id'] for s in specs if not s['local_gates']};addids={p['source_id'] for p in patches.values() if p['append_local_gates']};legacyids={g['source_id'] for g in oldg}
summ={'status':'PASS_TARGETED_METADATA_OVERLAY_ONLY','source_ids533':533,'catalog1153':len(dest),'cohorts_preserved':{'candidate':795,'held_reference':358},'old_explicit_gaps':len(oldg),'old_explicit_gap_ids':len(legacyids),'old_no_explicit_gate_ids':len(prior_no_gates),'text_scan_fields':scanned_fields,'text_uncertainty_evidence_records':len(evidence),'text_uncertainty_ids':len({e['source_id'] for e in evidence}),'patch_ids':len(patches),'added_explicit_gate_records':sum(len(p['append_local_gates']) for p in patches.values()),'new_explicit_gate_ids':len(legacyids|addids),'old_no_gate_now_explicit_ids':sorted(prior_no_gates & addids),'changed_source_ids':list(patches),'formula_source_versions_changed':[],'batch_reassigned_ids':['OSAP:2026.10:ReturnSkew'],'all533_mandatory_registration':True,'data_ready533_not_reclassified_held':True,'native_helper_equivalence_not_closed':list(ds),'real_factor_values_run':0,'text_scan_not_exhaustive_semantic_audit':True}
dump('diff_summary.json',summ)
with (O/'affected_ids.csv').open('w',newline='') as f:
 w=csv.writer(f);w.writerow(['source_id','old_batch','new_batch','changed_fields','added_gate_codes'])
 for sid,p in patches.items():w.writerow([sid,old[sid]['batch'],p['replace'].get('batch',old[sid]['batch']),'|'.join(p['replace']),'|'.join(g['code'] for g in p['append_local_gates'])])
I[str(Path(__file__))]={'sha256':sha(Path(__file__).read_bytes()),'bytes':Path(__file__).stat().st_size};dump('input_manifest.json',{'inputs':I,'v1_all_output_hashes_verified':base_bindings,'no_source_body_reads':True,'no_extra_model_call':True})
print(json.dumps({k:v for k,v in summ.items() if k not in ['changed_source_ids','old_no_gate_now_explicit_ids']},ensure_ascii=False,indent=2));print('effective_batch_counts',dict(newcounts))
