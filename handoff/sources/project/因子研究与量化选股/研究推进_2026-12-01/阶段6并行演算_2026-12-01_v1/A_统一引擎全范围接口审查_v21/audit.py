"""Read-only code/metadata audit. Does not call calculate/worker or any numerical input."""
from pathlib import Path
import json,hashlib,sys,importlib.util,collections,csv,ast
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;P=H.parent;M=P.parent.parent/'中控/新中控接手_2026-12-01';B=P/'B_阶段6统一调用_v8_1';V=P/'B_阶段6统一调用_v3'
opened=set();denials=[]
def hook(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes)):return
 p=Path(args[0].decode()if isinstance(args[0],bytes)else args[0]).resolve();s=str(p)
 if not p.is_relative_to(P.parent.parent):return
 if p.suffix.lower()in ['.parquet','.npz','.npy','.csv.gz']or any(t in s for t in ['/real_execution/','/runs/','/tests/','raw_results','raw_values','history_comparisons','oracle_checks']):
  # Our output matrix csv is an explicit audit artifact, never an input.
  if not p.is_relative_to(H):denials.append(s);raise ValueError('AUDIT_NUMERIC_PAYLOAD_FORBIDDEN:'+s)
 opened.add(s)
sys.addaudithook(hook)
pins={}
def read(p):
 p=Path(p).resolve();b=p.read_bytes();pins[str(p)]=dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest());return b.decode()
def load(p):return json.loads(read(p))
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def unique(xs):return list(dict.fromkeys(xs))
def ev(p,fn=None,needle=None):
 s=read(p);lines=s.splitlines();start=end=None
 if fn:
  node=next(x for x in ast.walk(ast.parse(s))if isinstance(x,(ast.FunctionDef,ast.AsyncFunctionDef))and x.name==fn);start=node.lineno;end=node.end_lineno
 if needle:
  hits=[i+1 for i,l in enumerate(lines)if needle in l];start=hits[0]if hits else None;end=start
 return dict(path=str(Path(p).resolve()),start_line=start,end_line=end,sha256=pins[str(Path(p).resolve())]['sha256'])
coverage=load(M/'当前533计算验收覆盖_v51.json');registry=load(V/'registry.json');assert len(coverage['records'])==len(registry['records'])==533
spec_path=P.parent/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py';read(spec_path);sp=importlib.util.spec_from_file_location('_a21_read_specs',spec_path);sm=importlib.util.module_from_spec(sp);sp.loader.exec_module(sm);specs={x['source_id']:x for x in sm.effective_specs()}
# Explicitly retain all metadata parents imported by effective_specs.
ov=load(spec_path.parent/'spec_overlay.json');load(Path(ov['base_path'])/'numerical_specs.json');read(Path(ov['base_path'])/'manifest.json');load(spec_path.parent/'execution_registration_gate.json')
for p in B.glob('*.py'):read(p)
for p in V.glob('*adapter.py'):read(p)
for p in [V/'dependency_kinds.py',V/'pre_guards.py']:read(p)
load(B/'real_contract.json');load(B/'release_status.json');read(B/'README.md')
groupmeta={}
for key,g in registry['groups'].items():
 contract=load(g['contract']['path']);manifest=load(g['input_manifest_binding']['path']);groupmeta[key]=dict(group=g,contract=contract,manifest=manifest)
# Actual API route resolution only: importing this API performs no numerical reads.
sp=importlib.util.spec_from_file_location('_a21_registry_api',B/'api.py');api=importlib.util.module_from_spec(sp);sp.loader.exec_module(api);reg=api.Registry();metadata_calls=[];held=[]
for sid,rec in registry['records'].items():
 if not rec['accepted_case']:
  try:reg.resolve(sid,source_version=rec['source_version'],project_version='',input_basis='',parameters={})
  except ValueError as e:held.append(dict(source_id=sid,error=str(e)))
  else:raise AssertionError('held resolved')
 for rt in rec['routes']:
  call=reg.call(sid,source_version=rec['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key'))
  assert call['route_id']==rt['route_id'];metadata_calls.append(dict(source_id=sid,route_id=rt['route_id']))
save('metadata_resolution_probe.json',dict(actual_api='Registry.call only, nevercalculate',sources=len({x['source_id']for x in metadata_calls}),routes=len(metadata_calls),held=held,worker_launches=0,numerical_payload_reads=0))
# Every dispatch implementation branch is explicitly mapped from worker.main.
adapters={
 'technical_bulk':(V/'technical_adapter.py','calculate'),'technical17':(B/'worker.py','technical17'),
 'finance':(B/'worker.py','finance'),'osap_finance':(V/'osap_finance_adapter.py','calculate'),'asset_native':(V/'asset_adapter.py','calculate'),
 'monthly_osap':(B/'worker.py','monthly'),'monthly_jkp':(B/'worker.py','monthly'),'monthly_long':(B/'worker.py','monthly'),
 'cross037':(B/'worker.py','cross037'),'cross_formula':(V/'cross_adapter.py','calculate'),
 'cross018':(V/'other_C81_adapter.py','calculate'),'cross033':(V/'other_C81_adapter.py','calculate'),'close_series':(V/'other_C81_adapter.py','calculate'),'rsqr':(V/'other_C81_adapter.py','calculate'),'qlib26':(V/'other_C81_adapter.py','calculate'),'quick3':(V/'other_C81_adapter.py','calculate'),
 'tail_market':(V/'tail_adapter.py','calculate'),'volume_hl':(B/'worker.py','market'),'price':(B/'worker.py','market'),'stc_certified':(V/'stc_adapter.py','calculate')}
adapter_evidence={k:ev(*v)for k,v in adapters.items()}
scoped_ev=dict(general=ev(B/'prepared_adapter.py','validate_metadata'),dispatch=ev(B/'prepared_adapter.py','calculate_scoped'),financial=ev(B/'prepared_finance.py','validate'),cross=ev(B/'prepared_cross.py','validate'),real=ev(B/'prepared_real.py','metadata_preflight'),registry=ev(B/'api.py','resolve'),worker=ev(B/'worker.py','main'))
# Per-source classification uses actual route kind/source-entry state modes; nevername guesses.
def batches(sid,rr):
 if not rr:
  return 'S08_FINANCIAL_HISTORICAL_CS_OLS'if sid in ['OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility']else'S03_RECURSIVE_CERTIFIED_MULTI_OUTPUT'if sid.startswith('TALIB::')else'S10_PENDING_SCOPE'
 ks={r['kind']for r in rr};styles={registry['groups'][r['group']].get('tail_style')for r in rr}
 if ks&{'finance','osap_finance','asset_native'}:
  return 'S07_FINANCIAL_SIGNED_ROLE_OR_ENTITY'if any(r.get('guard_kind')for r in rr)else'S06_FINANCIAL_ASOF_CONTEXT'
 if ks&{'cross018','cross033','cross037','cross_formula'}or styles&{'momrev','momvol'}:return 'S05_DYNAMIC_FULL_POOL_CS'
 if any(k.startswith('monthly')for k in ks)or 'high52'in styles:return'S04_MONTHLY_CALENDAR_WINDOWS'
 if 'jkp_ff'in styles or'prc_high'in styles:return'S09_REFERENCE_DATE_RF_ROLE'
 if'stc_certified'in ks or'rsi_real'in styles or any((r.get('source_entry')or{}).get('category',(r.get('source_entry')or{}).get('kind'))=='STRICT_PREFIX_STATE'for r in rr):return'S03_RECURSIVE_CERTIFIED_MULTI_OUTPUT'
 if any('CANDLE'in str(r.get('execution_version',''))or (r.get('source_entry')or{}).get('category')=='CANDLE_PREVIOUS_THRESHOLDS'for r in rr):return'S02_CANDLE_THRESHOLD_CONFIRMATION'
 return'S01_FINITE_SCALAR_ROLLING_OHLCV'
rows=[];route_rows=[];allbatch=collections.defaultdict(list)
for cr in coverage['records']:
 sid=cr['source_id'];rr=registry['records'][sid]['routes'];spec=specs[sid];accepted=cr['status']!='NOT_IMPLEMENTED_OR_NUMERIC_NOT_ACCEPTED';rec=registry['records'][sid]
 art=[]
 for rt in rr:
  profile=None
  if sid=='TALIB::SMA'and rt['project_version']=='SMA_STABLE_SAME_MATH_v1:SMA_STABLE_SAME_MATH_v1':profile='ARTIFICIAL_FINITE_SMA_REGISTERED_DEFAULT30'
  elif sid=='TALIB::EMA'and rt['project_version']=='PROJECT_STATE_SEED20180102_DAILY_v1':profile='ARTIFICIAL_STRICT_PREFIX_EMA_SEED20180102'
  elif rt['kind']=='finance'and not rt.get('guard_kind'):profile='ARTIFICIAL_FISCALREPORT_SINGLE_GROUP_USD_ARY_ARQ_MODEL'
  elif sid=='FORMULAIC101:029'and rt['group']=='C_Formulaic历史价格变化率八项_v6':profile='ARTIFICIAL_FULL_DYNAMIC_POOLS_FORMULAIC029_CLOSE12'
  if profile:art.append(dict(route_id=rt['route_id'],profile=profile))
  gg=registry['groups'][rt['group']];route_rows.append(dict(source_id=sid,route_id=rt['route_id'],kind=rt['kind'],group=rt['group'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key'),execution_version=rt.get('execution_version'),outputs=rt.get('outputs'),guard_kind=rt.get('guard_kind'),role_bindings=rt.get('role_bindings'),fixed_adapter_present=rt['kind']in adapters,adapter=adapter_evidence.get(rt['kind']),kernel_reuse_refs={k:v for k,v in gg.items()if k in ['operator','native_operator','stable_operator','context']},artificial_condition_profile=profile,fixed_scope_contract=gg['contract'],fixed_input_manifest_reference=gg['input_manifest_binding'],fixed_case_replayed_in_this_audit=False))
 fields=[]
 for rt in rr:
  for z in rt.get('role_bindings',[]):fields.append(dict(role=z['input'],actual_fields=z['actual_fields'],guard_kind=rt.get('guard_kind'),binding=z.get('binding')))
 fields=list({json.dumps(x,sort_keys=True,ensure_ascii=False):x for x in fields}.values())
 batch=batches(sid,rr);allbatch[batch].append(sid)
 fixed='FIXED_ADAPTER_AND_METADATA_ROUTE_RESOLVED_NOT_REPLAYED'if rr and rec['accepted_case']else'NEW_CONTROLLER_ACCEPTANCE_NOT_IN_V3_REGISTRY'if accepted else'PENDING_NUMERIC_NOT_OPEN'
 real='EXACT_REAL_SMA30_3IDS_2DAYS_6ROWS_ONLY'if sid=='TALIB::SMA'else'NO_REAL_SUPPLIED_SOURCE_ADAPTER'
 gaps=[]
 if accepted and not rr:gaps.append('Import latest accepted source/project/role/receipt into versionedregistry AND minimalshared adapter; no source-only unlock.')
 if not art:gaps.append('Supplied artificial context not adapted for this source; fixed-cache path is not supplied execution.')
 else:gaps.append('Only listed ARTIFICIAL bounded profile satisfies codebranch; allregistered variants/fullhistory/REAL are not implied; route-eligible financial definitions not individually scope-replayed bythis audit.')
 if real!='EXACT_REAL_SMA30_3IDS_2DAYS_6ROWS_ONLY':gaps.append('REAL dispatch enters exactSMA metadata_preflight before other families; add versioned family-awareapproved supplied binding, not ArtificialInput disguise.')
 else:gaps.append('SMA REAL onlyexact747packet/scope anddefault30; separately approved differentIDs/dates cannot pass currentliteral guard.')
 row=dict(source_id=sid,concept_family=cr['concept_family'],source_version=cr['source_version'],controller_v51_status=cr['status'],controller_accepted_case=accepted,controller_accepted_scope=cr.get('accepted_scope'),controller_acceptance_evidence=cr.get('acceptance_evidence'),registry_accepted_case=rec['accepted_case'],fixed_lane=fixed,route_count=len(rr),groups=unique([r['group']for r in rr]),dispatch_kinds=unique([r['kind']for r in rr]),artificial_supplied_profiles=art,artificial_source_condition_eligible=bool(art),artificial_arbitrary_approved_context=False,real_supplied_status=real,arbitrary_approved_REAL_context_callable=False,accepted_native_field_role_bindings=fields,source_requested_fields=spec['required_fields'],source_input_frequency=spec['input_frequency'],scoring_frequency_applicability=spec['scoring_frequency_applicability'],window=spec['window'],window_unit=spec['window_unit'],minimum_history_source_rule=spec['minimum_history_source_rule'],source_clock=spec['source_clock'],industry_or_entity_requirement=spec['industry_or_entity_requirement'],source_window_policy=spec['source_window_policy'],source_missing_zero_branches=spec['source_missing_zero_branches'],native_input_basis_versions=unique([r['input_basis']for r in rr]),reusable_operator_modules=spec['reusable_operator_modules'],shared_batch=batch,minimal_interface_gaps=gaps,local_gates=cr.get('local_gates',[]),execution_registration_required=True,full_source_family_accepted=False,efficacy_tested=False,scope_conclusion='CODE_AND_METADATA_ONLY_NOT_NEW_NUMERIC_OR_HISTORICAL_ACCEPTANCE')
 rows.append(row)
assert len(rows)==len({r['source_id']for r in rows})==533
save('source_interface_matrix.json',rows);save('route_interface_matrix.json',route_rows)
with (H/'source_interface_matrix.csv').open('w',newline='')as f:
 cols=['source_id','controller_accepted_case','registry_accepted_case','fixed_lane','route_count','artificial_source_condition_eligible','real_supplied_status','arbitrary_approved_REAL_context_callable','shared_batch','groups','dispatch_kinds','minimal_interface_gaps'];w=csv.DictWriter(f,fieldnames=cols);w.writeheader()
 for r in rows:w.writerow({k:json.dumps(r[k],ensure_ascii=False)if isinstance(r[k],(list,dict))else r[k]for k in cols})
summary=dict(total533=len(rows),controller_accepted524=sum(x['controller_accepted_case']for x in rows),pending9=sum(not x['controller_accepted_case']for x in rows),fixed_registered_sources=sum(x['registry_accepted_case']for x in rows),accepted_missing_registry=[x['source_id']for x in rows if x['controller_accepted_case']and not x['registry_accepted_case']],registered_route_variants=len(route_rows),fixed_adapters_present_sources=sum(bool(x['groups'])and all(k in adapters for k in x['dispatch_kinds'])for x in rows),artificial_source_condition_eligible=sum(x['artificial_source_condition_eligible']for x in rows),artificial_finance_source_condition_eligible=sum(any(p['profile'].startswith('ARTIFICIAL_FISCAL')for p in x['artificial_supplied_profiles'])for x in rows),real_exact_profile_sources=1,arbitrary_approved_REAL_sources=0,batch_counts={k:len(v)for k,v in allbatch.items()},source_parameter_family_not_independent_alpha=True,allhistory_fullfamily_complete=0,new_numeric_calls=0,worker_launches=0,numeric_payload_reads=0,blocked_payload_attempts=denials)
save('summary.json',summary);save('dispatch_evidence.json',dict(fixed=adapter_evidence,scoped=scoped_ev))
save('input_manifest.json',dict(code_and_metadata_pins=list(pins.values()),registry_resolver_opened_project_files=sorted(opened),numeric_payload_reads=0,worker_launches=0,blocked_payload_attempts=denials))
save('batch_source_ids.json',dict(batches=[dict(batch=k,count=len(v),source_ids=v)for k,v in sorted(allbatch.items())],exact_union533=True))
print(json.dumps(summary,ensure_ascii=False))
