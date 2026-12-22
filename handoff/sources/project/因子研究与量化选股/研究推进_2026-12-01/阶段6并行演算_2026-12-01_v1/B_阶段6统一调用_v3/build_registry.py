"""Projection of exact533 metadata and pinned accepted component routes; no factor math."""
from pathlib import Path
import hashlib,importlib.util,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;NUM=H.parent;RUN=NUM.parent;BOARD=RUN.parent
CTL=BOARD/'中控/新中控接手_2026-12-01'
def load(p):return json.loads(Path(p).read_text())
def canonical(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'))
def digest(x):return hashlib.sha256(canonical(x).encode()).hexdigest()
def pin(p):p=Path(p).resolve();return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def module(name,p):s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

# Only a matching existing root receipt can activate a batch's registered sources.
FINANCE={
 '经营七项原生角色真实计算中控验收_v1.json':'D_经营七项角色修正实现_v20',
 '原生净融资净派现十二项真实计算中控验收_v1.json':'D_JKP净融资派现算子_v15',
 'JKP28公式84合并168分支中控验收_v1.json':'D_JKP共享余额算子_v5',
 'JKP11组合33合并66分支中控验收_v1.json':'D_JKP组合余额算子_v6',
 'JKP六项辅助依赖18合并36分支中控验收_v1.json':'D_JKP组合余额算子_v6/helper6_run_v1',
 '长变化单季四项真实计算中控验收_v1.json':'D_JKP长变化单季统计算子_v18',
 'dsale_dinv年报真实有限分支中控验收_v1.json':'D_dsale_dinv真实有限分支_v16',
 'JKP流量比率13项真实计算与合同更正中控验收_v1.json':'D_JKP流量比率算子_v10',
 'JKP效率周转8项真实计算中控验收_v1.json':'D_JKP效率周转算子_v11',
 'JKP流量增长16项真实计算中控验收_v1.json':'D_JKP流量增长算子_v12',
 'JKP预期现金流16项真实计算中控验收_v1.json':'D_JKP预期现金流算子_v14',
 'CCC负成本有限边界计算中控验收_v1.json':'D_CCC真实有限分支_v13',
 'tax_pi正税前利润真实比率中控验收_v1.json':'D_tax_pi真实有限分支_v17',
}

def build():
 cp=CTL/'当前533计算验收覆盖_v49.json';coverage=load(cp);assert len(coverage['records'])==533
 reader=RUN/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py'
 specs={x['source_id']:x for x in module('unified_frozen_specs',reader).effective_specs()};assert len(specs)==533
 capabilities=load(H/'capabilities.json')if(H/'capabilities.json').exists()else{}
 groups={};records={};allpins={str(cp):pin(cp),str(reader):pin(reader)}
 def group(key,kind,folder,contractfile='contract.json',**kwargs):
  if key not in groups:
   p=NUM/folder;c=load(p/contractfile)
   groups[key]=dict(group=key,kind=kind,folder=str(p),contract=pin(p/contractfile),tested=False,**kwargs)
  return groups[key]
 for root in coverage['records']:
  sid=root['source_id'];spec=specs[sid];assert spec['source_version']==root['source_version']
  accepted=root['status'].startswith('CONTROLLER_ACCEPTED')
  rec=dict(source_id=sid,source_version=root['source_version'],accepted_case=accepted,root_status=root['status'],root_receipts=root.get('acceptance_evidence',[]),source_spec_entry=str(reader)+'#effective_specs/'+sid,source_parameters=spec['parameters_and_guards'],routes=[],execution_state='ADAPTER_PENDING'if accepted else'HELD_UNACCEPTED',limits=root.get('local_gates',[]))
  records[sid]=rec
  for b in rec['root_receipts']:
   assert pin(b['path'])['sha256']==b['sha256'];allpins[b['path']]=pin(b['path'])
  if not accepted:continue
  receipts={Path(b['path']).name for b in rec['root_receipts']}
  def add(g,version,basis,params,roles,source_entry=None,**extra):
   rid=digest(dict(source=sid,version=version,basis=basis,params=params))
   rec['routes'].append(dict(route_id=rid,project_version=version,input_basis=basis,parameters=params,group=g['group'],kind=g['kind'],execution_state='EXECUTABLE_TESTED'if g['tested']else'ADAPTER_PENDING',role_bindings=roles,root_receipts=rec['root_receipts'],source_entry=source_entry,**extra))
  for receipt,folder in FINANCE.items():
   if receipt not in receipts:continue
   g=group(folder,'finance',folder,'batch_contract_v5_1.json'if folder=='D_JKP共享余额算子_v5'else'batch_contract.json');c=load(g['contract']['path']);source=next(x for x in c['sources']if x['source_id']==sid)
   operator=pin(c['operator']['path']);g['operator']=operator
   if folder=='D_JKP共享余额算子_v5':g['context']=pin(Path(g['folder'])/'context_v5_1.py');g['context_style']='balance';g['expected_output']=pin(Path(g['folder'])/'raw_values_v5_1.json')
   elif folder.startswith('D_JKP组合余额算子_v6'):g['context']=pin(c['context_reuse']['path']);g['context_style']='balance'
   elif folder=='D_JKP长变化单季统计算子_v18':g['context']=pin(c['context_reuse']['path']);g['context_style']='statistics'
   else:g['context']=pin(Path(g['folder'])/'flow_context.py');g['context_style']='flow'
   if folder=='D_经营七项角色修正实现_v20':add(g,source['project_definition_version'],c['version']+':'+c['input_cache']['sha256'],{'component':source['name']},[dict(input=b['input'],actual_fields=b['effective_fields'])for b in source['role_bindings']],source_entry=source,guard_kind='V20_ADOPTED_ROLE_DELTA',signed_contract=g['contract'])
   else:add(g,source['project_definition_version'],c['version']+':'+c['input_cache']['sha256'],{'component':source['name']},source['role_bindings'],source_entry=source)
  if '17函数首批真实数值中控验收_v1.json'in receipts:
   g=group('TA_default17','technical17','A_共享价格计算组_v2');c=load(g['contract']['path']);d=c['source_contracts'][sid];g['operator']=pin(Path(g['folder'])/'native.py')
   add(g,c['version'],c['basis']+':'+c['packet']['sha256'],d['parameters'],[dict(input=d['role'],actual_fields=[d['field']])],source_entry=d)
  if '月度36项项目计算中控验收_v1.json'in receipts:
   sub='JKP31_monthly_price_index_components_v1'if sid.startswith('JKP')else'OSAP16_monthly_operator_components_v1';folder='A_市场66与月窗组件_v8/'+sub
   g=group(sub,'monthly_jkp'if sid.startswith('JKP')else'monthly_osap',folder);c=load(g['contract']['path']);source=next(x for x in c['source_scope']if x['source_id']==sid)
   params=source['parameters']if sid.startswith('JKP')else{k:source[k]for k in ['lags','kind','MR_all_original_missing_guard']}
   role=('RI'if source['parameters']['kind']=='RET_RI_RATIO'else'monthly_total_return')if sid.startswith('JKP')else'ret';g['operator']=pin(Path(g['folder'])/('monthly.py'if sid.startswith('JKP')else'operators.py'))
   add(g,c['version'],c['version']+':'+(c.get('input_packet')or c['packet'])['sha256'],params,[dict(input=role,actual_fields=['stocks.closeadj','stocks.date'])],source_entry=source)
  if '长季节性11项真实计算中控验收_v1.json'in receipts:
   g=group('long_seasonal','monthly_long','A_市场66与月窗组件_v8/long_seasonal_numeric_v1');c=load(g['contract']['path']);source=next(x for x in c['scope_register']if x['source_id']==sid);sp=source['source_spec'];params=sp['parameters']if sid.startswith('JKP')else{k:sp[k]for k in ['lags','kind','MR_all_original_missing_guard']}
   add(g,source['input_project_version'],c['version']+':'+c['packet']['sha256'],params,[dict(input='monthly_total_return'if sid.startswith('JKP')else'ret',actual_fields=['stocks.closeadj','stocks.date'])],source_entry=source)
  if '市场量价四项真实计算中控验收_v1.json'in receipts:
   if sid.endswith(':Price'):
    g=group('Price_nominal','price','A_市场66与月窗组件_v8/Price_nominal_endpoint_v1');c=load(g['contract']['path'])
    add(g,c['execution_version'],'NOMINAL_CLOSEUNADJ:'+c['packet']['sha256'],{},[dict(input=c['source_role'],actual_fields=['stocks.closeunadj'],binding=c['binding'])])
   else:
    g=group('Volume_HL','volume_hl','A_市场66与月窗组件_v8/local_volume_HL_project_v1');c=load(g['contract']['path']);g['operator']=pin(Path(g['folder'])/'components.py')
    isvol=sid.endswith(':VolumeTrend');version=c['projects']['VolumeTrend'if isvol else'CS_HL']['name'];roles=[dict(input='vol',actual_fields=['stocks.volume'])]if isvol else[dict(input=f,actual_fields=['stocks.'+f])for f in ['high','low','close']]
    add(g,version,version+':'+c['packet']['sha256'],{},roles)
  if 'OSAP价差共享CS项目别名中控验收_v1.json'in receipts:
   alias=NUM/'A_市场66与月窗组件_v8/BidAskSpread_shared_project_alias_v1';ac=load(alias/'contract.json')
   g=group('Volume_HL','volume_hl','A_市场66与月窗组件_v8/local_volume_HL_project_v1');c=load(g['contract']['path']);g['operator']=pin(Path(g['folder'])/'components.py');g['alias_contract']=pin(alias/'contract.json');g['alias_expected_output']=pin(alias/'raw_results.json')
   add(g,ac['version'],ac['input_basis'],{},[dict(input=ac['source_role'],actual_fields=ac['binding']['fields'],binding=ac['binding'])])
 # Preserve the already accepted C81 resolver as metadata, never relabel it as a math engine.
 c81=NUM/'C81_当前调用与输入输出交接_v2/receipt_overlay_v2_1/interface.py'
 cat=module('unified_C81_effective',c81).Catalog();allpins[str(c81)]=pin(c81)
 for v in cat.variants.values():
  sid=v['source_id'];rec=records[sid];basis='C81_PINNED_INPUT:'+digest(dict(prefix=v['input_prefix'],config=v['configuration']))
  rec['routes'].append(dict(route_id=digest(v),project_version=v['implementation_version'],input_basis=basis,parameters=v['source_parameters'],variant_key=v['variant_key'],execution_state='METADATA_ONLY',kind='C81_metadata',group='C81_metadata',root_receipts=v['case_acceptance'],C81_effective_entry=pin(c81),C81_variant=v))
 # C81 exact metadata route gains an explicit mathematical adapter, not a new definition.
 sid='FORMULAIC101:037';route=records[sid]['routes'][0]
 assert route['C81_variant']['implementation_version']=='PROJECT_FORMULAIC037_SEPARATE_COMPONENT_DEPENDENCIES_V2'
 g=group('C81_037_separate','cross037','C_037独立分量修订_v6')
 g['operator']=route['C81_variant']['calculation_function']['module']
 g['checkpoint_interface']=pin(NUM/'B_Formulaic018_037审查_v1/checkpoint_interface.json')
 g['expected_output']=route['C81_variant']['numeric_output_artifact']
 route.update(group=g['group'],kind=g['kind'],role_bindings=[dict(input=a,actual_fields=[b])for a,b in [('O','stocks.open'),('C','stocks.close')]])
 from register_cross import register as register_cross,register_other
 register_cross(NUM,records,group,pin)
 register_other(NUM,records,group,pin)
 from register_assets import register as register_assets
 register_assets(NUM,records,group,pin,digest)
 from register_tail import register as register_tail
 register_tail(NUM,records,group,pin,digest)
 from register_osap_finance import register as register_osap
 register_osap(NUM,records,group,pin,digest)
 from register_technical import register
 register(NUM,records,group,pin,digest)
 # Only the explicit newly signed STC project; old native STC remains unregistered.
 sid='TALIB::STC';rec=records[sid]
 if rec['accepted_case']:
  g=group('STC_rational_unity','stc_certified','A_STC有理目标与分支证书_v11_retry_v3');c=load(g['contract']['path']);g['operator']=pin(NUM/'A_STC有理目标与分支证书_v11/kernel.py');g['expected_output']=pin(Path(g['folder'])/'raw_results.json')
  assert c['project_version']=='PROJECT_STC_IDEAL_RATIONAL_UNITY_EMA_FIXEDSEED_V1'
  for v in c['state_starts']:
   version=c['project_version'];basis='STC256_CERTIFIED:'+c['input']['sha256']+':'+v['version'];params=c['parameters'];rid=digest(dict(source=sid,version=version,basis=basis,params=params))
   rec['routes'].append(dict(route_id=rid,project_version=version,input_basis=basis,parameters=params,group=g['group'],kind=g['kind'],execution_state='ADAPTER_PENDING',role_bindings=[dict(input='inReal',actual_fields=['stocks.close'])],root_receipts=rec['root_receipts'],execution_version=v['version']))
 # Actual manifests bind inputs and runtime dependencies; a basis-name digest is not an input hash.
 manifestdir=H/'input_manifests';manifestdir.mkdir(exist_ok=True)
 for key,g in groups.items():
  c=load(g['contract']['path']);dependencies={}
  def dep(p):
   p=Path(p)
   if p.is_file():dependencies[str(p.resolve())]=pin(p)
  def recurse_pins(x):
   if isinstance(x,dict):
    if 'path'in x and 'sha256'in x:
     p=Path(x['path']);assert pin(p)['sha256']==x['sha256'];dep(p)
    for v in x.values():recurse_pins(v)
   elif isinstance(x,list):
    for v in x:recurse_pins(v)
  for field in ['input','input_cache','quality_cache','source_refs','input_packet','packet','monthly_inputs','monthly_input_contract','monthly_input_delivery','input_manifest','input_delivery','calendar','qualification','selection_before_values']:
   if field in c:recurse_pins(c[field])
  if 'alias_contract'in g:dep(g['alias_contract']['path'])
  dep(g['contract']['path']);dep(H/'pre_guards.py');dep(H/'dependency_kinds.py')
  for name in ['operator','context']:
   if name in g:dep(g[name]['path'])
  for p in (Path(g['folder'])).glob('*.py'):dep(p)
  for p in (RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1').glob('*.py'):dep(p)
  for p in (RUN/'阶段5顺序数据验收/B_阶段5用途消费门槛_v1').glob('*.py'):dep(p)
  dep(RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py')
  if g['kind']=='monthly_long':
   for entry in c['scope_register']:dep(entry['kernel']['path']);dep(entry['parent_contract']['path'])
  if g['kind']in ['cross018','cross033','close_series','rsqr','qlib26','quick3']:
   dep(H/'other_C81_adapter.py');dep(H/'register_cross.py');dep(H/'output_units.py')
   if'checkpoint_interface'in g:dep(g['checkpoint_interface']['path']);recurse_pins(load(g['checkpoint_interface']['path'])['checkpoint'])
   if'C81_input'in g:dep(g['C81_input']['path']);recurse_pins(load(g['C81_input']['path'])['checkpoint'])
   if'inputs'in c:recurse_pins(c['inputs'])
   for dependency_key in ['unit_metadata','pool_metadata','expected_pool','calendar']:
    if dependency_key in c:recurse_pins(c[dependency_key])
   for p in (NUM/'C_共享时序算子扩展_v3').glob('*.py'):dep(p)
   if g['kind']=='quick3':
    for p in (NUM/'C_Qlib_Formulaic计算实现_v2').glob('*.py'):dep(p)
    recurse_pins(load(NUM/'C_Qlib_Formulaic计算实现_v2/policy.json'))
   if g['kind']=='qlib26':dep(NUM/'C_横截面时序组合计算_v2/operators.py');dep(g['native_operator']['path']);dep(g['stable_operator']['path'])
  if g['kind']=='cross_formula':
   dep(H/'cross_adapter.py');dep(H/'register_cross.py');dep(H/'output_units.py');dep(g['C81_input']['path']);recurse_pins(load(g['C81_input']['path'])['checkpoint']);recurse_pins(c['pool_schedule'])
   if'input_unit_scaffold'in c:recurse_pins(c['input_unit_scaffold'])
   if'units'in c:recurse_pins(c['units'])
   dep(NUM/'C_横截面时序组合计算_v2/operators.py')
  if g['kind']=='technical_bulk':
   dep(H/'technical_adapter.py');dep(H/'register_technical.py')
   for p in Path(g['folder']).glob('*.dylib'):dep(p)
   recurse_pins(c['functions'])
   if g['technical_kind']=='v6':dep(Path(g['folder'])/'execution_retry_v2/contract.json');dep(NUM/'A_复合时序与Hilbert组件_v5/input_checks.py')
  if g['kind']=='technical17':
   dep(Path(g['folder'])/'source_reference.dylib');recurse_pins(c['source_contracts'])
  if g['kind']=='cross037':
   dep(g['checkpoint_interface']['path']);ci=load(g['checkpoint_interface']['path']);dep(ci['checkpoint']['path']);dep(ci['time']['calendar']['path']);dep(ci['bindings']['expected_pool']['path'])
   dep(NUM/'C_Formulaic018_037计算_v5/kernels.py')
  if g['kind']=='stc_certified':
   dep(H/'stc_adapter.py');dep(NUM/'A_复合时序与Hilbert组件_v5/input_checks.py');recurse_pins(c['input_pins'])
  if g['kind']=='asset_native':
   dep(H/'asset_adapter.py');dep(H/'register_assets.py');recurse_pins(g['packet']);recurse_pins(g['source_refs'])
   if'requests'in g:recurse_pins(g['requests'])
   for p in (NUM/'D_财报真实适配_v2/real_run_v1').glob('*.py'):dep(p)
   recurse_pins(load(NUM/'D_财报真实适配_v2/interface_binding.json'))
  if g['kind']=='tail_market':
   dep(H/'tail_adapter.py');dep(H/'register_tail.py')
   for field in ['registered_binding','partial_vectors','partial_vector_manifest','new_typed_packet','new_input_handoff','new_input_root_acceptance','complete_target_population','decision_eligible','prior_vectors','prior_vectors_manifest','source_index','month_presence_proof_kernel','qcut_module']:
    if field in c:recurse_pins(c[field])
   if g['tail_style']=='prc_high':recurse_pins(c['request']['input']);recurse_pins(c['receipt']);recurse_pins(c['input_pins'])
   if g['tail_style']=='jkp_ff':recurse_pins(c['old_contract']['bindings']);recurse_pins(c['lineage']);recurse_pins(c['FF3_mask_result']);recurse_pins(c['RF_values'])
   if g['tail_style']=='momvol':dep(Path(g['folder'])/'monthly_volume_inputs_REAL.parquet')
   if g['tail_style']=='rsi_real':
    recurse_pins(c);dep(g['launch_metadata']['path']);recurse_pins(load(c['controller_dir']+'/并行首批RSI真实输入中控验收_v1.json')['input_manifest'])
   if g['tail_style']=='prc':recurse_pins(c['authority'])
  if g['kind']=='osap_finance':
   dep(H/'osap_finance_adapter.py');dep(H/'register_osap_finance.py')
   for p in (NUM/'D_共享财报公式组_v2').glob('*.py'):dep(p)
   dep(NUM/'D_共享财报公式组_v2/quality12.parquet');dep(NUM/'D_共享财报公式组_v2/field_quality_read_plan.json')
  if g['kind']in ['finance','osap_finance','asset_native']:
   dep(NUM/'D_财报真实适配_v2/real_run_v1/native_cache.py')
   if key=='D_经营七项角色修正实现_v20':dep(H/'v20_guard.py');recurse_pins(c['dependency_authorization']);recurse_pins(c['proposal']);dep(Path(g['folder'])/'unit_bindings.json')
   base=RUN/'阶段5顺序数据验收/D_财报持仓'
   for p in (base/'reader_increment_v1').glob('*.py'):dep(p)
   for p in (base/'repair_v1').glob('*.py'):dep(p)
   dep(base/'field_demand.json');dep(base/'financial_ticker_coverage.csv')
   im=load(base/'reader_increment_v1/reader_input_manifest.json')
   for p in im['small_dependency_bindings']:dep(p['path'])
   meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
   for name in ['security_master_native.csv','financial_nonreliance_notices.csv','KHC_Assets_original_correction_overlay.json']:dep(meta/name)
   dep(BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz')
   for p in (NUM/'D_JKP共享余额算子_v5').glob('*.py'):dep(p)
  file=manifestdir/(hashlib.sha256(key.encode()).hexdigest()[:16]+'.json')
  file.write_text(json.dumps(dict(group=key,kind='UNIFIED_ACTUAL_INPUT_AND_RUNTIME_BINDING_MANIFEST_v1',dependencies=list(dependencies.values())),ensure_ascii=False,indent=2)+'\n');g['input_manifest_binding']=pin(file)
  cap=capabilities.get(key,{})
  g['tested']=cap.get('status')=='PASS'and cap.get('input_manifest_sha256')==g['input_manifest_binding']['sha256']and cap.get('worker_sha256')==pin(H/'worker.py')['sha256']and cap.get('api_sha256')==pin(H/'api.py')['sha256']
 assert len({g['input_manifest_binding']['path']for g in groups.values()})==len(groups),'GROUP_MANIFEST_PATH_COLLISION'
 for group_name,g in groups.items():assert load(g['input_manifest_binding']['path'])['group']==group_name,'GROUP_MANIFEST_IDENTITY_MISMATCH'
 for rec in records.values():
  for route in rec['routes']:
   if route['group']in groups:route['execution_state']='EXECUTABLE_TESTED'if groups[route['group']]['tested']else'CALLABLE_PINNED_CASE_NOT_REPLAYED_THIS_BUILD'
  states={x['execution_state']for x in rec['routes']}
  if rec['accepted_case']:rec['execution_state']='EXECUTABLE_TESTED'if'EXECUTABLE_TESTED'in states else'CALLABLE_PINNED_CASE_NOT_REPLAYED_THIS_BUILD'if'CALLABLE_PINNED_CASE_NOT_REPLAYED_THIS_BUILD'in states else'METADATA_ONLY'
  rec['unresolved_route_reason']='NONE'if rec['routes']else'NO_BOUND_COMPONENT_ADAPTER_YET'if rec['accepted_case']else'NO_ROOT_NUMERIC_ACCEPTANCE'
 counts={k:sum(r['execution_state']==k for r in records.values())for k in ['HELD_UNACCEPTED','METADATA_ONLY','ADAPTER_PENDING','CALLABLE_PINNED_CASE_NOT_REPLAYED_THIS_BUILD','EXECUTABLE_TESTED']}
 assert len(records)==533 and counts['HELD_UNACCEPTED']==15
 out=dict(schema='STAGE6_EXACT533_ROUTE_PROJECTION_v1',coverage_pin=pin(cp),source_specs_reader=pin(reader),counts=counts,records=records,groups=groups,pins=list(allpins.values()),not_new_formula_acceptance=True)
 (H/'registry.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(counts)
if __name__=='__main__':build()
