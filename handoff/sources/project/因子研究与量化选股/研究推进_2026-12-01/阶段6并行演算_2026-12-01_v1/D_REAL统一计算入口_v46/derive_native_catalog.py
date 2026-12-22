"""Metadata-only effective native component/variant/scope extraction. No runtime imports."""
from pathlib import Path
import json,hashlib,ast
H=Path(__file__).resolve().parent;B=H.parent;c=json.loads((H/'catalog.json').read_text());reads=[]
def load(p,label):
 p=Path(p);assert p.suffix=='.json'and p.name not in ['raw_values.json','features_REAL.json','033_native_key_effective.json'];b=p.read_bytes();reads.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),classification=label));return json.loads(b)
def sha(x):return hashlib.sha256(json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
p265=load(B/'C_REAL价格265共享接入_v44/plan.json','source contract');p56=load(B/'C_REAL月窗与市场56共享接入_v45/plan.json','source contract');p5=load(B/'C_REAL参考日期RF五项接入_v46/readset_plan.json','source contract');p34=load(B/'C_REAL动态截面34接入_v47/readset_plan.json','source contract');f162=load(B/'B_REAL财报162共享接入_v36/role_requirement_matrix_v4.json','field role matrix');rr=load(B/'C_有限窗口135共享上下文_v39/routes135.json','pure source route metadata')['routes']+load(B/'C_蜡烛61共享上下文_v41/routes61.json','candle route metadata')['routes'];routes={r['_sid']:r for r in rr};rec=load(B/'B_递归77共享上下文_v28/bindings.json','recursive source contract')['records']
kind=load(B/'B_有限窗口135统一接入_v27/bindings.json','component outputs contract')['records'];agequal=load(B/'A_REAL月龄FAMBeta三项接入_v46/qualification_context.json','qualification roster metadata, no prices/returns');ageids=['SHARADAR:'+str(x)for x in agequal['members']]
# These are explicitly whitelisted AXIS/ROSTER metadata, never price matrices or feature outputs.
axesD=load(B/'C_REAL动态截面34接入_v47/daily_run1/prepared_axes.json','frozen calendar/pool/axis metadata only');axesM=load(B/'C_REAL动态截面34接入_v47/monthly_run1/prepared_axes.json','frozen calendar/pool/axis metadata only')
conditions=load(B/'D_REAL历史均秩研发恢复_v43/runs/real_historical_finance_202012_v43_run1/qualification_conditions.json','frozen qualification flags/IDs only, no financial values');historyids=sorted(k for k,v in conditions['202012'].items()if v['eligible']);assert len(historyids)==2590
norm=load(B/'D_REAL历史均秩研发恢复_v43/runs/real_historical_finance_202012_v43_run1/normalized_checkpoint_receipt.json','checkpoint pin metadata only')
versions={}
for node in ast.parse((B/'A_FAM_Beta数学与投影预算_v18/math_kernel.py').read_text()).body:
 if isinstance(node,ast.Assign)and isinstance(node.value,ast.Constant):
  for t in node.targets:
   if isinstance(t,ast.Name):versions[t.id]=node.value.value
scalar={'MONTH56':'raw','REFERENCE5':'raw','AGEFAM2':'value','DYNAMIC34':'raw','FISCAL162':'raw_exact','HISTORY2':'raw_value','BETA1':'value'}
real_scopes={}
for bid,b in c['batches'].items():
 if bid=='PRICE265':ids=['SHARADAR:'+str(x)for x in p265['ids']];binding={'packet':p265['packet'],'input_manifest':p265['input_manifest']};ref={'kind':'LOCAL_PRICE_PROFILE','scope':b['scope']}
 elif bid=='MONTH56':ids=['SHARADAR:'+str(x)for x in p56['ids']];binding=p56['packets'];ref={'kind':'CALENDAR_AND_SIGNED_LONG11','long_id':p56['long_id'],'long11':list(p56['long11'])}
 elif bid=='REFERENCE5':ids=['SHARADAR:'+str(x)for x in p5['ids']];binding=p5['payload'];ref={'kind':'FF3_BOOL_MASK_MONTHLY_RF_DISTINCT_FREQUENCY','declaration':p5['monthly_RF_declaration']}
 elif bid=='AGEFAM2':ids=ageids;binding={'producer':b['producer_manifest'],'qualified_pool':sha(agequal)};ref={'kind':'COMPLETE_AGE_QCUT_ENDPOINT_POOL','members_hash':sha(sorted(ids))}
 elif bid=='DYNAMIC34':ids=next(iter(axesD['schedule'].values()))['output_ids'];binding={'daily_sources':p34['daily_readset'],'monthly_sources':p34['monthly_readset']};ref={'kind':'PER_NODE_HISTORICAL_POOL','daily_pools_hash':sha(axesD['pools']),'monthly_pools_hash':sha(axesM['pools'])}
 elif bid=='FISCAL162':ids=['SHARADAR:'+str(x)for x in b['scope']['ids']];binding={'producer':b['producer_manifest'],'selected_contract':f162};ref={'kind':'FIELD_ASOF_FISCAL_SCOPE','scope':b['scope']}
 elif bid=='HISTORY2':ids=historyids;binding={'normalized_checkpoint':norm['file'],'producer':b['producer_manifest']};ref={'kind':'OWN_HISTORICAL_RANK_AND_ANNUAL_RD_POOLS','qualification_conditions_hash':reads[-2]['sha256'],'scope':b['scope']}
 else:ids=ageids;binding={'producer':b['producer_manifest'],'definition':b['scope']};ref={'kind':'FULL16969_REFERENCE277MONTHS','scope':b['scope']}
 real_scopes[bid]=dict(output_ids=ids,input_scope_hash=sha(binding),reference_manifest=sha(ref),reference_contract=ref,output_ids_by_source={})
for sid,r in c['records'].items():
 bid=r['batch_id'];r.pop('variant_key',None)
 if bid=='PRICE265':
  source=p265['records'][sid]
  if source['group']=='S03':
   z=rec[sid];r['components']=z['outputs'];r['raw_kind_contract']=z['declared_types'];r['effective_project_version']=z['effective_project_version'];native=z['accepted_route'];r['parameters']=native['parameters'];r['native_variant_binding']=dict(native_route_id=native.get('route_id'),route_id_exported='route_id'in native,registered_seed_start=native.get('registered_seed_start'),runtime_seed_override='2018-01-02'if sid=='TALIB::RSI'else'1997-12-31'if sid=='TALIB::STC'else None,effective_project_version=z['effective_project_version'])
  else:
   native=routes[sid];r['effective_project_version']=native['project_version'];r['parameters']=native['parameters'];r['components']=native.get('outputs')or list(kind[sid]['component_kinds']);r['raw_kind_contract']='integer'if source['group']=='S02'else kind[sid]['component_kinds'];r['native_variant_binding']=dict(native_route_id=native['route_id'],route_id_exported=True,native_variant_key_exported='variant_key'in native,**({'native_variant_key':native['variant_key']}if'variant_key'in native else{}))
  r['component_schema']=dict(kind='EXPORTED_NATIVE_COMPONENT_ID',field='component_id')
 else:
  r['components']=[scalar[bid]];r['component_schema']=dict(kind='NATIVE_SCALAR_FIELD_SELECTOR',field=scalar[bid],native_component_id_exported=False,not_a_new_author_variant=True)
  r['native_variant_binding']=dict(native_route_id_exported=False,selection='EXACT_FROZEN_SOURCE_METHOD_NO_FREE_VARIANT',source_contract_ref=r['source_contract_ref'])
  if bid=='AGEFAM2':r['effective_project_version']=versions['AGE_VERSION'if sid.endswith(':FirmAge')else'FAM_VERSION']
  if bid=='DYNAMIC34':
   bind=p34['sources'][sid]['binding'];r['native_variant_binding']=dict(native_variant_key_exported='variant_key'in bind,**({'native_variant_key':bind['variant_key']}if'variant_key'in bind else{}),selection='EXACT_C47_SOURCE_BINDING')
 if bid=='MONTH56'and sid in p56['long11']:real_scopes[bid]['output_ids_by_source'][sid]=real_scopes[bid]['output_ids']+['SHARADAR:'+str(p56['long_id'])]
 if bid=='DYNAMIC34'and not sid.startswith('FORMULAIC101:'):real_scopes[bid]['output_ids_by_source'][sid]=next(iter(axesM['schedule'].values()))['output_ids']
 r['contract_hash']=sha({k:v for k,v in r.items()if k!='contract_hash'})
c['real_scope_bindings']=real_scopes;c['component_count']=sum(len(r['components'])for r in c['records'].values());assert len(c['records'])==527
(H/'catalog.json').write_text(json.dumps(c,ensure_ascii=False,indent=2)+'\n');(H/'native_catalog_evidence.json').write_text(json.dumps(dict(status='STATIC_EFFECTIVE_NATIVE_COMPONENT_VARIANT_AND_SCOPE_DERIVED',source_count=527,components=c['component_count'],reads=reads,read_bytes=sum(x['bytes']for x in reads),REAL_value_body_reads=0,note='Only roster/axis/qualification/checkpoint PIN metadata; no feature values/facts matrices. Scalar field selectors explicitly not native component IDs or invented variant IDs.'),ensure_ascii=False,indent=2)+'\n');print('NATIVE_CATALOG',c['component_count'],sum(x['bytes']for x in reads))
