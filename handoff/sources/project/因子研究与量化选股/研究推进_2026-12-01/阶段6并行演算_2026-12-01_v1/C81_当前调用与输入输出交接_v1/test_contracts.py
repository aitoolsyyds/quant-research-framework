from pathlib import Path
import json,hashlib,ast,re
from resolve_contract import Catalog
H=Path(__file__).resolve().parent;p=H/'current_call_contracts81.json';j=json.loads(p.read_text());cat=Catalog(p,hashlib.sha256(p.read_bytes()).hexdigest());assert len(cat.entries)==81
checks=[]
for row in j['exact81']:
 v=row['variants'][0]['variant_key'];r=cat.resolve(row['source_id'],row['source_version'],v,project_lane=row.get('project_lane'),require_controller_acceptance=False);assert r['source_id']==row['source_id'];tree=ast.parse(Path(r['current_call']['module']['path']).read_text());symbols={x.name for x in tree.body if isinstance(x,ast.FunctionDef)}
 for node in tree.body:
  if isinstance(node,ast.ClassDef):symbols.update(node.name+'.'+x.name for x in node.body if isinstance(x,ast.FunctionDef))
 assert all(name.strip()in symbols for name in re.split(r'[/+]',r['current_call']['callable']))
 checks.append(row['source_id'])
r=cat.entries['FORMULAIC101:037'];x=cat.resolve(r['source_id'],r['source_version'],'exact_AST',project_lane=r['project_lane']);assert x['current_call']['module']['path'].endswith('/C_037独立分量修订_v6/components.py')and x['component_calls']==['history_component(O_past200,C_all201)','current_component(O_current,C_current)']
rejects=[]
for label,args,kw in [
 ('unknown_source',('FORMULAIC101:037evil',r['source_version'],'exact_AST'),{}),
 ('wrongversion',(r['source_id'],'bad','exact_AST'),{'project_lane':r['project_lane']}),
 ('wrongvariant',(r['source_id'],r['source_version'],'default'),{'project_lane':r['project_lane']}),
 ('old037lane',(r['source_id'],r['source_version'],'exact_AST'),{'project_lane':'PROJECT_FORMULAIC037_EXACT_CORR_ORDER_FULL201_V1'}),
 ('pending8',('FORMULAIC101:001',cat.entries['FORMULAIC101:001']['source_version'],'exact_AST'),{})]:
 try:cat.resolve(*args,**kw)
 except ValueError as e:rejects.append({'label':label,'error':str(e)})
 else:raise AssertionError(label)
try:Catalog(p,'0'*64)
except ValueError:rejects.append({'label':'catalog_hash','error':'CATALOG_BINDING_MISMATCH'})
else:raise AssertionError('HASH')
projection=json.loads((H/'eight_projection_interface.json').read_text());assert projection['status']=='PREPARED_METADATA_ONLY_NOT_MATERIALIZED_BY_C';assert len(projection['native_ids_in_row_order'])==2592 and len(projection['source_dates'])==253 and projection['read_budget_if_independently_authorized']['total_array_bytes']==32153760
result={'status':'PASS_METADATA_CONTRACT_CHECKS_ONLY','exact_source_ids':81,'exact_execution_variants':sum(len(r['variants'])for r in j['exact81']),'all81_module_code_bindings_and_actual_callable_symbols_checked':len(checks),'037_current_route_correct':True,'rejections':rejects,'new_packet_raw_cache_body_reads':0,'no_factor_values_computed':True,'projection_not_materialized':True}
(H/'test_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(result)
