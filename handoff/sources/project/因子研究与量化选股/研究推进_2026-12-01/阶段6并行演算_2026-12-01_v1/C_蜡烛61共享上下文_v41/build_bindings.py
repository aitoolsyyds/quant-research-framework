"""Only named public metadata, source code and explicitly synthetic fixtures."""
from pathlib import Path
import json,hashlib,re
H=Path(__file__).resolve().parent;P=H.parent

def pin(p):
 b=p.read_bytes();return {'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def main():
 a=P/'A_统一引擎全范围接口审查_v21';b=P/'B_阶段6统一调用_v11';batch=next(x for x in json.loads((a/'shared_extension_batches.json').read_text())['batches']if x['batch']=='S02_CANDLE_THRESHOLD_CONFIRMATION');ids=batch['source_ids'];assert len(ids)==len(set(ids))==61
 reg=json.loads((b/'registry.json').read_text());runtime=json.loads((b/'technical_runtime_pins.json').read_text());approved={x['route_id']for x in json.loads((a/'route_interface_matrix.json').read_text())if x['source_id']in ids}
 rs=[];groups={};pins={};fields={}
 # Existing source-derived public predicate programs encode thresholds without
 # treating all unused ABI helper arguments as true numerical dependencies.
 programs=json.loads((P/'A_蜡烛53与技术排程_v4/predicate_programs.json').read_text())
 cfg=json.loads((P/'A_蜡烛53与技术排程_v4/contract.json').read_text())
 settings=cfg['source_settings']['candle_settings']
 def semantic_fields(program):
  out=set()
  def visit(node):
   if not isinstance(node,list):return
   if len(node)>1 and node[0]=='at'and isinstance(node[1],list)and node[1][:1]==['id']:
    names={'inOpen':'open','inHigh':'high','inLow':'low','inClose':'close'}
    if node[1][1]in names:out.add(names[node[1][1]])
   if len(node)>1 and node[0]=='fresh_threshold':
    kind=settings[node[1]][0];out.update(['open','close']if kind==0 else['high','low']if kind==1 else['open','high','low','close'])
   for child in node:visit(child)
  visit(program);return sorted(out)
 for sid in ids:
  rec=reg['records'][sid];rr=[r for r in rec['routes']if r['route_id']in approved];assert rr and rec['accepted_case'];r=dict(rr[0],_sid=sid,_source_version=rec['source_version'],_input_manifest_sha256='ARTIFICIAL_NOT_REAL_INPUT');rs.append(r);g=reg['groups'][r['group']];groups[g['group']]=g;d=r['source_entry']
  if g['technical_kind']=='v4':
   reads=['close','high','low']if d['kind']=='BOUNDED_CONFIRMATION_STATE'else semantic_fields(programs[sid])
   if d['kind']=='BOUNDED_CONFIRMATION_STATE':assert settings['Near'][0]==1
   assert reads;fields[sid]={'actual_fields':reads,'source':d['source_C'],'derivation':'existing public predicate-program at nodes + fixed threshold range fields; bounded Hikkake H/L/C with Near rangeType1; unused helper ABI operands excluded','ABI_fields':['open','high','low','close'],'container_bars':d['container_bars'],'confirmation_kind':d['kind']}
  else:fields[sid]={'actual_fields':d['fields'],'dependency_positions':'existing A3.dependencies.positions, not all ABI leaves','container_bars':d['container_bars'],'confirmation_kind':d.get('category')}
 for group in groups:
  for p in runtime['groups'][group]:pins[p['path']]=p
 for group in groups.values():
  folder=Path(group['folder']);p=folder/'source_reference.c';pins[str(p)]=pin(p)
 put('routes61.json',{'source_ids':ids,'routes':rs,'groups':groups,'source_batch':batch,'selection':'first exact A21-approved registered route per source; includes rickshaw project_exact, no source-lane fallback'})
 put('dependency_metadata_provenance.json',{'programs':pin(P/'A_蜡烛53与技术排程_v4/predicate_programs.json'),'settings':pin(P/'A_蜡烛53与技术排程_v4/contract.json'),'source_math_reimplemented':False});put('actual_OHLC_dependencies.json',fields);put('runtime_additions.json',list(pins.values()))
 put('settings_contract.json',{'profile':'FROZEN_COMPILED_DEFAULT_CANDLE_SETTINGS_ONLY','evidence':[pin(Path(g['folder'])/'source_reference.c')for g in groups.values()],'runtime_setter_invoked':False,'macro_constants_not_mutable_global_settings':True,'request_custom_settings':'not a registered contract; no automatic application','no_per_call_setting_carryover':True})
 put('task_scope.json',{'status':'IMPLEMENTING_PUBLIC_ARTIFICIAL_ADAPTER','source_count':61,'write_root':str(H),'only_new_code_scope':'reuse C39 Context/technical helper+C40 declared integer principle, actual OHLC fields for v4','prior_read_incident':'read_scope_incident.json, remains ISSUES and not0 prior-derived-real read','new_real_or_paid_data_reads_authorized':0,'effects':False,'official_527_support_6_skipped_unchanged':True,'new_Hooks_auth_gates':False})
 print(json.dumps({'sources':len(rs),'groups':list(groups),'HIKKAKE_fields':fields['TALIB::CDLHIKKAKE']['actual_fields'],'runtime_pins':len(pins)},ensure_ascii=False))
if __name__=='__main__':main()
