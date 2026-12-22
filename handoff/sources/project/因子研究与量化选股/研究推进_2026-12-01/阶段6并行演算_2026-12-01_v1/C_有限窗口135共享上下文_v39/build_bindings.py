"""Select only registered approved cases. Metadata/public code, no data-body reads."""
from pathlib import Path
import json,hashlib,re
H=Path(__file__).resolve().parent;P=H.parent

def pin(p):
 b=p.read_bytes();return {'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def main():
 a=P/'A_统一引擎全范围接口审查_v21';b=P/'B_阶段6统一调用_v11';batch=next(x for x in json.loads((a/'shared_extension_batches.json').read_text())['batches']if x['batch']=='S01_FINITE_SCALAR_ROLLING_OHLCV');ids=batch['source_ids'];assert len(set(ids))==135
 registered=json.loads((b/'registry.json').read_text());a21=json.loads((a/'route_interface_matrix.json').read_text());approved={r['route_id']for r in a21 if r['source_id']in ids}
 chosen=[];groups={};allpins={};alternatives={}
 def add(r):
  if not isinstance(r,dict):return
  if set(r)>={'path','sha256','bytes'}and Path(r['path']).is_file():allpins[r['path']]=r
 for sid in ids:
  rec=registered['records'][sid];rr=[r for r in rec['routes']if r['route_id']in approved];assert rr and rec['accepted_case']
  stable=[r for r in rr if r.get('primary_lane')in{'stable_project_raw','project_exact','project_raw'}or 'WVMA_EXACT'in r['project_version']]
  r=dict((stable or rr)[0]);alternatives[sid]={'registered_routes':len(rr),'selection':'first source-registered accepted case, preferring an already approved stable/project lane at identical defaults','not_unique_library_default':len(rr)>1,'selected_route_id':r['route_id']}
  r['_sid']=sid;r['_source_version']=rec['source_version'];r['_input_manifest_sha256']='ARTIFICIAL_SUPPLIED_CONTEXT_NOT_REAL_INPUT';chosen.append(r)
  g=registered['groups'][r['group']];groups[r['group']]=g
  for key in['operator','native_operator','stable_operator','contract']:add(g.get(key))
 runtime=json.loads((b/'technical_runtime_pins.json').read_text())
 for g,rs in runtime['groups'].items():
  if g in groups:
   for r in rs:add(r)
 extra={'prepared':b/'prepared_technical.py','technical_rows':b/'technical_rows_adapter.py','ta17_requirements':P/'A_共享价格计算组_v2/kernel.py','close':P/'C_共享时序算子扩展_v3/kernels.py','qlib26':P/'C_Qlib剩余字段族计算_v4/native_adapter.py','wvma':P/'C_Qlib剩余字段族计算_v4/stable_wvma.py','rsqr':P/'C_稳定RSQR项目实现_v4/stable_ols.py','quick':P/'C_Qlib_Formulaic计算实现_v2/dispatcher.py','quick_policy':P/'C_Qlib_Formulaic计算实现_v2/policy.json','clock':P/'C_横截面34共享上下文_v36/context.py','volumeHL':P/'A_市场66与月窗组件_v8/local_volume_HL_project_v1/components.py','moments':P/'A_市场66与月窗组件_v8/OSAP_daily_max_skew_components_v1/moments.py'}
 for f in extra.values():allpins[str(f)]=pin(f)
 put('routes135.json',{'source_ids':ids,'routes':chosen,'groups':groups,'selection':alternatives,'batch':batch,'scope':'ARTIFICIAL only. Not all548 routes/parameters/families accepted here.'})
 put('runtime_bindings.json',{'named':{k:pin(v)for k,v in extra.items()},'closure':list(allpins.values()),'upstream_metadata':[pin(a/'batch_source_ids.json'),pin(a/'shared_extension_batches.json'),pin(a/'route_interface_matrix.json'),pin(b/'registry_identity.json')],'original_or_paid_or_old_value_or_trace_whitelist':[]})
 put('task_scope.json',{'status':'IMPLEMENTING_ARTIFICIAL_ONLY','source_count':135,'write_root':str(H),'extra_agents':False,'external_models':False,'effects':False,'new_coverage':0,'real_reads':0,'other_groups_rerun':False,'latest_AGENTS_adopted':'user replacement2026-12-02 includes Default connected-tool authorization; scope/rejection boundaries unchanged','experience_release':'7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919','experience_revision':1,'skills_reused':['lean-code','quant-research']})
 from collections import Counter
 print(json.dumps({'selected':len(chosen),'kinds':dict(Counter(r['kind']for r in chosen)),'max_TA_container':max(r.get('source_entry',{}).get('container_bars',r.get('source_entry',{}).get('window_container_bars',0))for r in chosen if r['kind'].startswith('technical')),'metadata_pins':len(allpins)},ensure_ascii=False))
if __name__=='__main__':main()
