"""Metadata-only exact readset construction. No numeric file opens."""
from pathlib import Path
import hashlib,json,sys
sys.dont_write_bytecode=True
H=Path(__file__).resolve().parent;N=H.parent
reads={}
def read(p):
 p=Path(p);raw=p.read_bytes();reads[str(p)]={'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()};return raw
def pin(p):
 p=Path(p);read(p);return {'path':str(p),**reads[str(p)]}
def write(n,x):
 p=H/n
 if p.exists():raise ValueError('PRESERVE_EXISTING_PLAN')
 p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
f=N/'B_D46真实供给工厂_v39';d=N/'D_REAL统一计算入口_v46'
for p,expected in [(f/'delivery_manifest.json','1c52ce032b4fec3c64b2996087296064b7c97f4a6916cca6a5ed68e0c0924527'),(d/'delivery_manifest.json','aa885e2df4cec897113bc3643e7ccf1a4e99088c1394c7434f98b5ffcf59f818')]:
 assert pin(p)['sha256']==expected
fp=pin(f/'active_factory_plan.json');plan=json.loads((f/'active_factory_plan.json').read_text())
assert plan['source_count']==527 and len(plan['skip6'])==6
inputs={};families={};ids=[]
for batch,family in plan['families'].items():
 ids+=family['source_ids'];local=[]
 for r in family['inputs']:
  p=Path(r['path']);st=p.stat()
  assert st.st_size==r['bytes'] and ('current_mtime_ns' not in r or st.st_mtime_ns==r['current_mtime_ns'])
  row={'path':str(p),'bytes':r['bytes'],'sha256':r['sha256'],'mtime_ns':st.st_mtime_ns}
  assert str(p) not in inputs or inputs[str(p)]==row
  inputs[str(p)]=row;local.append(str(p))
 families[batch]={'source_ids':family['source_ids'],'count':family['count'],'input_paths':local,'naive_bytes':sum(r['bytes']for r in family['inputs']),'scope':family['scope'],'header_binding':family['header_binding']}
assert len(ids)==len(set(ids))==527 and not set(ids)&set(plan['skip6'])
assert len(inputs)==480 and sum(x['bytes']for x in inputs.values())==59717876
codepaths=[f/'context_factory.py',d/'dispatcher.py',d/'support.py',d/'family_adapters.py',d/'catalog.json',d/'history_facade.py',d/'beta_facade.py',N/'B_阶段6统一调用_v18/output_handling.py',f/'CODE_READY.json',d/'CODE_READY.json',f/'delivery_manifest.json',d/'delivery_manifest.json']
cp=[pin(p)for p in codepaths]
a49p=N/'A_统一REAL真实供给复用计划_v49/family_reuse_plan.json';a49=json.loads(read(a49p))
comparison={batch:{'inputs':x['comparison_only'],'bytes':x['comparison_byte_upper'],'rule':x['comparison_only_rule']}for batch,x in a49['families'].items()}
assert not set(inputs)&{r['path']for x in comparison.values()for r in x['inputs']}
write('comparison_only_plan.json',{'status':'METADATA_ONLY_NOT_OPENED_NOT_INPUT','plan_source_pin':{'path':str(a49p),**reads[str(a49p)]},'families':comparison,'actual_comparison_body_reads':0,'execution':'independent comparison only after new calculation committed; no comparator execution in D47'})
obj={'version':'D47_BATCH_SUPPLY_RUNNER_PREPARATION_V1','status':'CODE_PREPARATION_WAIT_CONTROLLER_RUN_RELEASE','real_execution_released':False,'factory_plan_pin':fp,'factory_code':str(f/'context_factory.py'),'api_code':str(d/'dispatcher.py'),'output_code':str(N/'B_阶段6统一调用_v18/output_handling.py'),'code_pins':cp,'inputs':list(inputs.values()),'families':families,'source_ids':ids,'skip6':plan['skip6'],'source_count':527,'unique_inputs':480,'source_bytes':59717876,'caps':{'source_actual_file_bytes':64*1024**2,'public_control_logical_file_bytes':64*1024**2,'RSS_bytes':2*1024**3,'output_root_bytes':128*1024**2,'arrow_threads':2,'preparation_numeric_reads':0,'preparation_math_calls':0},'bootstrap_bytes':0,'read_semantics':'source single full buffer read (size+1 bound), SHA from buffer; control conservative fullfile charge per project open including importlib. Not physical storage device IO. Raw buffers persist 59.7MB; heavy decoded contexts released after each family.','comparison':'comparison_only_plan.json NOT opened by runner','failure_recovery':'No automatic rerun/resume. Immutable committed parts remain. New process rereads require explicit remaining-read/cumulative budget scope; do not reset historical reads.','timing_proposal':{'target_seconds':1800,'status':'UNMEASURED_PROSPECTIVE_NOT_SPEED_CLAIM','family_after_call_checks':True},'preparation_status':'B39/A51 code protocol accepted by controller 2026-12-02; REAL integration separately pending'}
# Bootstrap is exact script+plan bytes before audit installation; fixed-point JSON length.
obj['bootstrap_bytes']=(H/'runner.py').stat().st_size
for _ in range(8):
 raw=(json.dumps(obj,ensure_ascii=False,indent=2)+'\n').encode();v=len(raw)+(H/'runner.py').stat().st_size
 if obj['bootstrap_bytes']==v:break
 obj['bootstrap_bytes']=v
write('run_plan.json',obj)
write('preparation_metadata_receipt.json',{'reads':reads,'numeric_body_opens':0,'math_calls':0,'source_stats':480,'source_count':527,'unique_source_bytes':59717876,'control_explicit_bytes':sum(x['bytes']for x in reads.values()),'note':'Code/import tool-development telemetry separate; exact run meter starts at CLI entry with bootstrap charged.'})
print(json.dumps({'inputs':480,'bytes':59717876,'sources':527,'skip':6,'numeric_body':0}))
