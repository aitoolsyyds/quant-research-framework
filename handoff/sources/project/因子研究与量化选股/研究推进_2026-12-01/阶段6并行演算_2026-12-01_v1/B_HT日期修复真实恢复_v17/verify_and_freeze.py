from pathlib import Path
from datetime import datetime,timezone
from collections import Counter
import json,hashlib,math
H=Path(__file__).resolve().parent;N=H.parent;V=N/'B_阶段6统一调用_v17'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
assert not (H/'delivery_manifest.json').exists()
r=json.loads((H/'actual_run/receipt.json').read_text());rows=json.loads((H/'actual_run/feature_rows.json').read_text());q=json.loads((H/'request.json').read_text());proofs=json.loads((H/'actual_run/proofs.json').read_text());score=datetime.fromisoformat(q['scope']['signal_at']);calls={x['route_id']:x for x in q['calls']};keys=set();states=Counter()
for x in rows:
 route=x['evidence_ref'].removeprefix('unified:');assert route in calls and calls[route]['source_id']==x['source_id'];key=(x['source_id'],route,x['security_id'],x['period_id'],x['component_id']);assert key not in keys;keys.add(key);assert x['direction']is None;assert x['period_id']=='202012';states[x['value_status']]+=1
 for f in ['signal_available_at','latest_input_available_at']:
  if x[f]is not None:
   instant=datetime.fromisoformat(x[f]);assert instant.tzinfo and instant<=score
 if x['raw_value']is not None:assert math.isfinite(float(x['raw_value']))and x['value_status']in ['CERTIFIED','CERTIFIED_INTEGER']
assert len(keys)==36 and states==dict(MISSING_REQUIRED_PREFIX=30,CERTIFIED=5,CERTIFIED_INTEGER=1);assert len(proofs)==36 and len(r['input_reads'])==1 and r['payload_bytes']==286372
for f in json.loads((V/'code_manifest.json').read_text())['files']:assert pin(Path(f['path']))==f
write('checks.json',dict(status='PASS_OUTPUT_KEYS_STATES_CLOCKS_PINS_NOT_INDEPENDENT_MATH',checked_at=datetime.now(timezone.utc).isoformat(),native_session=30425,PID=r['PID'],actual_exit=0,unique_component_keys=36,states=dict(states),source_definitions=len(set(x['source_id']for x in rows)),registered_routes=len(calls),output_key_manifest=r['keys'],input_opens=1,input_bytes=286372,previous_failed_input_bytes=286372,previous_diagnostic_input_bytes=286372,three_attempts_total_bytes=859116,HT_source_original_reads=0,independent_math_comparison='WAIT_CONTROLLER_C; no producer result used as answer',elapsed_seconds=r['elapsed_seconds'],RSS_bytes=r['RSS_bytes'],configured_Arrow_cpu=r['configured_Arrow_cpu'],configured_Arrow_IO=r['configured_Arrow_IO'],observed_threadpool_info=r['threadpools'],metadata_IO='not measured; separate from numerical payload cap',frozen_code_unchanged=True,effects=0))
(H/'README.md').write_text('# HT日期修复真实恢复实际交付\n\n执行原冻结v17，PID77001/session30425/exit0。36键=6有限证书+30缺前缀；原长短seed、全5789网格及质量/时钟门槛保留。本次单buffer读取286372B一次，历史失败+诊断+本次合计859116B，不能称历史仅一次。\n\nactual_run/feature_rows.json保存所有值/状态/单位/时钟；proofs.json保存seed/证书/输入ordinal；receipt.json保存完整键、实际sourcepin、读取/资源。checks.json仅核装配、时钟、状态及绑定，不代替中控/C独立数学验收。\n\nD24/D26是另一个仍在运行的独占批次，不混入本包。未计算任何效果。\n')
files=[p for p in H.rglob('*')if p.is_file()and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='EXECUTED_FROZEN_WAIT_INDEPENDENT_ACCEPTANCE',files=[pin(p)for p in sorted(files)]));print('FROZEN_HT_REAL',len(files),pin(H/'delivery_manifest.json')['sha256'])
