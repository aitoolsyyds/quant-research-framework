from pathlib import Path
from datetime import datetime,timezone
from decimal import Decimal
from collections import Counter
import json,hashlib,subprocess,re
H=Path(__file__).resolve().parent;N=H.parent.parent;B=N/'B_阶段6统一调用_v15'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
assert not (H/'delivery_manifest.json').exists()
launch=json.loads((H/'launch_receipt.json').read_text());result=json.loads((H/'result.json').read_text());rows=json.loads((H/'feature_rows.json').read_text());receipts=json.loads((H/'component_receipts.json').read_text());calls={x['route_id']:x for x in launch['calls']};score=datetime.fromisoformat(launch['scope']['signal_at']);keys=set();basepools={};statecounts={};diagnostics=[]
for x in rows:
 route=x['evidence_ref'].removeprefix('unified:');assert route in calls and calls[route]['source_id']==x['source_id'];assert re.fullmatch(r'SHARADAR:[1-9][0-9]*',x['security_id']);assert x['period_id']=='202012'and x['direction']is None;key=(x['source_id'],route,x['security_id'],x['period_id'],x['component_id']);assert key not in keys;keys.add(key)
 for f in ['signal_available_at','latest_input_available_at']:
  if x[f]is not None:
   at=datetime.fromisoformat(x[f]);assert at.tzinfo and at<=score
 if x['raw_value']is not None:assert Decimal(str(x['raw_value'])).is_finite()
 if x['component_id'].endswith('_diagnostic'):diagnostics.append(key)
 else:basepools.setdefault(x['source_id'],set()).add(x['security_id'])
 statecounts.setdefault(x['source_id'],Counter())[x['value_status']]+=1
assert len(keys)==10363 and len(diagnostics)==3 and len(basepools)==4
assert all(len(pool)==2590 for pool in basepools.values())
assert basepools['OSAP:2026.10:MeanRankRevGrowth']==basepools['OSAP:2026.10:RDAbility'] and basepools['OSAP:2026.10:FirmAge']==basepools['OSAP:2026.10:FirmAgeMom']
pooldiff=dict(D24_only=sorted(basepools['OSAP:2026.10:MeanRankRevGrowth']-basepools['OSAP:2026.10:FirmAge']),D26_only=sorted(basepools['OSAP:2026.10:FirmAge']-basepools['OSAP:2026.10:MeanRankRevGrowth']))
expected={(c['source_id'],rt,sid,'202012',c['source_id'].split(':')[-1])for rt,c in calls.items()for sid in basepools[c['source_id']]}|{('OSAP:2026.10:FirmAge',rt,'SHARADAR:'+str(pid),'202012','FirmAge_diagnostic')for rt,c in calls.items()if c['source_id']=='OSAP:2026.10:FirmAge'for pid in [107345,108317,108939]};assert keys==expected
files={};payload=0
for rec in receipts:
 assert rec['RSS_bytes']<=1073741824 and rec['configured_Arrow_cpu']==rec['configured_Arrow_IO']==2
 for path,data in rec['reads'].items():assert path not in files and data['opens']==1;files[path]=data
 payload+=rec['payload_file_bytes']
assert len(files)==424 and payload==41910024
for x in json.loads((B/'code_manifest.json').read_text())['files']:assert pin(Path(x['path']))==x
old=N/'D_收入研发共享输入_v22/actual_guard_first.json';assert pin(old)['sha256']=='9fc189c48a4dfc1c3fa6ce439f88d0e488553b99cfe03ed464ee98dcf9b14e51'and old.stat().st_mtime_ns==1796165861310427766
ps=subprocess.run(['ps','-axo','pid=,ppid=,command='],capture_output=True,text=True,check=True).stdout;active=[x for x in ps.splitlines()if ('/new8_real_worker.py'in x or str(H/'launch.py')in x)and 'python -B -'not in x];assert not active
actualrun_bytes=sum(p.stat().st_size for p in (H/'actual_run').rglob('*')if p.is_file());directory_bytes=sum(p.stat().st_size for p in H.rglob('*')if p.is_file());assert actualrun_bytes<=67108864 and directory_bytes>67108864
write('checks_and_issue.json',dict(status='VALUES_EXECUTED_KEY_CLOCK_PIN_CHECKS_PASS_OUTPUT_BUDGET_ISSUE',at=datetime.now(timezone.utc).isoformat(),native_session=55882,launcher_PID=result['PID'],launcher_exit=0,group_resources=[{k:rec[k]for k in ['group','PID','rows','payload_file_bytes','elapsed_seconds','RSS_bytes','configured_Arrow_cpu','configured_Arrow_IO','threadpool_info']}for rec in receipts],total_rows=len(rows),unique_keys=len(keys),base_pool_keys_per_source=2590,all4_base_pool_keysets_equal=False,between_group_pool_difference=pooldiff,pool_difference_status='OBSERVED_DIFFERENT_FROZEN_TARGET_REFERENCES_WAIT_CONTROLLER_SCOPE_REVIEW_NO_FORCED_UNION',independent_root_target_pool_comparison='WAIT_ROOT_C; no unauthorized target reread',statecounts={s:dict(c)for s,c in statecounts.items()},numerical_payload_opens=len(files),numerical_payload_bytes=payload,metadata_IO='not measured; separate from numerical payload',issue=dict(id='B_NEW8_LAUNCHER_DUPLICATE_OUTPUT_CAP_001',severity='MATERIAL_RESOURCE_CONTRACT_ISSUE',status='OPEN_PRESERVED_WAIT_CONTROLLER',output_cap=67108864,actual_run_bytes=actualrun_bytes,whole_directory_bytes_at_check=directory_bytes,duplicate_feature_rows_bytes=(H/'feature_rows.json').stat().st_size,duplicate_component_receipts_bytes=(H/'component_receipts.json').stat().st_size,cause='Launcher copied all returned rows and full receipts outside bounded actual_run after successful engine call.',mathematical_effect='No source reread or recomputation; mathematical acceptance still independent pending.',repair_proposal='Subsequent launcher should persist only bounded references and compact receipts, retain old failure evidence; no new numeric execution needed to validate output handling.',no_deletion_or_reexecution=True),active_owned_processes=active,ps_method='ps exact launcher/worker paths',frozen_B15_unchanged=True,old_D22_metadata_unchanged=True,source_original_reads=0,effects=0))
(H/'README.md').write_text('# D24/D26一次真实接入结果：待独立验收，输出预算有问题\n\n原冻结B15执行4source，PID74646/session55882/exit0；worker74649及77159均成功。424文件41910024B各开一次，10363键，四source各2590目标，D24组与D26组有2for2目标差异待按各自冻结资格绑定核验，Age另3诊断。完整值/时钟见actual_run各组feature_rows.json；证书/引用与资源在batch_receipt及本目录checks_and_issue。\n\n严重限制：launcher重复写feature_rows和component_receipts，整个目录超64MiB，预算项不通过。actual_run自身46027808B低于限额，但不能据此冒称整个本批输出合规。保留全部现有证据，不自动删除/重跑。数值/选择仍待root/C独立验收。\n\n新launch应仅保存结果引用+紧凑统计，避免再次复制完整返回体；后续修复不需要重读源。HT是另一独占恢复包，不混入本目录。没有有效性测试。\n')
allfiles=[p for p in H.rglob('*')if p.is_file()and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_EXECUTED_WITH_OUTPUT_BUDGET_ISSUE_WAIT_INDEPENDENT_ACCEPTANCE',files=[pin(p)for p in sorted(allfiles)]));print('D24_D26_FROZEN_WITH_ISSUE',len(allfiles),pin(H/'delivery_manifest.json')['sha256'])
