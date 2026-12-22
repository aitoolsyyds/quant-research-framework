"""Metadata overlay only. Never recompute formula values or rewrite source package."""
import hashlib,json,sys,os
from pathlib import Path
from datetime import datetime
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;OLD=P.parent/'D_共享财报公式组_v2'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
if(P/'READY.json').exists():raise FileExistsError('no replay of frozen overlay')
ready=json.loads((OLD/'READY.json').read_text());assert sha(ready['manifest']['path'])==ready['manifest']['sha256']
m=json.loads((OLD/'delivery_manifest.json').read_text());bound={Path(x['path']).name:x for x in m['files']}
for name in ['raw_values.json','calculation_evidence.json']:
 assert sha(OLD/name)==bound[name]['sha256']
raw=json.loads((OLD/'raw_values.json').read_text());ev=json.loads((OLD/'calculation_evidence.json').read_text());e={(x['source_id'],x['security_id']):x for x in ev};assert len(e)==45
fixed=[];side=[];changes=[]
for row in raw:
 key=(row['source_id'],row['security_id']);evidence=e[key];out=dict(row);effective=evidence['effective_available_at'];out['latest_input_available_at']=effective;out['kernel_version']='D.shared-financial15.3+clockfix.1'
 assert effective is None or datetime.fromisoformat(effective)<=datetime.fromisoformat(row['signal_available_at'])
 delta=[k for k in out if out[k]!=row[k]];assert set(delta)<={'latest_input_available_at','kernel_version'}
 for k in row:
  if k not in {'latest_input_available_at','kernel_version'}:assert row[k]==out[k]
 fixed.append(out);side.append({'source_id':row['source_id'],'security_id':row['security_id'],'period_id':row['period_id'],'native_only_latest_input_available_at':row['latest_input_available_at'],'effective_available_at':effective,'original_kernel_version':row['kernel_version'],'overlay_version':'clockfix.1'});changes.append({'key':list(key)+[row['period_id']],'changed_fields':delta,'all_value_status_parameter_and_evidence_fields_unchanged':True})
assert len(fixed)==45
write('raw_values_clockfixed.json',fixed);write('native_clock_sidecar.json',side)
write('checks.json',{'status':'PASS_45_METADATA_ONLY_KEYS','keys':45,'only_allowed_changes':['latest_input_available_at','kernel_version'],'time_changes':sum('latest_input_available_at'in x['changed_fields']for x in changes),'results':changes,'formula_recalculations':0,'source_reads':0})
write('source_manifest.json',{'status':'ORIGINAL_FROZEN_INPUTS_MATCH_ACCEPTED_MANIFEST','bindings':[pin(OLD/x)for x in ['raw_values.json','calculation_evidence.json','delivery_manifest.json','READY.json']],'overlay_version':'clockfix.1','source_kernel_version':'D.shared-financial15.3','output_kernel_version':'D.shared-financial15.3+clockfix.1','source_hashes_rechecked_unchanged':True})
write('execution.json',{'PID':os.getpid(),'command':[sys.executable,'-B',str(P/'patch.py')],'status':'COMPLETE_METADATA_OVERLAY','time':datetime.now().astimezone().isoformat(),'no_value_recalculation':True})
(P/'README.md').write_text('''# 45键时钟交接修补

状态为本地逐键复核通过，等待中控验收。读取入口为raw_values_clockfixed.json，替代原45行交接输出中的时钟元数据。原冻结包完整保留，不覆盖任何原文件。

原生产使用native时钟和作者模型时钟的最大值检查是否未来输入，但公共latest_input_available_at只写native时钟，与availability_basis不一致。此overlay从原calculation_evidence.effective_available_at逐键取值修正公共时钟，并将kernel_version标记为D.shared-financial15.3+clockfix.1。native_clock_sidecar.json保留原native-only时钟。实际发布时间仍为未知；此修正没有把假设时间变成真实披露时间。

45键核实只允许latest_input_available_at与kernel_version发生变化；raw_value、value_status、reason_codes、parameter_hash、input_manifest_hash、signal_available_at、evidence_ref等原字段均不变。原evidence本身不变。没有重算公式、重扫数据或生成评分、标签及效果。

source_manifest.json绑定原raw、evidence与冻结清单；checks.json保存逐键差异。下一批生产直接将有效最大时刻写入公共latest_input_available_at，native时钟继续在输入证据保留。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file() and f.name not in ('manifest.json','READY.json')];write('manifest.json',{'version':'clockfix.1','files':files,'status':'FROZEN_WAIT_CONTROLLER'})
write('READY.json',{'status':'READY_METADATA_ONLY_OVERLAY_WAIT_CONTROLLER','manifest':pin(P/'manifest.json'),'checks':45,'value_changes':0,'original_package_modified':False})
print(json.dumps({'status':'READY','PID':os.getpid(),'keys':45,'changed_latest_clocks':sum('latest_input_available_at'in x['changed_fields']for x in changes),'manifest_sha256':sha(P/'manifest.json'),'READY_sha256':sha(P/'READY.json')}))
