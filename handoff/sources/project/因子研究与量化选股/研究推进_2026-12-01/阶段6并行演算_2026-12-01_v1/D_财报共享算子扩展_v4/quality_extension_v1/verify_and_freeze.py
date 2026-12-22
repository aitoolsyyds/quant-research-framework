"""Output-only quality readback. Never reopen quality source bodies."""
import hashlib,json,subprocess,sys
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;ROOT=P.parent;PLAN=ROOT/'quality_extension_plan.json';plan=json.loads(PLAN.read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def write(name,value):(P/name).write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
execution=json.loads((P/'launch_execution.json').read_text());assert execution['exit']==0
receipt=json.loads((P/'read_receipt.json').read_text());assert receipt['plan_sha256']==sha(PLAN)and receipt['output_sha256']==sha(P/'quality108.parquet')
auth=Path(receipt['authorization']['path']);assert sha(auth)==receipt['authorization']['sha256'];a=json.loads(auth.read_text());assert a['plan']['sha256']==sha(PLAN)
quality=pq.read_table(P/'quality108.parquet').to_pylist();fields=plan['numeric_fields']+plan['control_fields'];columns={'parquet_physical_ordinal'}|{x for f in fields for x in[f,'domain__'+f]};assert len(quality)==108 and all(set(r)==columns for r in quality)
q={r['parquet_physical_ordinal']:r for r in quality};assert len(q)==108
refs=json.loads(Path(plan['source_refs']['path']).read_text());assert set(q)=={r['parquet_physical_ordinal']for r in refs}
cache={r['parquet_physical_ordinal']:r for r in pq.read_table(plan['cache']['path']).to_pylist()};assert set(q)==set(cache)
old=pq.read_table(plan['reused_quality']['path']).to_pylist();reused=[]
for row in old:
 ordinal=row['parquet_physical_ordinal']
 for f in plan['reused_quality']['fields']:
  assert q[ordinal][f]==row[f]and q[ordinal]['domain__'+f]==row['domain__'+f]
  reused.append({'ordinal':ordinal,'field':f,'enum':row[f],'domain_bits':row['domain__'+f],'match':True})
assert len(reused)==204
pairs=[];group=defaultdict(Counter)
for ordinal,row in sorted(q.items()):
 for field in fields:
  code,domain=row[field],row['domain__'+field];assert isinstance(code,int)and 0<=code<=12 and isinstance(domain,int)and 0<=domain<=15
  nonnull=cache[ordinal][field]is not None
  if code==0:assert nonnull
  if code in(1,2,3):assert not nonnull
  pair={'ordinal':ordinal,'field':field,'enum':code,'domain_bits':domain,'nonnull':nonnull};pairs.append(pair);group[cache[ordinal]['dimension']][str(code)]+=1
assert len(pairs)==4104
producer=json.loads((P/'field_pairs.json').read_text())['pairs'];producer={(r['ordinal'],r['field']):r for r in producer}
assert len(producer)==4104
for r in pairs:
 for k,v in r.items():assert producer[r['ordinal'],r['field']][k]==v
c=receipt['counts'];assert c['new_slots']==3900 and c['physical_quality_rows']==696219 and c['files']==84 and c['RGs']==97 and c['selected_rows']==108
assert c['bytes_read']<=a['budgets']['file_read_bytes']and c['peak_RSS_bytes']<=a['budgets']['RSS_bytes']
checkpoints=json.loads((P/'checkpoints.json').read_text());assert len(checkpoints)==84
for g in plan['groups']:
 s=Path(g['binding']['path']).stat();assert(s.st_size,s.st_mtime_ns)==(g['binding']['bytes'],g['binding']['mtime_ns'])
assert {r['path']for r in checkpoints}=={g['binding']['path']for g in plan['groups']}
for f in json.loads((ROOT/'delivery_manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']and Path(f['path']).stat().st_size==f['bytes']
process=subprocess.run(['ps','-p',str(execution['PID']),'-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert process.returncode==1 and not process.stdout.strip()
write('independent_output_checks.json',{'status':'PASS_OUTPUT_ONLY_4104_FIELD_SLOTS','output_rows':108,'output_columns':77,'numeric_fields':33,'control_fields':5,'unique_ordinals':108,'new_slots':3900,'reused_slots':204,'reused_exact_matches':reused,'enum_counts':dict(Counter(r['enum']for r in pairs)),'domain_counts':dict(Counter(r['domain_bits']for r in pairs)),'by_dimension_enum':dict(group),'value_presence_matches':4104,'producer_pair_matches':4104,'source_body_reads_during_verification':0,'source_quality84_stat_checks':'all original bytes/mtime unchanged; accepted source hashes retained, not rehashed','frozen_parent40_files_unchanged':True})
write('missing_slots.json',{'status':'PRESERVED_NOT_IMPUTED','rows':[r for r in pairs if r['enum']or r['domain_bits']],'note':'enum2=EMPTY_STRING under accepted kernel; not VALID, not economic0; formula-specific missing branches require separate source contract'})
control=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/中控/新中控接手_2026-12-01');accepted15=control/'财报15公式45项目案例中控验收_v1.json';accept=json.loads(accepted15.read_text());assert accept['status']=='CONTROLLER_ACCEPT_15_FINANCIAL_PROJECT_FORMULAS_45_SCOPED_CASES_WITH_CLOCK_OVERLAY'
write('status_updates.json',{'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'15formula45cases':{'current_status':accept['status'],'receipt':pin(accepted15),'supersedes':'earlier frozen v4 snapshots that said prior15 awaiting controller','limits':'scoped native project cases plus45clockoverlay; not authorfullpreparation equivalence or allperiod/allparameters'},'7formula21cases':'DELIVERED_WAIT_CONTROLLER_INDEPENDENT_ACCEPTANCE','expanded_quality108':'OUTPUT_CHECKED_WAIT_CONTROLLER_ACCEPTANCE_BEFORE_FORMULA_USE'})
write('source_binding_manifest.json',{'plan':pin(PLAN),'authorization':pin(auth),'shared_cache':plan['cache'],'source_refs':plan['source_refs'],'old_quality':plan['reused_quality'],'source_quality_files':[g['binding']for g in plan['groups']],'binding_policy':'84sources pin accepted SHA plus pre/post stat; no whole source rehash','actual_reader':pin(P/'read_quality_authorized.py'),'parent_delivery':pin(ROOT/'delivery_manifest.json'),'output':pin(P/'quality108.parquet')})
write('process_readback.json',{'command':['ps','-p',str(execution['PID']),'-o','pid=,ppid=,stat=,command='],'exit':process.returncode,'stdout':process.stdout,'status':'NO_TASK_PID_EXISTS','verified_at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'real_launch_exit':execution['exit']})
(P/'README.md').write_text('''# 108行共享财报字段质量扩展

本次获批的一次性投影已经完成，状态为本地输出核对通过，等待中控验收后供后续公式使用。数据入口为quality108.parquet，包含108个唯一物理ordinal、33个数值字段和5个控制字段的enum及domain，共77列。4104槽位完整，新增3900槽位，原204槽位与已验quality12逐项一致。

原始质量投影只读取批准的84文件、97RG和计划列。实际解码696219质量行，读取20958647bytes，峰值RSS122437632bytes，Arrow线程2。PID3775、实际exit0，执行命令见launch_execution.json；实时ps核实该PID已不存在。fact源及ZIP读取0。验证阶段仅读输出与已有小缓存，不重扫质量源。

3888槽位enum0 VALID，216槽位enum2 EMPTY_STRING；4104槽位domain均0。216个源空字符串对应共享缓存缺值，保存在missing_slots.json，未填0或改成VALID。enum是枚举，domain是独立位图。数值parse有效不代表经济用途或作者角色已经等价。

source_binding_manifest.json绑定批准计划、正式授权、108行共享缓存、旧12行质量缓存及84个源质量文件。源SHA沿用已验缓存指针；本次执行前后核对bytes和mtime，未重新全文件哈希。checkpoints.json保留每文件实际累计计数。原v4主目录40文件SHA均不变，所有新文件只在本子目录。

read_quality.py保留未执行的准备版本；read_quality_authorized.py仅将授权状态匹配到本次真实签收token，并记录实际脚本命令。数据读取及资源约束逻辑未改变。本子目录execution与launch_execution同时存在时禁止自动重放；出错需保留现场，不能再次扫描冒充第一次。

15式45案例已由中控正式接受，生效收据及适用范围见status_updates.json。旧冻结文档中的“先前15式待验”属于当时快照，已由该收据替代，不再是当前算术状态。7式21键仍等待独立验收。质量扩展不自动通过NIQ/IBQ、历史币种FX、完整at_x回退或原作者预处理等价，也不授权评分、标签、IC及收益研究。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in ['manifest.json','READY.json']]
write('manifest.json',{'status':'FROZEN_QUALITY_OUTPUT_WAIT_CONTROLLER','version':'D.quality108x38.1','files':files,'file_count':len(files),'source_projection_count':1})
write('READY.json',{'status':'READY_108X38_QUALITY_WAIT_CONTROLLER','manifest':pin(P/'manifest.json'),'checks':pin(P/'independent_output_checks.json'),'source_body_read_budget_used_once':True,'formula_consumption':'WAIT_CONTROLLER_ACCEPTANCE','source_equivalence':False})
print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'manifest.json'),'READY_sha256':sha(P/'READY.json'),'cache_sha256':sha(P/'quality108.parquet')}))
