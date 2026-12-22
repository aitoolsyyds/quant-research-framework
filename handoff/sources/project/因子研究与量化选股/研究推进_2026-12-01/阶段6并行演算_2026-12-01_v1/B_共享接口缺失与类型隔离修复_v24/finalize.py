from pathlib import Path
import json,hashlib,datetime,sys
H=Path(__file__).resolve().parent;N=H.parent

def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
r=json.loads((H/'artificial_run2/result.json').read_text());assert r['exit_code']==0 and len(r['checks'])==173 and not r['REAL_private_reads'];bind=json.loads((H/'bindings.json').read_text());refs={}
for f in bind['base_runtime_pins']+bind['failures']+[bind['B21_api'],bind['B22_api']]:
 a=pin(f['path']);assert a['sha256']==f['sha256']and a['bytes']==f['bytes'];refs[a['path']]=a
for folder in ['B_已验月窗财报上下文统一接入_v21','B_横截面及参考上下文39统一接入_v22']:
 manifest=N/folder/'delivery_manifest.json';d=json.loads(manifest.read_text());refs[str(manifest)]=pin(manifest)
 for f in d['files']:
  a=pin(f['path']);assert a['sha256']==f['sha256']and a['bytes']==f['bytes']
# Bind public fixture definitions / original independent QA scripts as evidence, never execute QA writers.
for p in [N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py',N/'C_横截面34共享上下文_v36/artificial_fixtures.py',N/'C_参考日期RF五项共享上下文_v37/fixtures.py',N/'A_B21共享上下文210独立QA_v38/independent_qa.py',N/'D_B22共享39接口独立QA_v36/qa.py']:refs[str(p)]=pin(p)
write('input_manifest.json',dict(scope='PUBLIC_CODE_METADATA_ARTIFICIAL_FIXTURE_DEFINITIONS_ONLY',files=list(refs.values()),REAL_or_old_value_files=[]))
write('issue_resolution.json',dict(status='EXECUTOR_FIXED_AND_TARGETED_TESTED_PENDING_INDEPENDENT_ACCEPTANCE',issues=[dict(id='B21_PHYSICAL_ABSENCE_LOCALITY',original='A38 cashneq key absent rejects both cash_at and unrelated GPlag',fix='Normalize physical missing value/quality keys to CACHE_GAP at prepared boundary, with physical row ordinal and missing-side flags; no 0 or SOURCE_MISSING',result='cash_at HELD; GPlag FINITE unchanged. Same-class signed7 EBITDA gap held while unrelated opex finite unchanged.',scope='B24 wrapper only'),dict(id='D36-DAILY-PERIOD-CONVENTION-001',fix='typed_period validates actual daily YYYY-MM-DD or monthly YYYYMM and dataclass replace carries matching convention',result='52 mixed keys correct; old daily YYYYMM mismatch reproduced',scope='B24 output metadata only'),dict(id='D36-STRUCTURED-VERSION-TYPE-001',fix='Non-string source_version canonical JSON string in FeatureRow; complete structured object retained in receipt. Existing str preserved.',result='All52 string types/roundtrip; all noncorrected fields exact versus old B22',scope='B24 output metadata only'),dict(id='D36-AMBIENT-CONTEXT-ISOLATION-001',fix='Narrow known alias pop before imports; finally restores exact objects and sys.path. B22 module instance uses isolated replacement and patched21 loader.',result='Old ambient exception reproduced; new sentinel hits unchanged, original object restored',scope='Serialized B24 owned module instances only')],source_math_changes=0,old_failures_preserved=True,prior_frozen_outputs_not_overwritten=True,related_C39_type_issue=str(N/'B_C39有限窗口135独立QA_v23/declared_type_issue.json'),C39_QA_state='PAUSED by controller priority; type issue not fixed by this batch'))
write('execution_receipt.json',dict(command='.venv-qlib/bin/python -B '+str(H/'test_fix.py'),cwd=str(N.parents[2]),PID=r['PID'],tool='a3f3e6',exit_code=0,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],checks=173,mixed39_targeted_rows=52,fiscal210_targeted_rows=4,old_failures_reproduced=4,full210_or39_replays=0,REAL_body_reads=0,new_math_count=0,effects=0,prior_public_run='artificial_run1 PID2548 exit0; final exact code/extra base pin checks run2 PID2801 exit0'))
write('rules_adoption.json',dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),latest_user_AGENTS='2026-12-02 chat replacement: user-managed hooks and completion gates audit only; factual failures remain open pending QA',technical_checks='Frozen module SHA/type/period/quality checks are API correctness checks, not new user authorization bindings',authorization='Controller exact four-boundary repair; zero REAL/effectiveness; no agents or external services',adopted_scope='B24 own wrapper only; no formal controller state edits'))
(H/'README.md').write_text('''# B24 四项共享接口边界修复

状态：CODE_READY，执行者针对回归通过，待中控独立验收。B21/B22冻结包与全部数学组件保持不改；旧失败不覆盖，不将历史ISSUES改成PASS。

## 新入口

`api.Registry210()` / `calculate_210_supplied(calls, context_meta=..., load_payload=...)`：沿用B21原请求schema和210范围。callback仍至多一次。wrapper给缺失的物理字段/质量键明确CACHE_GAP，保留哪一侧缺失、payload行序号；不填0，不改成合法源NULL。D31/D32仍按每式实际依赖传播未知。原输入逻辑SHA、规范后实际准备上下文SHA和转换sidecar分别保留，不冒充原文件SHA。

`api.Registry39()` / `calculate_39_supplied(calls, context_headers=..., load_payload=...)`：沿用B22原39请求及日/月/RF DTO。只替换本次加载的B21.make_feature和B22.module/isolated方法，不改磁盘上的旧代码，不复制数学。FeatureRow的日period_convention为YYYY-MM-DD、月为YYYYMM；非字符串版本规范序列化为确定性JSON字符串，receipt中保留完整结构对象。其他输出字段不变。

已知别名仅context/component/api/artificial_fixtures/fixtures，进入调用前清除，结束时恢复原对象和sys.path；不清空sys.modules，不新增任意目录权限。包装入口串行锁保护自身模块加载，非新的并行计算服务。所有原source/version/roles/units/clock检查保留；本批没有新增人类授权回执要求。

## 实际验证

命令：项目`.venv-qlib/bin/python -B test_fix.py`。精确当前代码run2：PID2801，tool a3f3e6，exit0，173项检查，约0.8秒。4项原失败都先复现。财务只调用cash_at/GPlag和op_at/opex_at的必要baseline与缺键反例；真正依赖HELD、无关公式保持有限且值不变。39组仅033/MomRev/rmax1三个代表52键，所有非修复字段逐项与旧接口完全相同；日/月约定和版本字符串完整往返；人工环境context异常先复现，修复后从未使用该对象且finally原样恢复。未重跑原210×840或全部39。

API为内存输入输出，人工QA可在自己的已授权独占目录导入新api.py及bindings.json，外部旧组件按精确绝对路径/SHA引用；无需复制付费输入。test_fix默认新建artificial_run2，冻结后不要在此重复运行；独立QA可复制api.py/bindings.json/test_fix.py到自己的新空目录（测试内N引用需由新目录位于同一阶段目录或独立适配其公开fixture引用），或自己创建内存人工上下文调用API。

B23已暂停，额外发现C39三个整数分量的NULL/HELD scalar_kind漂移仍独立保留，本批不修改C39或替它宣称通过。B24仅针对四项已派缺陷，非新增公式数学、REAL/全历史/效果通过。0真实/paid/旧真实值trace/Beta读取、0标签IC/回测、0新数学计数。审计模式已采用，重要风险持久记录，不把工具放行当业务PASS。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','test_fix.py']],public_dependencies=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_FOUR_BOUNDARY_FIXES_PENDING_CONTROLLER_INDEPENDENT_QA',code_manifest=pin(H/'code_manifest.json'),execution=pin(H/'execution_receipt.json'),issues=pin(H/'issue_resolution.json'),old210_and39_math_unchanged=True,REAL=0,effects=0,active_entry=pin(H/'api.py')))
files=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(),status='FROZEN_EXECUTOR_DELIVERY_PENDING_CONTROLLER',files=files,count=len(files),bytes=sum(f['bytes']for f in files)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),count=len(files),seconds=r['seconds'],RSS=r['RSS_bytes']),ensure_ascii=False))
