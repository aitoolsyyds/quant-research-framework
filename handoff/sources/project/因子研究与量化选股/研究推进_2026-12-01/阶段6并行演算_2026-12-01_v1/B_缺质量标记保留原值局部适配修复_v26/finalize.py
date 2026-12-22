from pathlib import Path
import json,hashlib,datetime
H=Path(__file__).resolve().parent;N=H.parent;B=N/'B_共享接口缺失与类型隔离修复_v24'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
r=json.loads((H/'artificial_run1/result.json').read_text());assert r['exit_code']==0 and r['count']==25
refs=[]
for folder in [B,N/'B_C40有限窗口135适配独立续验_v25']:
 manifest=folder/'delivery_manifest.json';refs.append(pin(manifest))
 for ref in json.loads(manifest.read_text())['files']:
  a=pin(ref['path']);assert a['bytes']==ref['bytes']and a['sha256']==ref['sha256']
for ref in json.loads((H/'bindings.json').read_text()).values():
 a=pin(ref['path']);assert a['sha256']==ref['sha256']and a['bytes']==ref['bytes'];refs.append(a)
for p in [N/'D_财报155上下文缺失与合并修复_v31/test_fiscal.py',N/'A_B24物理缺字段局部修复独立回归_v39/targeted_qa.py']:refs.append(pin(p))
write('input_manifest.json',dict(scope='B24_FROZEN_WRAPPER_PUBLIC_FIXTURES_AND_INDEPENDENT_FAILURE_ONLY',files=refs,REAL_or_old_value_payloads=[]))
write('execution_receipt.json',dict(command='.venv-qlib/bin/python -B '+str(H/'test_quality.py'),cwd=str(N.parents[2]),PID=r['PID'],tool='96292b',exit_code=0,checks=25,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],quality_only_fields=['cashneq','ebitda','rnd'],old_entity_poison_reproduced=3,source_missing_RD_distinguished=True,caller_payload_unchanged=True,original_inputhash_preserved=True,new_math_count=0,REAL=0,effects=0,old173_1386_840_rerun=False))
write('issue_delta.json',dict(status='EXECUTOR_FIXED_TARGETED_TESTED_PENDING_A_DIFFERENTIAL_QA',issue='B24_QUALITY_KEY_ONLY_NONEMPTY_VALUE_ENTITY_POISON',observed='A39 six failures: cashneq/ebitda/rnd quality-only missing rejects both dependent and unrelated formula because nonVALID value remains non-null',fix='On the existing B24 physical-absence sidecar, missing_quality quarantines prepared numerical value to None while keeping CACHE_GAP; original caller row is copied, not mutated',preserved=['Original artificial logical input hash computed before normalization','original_value_present and row/field input reference, plus quarantine/reason flags','B24 both-key absence behavior','Legitimate explicitly SOURCE_MISSING RD zero branch','B24 daily period/version/alias implementation: exact delegated code, unchanged SHA','B24/B25 all frozen outputs and evidence'],limits=['No new source mathematics, full173/1386/840 or REAL','Quarantined None is unknown CACHE_GAP, never a legitimate source NULL or numeric zero','Independent A branch QA pending; old B24 issue remains historical, not overwritten'],no_new_authorization_hooks=True))
(H/'README.md').write_text('''# B26 缺quality键的局部适配微修

状态：CODE_READY，执行者25项定向检查通过，待A/中控差量验收。B24冻结不改；B25已交付并核11文件冻结，不再扩展。

## 新入口与差异

`api.Registry210()`、`calculate_210_supplied(calls, context_meta=..., load_payload=...)`沿用B24 schema。仅在自身新加载B24模块实例中替换normalize_absent_fiscal：B24已识别missing_quality的单元，准备层values[field]设为None、quality保持CACHE_GAP。原始调用payload不修改；不填0、不转SOURCE_MISSING/合法NULL，不复制数学。

sidecar保留payload物理行索引/field、缺值/缺质量两侧标志，并追加original_value_present、prepared_value_quarantined、原inputhash字段和row/field引用、QUALITY_ABSENT_UNKNOWN_NOT_SOURCE_NULL原因。原数值无需在sidecar再复制，仍能通过原inputhash+原调用payload定位。原哈希在准备转换前计算，FeatureRow另绑定实际normalized上下文哈希。

`Registry39()`/`calculate_39_supplied`直接委托精确冻结B24，日期/结构化版本/模块别名三项实现不变。本批没有重跑这些组，也不把待独立验收状态升级。旧B21/B22/B24源、旧失败和原结果均保留。

## 实际测试

`.venv-qlib/bin/python -B test_quality.py`：PID6463/tool96292b/exit0，25检查，峰值RSS157351936B，约0.94秒。先实际复现旧B24 cashneq/EBITDA/RD三个quality-only反例导致同实体两公式REJECTED；修复后需要者HELD、无关GPlag/opex有限，raw/state/signal/latestclock/type/unit与baseline相同。每次callback一次，原payload规范序列化前后相同，原inputhash独立重算匹配，sidecar确认原值存在且质量未知。

合法RD SOURCE_MISSING→0与显式VALID0的OP结果相同，且不产生quarantine；质量缺失但原值0仍HELD。原双键都缺的cashneq反例继续局部HELD，不污染无关公式。未重跑173/1386/840，没有新数学计数或effect，0真实/付费/旧realvalue trace/Beta读取。

独立QA可在同阶段自己的新独占目录放api.py/bindings.json/test_quality.py，脚本只创建自身artificial_run1；全部数学/旧修复均指向绑定的旧绝对路径，无需付费数据或新权限。保持六数据不足来源本轮跳过、533分母。仅审计记录模式，不新增Hook/授权绑定或完成拦截。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','test_quality.py']],public_dependencies=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_QUALITY_KEY_ONLY_DELTA_AWAIT_INDEPENDENT_QA',active_entry=pin(H/'api.py'),code_manifest=pin(H/'code_manifest.json'),execution=pin(H/'execution_receipt.json'),issue=pin(H/'issue_delta.json'),previous_B24_unchanged=True,new_math_count=0,REAL=0,effects=0))
files=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_EXECUTOR_DELTA_PENDING_INDEPENDENT_QA',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=files,count=len(files),bytes=sum(f['bytes']for f in files)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),files=len(files),bytes=sum(f['bytes']for f in files)),ensure_ascii=False))
