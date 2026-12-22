from pathlib import Path
import json,hashlib,datetime
H=Path(__file__).resolve().parent;N=H.parent;C=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
b=json.loads((H/'bindings.json').read_text());r=json.loads((H/'artificial_run1/result.json').read_text());assert r['exit_code']==0 and r['rows']==624 and len(r['checks'])==26
refs={}
def add(x):
 if isinstance(x,dict):
  if {'path','bytes','sha256'}<=set(x):
   p=pin(x['path']);assert p['bytes']==x['bytes']and p['sha256']==x['sha256'];refs[p['path']]=p
  else:
   for y in x.values():add(y)
 elif isinstance(x,list):
  for y in x:add(y)
add(b)
for p in [N/'C_有限窗口135共享上下文_v39/component.py',N/'C_有限窗口135共享上下文_v39/fixtures.py',N/'B_阶段6统一调用_v18/output_handling.py',C/'共享210接口缺质量局部修复中控验收_v1.json',C/'共享39接口日期版本隔离修复中控验收_v1.json']:
 refs[str(p)]=pin(p)
add(json.loads((N/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text()))
for folder in ['C_有限窗口135共享上下文_v39','C_有限窗口整数空值类型修复_v40','B_缺质量标记保留原值局部适配修复_v26']:
 m=N/folder/'delivery_manifest.json';refs[str(m)]=pin(m)
 for ref in json.loads(m.read_text())['files']:
  actual=pin(ref['path']);assert actual['sha256']==ref['sha256']and actual['bytes']==ref['bytes']
write('input_manifest.json',dict(scope='PUBLIC_SOURCE_CODE_METADATA_AND_ARTIFICIAL_FIXTURE_DEFINITIONS',files=list(refs.values()),REAL_or_old_value_payload_files=[]))
old210=json.loads((N/'B_已验月窗财报上下文统一接入_v21/supplied_bindings.json').read_text());old39=json.loads((N/'B_横截面及参考上下文39统一接入_v22/bindings.json').read_text());allids=json.loads((N/'B_阶段6统一调用_v20/registry.json').read_text())['records'];s0=set(old210['records']);s1=set(old39['records']);s2=set(b['records']);assert len(s0)==210 and len(s1)==39 and len(s2)==135 and not(s0&s1 or s0&s2 or s1&s2)
record=[]
for sid in allids:
 lane='FINITE135'if sid in s2 else'MONTH_FISCAL210'if sid in s0 else'CS_RF39'if sid in s1 else'NOT_ADAPTED_IN_ACTIVE_SUPPLIED_LANES'
 record.append(dict(source_id=sid,lane=lane,artificial_status='EXECUTOR_ACTUALLY_CALLED_PENDING_CONTROLLER_QA'if sid in s2 else'CONTROLLER_ACCEPTED_EXISTING_LANE_DELEGATED_NOT_REPLAYED'if sid in s0|s1 else'NOT_SUPPORTED_IN_THESE_LANES',REAL_supplied='NOT_ADMITTED',skipped_data_insufficient=sid in old210['held_sources']))
write('support_matrix.json',dict(records=record,summary=dict(total=533,existing_accepted249=249,new135_executor_only=135,code_union384=384,remaining149=149,skipped6=6,new_math_count=0),formal_math_scope='Controller527/533 unchanged; 6 data-insufficient sources skipped, no data supplementation'))
write('execution_receipt.json',dict(command='.venv-qlib/bin/python -B '+str(H/'test_api.py'),cwd=str(N.parents[2]),PID=r['PID'],session=82173,completion_tool='21a0fd',exit_code=0,checks=26,sources=135,component_rows=624,kinds=r['kinds'],states=r['states'],payload_rows=r['payload_rows'],payload_bytes=r['payload_bytes'],loader_calls=1,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],actual_run_bytes=sum(x.stat().st_size for x in (H/'artificial_run1').rglob('*')if x.is_file()),actual_run_limit=16777216,post_output_check=pin(H/'output_readback_checks.json'),post_output_exact_fields=5616,old249_full_replays=0,cross249_representative_rows=10,new_math_count=0,REAL=0,effects=0))
write('scope_and_limits.json',dict(status='EXECUTOR_PASS_ARTIFICIAL_SELECTED135_PENDING_CONTROLLER',changes=['Only thin typed FeatureRow conversion and explicit lane dispatch; C40/C39 mathematics reused','Per-component static float/integer declaration from source output_types; all null/held remain declared type','Component ID preserved as multioutput key, source versions string-serialized through accepted B24 provider','Known generic aliases from technical_rows plus accepted249 cleared before import, finally exact restored'],scope=['135 selected original registered cases, not548routes','ARTIFICIAL daily input with monthly score sampling, not monthly/weekly bar recomputation','Existing249 delegated unchanged via B26 accepted implementation; only10 representative rows exercised here'],limitations=['No REAL supplied body/Stage5 data authorization or full historical engine acceptance','No new independent mathematical oracle; all624 feature values/status/type/clocks/version/unit compared exactly with actual component receipt','Some original output_unit strings are generic bound-source units and retained verbatim; not new economic unit certification','Other149 sources not adapted by these active lanes, including6skipped','Fixed result lane and other artificial component implementations not silently upgraded'],old_frozen_bytes_unchanged=True,audit_only_mode=True,new_authorization_hooks=0,failures_observed=[]))
(H/'README.md').write_text('''# B27 有限窗口135人工统一接入

状态：CODE_READY，执行者实际调用通过，待中控独立验收。新135个选定case复用已签C40/component.py（委托C39数学和三个整数空值类型覆盖）；已验249入口原样经B26引用，旧冻结文件不改。代码lane并集384不代表384项已经被本批独立签收，当前仅249已有中控人工API签收。

## 调用

`Registry().request(source_id)`提供本135的精确component_request、roles、components、声明kind、频率、lane。统一`calculate_supplied(calls, lane='FINITE135', context_headers=..., load_payload=callback)`返回FeatureRow和receipt。header为origin ARTIFICIAL / input_frequency daily / scoring_frequency monthly_sampling_not_monthly_recompute。原C39 DTO含完整calendar/rows/schedules，原字段角色和assumedclock按组件依赖检查。callback1次，总≤4096行/8MiB人工JSON，不读取磁盘数据。不同于548全路由或库唯一默认；parameters、variant、route、角色错配不能fallback。

旧lane显式为MONTH_FISCAL210（context_meta）与CS_RF39（context_headers）。也可直接calculate_210_supplied/calculate_39_supplied与Registry210/Registry39。原请求schema保持，未把日/月/RF/财报拼成一种输入；用户六项数据不足来源不补数据。原始ZIP/字符串Parquet/641或64数据片均未读取。

新增输出的component_id是各具体分量名，完整source/security/period/component键不丢多输出。整数声明取source output_types，不按None或当次raw推断；C40 scalar_kind必须与声明一致，有限raw还需正确int/float类型。NULL→SOURCE_NULL、未知→HELD，raw都不填0。通过已验B24 FeatureRow包装保留正确YYYYMM评分约定、结构化版本canonical字符串、完整结构源版本仍在component diagnostics。output_unit沿用组件原文，不把generic单位擅自解释为USD或收益。

已知module aliases来自技术adapter显式列表native/stable_project/stable_fosc/dependencies/consumer/input_checks/rickshaw_project及context/component/api/fixtures等，顺序调用前清理，finally恢复原对象与sys.path，不清空全sys.modules；自身串行锁保护模块实例。没有新强制授权/完成关卡。

## 实际运行

`.venv-qlib/bin/python -B test_api.py`：PID9606/session82173，工具21a0fd exit0，26检查，全135来源624分量完整键，所有135都有有限人工case；612float+12integer。输入2人工主体×36月×16逻辑session=1152行，原C39公开人工生成器，不是NYSE日历。新case经真正API调用，不是读取历史答案。NULL/HELD和常数0额外检查保持声明整数；ambient模块sentinel全部恢复。只用033八条及cash_at/GPlag两条验证旧249交叉顺序/日期版本/质量缺键，未重跑840或全39。返回SMA后全部字段与交叉前一致。

verify_output.py对保存的624 FeatureRows与本次真实component receipt逐项核对raw/status/kind/signal/latest/sourceversion/project/unit/period共5616字段，全相同，无数学重跑。人工输出全部走v18 OutputRoot 16MiB，资源与实际bytes见execution_receipt。文件后缀审计实际启用，不冒称OS安全沙箱。0真实/paid/旧真实value trace/Beta/labels/IC/效果及新数学计数。

独立QA在同阶段自己的新空独占目录放api.py/bindings.json/test_api.py即可，脚本仅创建自己artificial_run1，引用外部精确冻结代码；不复制付费数据。input_manifest记录真实依赖绑定，support_matrix逐533记录已验249、新待验135及剩余149/skip6。既有数学527状态归中控，不因本批增数；不宣称任意REAL/全历史研究引擎完成。用户单因子有效性测试前停止边界保持。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','build_bindings.py','test_api.py','verify_output.py']],external_public_input_manifest=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_SELECTED135_UNIFIED_ARTIFICIAL_API_PENDING_CONTROLLER',code_manifest=pin(H/'code_manifest.json'),execution=pin(H/'execution_receipt.json'),support=pin(H/'support_matrix.json'),active_entry=pin(H/'api.py'),actual_sources=135,actual_components=624,existing249_delegated_not_full_replayed=True,new_math_count=0,REAL=0,effects=0))
fs=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_EXECUTOR_DELIVERY_PENDING_CONTROLLER',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=fs,count=len(fs),bytes=sum(x['bytes']for x in fs)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),count=len(fs),bytes=sum(x['bytes']for x in fs),RSS=r['RSS_bytes'],seconds=r['seconds']),ensure_ascii=False))
