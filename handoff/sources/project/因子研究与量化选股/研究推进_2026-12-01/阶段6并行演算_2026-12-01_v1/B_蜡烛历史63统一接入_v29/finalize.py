from pathlib import Path
import json,hashlib,datetime
H=Path(__file__).resolve().parent;N=H.parent;CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
b=json.loads((H/'bindings.json').read_text());r=json.loads((H/'artificial_run1/result.json').read_text());assert r['exit_code']==0 and r['rows']==268 and r['source_count']==63 and len(r['checks'])==572
refs={}
for ref in b['public_component_pins']+b['base_pins']+b['adoptions']+[b['base_api']]:
 a=pin(ref['path']);assert a['sha256']==ref['sha256']and a['bytes']==ref['bytes'];refs[a['path']]=a
# Manifest metadata can be bound without touching unapproved incident/old-data members.
for folder,digest in [('C_蜡烛61共享上下文_v41','c924216b18d84f3384ae9572872cb253d5c67da54bc3000c02c136b5697cbbb6'),('D_历史截面均秩与RD两项共享上下文_v38','7285863fd6ba3e89a8ec50c011f67a213fc41a65471ea552357377ab78844a39')]:
 p=N/folder/'delivery_manifest.json';a=pin(p);assert a['sha256']==digest;refs[a['path']]=a
for p in [CTL/'有限窗口135统一接口限定中控验收_v1.json',N/'C_有限窗口135共享上下文_v39/fixtures.py']:refs[str(p)]=pin(p)
write('input_manifest.json',dict(scope='PUBLIC_CODE_DECLARED_METADATA_AND_NEW_ARTIFICIAL_GENERATORS_ONLY',files=list(refs.values()),C41_manifest_binding_scope='Manifest metadata only. Did not open/hash every member or incident excerpt/old dependency_windows body.',forbidden_bodies_read_or_hashed=[]))
old135=json.loads((N/'B_有限窗口135统一接入_v27/bindings.json').read_text())['records'];old210=json.loads((N/'B_已验月窗财报上下文统一接入_v21/supplied_bindings.json').read_text())['records'];old39=json.loads((N/'B_横截面及参考上下文39统一接入_v22/bindings.json').read_text())['records'];old=set(old135)|set(old210)|set(old39);assert len(old)==384 and not(old&set(b['records']))
allids=json.loads((N/'B_阶段6统一调用_v20/registry.json').read_text())['records'];held=set(json.loads((N/'B_已验月窗财报上下文统一接入_v21/supplied_bindings.json').read_text())['held_sources']);matrix=[]
for sid in allids:
 lane=b['records'][sid]['lane']if sid in b['records']else'FINITE135'if sid in old135 else'MONTH_FISCAL210'if sid in old210 else'CS_RF39'if sid in old39 else'NOT_UNIFIED_SUPPLIED_HERE';matrix.append(dict(source_id=sid,lane=lane,status='NEW63_EXECUTOR_ACTUAL_PENDING_INDEPENDENT_QA'if sid in b['records']else'PRIOR384_CONTROLLER_ACCEPTED_DELEGATED'if sid in old else'NOT_ADAPTED_HERE',REAL_supplied=False,skipped_insufficient_data=sid in held))
write('support_matrix.json',dict(records=matrix,summary=dict(total=533,prior384_controller_accepted=True,new63_executor_only=63,code_union447=447,remaining86=86,skipped6=6),Registry_alias_issue='B29 fixed/targeted tested pending independent QA; B27 historical issue remains',new_math_count=0))
write('execution_receipt.json',dict(command='.venv-qlib/bin/python -B '+str(H/'test_api.py'),cwd=str(N.parents[2]),PID=r['PID'],session=21865,completion_tool='4fa5aa',exit_code=0,checks=572,sources=63,rows=268,kinds=r['kinds'],states=r['states'],actual_component_value_type_clock_comparisons=r['actual_component_comparisons'],input_rows=r['input_rows'],input_bytes=r['input_bytes'],loader_calls=1,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],output_root_cap=16777216,actual_run_bytes=sum(p.stat().st_size for p in (H/'artificial_run1').rglob('*')if p.is_file()),old384_full_replays=0,cross_old_unique_rows=12,cross_old_actual_rows_including_repeated_SMA=16,metadata_negatives=dict(result=pin(H/'metadata_delta_result.json'),PID=15500,completion_tool='bad3d2',exit_code=0,checks=4,loader_calls=0),REAL_paid_oldrealvalue_trace_dependencywindow_incident_Beta_reads=0,new_math_count=0,effects=0))
write('import_and_issue_record.json',dict(status='EXECUTOR_READY_PENDING_INDEPENDENT_QA',imports=dict(C41='Only its four declared public metadata artifacts, isolated C39 pure component/native libraries; no old window body',D38='D24 predictors+pure D23 rd_numeric_policy; not D22 active input or D24 runner/reader',old384='Exact B27 module instance with Registry.request deepcopy method overlay; frozen B27 source unedited'),Registry_copy_issue=dict(observed='Original same Registry nested component_request.parameters aliases internal record; a second request reflects caller edit',not_observed='No wrong calculation/bypass; old fresh-calculator rejected tampered request with loader0',fix='Deepcopy returned request from an inherited Registry in locally loaded B27 module instance; preserves source schema and defaults',evidence='test_api main checks/result',status='FIXED_EXECUTOR_TESTED_PENDING_REVIEW'),C41_original_incident=dict(id='QR-C41-OLDREALWINDOW-READ-SCOPE-001',state='PENDING_HUMAN_REVIEW_UNCHANGED',functional_acceptance_not_incident_closure=True,old_body_or_incident_excerpt_read=False),hash_policy='FeatureRows use actual original full artificial packet hash. D38 prepared Context is deepcopy, per-lane hashes explicitly separate; no claim fileSHA or hidden normalization.',limits=['63 selected original registered cases, not full parameters or REAL','Prior384 is now controller accepted per latest receipt; B29 itself new63/alias repair remains pending','Candle integer event codes raw values, not scores; historical Decimal80 exact tuples retained even NULL kind','No new source equations or reproof of original math; component projection checks and limited literals only','Code union447 not447 new acceptance; B28 recursive77 component not routed here','Other86 not supplied by these lanes, including6 skipped; current math527 unchanged'],no_new_authorization_hooks=True,failures_observed=[]))
(H/'README.md').write_text('''# B29 蜡烛61＋历史截面2统一人工接口

状态：CODE_READY，执行者实际调用完成，待独立验收。现有384人工API已获中控限定签收，B29仅委托其冻结B27/B26链；新63与request隔离补丁尚待独验，代码并集447不等447通过。数学527/533和6项跳过不变。

## 入口

`Registry().request(source_id)`给新63精确component_request、role、inputbasis、kind和lane。`calculate_supplied(calls, lane='NEW63', context_headers=..., load_payload=callback)`返回FeatureRows与component receipt。header按CANDLE61=ARTIFICIAL/C41_DAILY_OHLC_CANDLES与HISTORICAL_CS2=ARTIFICIAL/D38_ARY_HISTORICAL_REFERENCE_COHORTS分开。callback一次返回恰对应这些键的DTO包，≤4096输入行/8MiB JSON；不把OHLC和历史财报强拼一种schema。

CANDLE61复用C41阈值/确认源设置、原参数和实际OHLC叶字段，保留同快照拆股价格单位，所有分量integer，NULL/HELD也保持integer，合法0不变。历史两项复用D38.Context，两个source共享同一显式ARY历史snapshot/cohort/输出资格池及memo；不重写历史rank或OLS，native收入/RD同币种与USD收入角色、scale0、known/model/asof/信号时钟原样遵守。数据未知HELD、合法SOURCE_NULL不填0；发布时刻未知不冒作PIT。

Decimal输出直接按组件原字符串解析为Decimal，不经float；FeatureRow和原组件text的Decimal tuple完全一致，NULL仍声明decimal。日期/源版本/assumedclock沿用已验B24/B26 FeatureRow协议。原整包逻辑hash与每lane prepared hash分别记录，D38仅deepcopy不改caller输入；不是原文件SHA。原始组件诊断/角色/原因保留在receipt。

旧lane FINITE135/MONTH_FISCAL210/CS_RF39通过同一calculate_supplied显式分发；Registry135/Registry210/Registry39提供原请求构造器。B27 Registry.request原先浅拷贝，返回嵌套对象能污染同Registry后续request。B29在自己加载的B27模块实例内用deepcopy wrapper修复，不改旧文件、不改变参数/数学。旧篡改经fresh calculator仍被loader0拒绝，本批没有把旧观察夸大成绕过或错算。

## 实际证据

主命令：项目`.venv-qlib/bin/python -B test_api.py`。PID15159/session21865/工具4fa5aa exit0，572检查；全63来源268完整键=61蜡烛×2主体×2时期244整数＋2历史×6主体×2时期24Decimal。实际组件raw/type/clock精确对照804字段，历史Decimal80 tuple逐条保留。蜡烛公示几何生成非恒定输入与吞没100/80/-100字面值；历史合成annual事实提供均秩ordinal与RD线性斜率简单答案，未读旧答案或挑效果样本。

future candle close只影响所需主体、历史pool不完整HELD、合法USD收入NULL保持None和decimal、参数/角色/REAL/header等metadata先于loader拒绝。已有135/249仅SMA4＋033八条代表，SMA再调用四条用于顺序比较，合计12独立键/16实际旧行；不重跑旧384。嵌套parameters/roles/components更改后同Registry后续request不变，旧fresh-calculator拒绝也被实际复现。另4项metadata delta零loader，不重跑数学。

输出经v18 OutputRoot全根16MiB计量。资源、输入行/字节及状态见execution_receipt；0真实/paid/旧realvalue trace/dependency_windows/Beta/labelsIC效果或外发。原C41读取事件仍待人类审阅，仅引用正式功能收据，不打开/重哈希旧窗口、incident excerpt或全部manifest成员，不由本次功能接入关闭事件。

独立QA在同阶段自己的新空目录放api.py/bindings.json/test_api.py，脚本仅新建其artificial_run1，外部冻结代码按绝对路径引用，无需付费输入。input_manifest只绑定实际获准公开代码/合同/人工生成器，未知材料不凭JSON后缀自动读取。审计模式采用，不新增Hook或人类审批门；用户要求有效性测试前停止仍保持。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','build_bindings.py','test_api.py','test_metadata_delta.py']],public_inputs=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_NEW63_ARTIFICIAL_API_AND_REGISTRY_COPY_PENDING_INDEPENDENT_QA',active_entry=pin(H/'api.py'),code_manifest=pin(H/'code_manifest.json'),execution=pin(H/'execution_receipt.json'),support=pin(H/'support_matrix.json'),new_actual_sources=63,actual_rows=268,prior384_delegated=True,new_math_count=0,REAL=False,effects=0))
fs=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_EXECUTOR_PENDING_INDEPENDENT_QA',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=fs,count=len(fs),bytes=sum(p['bytes']for p in fs)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),count=len(fs),bytes=sum(p['bytes']for p in fs),seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],states=r['states'],input_rows=r['input_rows'],input_bytes=r['input_bytes']),ensure_ascii=False))
