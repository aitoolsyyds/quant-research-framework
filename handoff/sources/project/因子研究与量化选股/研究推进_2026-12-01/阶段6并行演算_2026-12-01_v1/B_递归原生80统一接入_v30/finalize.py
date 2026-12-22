from pathlib import Path
import json,hashlib,datetime
H=Path(__file__).resolve().parent;N=H.parent;CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def pin(p):
 p=Path(p);b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def write(f,x):
 p=H/f;assert not p.exists();p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
b=json.loads((H/'bindings.json').read_text());r=json.loads((H/'artificial_run2/result.json').read_text());assert r['exit_code']==0 and len(r['checks'])==498 and r['rows']==458
refs={}
for ref in b['public_component_pins']+b['base_pins']+b['adoptions']+list(b['entries'].values())+[b['base_api']]:
 a=pin(ref['path']);assert a['bytes']==ref['bytes']and a['sha256']==ref['sha256'];refs[a['path']]=a
for p in [CTL/'蜡烛历史63统一接口与请求隔离中控验收_v1.json',N/'B_递归77共享上下文_v28/component_contract.json',N/'D_原生月龄与尾部Beta三项共享上下文_v39/contract.json']:
 refs[str(p)]=pin(p)
# Reuse frozen metadata manifest identities without re-reading old outputs or incident bodies.
for folder,digest in [('B_递归77共享上下文_v28','03badf9d08e4b9e4f657989000bfdc8b88435dbce6996e00fcbec8d80cc57557'),('D_原生月龄与尾部Beta三项共享上下文_v39','a09fab04291dc837668c37951939695e2312533b1c3d31b26a47c3e9b17a2cf7'),('B_蜡烛历史63统一接入_v29','b7d5c4d87c9855c40ae3d4f1fe9ce810bdb3c28cc3d98015f65ca8d18458a062')]:
 p=N/folder/'delivery_manifest.json';a=pin(p);assert a['sha256']==digest;refs[a['path']]=a
write('input_manifest.json',dict(scope='EXPLICIT_PUBLIC_CODE_CONTRACTS_NEW_ARTIFICIAL_GENERATORS_AND_ACCEPTANCE_METADATA',files=list(refs.values()),REAL_or_oldvalue_trace_dependencywindow_Beta_result_files=[],manifest_scope='Only metadata manifest identity reused; did not re-hash all old result members'))
source_sets=[('MONTH_FISCAL210',N/'B_已验月窗财报上下文统一接入_v21/supplied_bindings.json'),('CS_RF39',N/'B_横截面及参考上下文39统一接入_v22/bindings.json'),('FINITE135',N/'B_有限窗口135统一接入_v27/bindings.json'),('NEW63',N/'B_蜡烛历史63统一接入_v29/bindings.json')];mapping={}
for lane,p in source_sets:
 for sid in json.loads(p.read_text())['records']:assert sid not in mapping;mapping[sid]=dict(lane=lane,status='PRIOR447_CONTROLLER_ACCEPTED_DELEGATED_NOT_FULL_REPLAYED')
assert len(mapping)==447
for sid in b['records']:assert sid not in mapping;mapping[sid]=dict(lane='NEW80',component_lane=b['records'][sid]['lane'],status='EXECUTOR_ACTUAL_NEW80_PENDING_INDEPENDENT_QA')
assert len(mapping)==527
allids=json.loads((N/'B_阶段6统一调用_v20/registry.json').read_text())['records'];skip=json.loads((N/'B_已验月窗财报上下文统一接入_v21/supplied_bindings.json').read_text())['held_sources'];assert set(mapping)==set(allids)-set(skip)and len(skip)==6
write('support_matrix.json',dict(records=[dict(source_id=sid,**mapping.get(sid,dict(lane='SKIPPED_DATA_INSUFFICIENT',status='NOT_EXECUTABLE_NO_DATA_SUPPLEMENT')),REAL=False)for sid in allids],summary=dict(original_denominator=533,code_exact527=527,skipped6=skip,prior447_controller_accepted=True,new80_pending=True,new_math_count=0),scope='Selected registered profiles only, not full parameter families or REAL history engine'))
actual_run_bytes=sum(p.stat().st_size for p in (H/'artificial_run2').rglob('*')if p.is_file());assert actual_run_bytes<=16*1024*1024
write('execution_receipts.json',dict(final_run=dict(command='.venv-qlib/bin/python -B '+str(H/'test_api.py'),PID=17320,session=57142,completion_tool='66b186',actual_exit_code=0,checks=498,actual_sources=80,rows=458,states=r['states'],kinds=r['kinds'],component_value_kind_clock_assertions=r['actual_component_field_comparisons'],input_rows=r['input_rows'],input_bytes=r['input_bytes'],loader_calls=1,native_full_reference_months=121,seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],output_root_bytes=actual_run_bytes,output_root_limit=16777216,all_case_checkpoint_result_features_log_written_via_frozen_OutputRoot=True,old447_full_replays=0,old39_representative_rows=8),small_delta=dict(command='.venv-qlib/bin/python -B '+str(H/'test_small_delta.py'),PID=17793,session=20927,completion_tool='a03476',exit_code=0,checks=5,recursive_typed_NULL_rows=8,old63_representative_rows=5,bytecode_policy_restored=True),first_run_incident=dict(PID=16917,session=30992,completion_tool='044d8a',actual_exit_code=1,numerical_calls_and_assertions_completed=True,result_json_preprinted_exit0_not_process_success=True,main_checkpoint_saved=True,reason='OutputRoot16MiB rejected raw per-open audit JSON before writing it; not source arithmetic failure',remedy='Aggregate true open counts by path and writing flag; initialize OutputRoot before checkpoint. New80 QA repeated only to validate corrected full case output closeout. Old447 not rerun.',old_files_preserved=True),path_typo=dict(tool='ab3fe5',exit_code=2,script_did_not_execute=True,record='development/small_delta_path_failure.json'),REAL_paid_oldrealvalue_trace_dependencywindow_Beta_results_reads=0,new_math_count=0,effects=0))
write('scope_and_issues.json',dict(status='EXECUTOR_READY_PENDING_INDEPENDENT_QA',implemented=['Explicit separate B28 seed-prefix recursive lane and D39 monthly/reference native lane; no formula duplication','One packet loader, original whole packet hash and per-lane actual component/prepared deepcopy hash mapping retained','C40/B28 static component types mapped to integer/float; None and zero never inferred as type','D39 full candidate census retained separately from output qualification pool; observed month age not IPO/calendar age','Old B29 request deepcopy and old accepted447 direct delegation retained; sparse representative cross group checks only','sys.path, known aliases and caller bytecode policy restored; new imports do not change global caller flag'],issues=[dict(id='B30_AUDIT_OUTPUT_CLOSEOUT_LIMIT',state='FIXED_AND_FULL_NEW80_RUN_EXIT0',history_preserved='development/outputlog_failure.json + artificial_run1',limitation='Original raw per-open list was not persisted, because prewrite cap rejected it. Do not treat prior result.json exit0 as actual process success.'),dict(id='B30_SMALL_DELTA_PATH',state='CORRECTED_EXACT_PATH_EXIT0',history='development/small_delta_path_failure.json')],still_open_external=dict(C41_old_read_incident='Pending human review, unaffected; no incident body/window reread',independent_API_QA='New80 and complete527 code routing awaiting independent acceptance'),limits=['ARTIFICIAL only. No REAL reader/qualification/units/PIT approval or real multi-period history research completed','Exact527 source code set does not prove527 API acceptance or all parameter families','Six data-insufficient definitions remain skipped and in533 denominator','Recursive ordinary kernels recompute declared prefix; serialized all-function streaming state not implemented','Synthetic namespace5/reference25 is not original real16969 pool; price-index returns not total wealth/CRSP','Delivery includes retained failed run; output16MiB budget is per successful artificial_run2 case root, not entire version directory with history/code'],new_authorization_hooks=0))
(H/'README.md').write_text('''# B30 递归77＋原生3统一人工入口

状态：CODE_READY，新80执行者实际调用完成，待独立验收。旧447按新正式收据已签人工API，直接引用B29，保留其deepcopy修复和所有旧lane；不重跑全套。代码集合逐source精确527，与6项skip互斥、合计533。代码覆盖不等527接口均已验，更不等全参数/REAL研究完成。

## 调用

`Registry().request(source_id)`构造新80精确source/project/profile/参数/roles/kinds。`calculate_supplied(calls, lane='NEW80', context_headers=..., load_payload=callback)`返回FeatureRows和receipt。header分RECURSIVE77=ARTIFICIAL/B28_DECLARED_PREFIX_RECURSIVE与NATIVE3=ARTIFICIAL/D39_NATIVE_MONTHLY_FULL_REFERENCE；callback一次供这两个DTO，≤4096事实行/8MiB JSON，不把seed前缀、月龄和完整参考分布强拼一种输入。

递归委托已签B28 batch：显式seed、完整前缀、minwarmup、原native/stable/RSI/STC/full-state核；原分量声明integer/float、NULL/HELD原因/证书/seedidentity保留在component_diagnostics，FeatureRow按静态kind不做float(int)或None猜型。原生三项共用D39.Context：观察月龄整数与censor、FAM原nominal价格预筛和完整endpoint rank池、Beta每月完整candidate census、120观察行先截断再质量筛选等保留。未知不补0，合法0不改NULL，不作issuerIPO/CRSP/wealth等价。

FeatureRows绑定原整包逻辑SHA；B28返回的component输入SHA和D39 prepared deepcopy SHA另列。D39 DTO计算前后不变，原调用包也前后相同；不是原文件SHA或真实dataapproval。各自period/signal/latestclock/单位/类型/源版本照已验包装保留。原有lane FINITE135/MONTH_FISCAL210/CS_RF39/NEW63继续同API分派，Registry135/210/39/63分别提供原请求。

## 实际验证

最终主命令：`.venv-qlib/bin/python -B test_api.py`。PID17320/session57142/tool66b186，actual exit0，498检查；80来源458完整分量，448有限＋10合法SOURCE_NULL，432float＋26integer。值/kind/signal/latest与本次实际组件逐项比较1832字段。递归新人工384行、native新人工5类股×121月共3630行（605月事实＋3025日候选），合计4014事实行；每月全25日候选、完整5类股namespace不被输出子集替换，tail cache121月。

Fraction EMA/RSI递推；观察月龄用显式prior＋实际观察月行计数；FAM五槽Fraction乘积；二元幂构造的尾部ln2恒等式使Beta1/4与1/2有精确闭式值。另测合法Beta0、缺观察目标NULL、未知历史/未来reference/缺census/错误bool/source/角色/参数/REAL等，metadata错误loader0，未知不转0。小增量5项包含8条递归预热NULL静态类型、旧63五条整数/精确Decimal、原native导入的bytecode策略恢复。旧39仅8条交叉顺序，旧447从未全跑。

首次PID16917已完成80数值检查并存检查点，但完整逐次open日志写入触发16MiB预写上限，actual exit1。原result.json在最终日志前写exit0，不代表进程成功；原现场与failure不覆盖。修为按路径/写标志聚合真实open次数，且OutputRoot在检查点前初始化；因此新80在新run2重新验证完整closeout，未重跑旧447。最终run2全产物控制/特征/检查点/log均经v18 OutputRoot，实际16412230B<16777216B。整个版本目录另保留失败与代码，不把它伪称只有16MiB。

资源见execution_receipts；主检查点完整副本仅一份，另独立特征文件便利读回。open audit为真实聚合次数，不伪称物理磁盘字节或OS沙箱。0真实/paid/旧realvalue trace/dependency_windows正文或重hash/Beta结果/标签IC效果或外发。C41旧读取事件仍待审，未读其正文，也不由本次接入关闭。

独立QA可把本目录代码/bindings/native_fixtures/test_api放自己的新空独占目录，绝对路径复用冻结纯核，脚本只创建artificial_run2。input_manifest绑定公开依赖，support_matrix保留全部533/skip6；有效性测试前停止边界仍保持，审计模式不新增强制授权/完成关卡。
''')
write('code_manifest.json',dict(files=[pin(H/f)for f in ['api.py','bindings.json','build_bindings.py','native_fixtures.py','test_api.py','test_small_delta.py']],public_dependencies=pin(H/'input_manifest.json')))
write('CODE_READY.json',dict(status='CODE_READY_NEW80_UNIFIED_ARTIFICIAL_API_EXACT527_CODESET_PENDING_INDEPENDENT_QA',active_entry=pin(H/'api.py'),code_manifest=pin(H/'code_manifest.json'),execution=pin(H/'execution_receipts.json'),support=pin(H/'support_matrix.json'),exact_set=pin(H/'exact_source_set.json'),actual_new_sources=80,actual_new_rows=458,prior447_delegated=True,REAL=False,new_math_count=0,effects=0))
fs=[pin(p)for p in sorted(H.rglob('*'))if p.is_file()and '__pycache__'not in p.parts and p.name!='delivery_manifest.json'];write('delivery_manifest.json',dict(status='FROZEN_EXECUTOR_DELIVERY_PENDING_INDEPENDENT_QA',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),files=fs,count=len(fs),bytes=sum(f['bytes']for f in fs)));print(json.dumps(dict(ready=pin(H/'CODE_READY.json'),manifest=pin(H/'delivery_manifest.json'),count=len(fs),bytes=sum(f['bytes']for f in fs),seconds=r['seconds'],RSS=r['RSS_bytes'],input_rows=r['input_rows'],input_bytes=r['input_bytes'],kinds=r['kinds']),ensure_ascii=False))
