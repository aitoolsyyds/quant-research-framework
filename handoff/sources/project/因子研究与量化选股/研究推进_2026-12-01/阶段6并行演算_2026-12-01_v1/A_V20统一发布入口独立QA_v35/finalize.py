from pathlib import Path
import json,hashlib,os
A=Path(__file__).resolve().parent;B=A.parent/'B_阶段6统一调用_v20'
def load(p):return json.loads(p.read_text())
def save(n,x):(A/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
bind=load(A/'producer_binding.json');drift=[]
for e in bind['bindings']:
 p=Path(e['path']);st=p.stat()
 if(st.st_size,st.st_mtime_ns)!=(e['bytes'],e['mtime_ns']):drift.append(str(p))
assert not drift
assert hashlib.sha256((B/'CODE_READY.json').read_bytes()).hexdigest()==bind['CODE_READY_SHA256']
r=load(A/'own_public/result.json');sc=load(A/'own_public/registry_scope_checks.json');assert r['checks']==1633 and r['all_private_body_opens']==0 and sc['total533']==533 and sc['accepted527']==527
save('qa_result.json',dict(status='PASS_V20_CODE_METADATA_ARTIFICIAL_SCOPE_ONLY',producer_CODE_READY_SHA256=bind['CODE_READY_SHA256'],producer_manifest_SHA256=bind['manifest_SHA256'],producer_delivery_files=26,code_metadata_files=163,math_scope_ids=527,coreheld=6,original_scope_ids=533,legacy518_metadata_semantics_checked=518,legacy518_numeric_replays=0,new8_fixed_reference_bindings='D24_TYPED_V19/HT_V17/D26_FIXED correct peraccepted scopes',Beta_artificial_normalization='4nonconstant/zero/NULL rows exactfloat andscope/schema/type/clockrefusals',D24_declaredDecimal='two source declarations testedwith longdecimaltext,NULL,wrongkind,floatwire,nonfinite',actual_Stage5_metadata_guards=4,checks=r['checks'],refusal_cases=r['rejections'],outputroot_test='A-onlycap/traversal/nooverwrite/compactreference fixture, productionnewreader notauthorizedrun',Beta_REAL64_parts_read=0,any_private_body_reads=0,producer_stat_drift=drift,formula_runs=0,effects=0,coverage_increment=0,full_history_or_parameter_requirement_added=False,controller_signoff=None))
save('scope_matrix.json',dict(rows=[
 dict(lane='legacy518',math_accepted=True,V20_metadata_reference_verified=True,actual_fixed_execution_acceptance='inherited prior exactentryreceipts; notrerunhere',arbitrary_REAL=False,outputwriter_migration='legacyopaque notautomaticallyv18',remaining='Preserve existingentry boundary; do not route throughnewcached-resultconsumer orclaimnew527replay.'),
 dict(lane='new8',math_accepted=True,fixed_interface_acceptance='inherited signed D24typedV19,HTV17,D26scope',V20_metadata_reference_verified=True,V20_actual_consume=False,remaining='Onlyifpromotingnewconsume_fixed tocurrentproduction entry, obtain exactcase/input/rootbudgetadoption thenonebounded accepted-result read+typed/key/clockQA; no source/formulareplay.'),
 dict(lane='Beta1',math_accepted='rootv53 namedV2 fixedcase',V20_metadata_artificial_verified=True,V20_REAL_consume=False,remaining='Dedicatedadoptionrequired before64typedparts/272390bytes read; thenverify2590keys1623finite967NULLfloat/provenance/IO; thisQA grantsno read.'),
 dict(lane='D29monthly48',standalone_ARTIFICIAL_accepted=True,V20_API_integrated=False,REAL_API_accepted=False,remaining='Existingapprovedcomponentintegration remainsB-owned; keepversion/origin/clockcontract explicit, artificialdoesnotbecomeREAL.'),
 dict(lane='D31finance155',standalone_ARTIFICIAL_accepted=True,V20_API_integrated=False,REAL_API_accepted=False,remaining='Existingapprovedasof/requiredbranchcontextintegration remainsB-owned; preserveA33/D31fix, noautomaticREALpermission.'),
 dict(lane='D32signed7',standalone_ARTIFICIAL_accepted=True,V20_API_integrated=False,REAL_API_accepted=False,remaining='Existingapprovedsignedoperandcontextintegration followsA36; noCOP/IBQ/gross unlock.'),
 dict(lane='held6',math_accepted=False,metadata_rejection_verified=True,V20_numeric_allowed=False,remaining='RetainA29localdispositions and533denominator. No proxy or repeatedsource extraction to manufacturePASS.')],fixed_case_catalog_is_not_any_REAL_calculation=True,new_source_effect_acceptance=False))
save('stage6_remaining_within_approved_scope.json',dict(status='PROPOSED_CLOSEOUT_ACTIONS_NOT_NEW_AUTHORITY',required=[
 {'item':'controlleracceptA35fixed code/metadata/artificialevidence','scope':'This delivery only; not mathematicalcoverageincrement.'},
 {'item':'Complete adopted fixed-result consumer readback before activating thatnewentry','scope':'Beta64parts onlyafterdedicatedrootadoption; new8 cachedJSON consumer onlyifchosenasactive release and separatelybudgeted. Verifyfullregisteredkeys/kinds/NULL/clock/prooflocators andOutputRootactualbytes. No formula/source rerun orold518 blanketreplay.'},
 {'item':'Close alreadyapproved sharedcontext APIintegration','scope':'D29monthly48/D31finance155/D32signed7 areacceptedARTIFICIALcomponents, notautomaticallyB20orREALadoption. B integratesexactversions andoriginalplannedartificialinterfaceQA; futureREALneedsboundedcase-specificadoption, no allhistory/parameters demand.'},
 {'item':'Retain sixcoreholds and explicitprofile/population/versionlabels','scope':'527arelimitedmathematicalcases, not527effectivealphas orallsourcefamilies. Eachcomponentreferencepool remainsitsacceptedclock; commonfinaldecisionpool isseparatepreeffectivenesscontract, no forcerebuildhere.'},
 {'item':'Stop before effectiveness tests','scope':'No IC/RankIC/forwardlabels/groupreturns/performance-selection/backtest/weights. User must explicitlyresume beyondboundary.'}],not_added=['allparameterfamilies','arbitraryfullhistory527execution','newdatawarehouse','blanket527caserun','providerparity/OAuth/cloudresources']))
prev=load(A/'wait_state.json');save('wait_state_before_active_QA.json',prev);save('wait_state.json',dict(status='PUBLIC_QA_FROZEN_WAIT_CONTROLLER_ACCEPTANCE',producer_directory_exists=True,CODE_READY_seen=True,frozen_manifest_seen=True,producer_implementation_review_complete=True,private_body_reads=0,new_REAL_adoption_pending=True,controller_signoff=None))
save('execution_receipt.json',dict(actual_exit=0,PID=r['PID'],seconds=r['seconds'],RSS_bytes=r['RSS_bytes'],command='.venv-qlib/bin/python -B <A35>/independent_public_qa.py',native_session=42232,actual_run_tool='ed115c then6f18f0 exit0',initial_owned_failure='1aef12 parseSyntaxError at or0, beforeimports/QA; originalscript+failurepreserved; fixedownwhitespaceonly',private_open_hook='Python audit open guard denies67private result paths andprojectParquet/CSV/ZIP/GZ/NPZ; producerwritingoutsideA35alsoforbidden; no blockedattempt; notOSsandboxclaim',control_IO='unique code/metadata pins andreadpathlistaudited; total repeatedcontrolIO bytesnotmetered, payload0cannotbeclaimedtotalIO0',Stage5_metadata_actual_calls=4,original518_actual_formula_runs=0,Beta_formula_runs=0,private_result_reads=0,Beta_REAL_parts=0,producer_files_written=False,model_calls=0,effect_tests=0,experience_release='7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919',revision=1,adopted_entries=['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT'],compatibility='currentCodex commonboundary/localbasics previouslyread andunchanged; currenttools used; no unsupportedmodels',latest_AGENTS_scope='2026-12-02 Codexcore, othermodels asneeded; no parity expansion'))
(A/'README.md').write_text('''# A35：B20统一发布入口独立公开QA

**PASS：固定B20版本的代码/元数据/人工边界；Beta真实消费及新consume_fixed端到端尚未验收。** 不增加527数学覆盖，不把缓存lookup称任意REAL历史计算。

当前查看：qa_result.json、scope_matrix.json、stage6_remaining_within_approved_scope.json；DELIVERY_READY.json为最终冻结入口。初始review_scope与等待记录保留历史，当前wait_state已更新为QA冻结待中控。只在CODE_READY+delivery_manifest实际出现后读取实现和运行测试。

## 版本与范围

26交付文件和163code/metadata pin全部核对，67真实结果文件路径（Beta64及三个JSON）在绑定阶段排除hash/body读取。结束所有冻结bytes/nsmtime无漂移。原始533ID和v53精确对照：527数学已签=旧518+新8+Beta；held6不丢失且调用实际拒绝。

对旧518逐ID核来源版本、全部route/project/inputbasis/参数/variant/seed/guard语义与原B15一致，并实际解析到旧入口；这是518元数据复用检查，**不是本版518数值重放**。新8的active引用精确为D24 V19严格decimal产物、HT V17与D26各自签收结果；没有打开这些JSON。

## 实际独立检查

A自己的公开QA实际exit0，PID88310，1.526秒，RSS451821568bytes。1633检查中主要是518逐项metadata检查，另49拒绝用例，不称1633个数值或因子验收。

- Registry exact source/project/basis/参数/variant/route/purpose；六held、错ID、错signal/period/role/field/unit、重复call和legacy误入新消费lane均拒绝。
- 同UTC瞬间Z/+00:00正向；naive/其他时钟拒绝。实际调用Beta原Stage5元数据role gate及D24→HT→D26原gate，未调用任何事实读取器。
- Beta非恒定2.125/−3.5/有效0.0及minpairsNULL人工归一化保持float64；错dtype/float32、int/Decimal/非有限、错月、猜actual时刻、未来依赖、bool ID、重复ID和NULL填0均拒绝。这只验类型/状态适配，未计算OLS/tail，也未证明新2590批次实际读取。
- 两个D24声明用新人工长小数与NULL通过严格Decimal codec；旧float kind（包括NULL kind）、float wire和NaN被拒，没有迁移型容错偷渡。
- 缺专用采用回执时consume_fixed在真实结果读取前拒绝。Python open审计全过程0private尝试/0private打开，且禁止写A35以外。它不是OS沙箱保证。
- v18 OutputRoot小型A独占夹具核全根400字节cap、写前拒绝、无部分文件、禁止覆盖/父路径/绝对路径及轻量refs发布；生产consumer在真实采用回执下的完整输出根仍待实际预算验收。

初次A脚本有or0词法空格错误，解析前即失败、无imports/数据读取；原错误/脚本保留，修复自身代码后运行通过，B未改。metadata控制IO有路径记录但未计所有重复字节；不能把真实payload0称全部磁盘IO0。

## 当下剩余事项，限既有批准范围

1. 中控签收本公开QA。若启用新结果消费入口，再采用精确预算/OutputRoot后读既有结果一次：Beta64part共272390bytes、2590目标/1623finite+967NULL的真实类型/键/时钟/定位仍待验；new8消费者同样只在被选为active入口时按固定scope检验。不得重跑源公式或补扫旧518。
2. 原已批准D29月窗48、D31财报155及D32 signed7的共享context仍需B单一API版本化接入；standalone ARTIFICIAL通过不自动成为B20或REAL通过。按原定人工QA及具体有限REAL授权推进，不追加全历史/全参数要求。
3. 保留六核心held/533分母、具名project/inputbasis和各已签参照池。共同final-decision资格合同另属效果前准备，不在本批强制合并/删改池。
4. 在单因子有效性测试前停止；无IC/RankIC/标签/分组收益/表现筛选/回测/评分权重授权。

原518 opaque writer未自动迁移v18、旧超额现场未重标PASS。没有因为这些历史限制就要求本轮重建引擎/全库或运行527案例。结论及剩余事项以根正式验收为准。
''')
entries=[]
for p in sorted(A.rglob('*')):
 if not p.is_file() or '__pycache__'in p.parts or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 z=p.read_bytes();entries.append(dict(path=str(p),relative_path=str(p.relative_to(A)),bytes=len(z),sha256=hashlib.sha256(z).hexdigest()))
save('delivery_manifest.json',dict(status='FROZEN_PUBLIC_METADATA_ARTIFICIAL_QA_PASS',files=entries,file_count=len(entries),producer_CODE_READY_SHA256=bind['CODE_READY_SHA256'],producer_manifest_SHA256=bind['manifest_SHA256'],controller_signoff=None));p=A/'delivery_manifest.json';z=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),bytes=len(z),sha256=hashlib.sha256(z).hexdigest(),file_count=len(entries),controller_signoff=None));print(json.dumps(dict(files=len(entries),manifest_SHA256=hashlib.sha256(z).hexdigest(),source_data_reads=0,effects=0)))
