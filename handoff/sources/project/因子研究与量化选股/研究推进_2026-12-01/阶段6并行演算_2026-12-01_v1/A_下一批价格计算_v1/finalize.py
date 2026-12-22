from pathlib import Path
import json,hashlib,csv,subprocess,datetime,collections
H=Path(__file__).resolve().parent;R=H.parents[2];load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def dump(n,d):(H/n).write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
ready=load(H/'READY.json');contract=load(H/'contract.json');results=load(H/'raw_results.json');rr=load(H/'run_result.json');coverage=load(H/'coverage533_effective.json');before=load(H/'coverage533_before.json');old=H.parent/'A_RSI真实输入修复_v1';oldmanifest=load(old/'delivery_manifest.json');checks=[]
def ck(n,c):checks.append({'name':n,'pass':bool(c)});assert c,n
ck('READY11 core unchanged',all((H/n).stat().st_size==b['bytes'] and sha(H/n)==b['sha256']for n,b in ready['core_files'].items()))
ck('533 effective IDs unique exact originalset',len(coverage)==533 and len({x['source_id']for x in coverage})==533 and {x['source_id']for x in coverage}=={x['source_id']for x in before})
ck('six real raw rows native +Decimal verified',len(results)==6 and all(x['origin']=='REAL'and x['value_status']=='VALID'and x['comparison']['native_C_exact_match']and x['comparison']['pass']for x in results))
ck('no direction scores weights or labels',all(x['direction']is None and x['score']is None and x['weight']is None and x['labels']is None for x in results))
ck('same3 IDs and2real defaultfunctions',{x['native_security_id']for x in results}=={107345,108317,108939}and{x['source_id']for x in results}=={'TALIB::MOM','TALIB::ROC'}and all(x['period_bars']==10 for x in results))
ck('fixed 11position2dependency windows',all(x['window_container_rows']==11 and x['actual_value_dependencies']==2 and x['window_start']=='2020-12-16'for x in results))
ck('all input availability<=score',all(x['max_dependency_assumed_available']<=x['score_at']for x in results))
ck('sourceguard actualallow +wrongrole/field/effect rejects',len(load(H/'stage5_guard_actual.json')['positive'])==2 and all(x['allowed']for x in load(H/'stage5_guard_actual.json')['positive'])and len(load(H/'stage5_guard_actual.json')['negative'])==6 and all(not x['allowed']for x in load(H/'stage5_guard_actual.json')['negative']))
ck('frozen prior A input35files untouched',len(oldmanifest['files'])==35 and all((old/n).stat().st_size==b['bytes']and sha(old/n)==b['sha256']for n,b in oldmanifest['files'].items()))
ck('acceptedpacket exact hash unchanged',sha(Path(contract['packet']['path']))==contract['packet']['sha256'])
ck('source body0 and only 6raw scope',rr['new_source_table_body_reads']==0 and rr['raw_rows']==6 and rr['effects']==0)
ck('SMA known issue not erased',any(g.get('code')=='QR-STAGE6-SMA-CANCELLATION-001'for x in coverage if x['source_id']=='TALIB::SMA'for g in x['local_gates']))
ck('RSI onecase notfull family,financial pending',next(x for x in coverage if x['source_id']=='TALIB::RSI')['status']=='CONTROLLER_ACCEPTED_ONE_FIXED_PROJECT_CASE_NOT_FULL_SOURCE_FAMILY'and all(next(x for x in coverage if x['source_id']==sid)['status'].startswith('FINANCIAL_PROJECT_VARIANTS_REPORTED_PENDING')for sid in ['OSAP:2026.10:AssetGrowth','JKP153:at_gr1']))
source_refs=[]
for name in ['mom','roc']:
 p=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input'/name/(name+'.yaml');text=p.read_text();assert 'default: 10'in text and 'range: [1, 100000]'in text;source_refs.append(bind(p))
dump('source_default_evidence.json',{'pinned_yaml':source_refs,'frozen_cards_checked_beforecontract':str(R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json'),'default_timeperiod':10,'source_executable_over_inconsistent_comment':True})
for x in coverage:
 x['listed_local_gates_not_exhaustive']=True
 if x['source_id']in contract['sources']:x['gate_dispositions_for_this_case']={'TA_INPUT_SERIES_ROLES':'ACTUAL_GUARD_VERIFIED_INREAL_STOCKS_CLOSE_FOR_THIS_DEFAULT10_FIXED_SNAPSHOT_SCOPE; root numericacceptance pending','all_other_parameters_and_scopes':'not accepted by this pilot'}
dump('coverage533_final.json',coverage)
with(H/'coverage533.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','concept_family','status','source_family_not_independent_alpha','local_gate_codes','full_source_parameter_family_accepted'])
 for x in coverage:w.writerow([x['source_id'],x['concept_family'],x['status'],True,'|'.join(g.get('code','')for g in x['local_gates']),False])
counts=dict(collections.Counter(x['status']for x in coverage));dump('coverage_summary.json',{'total':533,'unique':533,'status_counts':counts,'source_parameter_families_not_independent_alphas':True,'RSI':'one fixed14bar/projectseed case only','financial':'6reported raw rows/2projectdirectassetsversions pending root; not originalhelper equivalence','SMA':'QR-STAGE6-SMA-CANCELLATION-001 open','other620':'held/reference remain in original1153 destination registry; no release here','full533_complete':False})
ps=subprocess.run(['ps','-p',str(rr['pid']),'-o','pid=,args='],capture_output=True);ck('realPID terminal',not ps.stdout.strip());dump('execution.json',{'command_argv':['/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python',str(H/'run.py')],'pid':rr['pid'],'actual_exit':0,'terminal_mode':'PTY exec completed in initial tool response, no retained session_id','tool_chunk_id':'1f46fa','log':str(H/'run.log'),'source_rows_decoded':0,'accepted_small_packet_rows_loaded':2268,'logical_window_rows_used':33,'unique_endpoint_dependency_points':6,'no_source_rescan':True,'READY_published_before_realrun':True})
dump('delivery_validation.json',{'status':'PASS_EXECUTOR_SCOPED_REAL_NUMERIC_PENDING_CONTROLLER','checks':checks,'count':len(checks),'artificial_checks':load(H/'test_results.json')['count'],'native_C_real_comparisons':6,'independent_Decimal80_real_comparisons':6,'max_abs_Decimal_error':max(float(x['comparison']['abs_error_Decimal80'])for x in results),'tolerance_changed_afterresults':False,'formula_or_effect_adoption':False})
(H/'README.md').write_text('''# 下一批价格计算：MOM10 / ROC10与533执行覆盖

当前为执行者真实raw数值检查通过，待C/root独立验收；非因子有效性或全533验收。READY.json在真实运行前固定11核心文件，之后未改。原A_RSI35文件核hash未变。

## 实际结果与范围

默认参数从冻结卡和同提交mom.yaml/roc.yaml核定为10，Lookback=10bar、索引跨度11会话。MOM为current-lag10，输出USD/fixed-snapshot split-adjusted share差值；ROC为100*(current/lag10-1)，输出percentage points，不是收益小数。源码共享comment有ROC=ROCP/100笔误，实际C可执行式与第一公式表均*100，以真实源码分支为准。

固定ID107345/108317/108939、2020-12-31端点，2021-01-04T21:00Z assumed clock，窗口2020-12-16..2020-12-31。只用当期/lag10两个价端点；保留中间会话但不把源码未读取的内点变成新依赖。窗口内缺失不填、不压缩，必需端点缺失则NULL；不把RSI全2018prefix缺失规则套给直接窗口。因此前2只早期缺口不阻断当前有效端点。

raw_results.json有6个REAL案例，全部VALID；固定源码C逐值完全一致，Fraction精确二进制输入→Decimal80独立对照全通过，最大绝对误差约3.80e-15。阈值已在contract.json预登记atol1e-12/rtol1e-10，未放宽。source ROC lag0数学分支返回0，但本项目正价输入边界拒绝非正端点，两层明确区分。252项人工/源码对照及拒绝例见test_results.json；依赖日期/值/ordinal/时刻见dependency_windows.json。

## 数据与实际guard

只读取已签收小packet，不读取新原表/桶/ZIP；Stage5Reader.read_for_use对两sourceID的inReal→stocks.close实际调用均ALLOW_SCOPED_STAGE6_NUMERIC_VALIDATION_ONLY。错误角色、closeadj错字段及effect用途6个请求被拒。snapshot价基准仅支持本次数值用途，不声称历史名义价PIT，不再次复权。

真实命令、PID91883、exit0、PTY事件及run.log在execution.json。进程已不存在；实际读小packet2268行，逻辑使用3×11窗口、6个不同价端点。源码C使用冻结提交092329eef3c36a7d7894cede70d8c685e0673516并禁fast-math/FP contraction；编译命令及源hash见compile_receipt.json。

## 全533去向

当前单一有效表为coverage533_final.json，紧凑索引coverage533.csv：1项RSI有root固定项目case签收；2项MOM/ROC本批每项3端点真实检查待root；2项财报来源的6行项目结果待root，原作者helper等同仍未关闭；其他528项未实现或未获数值验收。每项保留原参数族/版本/局部门槛和执行登记要求，参数族不是独立有效alpha，1个case不等于整个族/历史通过。原620 held/reference保留在1153原目录，不释放。

SMA的QR-STAGE6-SMA-CANCELLATION-001仍OPEN，不运行SMA、不扫源、不放宽tol。所有raw direction/score/weight均NULL，无未来收益、标签、IC、分组或回测。覆盖表不把执行者自检变成中控签收。
''')
# External metadata/code binds used by the frozen contract and coverage inputs.
inputs={}
for p in [R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json',R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/spec_overlay.json',R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py',R/'中控/新中控接手_2026-12-01/并行首批RSI真实数值中控验收_v1.json',R/'中控/新中控接手_2026-12-01/并行首批RSI真实输入中控验收_v1.json',R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py',Path(contract['packet']['path'])]:inputs[str(p)]=bind(p)
for x in contract['sources'].values():inputs[x['source_evidence']['path']]=x['source_evidence']
inputs.update({x['path']:x for x in source_refs});dump('input_manifest.json',{'inputs':inputs,'old_A_35file_integrity':True,'READY_sha256':sha(H/'READY.json'),'no_new_source_price_decodes':True})
files={p.name:bind(p)for p in sorted(H.iterdir())if p.is_file()and p.name!='delivery_manifest.json'};dump('delivery_manifest.json',{'version':'MOM_ROC_raw_delivery.1','status':'READY_FROZEN_CORE_EXECUTOR_REAL_PASS_PENDING_CONTROLLER','files':files,'file_count':len(files),'READY_sha256':sha(H/'READY.json'),'raw_results_sha256':sha(H/'raw_results.json'),'coverage533_sha256':sha(H/'coverage533_final.json'),'controller_numeric_acceptance':None,'raw_rows':6,'full533_complete':False,'effects':0});print(json.dumps({'files':len(files),'READY_unchanged':True,'manifest_sha256':sha(H/'delivery_manifest.json'),'raw_results_sha256':sha(H/'raw_results.json'),'coverage533_counts':counts,'validation_checks':len(checks)},ensure_ascii=False))
