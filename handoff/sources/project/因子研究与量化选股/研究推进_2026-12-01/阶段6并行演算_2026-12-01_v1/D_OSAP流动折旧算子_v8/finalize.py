"""Freeze scoped five-source project results; no source body I/O."""
import csv,hashlib,json,platform,subprocess,sys
from collections import Counter
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;CONTROL=BOARD/'中控/新中控接手_2026-12-01';sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
for b in read('runtime_bindings.json')['files']:assert sha(b['path'])==b['sha256']
C=read('batch_contract.json');rows=read('raw_values.json');evs=read('calculation_evidence.json');checks=read('independent_checks.json');exe=read('execution.json');assert all(x['exit']==0 for x in exe)and len(rows)==len(evs)==checks['checks']==15 and all(x['match']for x in checks['results'])
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==15
for r,e in zip(rows,evs):
 assert(r['source_id'],r['security_id'])==(e['source_id'],e['security_id']);assert r['latest_input_available_at']==e['effective_available_at'];assert r['latest_input_available_at']is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']);assert r['direction']is None and not any(k in r for k in('score','label','ret_exc','oriented_value'))
for key in['input_cache','source_refs','quality_cache','quality_acceptance','operator','panel','causal_fill_reuse']:assert sha(C[key]['path'])==C[key]['sha256']
for s in C['sources']:assert sha(s['source_file']['path'])==s['source_file']['sha256']
for b in C['helpers']:assert sha(b['path'])==b['sha256']
helper=P.parent/'D_JKP组合余额算子_v6/helper6_run_v1';ni=P.parent/'D_JKP组合余额算子_v6/NI6_diagnostic_v1'
for folder in[helper,ni]:
 for b in json.loads((folder/'manifest.json').read_text())['files']:assert sha(b['path'])==b['sha256']and Path(b['path']).stat().st_size==b['bytes']
ps=subprocess.run(['ps','-p','15032,15041','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip();write('process_readback.json',{'status':'NO_TASK_PIDS_EXIST','command':['ps','-p','15032,15041','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()})
coverage=[]
for s in C['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'source_polars_runtime_executed':False,'complete_author_equivalence':False,'branch_limits':C['literal_0_001']if s['name']=='depr'else C['nonfinite_profile']})
write('formula_coverage.json',coverage)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','source_equivalence'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),False])
routes=json.loads((helper/'coverage_routes_169_current.json').read_text());selected={r['source_id']for r in C['sources']}
for r in routes['rows']:
 if r['source_id']in selected:r['route']='V8_OSAP5_15_PROJECT_KEYS_DELIVERED_WAIT_CONTROLLER'
 elif r['route']=='V7_SIGNED_HELPER6_IDS_18KEYS_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR6_HELPER_PROJECT_CONTROLLER_ACCEPTED'
assert len(routes['rows'])==len({r['source_id']for r in routes['rows']})==169
write('coverage_routes_169_current.json',{'status':'FULL169_ROUTES_RETAINED','rows':routes['rows'],'route_counts':dict(Counter(r['route']for r in routes['rows'])),'current5':'WAIT_CONTROLLER','remaining_not_implemented_or_validated':94,'official533_state_modified':False})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER','completed_scope':'15finite nativeproject cases only; 25manual and8NumPy/pandasbranch references','live_real_branches_not_triggered':['residualppentNULL0.001 amountliteral','NaN/Infinity sourceexport paths','sourceNULL/invalid fieldFFILL cases'],'local_holds':[{'id':'PPENT_LITERAL_UNIT','status':'HELD_FOR_NONZERO_DP_RESIDUAL_PPENT_NULL','reason':'constant0.001 in originalamountunits unboundto native reportingcurrency. No guessed1e6. dp0 result0 isunitinvariant, dpmissingNULL, ppent0NULL remainseparate'},{'id':'SOURCE_NONFINITE_OUTPUT','status':'HELD_NOT_COERCED','reason':'sourceexport filtersNULLonly; outputNaN/Inf notsilentlyreplacedby0. pchcurrat prechangefill_nan(None) andcomputedis_null zero distinguished'},{'id':'SOURCE_RUNTIME','status':'NOT_EXECUTED_NATIVE_POLARS','reason':'existingprojectenvironments lackPolars; artificialNumPyIEEE andliteralNULL/pandas simultaneousupdates verified; originalruntime orfullpipeline equivalence notclaimed'},{'id':'AUTHOR_PREPARER_DP_COHORT','status':'UNPROVEN','reason':'depamor toDP accountingcomposition, companygroup/permnobridge, CompustatNI/price/cohort/FXprep notaccepted. Nativeclasssource variantonly'},{'id':'BOUNDED_HISTORY','status':'PROJECT_SCOPE_ONLY','reason':'explicitobservedmonths fromaccepted3IDcache; calendar-gapNULLmodel isnotprooffull originalsource history missing'}],'first_source_lookup':'currat standalonefilename absent; exactsharedZZ1_currat_pchcurrat.py located andbound, no dataoperation wasaffected','protected_previous33and17bindings':'unchanged','unimplemented_exact_IDs':'coverage_routes_169_current.json'})
inputs=[Path(C[k]['path'])for k in['input_cache','source_refs','quality_cache','quality_acceptance','causal_fill_reuse']]+[Path(s['source_file']['path'])for s in C['sources']]+[Path(h['path'])for h in C['helpers']]+[P.parent/'D_财报真实适配_v2/real_run_v1/native_cache.py',RUN/'阶段5顺序数据验收/D_财报持仓/reader_increment_v1/reader.py',RUN/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py',RUN/'阶段5顺序数据验收/D_财报持仓/field_demand.json',RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py',RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py',CONTROL/'JKP六项辅助依赖18合并36分支中控验收_v1.json',CONTROL/'NI六候选108记录诊断输入中控验收_v1.json']
write('input_manifest.json',{'status':'SMALL_INPUTS_BOUND_AFTER_EXECUTION','bindings':[pin(f)for f in dict.fromkeys(inputs)],'stage5_registry':read('actual_guard_evidence.json')['identity'],'large_source_body_or_hash_reads':0,'not_full_transitive_runtime_closure':True})
quality=read('native_field_purpose_evidence.json');assert len(quality['quality_pairs'])==156 and len(quality['selected_native_cells'])==96
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_LOCAL_5_NATIVE_PROJECT_DEFINITIONS_WAIT_CONTROLLER','source_IDs':5,'merged_keys':15,'finite':15,'independent_values_states_clocks':15,'manual_checks':25,'NumPy_pandas_branch_references':8,'native_Polars_script_executed':False,'quality_pairs':156,'native_numeric_facts':96,'actual_execution':exe,'peak_RSS_bytes':read('formula_run_receipt.json')['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'ARQ_ART_rows_consumed':0,'protected_previous_packages_unchanged':True,'environment':{'python':platform.python_version(),'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__},'no_effects_or_scores':True})
(P/'README.md').write_text('''# OSAP流动比率与折旧5式 v8

5个精确OSAP:2026.10 ID已完成固定3只native证券、202012月的15个项目原值。当前本地独立检查通过，等待中控验收。入口raw_values.json保留15键，全部为有限值；independent_checks.json逐项核对Fraction、80位Decimal参照、状态与combined时钟，均匹配。完整原始源码和版本见batch_contract.json。

5式为depr、pchdepr、currat、pchcurrat、pchquick。currat与pchcurrat来自同一ZZ1_currat_pchcurrat.py，未合并为同一公式。depr只按源码沿用dp与ppent，pchdepr只沿用ppent，pchquick沿用act/invt/lct；其余不填缺。复用已验causal_fill，原生坏质量、非依赖及其后尚未恢复的缺值构成屏障，不用旧好值覆盖。有效0保留。

currat按act源NULL时回退che+rect+invt、lct源NULL回退ap。源码在计算变化前fill_nan(None)，pchcurrat随后只将计算结果NULL置0，不将计算后NaN当NULL。pchquick先按源码字段源NULL0，计算明确零分母NULL，再同步处理“当前和12月前信号都缺失则0”，最多10遍。同步更新不是逐行变更；人工25个月连续缺失参照验证第一遍25项置0、第二遍无变化。

25项人工检查与8项独立NumPy/Pandas分支参照通过，包括0/0在变化前转NULL后输出0、有限0/0在变化后仍为NaN、当前Inf但旧NULL时NULL传播后为0、有效零值不被ffill替换、无关坏cash不污染已有act，以及坏parse/domain/nonreliance不转普通缺失。参照未运行原生Polars脚本，现有项目环境未安装Polars。生产有限值采用精确Fraction，非有限状态只作符号分类且始终held，不输出NaN/Inf，不声称整个原作者运行时等价。

depr的ppent残余NULL填0.001是带金额单位的常量。当前没有证明其与native报告单位之间的转换，dp非零时该局部分支返回HELD_UNBOUND_PPENT_0_001_AMOUNT_UNIT；dp0时结果0与非零分母尺度无关，dp缺失保持NULL，ppent有效0仍按源码NULL。这些分支仅由人工例覆盖，15个真实案例都未触发它们。

数据只使用已签收108/33缓存的12ARY行及既有质量缓存。8个数值字段加5个控制字段共156配对、96个native事实逐项保留原值/质量/非依赖/币种快照/来源ordinal。ARQ、ART消费0，没有新增fact或quality源读取。Stage5真实source-role guard全部通过。

生产PID15032和oracle PID15041均exit0，峰值RSS397557760bytes，Arrow线程2；命令与时间见execution.json，实时ps已核实两个PID均不存在。source模型为年度报告月+6开始沿用12个观测月，精确日历12月lag，不按报告行压缩。公共latest_input_available_at取模型与native假设时钟最大值，实际公开时刻仍未知。

本批为native项目版本。depamor与原作者DP组成、公司/类股键、历史币种FX、原作者cohort和完整准备器均未证等价。显式缓存月格的缺窗规则也不证明全作者历史缺失。source原始direction未应用，没有评分、标签、收益、IC或效果检验。

coverage_routes_169_current.json保留169条精确去向。此前70项已有中控限定案例验收；当前5项待验；余94项仍按原90项期间/单位适配、2项直接候选、1项季度特殊分支及1项NIQ输入绑定缺口保留。NI6诊断输入不等于IBQ映射，不运行其NIQ公式。旧helper6的33文件及NI6的17文件已核实未变。READY.json绑定冻结清单；边界见issues_and_changes.json。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in['delivery_manifest.json','READY.json']];write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files,'file_count':len(files),'exclude':['delivery_manifest.json','READY.json'],'original_runtime_equivalence':False});write('READY.json',{'status':'READY_OSAP5_15_PROJECT_KEYS_WAIT_CONTROLLER','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'original_author_equivalence':False,'next':'CONTROLLER_INDEPENDENT_ACCEPTANCE'});print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json')}))
