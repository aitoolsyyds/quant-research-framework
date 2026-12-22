"""Final readback and bounded delivery; no source body reads or recomputation."""
import csv,hashlib,json,platform,subprocess,sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;PREV=P.parent/'D_JKP共享余额算子_v5';RUN=P.parents[1];BOARD=RUN.parent;CONTROL=BOARD/'中控/新中控接手_2026-12-01';sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
for f in read('runtime_bindings.json')['files']:assert sha(f['path'])==f['sha256']
C=read('batch_contract.json');rows=read('raw_values.json');branches=read('branch_values.json');evs=read('calculation_evidence.json');oracle=read('independent_checks.json');exe=read('execution.json');assert all(x['exit']==0 for x in exe)
assert len(rows)==len(evs)==len(oracle['merged_checks'])==33 and len(branches)==len(oracle['branch_checks'])==66
assert all(x['match']for x in oracle['merged_checks']+oracle['branch_checks']);assert len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==33
for r,e in zip(rows,evs):
 assert(r['source_id'],r['security_id'])==(e['source_id'],e['security_id']);assert r['latest_input_available_at']==e['effective_available_at'];assert r['latest_input_available_at']is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']);assert r['direction']is None and not any(k in r for k in('score','label','ret_exc','oriented_value'))
for k in['input_cache','source_refs','quality_cache','quality_acceptance','quality_manifest','operator','public_source','context_reuse','accepted_operator_reuse','prior28_acceptance']:assert sha(C[k]['path'])==C[k]['sha256']
for f in json.loads((PREV/'delivery_manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']and Path(f['path']).stat().st_size==f['bytes']
for f in json.loads(Path(C['quality_manifest']['path']).read_text())['files']:assert sha(f['path'])==f['sha256']
ps=subprocess.run(['ps','-p','6953,7000','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip()
write('process_readback.json',{'status':'NO_TASK_PIDS_EXIST','command':['ps','-p','6953,7000','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'real_exits':[x['exit']for x in exe]})
receipt=read('run_receipt.json');receipt['source_receipt']=pin(P/'run_receipt.json');receipt['status_counts']={k:int(v)for k,v in receipt['status_counts'].items()};receipt['serialization_only_normalization']=True;write('run_receipt_normalized.json',receipt)
coverage=[]
for s in C['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];bb=[r for r in branches if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'branch_statuses':dict(Counter(r['state']for r in bb)),'nulls':[{'security_id':r['security_id'],'reasons':r['reason_codes']}for r in rr if r['raw_value']is None],'author_equivalence':False})
write('formula_coverage.json',coverage)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','nulls'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),json.dumps(r['nulls'])])
routes=json.loads((PREV/'coverage_routes_169_current.json').read_text());selected={s['source_id']for s in C['sources']};mapping=read('mapping_adaptation_plan.json');patch6={sid for item in mapping['contracts']for sid in item['IDs']};assert len(patch6)==6
for r in routes['rows']:
 if r['source_id']in selected:r['route']='V6_PROJECT11_IDS_33KEYS_DELIVERED_WAIT_CONTROLLER'
 elif r['source_id']in patch6:r['route']='EXACT_SIX_SOURCE_HELPER_OPERAND_ROLE_PATCH_PROPOSED'
 elif r['route']=='V5_1_PROJECT_28_IDS_84_KEYS_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR28_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
assert len(routes['rows'])==len({r['source_id']for r in routes['rows']})==169
write('coverage_routes_169_current.json',{'status':'FULL169_EXACT_ROUTES_RETAINED','rows':routes['rows'],'route_counts':dict(Counter(r['route']for r in routes['rows'])),'current11':'WAIT_CONTROLLER_FINAL_ACCEPTANCE','remaining_not_implemented_or_validated':105,'six_role_patch_IDs':sorted(patch6),'official533_state_modified':False})
pre=CONTROL/'JKP11组合33合并66分支中控预验_v1.json';assert json.loads(pre.read_text())['status']=='CONTROLLER_PRECHECK11_COMPOSITE_JKP33MERGED66BRANCHES_PASS_WAIT_FREEZE'
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER_FINAL_ACCEPTANCE','current_scope':'11code-version composites on fixed108cache, not fullsourcepreparer','precheck':pin(pre),'source_binding_differences':C['code_vs_metadata_differences'],'manual_checks':{'27':'sourceNULLcoalesce, exactfractions, count/lags, unusednativecolumns, helperHELD','5':'domain/native_nonreliance/invalidparse nevercoalesce0, unrelatedbadcash doesnotblanketrowdrop'},'metadata_plan_script_error':{'status':'CORRECTED_BEFORE_METADATA_EXECUTION','first_exit':1,'reason':'dictionary brace SyntaxError; sourcebodyread0; originalscriptbuild_mapping_plan_failed1.py retained','corrected_exit':0},'remaining':[{'id':'SIX_ROLE_OPERANDS','status':'PROPOSED_WAIT_ADOPTION','ids':sorted(patch6),'new_data_needed':False,'detail':'mapping_adaptation_plan.json'},{'id':'FULL_HELPER','status':'LOCAL_HELD_WHEN_DIRECT_PRIMARY_MISSING','detail':'fullat_x/ca_x/cl_x leaves enumerated; no implied0/aggregatealias'},{'id':'NIQ_IBQ','status':'EXACT_MAPPING_UNPROVEN; NI6cacheextensiononlyproposed','detail':'NI/NIX names do notproveIBQ; ARQ t,t-3,t-12,t-15 roles, annualni_qtrNULL; NI6notyetread'},{'id':'ORIGINAL_EQUIVALENCE_FX','status':'NOT_ACCEPTED','detail':'currentUSDsnapshot andexplicitnativeproject only; Compustatcohort/link/historyFX notproven'},{'id':'NI6_SCAN','status':'NOT_AUTHORIZED_NOT_EXECUTED','detail':'proposed_NI6_extension_plan.json; restrictedtoexisting108ordinals, nofull177factpass'}]})
inputpaths=[Path(C[k]['path'])for k in['input_cache','source_refs','quality_cache','quality_acceptance','quality_manifest','public_source','context_reuse','accepted_operator_reuse','prior28_acceptance']]+[PREV/'delivery_manifest.json',pre,STAGE if False else RUN/'阶段5顺序数据验收/D_财报持仓/field_demand.json',RUN/'阶段5顺序数据验收/D_财报持仓/source_footers.json']
write('input_manifest.json',{'status':'SMALL_INPUTS_BOUND','bindings':[pin(p)for p in inputpaths],'actual_role_registry':read('actual_guard_evidence.json')['identity'],'metadata_only_NI6_footer_plan':True,'large_source_files':'no rehash orbodyread; acceptedpins andcurrentfooterstats retained inproposal','not_full_runtime_transitive_closure':True})
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_LOCAL_PROJECT11_WAIT_CONTROLLER','version':C['version'],'source_IDs':11,'merged_keys':33,'branch_keys':66,'merged_counts':dict(Counter(r['value_status']for r in rows)),'branch_counts':dict(Counter(r['state']for r in branches)),'merged_dimensions':dict(Counter(e['merged_dimension']for e in evs)),'manual_checks':27,'additional_quality_guards':5,'independent_exactFraction_merged':33,'independent_exactFraction_branches':66,'independent_combined_clocks':33,'actual_execution':exe,'peak_RSS_bytes':receipt['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'ART_rows_consumed':0,'native_cells':len(read('field_purpose_evidence.json')['native_facts']),'prior54andquality19_frozen_bindings_unchanged':True,'NI6_proposal_body_reads':0,'environment':{'python':platform.python_version(),'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__},'no_labels_scores_returns_IC':True})
(P/'README.md').write_text('''# JKP组合余额算子 v6

11个精确JKP source ID的冻结代码版本项目分支已完成，当前本地检查通过，中控已完成真实数值预验，等待最终冻结验收。查看raw_values.json的33个合并键、branch_values.json的66个年季分支，逐式去向见formula_coverage.csv。25个有限项目值与8个缓存历史不足NULL全部保留，季度取26键、年度取7键。

独立oracle不导入producer、operator、context或财报核。它从同一已验小缓存独立选版本、报告月格、helper表达式、年季合并及combined时钟，Fraction逐值匹配33合并与66分支。27项人工核对及5项额外质量边界通过，涵盖两项投资都NULL时FNA源码各置0、NCOA的ivao与ALIQ的intangibles源码NULL置0、坏parse/domain/native非依赖绝不置0、CALIQ在inventory源NULL时回退cash+receivables，以及不相关坏cash不阻断已成立CALIQ主式或FNA。所有人工样例均非真实研究结果。

本批保留冻结源码的细节：COA=ca_x-che，不减ivst；FNA=coalesce(ivst,0)+coalesce(ivao,0)，不加che；NWC=ca_x-cl_x，不优先读nativeworkingcapital；aliq_at实际调用mode4，分母是12月前at_x且count>12、分母>0。实际source的字面元数据、源码行号及超额声明字段分别保留，项目版本不宣称作者论文或完整准备器等价。ARY与ARQ余额分支独立计算，不使用ART。

公共latest_input_available_at实际取两分支所用native与模型时钟的最大值，33键均独立核对。模型仍是报告月+4至+18的显式项目映射，实际公开时刻仍未知。精确报告月lag与完整月历count不按有效报告压缩，8个合并NULL是当前缓存36月依赖不足，不能称全源无历史。

生产PID6953、oracle PID7000均exit0，峰值RSS397541376bytes，Arrow线程2。实际命令见execution.json。新增fact及quality源读取0，仅读已验108/33缓存与4104质量槽位。原28式54文件及质量19文件SHA回读未变。当前核只复用已签收角色上下文与ratio/change纯核，不建另一套财报库。

6项依赖补正在mapping_adaptation_plan.json。NCA两项需要at_x-ca_x的实际字段角色，NCL两项需要lt-cl_x；OA两项需要保留coa_x+ncoa_x严格helper链，不能因代数约去ca_x而绕过NULL。它们的所需实际字段已在缓存，无需新源扫描。cached_balance_identity_diagnostics.json记录NCA/NCL/NWC各108条原始余额恒等式均相符，这只支持本样本数值关系，不替代全历史定义或角色补正。

完整at_x/ca_x/cl_x回退缺口逐叶列明。原始act与helperca_x依旧区分；prefdivis不是优先股余额，liabilitiesnc不是otherliabilities，taxliabilities未证明为TXDITC或currenttaxpayable。当前直接主分支可以计算，缺helper叶子只局部held。

NIQ/IBQ方案保留精确注册ID与源行：季度ni_qtr=ibq，年度ni_qtr=NULL；niq_at用3月滞后资产，年变化再shift12，需要t、t-3、t-12、t-15精确ARQ端点。netinc、netinccmn、netincdis的本地官方定义和差异已引用，不能凭NI/NIX名字判等价。新增6个NI会计对账字段仅作提案，不证明能重建IBQ。

proposed_NI6_extension_plan.json只读footer估算，未获执行授权、未读新数据。计划以既有108个ordinal限制到84文件97RG，不重扫177文件全量；fact696219行，压缩35365474bytes，配套新6字段质量投影2197613bytes。角色或明确native项目版本需先由中控采用，再决定是否值得执行。初次生成该元数据计划的脚本有括号语法错误，原脚本保留；修复后exit0，未影响已验真实计算。

完整169路线保存在coverage_routes_169_current.json。此前53条已有中控限定验收；本11条待最终验收；余105条保留6项角色补正、7项直接候选、90项单位期间适配及原季度/NIQ缺口。未改官方533状态，没有评分、收益标签、IC、分组或效果检验。READY.json绑定本次交付，未解决项见issues_and_changes.json。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in['delivery_manifest.json','READY.json']]
write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files,'file_count':len(files),'exclude':['delivery_manifest.json','READY.json'],'new_data_proposal_not_authorization':True})
write('READY.json',{'status':'READY_11_PROJECT_DEFINITIONS_33MERGED66BRANCH_WAIT_CONTROLLER','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'mapping_proposal':pin(P/'mapping_adaptation_plan.json'),'NI6plan':pin(P/'proposed_NI6_extension_plan.json'),'original_source_equivalence':False,'next':'WAIT_CONTROLLER_FINAL_ACCEPTANCE_AND_MAPPING_ADOPTION'})
print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json')}))
