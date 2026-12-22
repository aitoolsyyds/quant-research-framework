import json,csv,hashlib,subprocess,platform,sys
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from collections import Counter
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;OLD=P.parent/'D_共享财报公式组_v2';PATCH=P.parent/'D_共享财报公式组_v2_clockfix_v1'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
for name in ['runtime_bindings.json','runtime_bindings_v4_1.json']:
 for f in read(name)['files']:assert sha(f['path'])==f['sha256']
contract=read('batch_contract.json');rows=read('raw_values_v4_1.json');evs=read('calculation_evidence_v4_1.json');ex=read('execution_v4_1.json');checks=read('independent_checks.json')
assert all(x['exit']==0 for x in ex);assert len(rows)==21 and checks['checks']==21 and all(x['match']for x in checks['results'])
assert rows==read('raw_values.json'),'reporting fix must not change first computed values or metadata'
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==21
for r,e in zip(rows,evs):
 assert(r['source_id'],r['security_id'])==(e['source_id'],e['security_id'])
 assert r['latest_input_available_at']==e['effective_available_at']
 assert r['latest_input_available_at']is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at'])
 assert r['direction']is None and not any(k in r for k in ['label','score','ret_exc','oriented_value'])
for s in contract['sources']:assert sha(s['source_file']['path'])==s['source_file']['sha256']
for name in ['input_cache','source_refs','quality_cache','context','operators']:assert sha(contract[name]['path'])==contract[name]['sha256']
prior=json.loads((OLD/'delivery_manifest.json').read_text())
for f in prior['files']:assert sha(f['path'])==f['sha256'] and Path(f['path']).stat().st_size==f['bytes']
patch=json.loads((PATCH/'manifest.json').read_text())
for f in patch['files']:assert sha(f['path'])==f['sha256']
ps=subprocess.run(['ps','-p','2684,2853,2965,2968','-o','pid=,ppid=,stat=,command='],text=True,capture_output=True);assert ps.returncode==1 and not ps.stdout.strip()
write('process_readback.json',{'checked_at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'command':['ps','-p','2684,2853,2965,2968','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'status':'NO_LISTED_TASK_PID_EXISTS','successful_execution':'execution_v4_1.json','retained_failure':'execution.json PID2853 exit1 reporting key only'})
coverage=[]
for s in contract['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'nulls':[{'security_id':r['security_id'],'reasons':r['reason_codes']}for r in rr if r['raw_value']is None],'original_equivalence':False})
write('formula_coverage.json',coverage)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','nulls'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),json.dumps(r['nulls'])])
routes=read('remaining_routes_169.json');selected={s['source_id']for s in contract['sources']}
for r in routes['rows']:
 if r['source_id']in selected:r['route']='V4_PROJECT_21KEYS_DELIVERED_WAIT_CONTROLLER'
write('coverage_routes_169_current.json',{'status':'FULL169_EXACT_ID_ROUTES_RETAINED_NOT_ALL_IMPLEMENTED','rows':routes['rows'],'route_counts':dict(Counter(r['route']for r in routes['rows'])),'quality_extension':'WAIT_CONTROLLER_AUTHORIZATION; no quality body read','no_change_to_effective533':True})
write('input_manifest.json',{'status':'SMALL_BOUND_INPUTS_READBACK_MATCH','bindings':[pin(Path(contract[k]['path']))for k in ['input_cache','source_refs','quality_cache','context']]+[s['source_file']for s in contract['sources']]+[pin(OLD/'delivery_manifest.json'),pin(PATCH/'READY.json')],'actual_role_registry':read('actual_guard_evidence_v4_1.json')['identity'],'source_fact_body_reads':0,'quality_body_reads':0,'large_source_SHA':'retained from accepted cache source_refs, not rehashed','not_full_transitive_runtime_closure':True})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER_ACCEPTANCE','changes':[{'id':'PUBLIC_EFFECTIVE_CLOCK','status':'FIXED_IN_CURRENT_PRODUCER','evidence':'all21 latest_input_available_at==calculation effective_available_at','prior45':'separate frozen clockfix.1 overlay; original45 unchanged'},{'id':'RECEIPT_RESOURCE_KEY','status':'FIXED_AND_RECHECKED','observed':'PID2853 exit1 after raw21 written; maximum_RSS_bytes key absent, contract declared max_RSS_bytes','repair':'run_formulas_v4_1.py changes receipt lookup and output filenames only; all21 raw rows exactly unchanged','evidence':['execution.json','run_formulas.py.log','execution_v4_1.json'],'source_fact_or_quality_reread':0}],'remaining':[{'id':'QUALITY108','status':'WAIT_AUTHORIZATION','plan':'quality_extension_plan.json','sha256':sha(P/'quality_extension_plan.json'),'not_read':True},{'id':'AUTHOR_EQUIVALENCE','status':'HELD','scope':'Native issuer field project variants only; historicalcurrencyFX and originalCompustat preparer/cohort/link equivalence unaccepted; NIQ/IBQ and fullat_x unresolved elsewhere'},{'id':'GRGM_AMOUNT_THRESHOLD','status':'PROJECT_RULE_ONLY','scope':'1e-12 epsilon explicitly in native USD amount units; no proof original Compustat amount threshold equivalence. All actual finite denominators far above either plausible threshold, not proof fullunit equivalence'},{'id':'ZERO_RAW_BRANCH','status':'HELD_TWO_KEYS','scope':'GrSaleToGrReceivables108317 and pchgm_pchsale108317 rawdivision zero; source IEEE/export not bound, no genericfill0'},{'id':'OTHER_FINANCIALS','status':'NOT_IMPLEMENTED_OR_NOT_VALIDATED','scope':'Full169 route table retained; current7 not fullremaining financialfamily coverage'}]})
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_SCOPED_PROJECT_NUMERIC_WAIT_CONTROLLER','version':'D.financial_shared7.4','actual_commands':ex,'first_attempt_exit':1,'repair_repro_rows_exactly_unchanged':21,'manual_checks':26,'independent_real_keys':21,'finite':13,'source_explicit_NULL':6,'held_raw_division':2,'source_fact_reads':0,'quality_source_reads':0,'new_quality_plan_not_executed':True,'source_model_and_native_clock_combined_in_public_output':True,'prior47_frozen_files_unchanged':True,'prior45_clockoverlay_frozen_files_unchanged':True,'environment':{'python':platform.python_version(),'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__},'formula_receipt':read('formula_run_receipt_v4_1.json'),'no_effects_or_scores':True})
(P/'README.md').write_text('''# 财报共享算子扩展 v4

本批7个精确OSAP ID、固定3只native证券、202012评分月，共21键，状态为本地项目数值复核通过，等待中控验收。当前结果读raw_values_v4_1.json；逐项去向见formula_coverage.csv，逐键独立有理数及分支见independent_checks.json。READY.json绑定最终清单。

13个有限值、6个源码显式NULL、2个原始除法零分母held，全部21键数值与状态由独立程序重算匹配。26项人工检查覆盖7式正常值、12/24月均值、缺24月回退、显式零分母、负分母、源码NULL置0与坏质量禁止回退。该组8个数值字段都在此前已签收12ARY质量缓存中，没有新增fact或quality源读取。ARQ/ART未消费。

7式为GrSaleToGrInv、GrSaleToGrReceivables、GrSaleToGrOverhead、GrGMToGrSales、pchgm_pchsale、pchsaleinv、ChNCOA，均使用OSAP:2026.10前缀。完整源码行、文件SHA、角色及各自缺失分支在batch_contract.json。原公式不因统一算子而合并零分母政策。Receivables原代码只在NULL时回退，零分母分支继续held；Inv和Overhead明确以零分母为NULL；GrGM有epsilon阈值与非有限过滤；pchsaleinv明确处理两期inventory0和旧ratio0；ChNCOA仅对源码ivao NULL作0处理，质量异常不冒充NULL。

当前是显式native项目版本，不声明作者准备器全等。GrGM项目阈值明确为原字面1e-12在native USD金额单位下，原Compustat金额单位阈值等价未通过。其余历史币种、FX、NIQ/IBQ及完整at_x问题仍保留。原始实际公开时刻仍未知；公共latest_input_available_at现在写native与模型时钟的最大值，模型沿用、申报日、假设时刻及原行引用仍分开保存。

第一次PID2853在21键已写出后，因回执资源键名错误而exit1。失败文件和日志保留。run_formulas_v4_1.py只修回执键名、另用输出文件名，经小缓存重验PID2965 exit0，独立oracle PID2968 exit0。两个版本全部21行逐值及元数据完全一致。成功生产峰值RSS387956736bytes，Arrow线程2。没有因修复重复扫源。

一次性扩展质量计划quality_extension_plan.json仍WAIT_CONTROLLER_AUTHORIZATION。它覆盖108缓存行的33数值字段和5控制列，复用已验204槽位，补3900槽位；84文件、97RG、696219物理quality行，投影压缩4197856bytes，拟定实际读取64MiB上限。准备阶段只读取footer。后续即使批准，也应另建子目录保存质量执行结果，不能静默改本冻结清单。

全169精确财报ID的剩余路线保存在coverage_routes_169_current.json。旧15式、已有3个资产项目验证与本7式分别标记，其他144项仍保留原具体去向。没有更改官方533规格或其ready含义。

运行命令和退出见execution_v4_1.json，使用项目.venv-qlib/bin/python -B顺序执行生产与独立oracle。launch_v4_1.py对既有execution拒绝重放。源包和上一批47文件、45键时钟overlay都已回读确认未变。本交付不含评分、收益标签、IC或效果研究。未解决问题与变更见issues_and_changes.json。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in ['delivery_manifest.json','READY.json']]
write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':'D.financial_shared7.4','files':files,'file_count':len(files),'exclude':['delivery_manifest.json','READY.json'],'quality_plan_is_not_authorization':True})
write('READY.json',{'status':'READY_PROJECT_NUMERIC_7FORMULAS_21KEYS_WAIT_CONTROLLER','manifest':pin(P/'delivery_manifest.json'),'readback':pin(P/'delivery_readback.json'),'source_equivalence':False,'quality_extension':'WAIT_AUTHORIZATION','no_more_work_without_controller_scope':True})
print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json'),'quality_plan_sha256':sha(P/'quality_extension_plan.json')}))
