import csv,hashlib,json,subprocess,sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;RUN=P.parents[1];BOARD=RUN.parent;CONTROL=BOARD/'中控/新中控接手_2026-12-01';sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
for b in read('runtime_bindings.json')['files']:assert sha(b['path'])==b['sha256']
C=read('batch_contract_v9_2.json');rows=read('raw_values.json');evs=read('calculation_evidence.json');checks=read('independent_checks.json');exe=read('execution.json');assert all(x['exit']==0 for x in exe)and len(rows)==len(evs)==checks['checks']==24 and all(x['match']for x in checks['results'])
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==24
for r,e in zip(rows,evs):
 assert(r['source_id'],r['security_id'])==(e['source_id'],e['security_id']);assert r['latest_input_available_at']==e['effective_available_at'];assert r['latest_input_available_at']is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']);assert r['direction']is None and not any(k in r for k in('score','label','ret_exc','oriented_value'))
for key in['input_cache','source_refs','quality_cache','quality_acceptance','operator','panel','quarterly_preparer','annual_preparer']:assert sha(C[key]['path'])==C[key]['sha256']
for s in C['sources']:assert sha(s['source_file']['path'])==s['source_file']['sha256']
for b in C['helper_files']:assert sha(b['path'])==b['sha256']
previous=P.parent/'D_OSAP流动折旧算子_v8'
for b in json.loads((previous/'delivery_manifest.json').read_text())['files']:assert sha(b['path'])==b['sha256']and Path(b['path']).stat().st_size==b['bytes']
ps=subprocess.run(['ps','-p','17667,17689','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip();write('process_readback.json',{'status':'NO_TASK_PIDS_EXIST','command':['ps','-p','17667,17689','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()})
coverage=[];nullorigins=[]
for s in C['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'nulls':[{'security_id':r['security_id'],'reasons':r['reason_codes']}for r in rr if r['raw_value']is None],'original_author_rdq_clock_equivalent':False,'original_signal_master_cohort_equivalent':False})
 for r in rr:
  if r['raw_value']is None:
   gap=any('CALENDAR_MODEL_GAP' in reason for reason in r['reason_codes']);origin='DECLARED_PROJECT_PROXY_MONTH_GRID_GAP'if gap else'RAW_NONFINITE_HELD'if r['value_status'].startswith('HELD')else'SOURCE_EXPRESSION_ZERO_RULE'
   nullorigins.append({'source_id':r['source_id'],'security_id':r['security_id'],'origin':origin,'reasons':r['reason_codes'],'not_global_source_data_absence':True})
write('formula_coverage.json',coverage);write('null_origin_diagnostics.json',{'status':'NULL_CAUSES_SEPARATED','counts':dict(Counter(r['origin']for r in nullorigins)),'rows':nullorigins,'proxy_gap_note':'Six lag3modelNULLcases ariseafterfilingproxy movesquarter availability; correspondingquarter mayexistincache. Notproof missingfinancialfieldororiginalrdqhistory.'})
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','nulls','rdq_equivalence'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),json.dumps(r['nulls']),False])
routes=json.loads((previous/'coverage_routes_169_current.json').read_text());selected={s['source_id']for s in C['sources']}
for r in routes['rows']:
 if r['source_id']in selected:r['route']='V9_PROJECT_QUARTER8_24KEYS_DELIVERED_WAIT_CONTROLLER_MODEL_ADOPTION'
 elif r['route']=='V8_OSAP5_15_PROJECT_KEYS_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR_OSAP5_PROJECT_CONTROLLER_ACCEPTED'
assert len(routes['rows'])==len({r['source_id']for r in routes['rows']})==169
write('coverage_routes_169_current.json',{'status':'FULL169_EXACT_ROUTES_RETAINED','rows':routes['rows'],'route_counts':dict(Counter(r['route']for r in routes['rows'])),'current8':'WAIT_CONTROLLER_PROJECT_MODEL_ADOPTION_AND_ACCEPTANCE','remaining_not_implemented_or_validated':86,'official533_state_modified':False})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER_PROJECT_MODEL_ADOPTION','before_real_run_revisions':[{'version':'v9.1','reason':'publicPandasexportfixture bindsNaNdrop/Infpreserve/0preserve; raw0/0 branches for3helperusers correctedbeforeanyrealrun','old_code_preserved':['operators.py','batch_contract.json']},{'version':'v9.2','reason':'ChTax currentannualinner-rowpresence hasavailability dependency evenwithoutcurrentannualvalue; appendmetadata-onlyrow clock','old_code_preserved':['operators_v9_1.py','quarter_panel.py','batch_contract_v9_1.json']}],'remaining':[{'id':'ORIGINAL_RDQ','status':'HELD_ORIGINAL_CLOCK_EQUIVALENCE','known':'author max(reportmonth+3,rdqmonth), excludeknownrdqdelay>6, carry3','project':'max(reportmonth+3,nativefilingmonth), proxyexclude>6, carry3 andmaxnativeassumedclock. Explicitnewprojectdefinition; not silentlysubstitutedoriginalclock','model_created_lag3_NULLs':6},{'id':'RAW_NONFINITE','status':'ONE_LOCAL_HELD','source_id':'OSAP:2026.10:rd_sale_q','security_id':'SHARADAR:108317','reason':'nonzeroR&D/zero revenue; actualexporter preservesInf, numericinterface doesnotemitInf'},{'id':'SIGNALMASTER_PRICE_ME','status':'NOT_COHORT_EQUIVALENT','reason':'sourceqfiles selectmve_permco/prc butdo notusein8arithmeticexpressions; fixednative3mathscope only, noassumedcompanyME orpriceversion'},{'id':'FULL_PREPARER','status':'NOT_ACCEPTED','reason':'ARQsinglequarterfields mappedexplicitly; CompustatUSDcohort, class/companygroup, historicalcurrencyFX andsourcecomposition remainunproven'},{'id':'OTHER_FINANCIALS','status':'86_NOT_IMPLEMENTED_OR_VALIDATED','exact_routes':'coverage_routes_169_current.json'},{'id':'NIQ','status':'ORIGINAL_MAPPING_UNPROVEN','reason':'NI6diagnostic only, noIBQequivalence orNIQformulause'}]})
inputs=[Path(C[k]['path'])for k in['input_cache','source_refs','quality_cache','quality_acceptance','quarterly_preparer','annual_preparer']]+[Path(s['source_file']['path'])for s in C['sources']]+[Path(h['path'])for h in C['helper_files']]+[P.parent/'D_财报真实适配_v2/real_run_v1/native_cache.py',RUN/'阶段5顺序数据验收/D_财报持仓/reader_increment_v1/reader.py',RUN/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py',RUN/'阶段5顺序数据验收/D_财报持仓/field_demand.json',CONTROL/'OSAP五项15财务项目值中控验收_v1.json']
write('input_manifest.json',{'status':'SMALL_INPUTS_BOUND','bindings':[pin(f)for f in dict.fromkeys(inputs)],'stage5_registry':read('actual_guard_evidence.json')['identity'],'large_source_body_or_hash_reads':0,'not_full_transitive_runtime_closure':True})
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_LOCAL_PROJECT8_NUMERICS_WAIT_CONTROLLER_MODEL_ADOPTION','version':C['version'],'source_IDs':8,'keys':24,'finite':15,'source_expression_NULL':8,'nonfinite_held':1,'independent_values_states_clocks':24,'manual_checks':25,'public_exporter_fixture_executed':True,'original_Polars_full_formula_run':False,'original_rdq_clock_equivalence':False,'source_fact_reads':0,'source_quality_reads':0,'ART_rows_consumed':0,'native_field_checks':348,'actual_execution':exe,'peak_RSS_bytes':read('run_receipt.json')['peak_RSS_bytes'],'prior31_frozen_files_unchanged':True,'environment':{'python':pandas.__version__ and sys.version.split()[0],'pandas':pandas.__version__,'numpy':numpy.__version__,'pyarrow':pyarrow.__version__},'no_effects_or_scores':True})
(P/'README.md').write_text('''# OSAP季度与年季混合8式项目案例 v9.2

8个精确source ID的24个项目计算键已完成，本地值、状态及combined时钟独立核对通过，等待中控对项目时钟定义及案例独立验收。当前15个有限值、8个表达式NULL、1个非有限分支held，每个ID至少有一个真实有限样例。入口raw_values.json，逐ID结果formula_coverage.csv；本轮不自行增加正式覆盖。

7个季度式为GPlag_q、OPLeverage_q、OperProfRDLagAT_q、CapTurnover_q、sgr_q、rd_sale_q、AssetGrowth_q；ChTax为季度税额变化除以年度12月滞后资产。前三个使用季度流量与当前或3月滞后资产；CapTurnover_q明确是CURRENT saleq/lag3 atq，不是将年度版的12/24月机械改名。sgr_q及AssetGrowth_q各用12月端点。rd_sale_q先对季度源行的R&D和销售FFILL，再取12月比率并将0置NULL。仅源码GPlag_q额外FFILL revenue/cor/assets；坏质量和非依赖不会被当NULL沿用或0填充。

季度原准备器使用max(reportmonth+3,rdqmonth)、剔除已知rdq延迟>6月、沿用3个月，最新报告覆盖重叠月。本缓存没有rdq，不能声称原时钟等价。本轮显式项目版本使用native申报日期月份代理rdq月份，max(reportmonth+3,filingmonth)，代理延迟>6月局部排除，沿用3月，再用native批准的下一会话收盘约束。项目定义与原作者用途分开保存，需中控采用，不是原规则已被批准替换。

6个lag3 NULL由这个代理月格空窗引起：对应季度可以在缓存内，但申报月代理后移，使目标3月前无活跃季度。这不是缺金融字段，更不是证明原作者rdq月格缺失。另2个NULL是sgr_q的零滞后销售和rd_sale_q的零信号规则。1个held为108317的R&D非零而销售0，实际导出helper保留Inf，数值接口不输出非有限值。细分见null_origin_diagnostics.json。

ChTax除了使用季度taxexp当前与12月前、年度assets的12月前值，还依赖当前年度inner-join行存在。该行的发布时间作为metadata-only依赖进入combined clock，即使CURRENT年度asset值没有参与算式。24键的native与模型最大时钟均被独立重建，实际公开时刻仍未知。sourceSignalMaster的price和companyME在这些算式中没有数值作用，本项目只替换为固定3个native数学案例范围，不声称完整SignalMaster cohort、公司桥或ME/价格版本等价。

25个人工案例覆盖8式独立Fraction答案、3月与12月端点、原始缺失SGA/R&D0与禁止随意SGA0、FFILL/坏质量、零分母及年季inner行条件、晚申报代理和非日历财季月份。另实际调用冻结公开Pandas save_placebo函数，纯人工NaN/Inf/0矩阵验证NaN被丢弃、Inf与0保留，输出仅在fixtures内。没有执行完整原生Polars因子脚本。v9原候选、v9.1导出修订和v9.2行成员时钟修订均在真实计算前固定，旧候选字节保留；实际执行使用v9.2。

生产PID17667与oracle PID17689均exit0，峰值RSS401047552bytes，Arrow线程2。使用既有108/33缓存中的60条ARY/ARQ行，348个选定native字段事实与质量/单位/非依赖/来源逐项保留，ART消费0。新增fact和quality源读取均0。独立oracle不导入producer、operator、panel或财报核，从原缓存独立建代理季度月格与年度月格，并以Fraction、Decimal80核对全部24值/状态/时钟。命令在execution.json，进程已实时核实不存在。

当前为native报告字段、USD快照限定、未逐行认证历史币种的项目版本，无FX或额外scale；原作者输入组成、Compustatcohort及准备器、rdq、公/类股键都未证等价。不使用NI6等同IBQ，不运行NIQ公式。原OSAP5的31冻结文件已回读未变。完整169去向见coverage_routes_169_current.json，当前8项待中控，另86项保留精确未完成状态。没有评分、收益标签、IC或效果计算。
''')
files=[pin(f)for f in sorted(P.rglob('*'))if f.is_file()and f.name not in['delivery_manifest.json','READY.json']];write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER_PROJECT_MODEL_ADOPTION','version':C['version'],'files':files,'file_count':len(files),'exclude':['delivery_manifest.json','READY.json'],'original_clock_equivalence':False});write('READY.json',{'status':'READY_PROJECT8_24KEYS_WAIT_CONTROLLER_MODEL_ADOPTION','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract_v9_2.json'),'readback':pin(P/'delivery_readback.json'),'original_author_equivalence':False,'next':'CONTROLLER_REVIEW_PROJECT_CLOCK_AND_SCOPED_NUMERIC_ACCEPTANCE'});print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json')}))
