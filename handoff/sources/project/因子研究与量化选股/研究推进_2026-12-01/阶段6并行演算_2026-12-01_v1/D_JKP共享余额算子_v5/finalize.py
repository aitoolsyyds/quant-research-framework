"""Freeze scoped results and retained failures; read small inputs/output only."""
import csv,hashlib,json,platform,subprocess,sys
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
for name in['runtime_bindings.json','runtime_bindings_v5_1.json']:
 for f in read(name)['files']:assert sha(f['path'])==f['sha256']
C=read('batch_contract_v5_1.json');rows=read('raw_values_v5_1.json');branches=read('branch_values_v5_1.json');evs=read('calculation_evidence_v5_1.json');oracle=read('independent_checks_v5_1.json');ex=read('execution_v5_1.json');old=read('raw_values.json')
assert len(rows)==len(old)==84 and len(branches)==168 and len(oracle['merged_checks'])==84 and len(oracle['branch_checks'])==168
assert all(x['match']for x in oracle['merged_checks']+oracle['branch_checks'])and all(x['exit']==0 for x in ex)
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==84
changes=[]
for a,b,e in zip(old,rows,evs):
 assert(a['source_id'],a['security_id'])==(b['source_id'],b['security_id'])==(e['source_id'],e['security_id'])
 diff=[k for k in a if a[k]!=b[k]];assert set(diff)<={'kernel_version','parameter_hash','evidence_ref'}
 assert a['raw_value']==b['raw_value']and a['value_status']==b['value_status'];assert b['latest_input_available_at']==e['effective_available_at']
 assert b['latest_input_available_at']is None or datetime.fromisoformat(b['latest_input_available_at'])<=datetime.fromisoformat(b['signal_available_at'])
 assert b['direction']is None and not any(k in b for k in('score','label','ret_exc','oriented_value'))
 changes.append({'source_id':b['source_id'],'security_id':b['security_id'],'changed_fields':diff,'value_and_state_unchanged':True})
assert read('branch_values.json')==branches
write('revision_comparison.json',{'status':'PASS_84_VALUES_STATES_AND168_BRANCHES_UNCHANGED','merged':changes,'source_role_delta':'rawact roles no ca_x fallback; only artificialNULLfixtures triggered defect','old_candidate_held_from_acceptance':True,'source_lines':C['role_revision']['source_lines'],'old_runtime_bindings':pin(P/'runtime_bindings.json'),'new_runtime_bindings':pin(P/'runtime_bindings_v5_1.json')})
for k in['input_cache','source_refs','quality_cache','quality_acceptance','quality_manifest','operator','public_source']:assert sha(C[k]['path'])==C[k]['sha256']
quality=json.loads(Path(C['quality_manifest']['path']).read_text())
for f in quality['files']:assert sha(f['path'])==f['sha256']and Path(f['path']).stat().st_size==f['bytes']
old7=P.parent/'D_财报共享算子扩展_v4'
for f in json.loads((old7/'delivery_manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']
ps=subprocess.run(['ps','-p','4983,5042,5250,5310','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip()
write('process_readback.json',{'status':'NO_TASK_PIDS_EXIST','command':['ps','-p','4983,5042,5250,5310','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),'successful_execution':'execution_v5_1.json','retained_failed_oracle':'execution.json'})
# Avoid numpy integer serialization from retained producer receipt: explicit metadata-only normalized view.
receipt=read('run_receipt_v5_1.json');normalized=dict(receipt);normalized['status_counts']={k:int(v)for k,v in receipt['status_counts'].items()};normalized['source_receipt']=pin(P/'run_receipt_v5_1.json');normalized['serialization_only_normalization']=True;write('run_receipt_normalized.json',normalized)
coverage=[]
for s in C['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];bb=[r for r in branches if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'branch_statuses':dict(Counter(b['state']for b in bb)),'nulls':[{'security_id':r['security_id'],'reasons':r['reason_codes']}for r in rr if r['raw_value']is None],'author_equivalence':False})
write('formula_coverage.json',coverage)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','nulls'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),json.dumps(r['nulls'])])
previous=json.loads((old7/'coverage_routes_169_current.json').read_text());selected={s['source_id']for s in C['sources']};assert len(selected)==28
for r in previous['rows']:
 if r['source_id']in selected:r['route']='V5_1_PROJECT_28_IDS_84_KEYS_DELIVERED_WAIT_CONTROLLER'
 elif r['route']=='PRIOR15_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR15_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
 elif r['route']=='V4_PROJECT_21KEYS_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR7_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
assert len(previous['rows'])==len({r['source_id']for r in previous['rows']})==169
write('coverage_routes_169_current.json',{'status':'FULL169_ROUTES_PRESERVED','rows':previous['rows'],'route_counts':dict(Counter(r['route']for r in previous['rows'])),'current28':'WAIT_CONTROLLER','remaining_not_implemented_or_not_validated':116,'not_official533_state':True})
public=C['public_source']['path'];write('remaining_mapping_issues.json',{'status':'SPECIFIC_MAPPING_NOT_DATA_ABSENCE','issues':[{'source_ids':['JKP-EXT251:nca_gr1','JKP-EXT251:nca_gr3'],'source':public,'line':4863,'observed_code':'nca_x=at_x-ca_x','current_metadata':'native assetsnc alone','needed':'bind actualhelper operands assets andassetsc withdirect/fallback semantics before source-like implementation; directnativeassetsnc is separateprojectdefinition ifused','not_claimed':'missing physicaldata or originalequivalence'},{'source_ids':['JKP-EXT251:ncl_gr1','JKP-EXT251:ncl_gr3'],'source':public,'line':4817,'observed_code':'ncl_x=lt-cl_x','current_metadata':'native liabilitiesnc alone','needed':'explicit rolebinding/helper operands liabilities,liabilitiesc; do not silentlyreadextraunregistered inputs'},{'source_ids':['JKP153:niq_at_chg1'],'status':'INHERITED_EXACT_ID_MUST_USE169REGISTRY','source':public,'lines':[4551,5965,6758,6767],'observed_code':'ni_qtr=ibq; niq_at uses ni_qtr andat_x.shift3; change uses shift12','needed':'NI/NIX versusIBQ annual/quarter/TTM semantic mapping stillunproven, AT-only insufficient','catalog_id_note':'sourceID to resolve exactly from169 table; this note doesnot add registryID'}],'historical_currency_FX':'unaccepted; fixed snapshotUSD only','full_preparer_cohort':'unaccepted; no sourceequivalenceupgrade'})
# Record exact existing NIQ ID instead of letting a hand-written family name create a source.
issue=read('remaining_mapping_issues.json');niq=[r['source_id']for r in previous['rows']if r['route']=='CORE_AUTHOR_INPUT_BINDING_GAP'];assert len(niq)==1;issue['issues'][-1]['source_ids']=niq;issue['issues'][-1].pop('status');issue['issues'][-1].pop('catalog_id_note');write('remaining_mapping_issues.json',issue)
inputpaths=[Path(C[k]['path'])for k in['input_cache','source_refs','quality_cache','quality_acceptance','quality_manifest','public_source']]+[P.parent/'D_财报真实适配_v2/real_run_v1/native_cache.py',RUN/'阶段5顺序数据验收/D_财报持仓/reader_increment_v1/reader.py',RUN/'阶段5顺序数据验收/D_财报持仓/repair_v1/financial_interface.py',RUN/'阶段5顺序数据验收/D_财报持仓/field_demand.json',RUN/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py',RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py']
inputpaths+=[CONTROL/n for n in['财报15公式45项目案例中控验收_v1.json','财报7公式21项目案例中控验收_v1.json']]
write('input_manifest.json',{'status':'SMALL_INPUTS_BOUND_AFTER_EXECUTION','bindings':[pin(p)for p in inputpaths],'actual_registry':read('actual_guard_evidence_v5_1.json')['identity'],'large_source_fact_or_quality_reads':0,'source_refs':'accepted stat/hash pointers retained; no GB rehash','not_full_transitive_runtime_closure':True})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER','changes':[{'id':'RAW_ACT_HELPER_ROLE','status':'LOCAL_FIXED_RECHECK_WAIT_CONTROLLER','source':C['public_source'],'lines':[6659,6660,6368,4803],'old_failure':'raw_act_role_v5_failed.log exit1','new_regression':'raw_act_role_v5_1.log 3PASS','scope':'rawactNULL->NULL, ca_xNULL->unboundfallbackHELD, no sourceRGreads','actual_impact':'no84value/state or168branch difference in fixedsample'},{'id':'ORACLE_REPORT_DATE_TYPE','status':'FIXED_RECHECKED','old':'independentoracle PID5042 exit1 atreportperiod date-object vsJSON string comparison','new':'explicitISOdate serialization before comparing; PID5310 exit0, exactFraction matching','original_log_retained':True},{'id':'RECEIPT_NUMPY_COUNTS','status':'NORMALIZED_METADATA_VIEW_ONLY','old':'producer statuscounts serializednumpyintegers asstrings','new':'run_receipt_normalized.json explicitints; originalreceipt unchanged'}],'remaining':[{'id':'AUTHOR_PREPARER_EQUIVALENCE','status':'HELD','reason':'Compustatcohort/link/currency/historyFX andfullhelper fallbacks notproven'},{'id':'CACHE_36M','status':'LIMITED_CACHE_NOT_GLOBAL_SOURCE_ABSENCE','merged_NULLs':18,'branch_NULLs':36,'reason':'complete cachedcalendarcount doesnot exceed36; do not change securities seekvalid result'},{'id':'SOURCE_ZERO_LAG','status':'DEFINED_NULL_NOT_DATAFAILURE','merged_NULLs':2,'branch_NULLs':4,'reason':'inventorygrowth lag must bepositive; actualzero lag retained'},{'id':'ORIGINAL_169_REMAINDER','status':'116_NOT_IMPLEMENTED_OR_NOT_VALIDATED','route_table':'coverage_routes_169_current.json','specific_mapping':'remaining_mapping_issues.json'}]})
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_LOCAL_NATIVE_PROJECT_28_IDS_WAIT_CONTROLLER','version':C['version'],'source_IDs':28,'merged_keys':84,'branch_keys':168,'merged_counts':dict(Counter(r['value_status']for r in rows)),'branch_counts':dict(Counter(r['state']for r in branches)),'selected_dimensions':dict(Counter(e['merged_dimension']for e in evs)),'independent_exactFraction_merged':84,'independent_exactFraction_branches':168,'combined_clocks_independent':84,'manual_checks':45,'rawact_role_regression':3,'first_producer_exit':0,'first_oracle_exit':1,'successful_execution':ex,'peak_RSS_bytes':receipt['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'consumed_ARY_ARQ_rows':60,'consumed_ART_rows':0,'numeric_native_cells':len(read('field_purpose_evidence_v5_1.json')['native_facts']),'no_scores_labels_effects':True,'environment':{'python':platform.python_version(),'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__}})
(P/'README.md').write_text('''# JKP共享余额算子 v5.1

28个精确JKP source ID的显式native项目版本已完成，本地逐值及状态核验通过，等待中控独立验收。读取raw_values_v5_1.json，包含固定3只证券、202012月的84个合并键；branch_values_v5_1.json保留168个年度与季度分支。当前64个有效项目值、2个源码NULL、18个缓存历史不足NULL，全部保留。

独立oracle没有导入生产operator、context或财报核，从已验108行缓存独立选取最新可用版本、建立精确报告月格、计算Fraction并用80位Decimal核对展示值。84个合并有理数、168个分支及84个combined时钟全部匹配。显示采用60位Decimal，相对容差1e-58，同时要求有理数精确相等。66个合并键取季度、18个取年度。2个源码NULL来自库存增长的非正滞后值；18个NULL来自当前缓存36月历史不足，不能称整个源无数据。

8个比率、7个12或36月增长、13个当前资产缩放变化共用算子，但按各source保留分母条件。safe_div mode1允许负分母且拒绝0，mode3要求正分母；growth要求lag>0及完整月历count>h；change以当前at_x>0缩放。count是报告月格位置，缺月仍计数，不按有效财报行压缩。使用ARY与ARQ余额，不使用ART或推造TTM。

每个报告月先在各维度独立计算，再按报告月+4至+18的作者模型窗口选择当前报告，按单个特征合并年度与季度。年度NULL可取季度；年度有效时只取更晚且有效的季度，相同报告日期保留年度0。没有为了获得好值而回退同维度旧报告或旧版本。模型月末映射下一XNAS会话收盘，与原生AR假设时刻取最大值，并实际写入公共latest_input_available_at。实际公开时刻仍未知。

源角色修补已分开raw act与helper ca_x。inv_act及rec_act的分母是原始act，native列虽同为assetsc，但原始NULL保持NULL，不合成ca_x。ca_cl使用ca_x，缺失则明确HELD_UNBOUND_HELPER_FALLBACK。3个人工角色回归及原45个人工检查通过。at_x与cl_x也仅实现直接字段分支；缺完整回退叶子返回held，负资产不能误用直接at_x。源码che负值按原准备器设NULL，原始0保留。其他质量异常与非依赖不冒充源NULL。

首版代码、84键、168分支、输入绑定、执行和失败日志全部保留。首版生产PID4983 exit0，oracle PID5042因报告日期对象与JSON字符串比较exit1。v5.1修正角色边界和oracle日期比较，生产PID5250与oracle PID5310均exit0，峰值RSS396083200bytes，Arrow线程2。实际84个值与状态及168分支与首版完全一致；只改变kernel、参数和证据版本绑定，见revision_comparison.json。原run_receipt中的NumPy计数字符串另由run_receipt_normalized.json提供显式整数视图，不覆盖原回执。

本批读取现有小缓存，fact及quality源读取均0。已签收108×38质量缓存覆盖4104槽位，仍保留216个EMPTY_STRING，不将其填VALID。逐字段enum、domain、native状态、实体范围、币种快照和原始ordinal在field_purpose_evidence_v5_1.json。统一Stage5真实注册角色已逐项调用guard，不能把该metadata guard视作完整作者配方证明。

合同及源码绑定见batch_contract_v5_1.json与public_source_excerpts.json。所有原作者全预处理等价、历史币种FX、Compustatcohort/link及完整helper仍未通过，当前只固定same-native-entity、USD快照项目范围。nca/ncl原式由helper相减而当前元数据仅绑定非流动字段，以及NIQ/IBQ绑定问题，分别保存在remaining_mapping_issues.json。没有静默扩大角色或新增字段扫描。

coverage_routes_169_current.json保留169条精确ID去向。此前3条资产项目、15式和7式已经中控限定验收；当前28式待验，余116条仍按具体类别保留，未改官方533状态。运行入口launch_v5_1.py对既有execution拒绝重放。旧7式40文件及质量19文件已回读未变。没有评分、标签、收益、IC或效果研究。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in['delivery_manifest.json','READY.json']]
write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files,'file_count':len(files),'exclude':['delivery_manifest.json','READY.json'],'original_preparation_equivalence':False})
write('READY.json',{'status':'READY_28_PROJECT_FORMULAS_84_MERGED168_BRANCH_WAIT_CONTROLLER','version':C['version'],'manifest':pin(P/'delivery_manifest.json'),'readback':pin(P/'delivery_readback.json'),'contract':pin(P/'batch_contract_v5_1.json'),'retained_failure':True,'next':'WAIT_CONTROLLER; no further source scans or effects'})
print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json')}))
