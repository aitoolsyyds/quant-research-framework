import json,hashlib,csv,subprocess,sys
from collections import Counter
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;BASE=P.parent;RUN=P.parents[2];BOARD=RUN.parent;CONTROL=BOARD/'中控/新中控接手_2026-12-01';sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
for f in read('runtime_bindings.json')['files']:assert sha(f['path'])==f['sha256']
C=read('batch_contract.json');rows=read('raw_values.json');branches=read('branch_values.json');evs=read('calculation_evidence.json');oracle=read('independent_checks.json');exe=read('execution.json');assert all(x['exit']==0 for x in exe)and len(rows)==len(evs)==len(oracle['merged_checks'])==18 and len(branches)==len(oracle['branch_checks'])==36 and all(x['match']for x in oracle['merged_checks']+oracle['branch_checks'])
assert len({(x['source_id'],x['security_id'],x['period_id'])for x in rows})==18
for r,e in zip(rows,evs):
 assert(r['source_id'],r['security_id'])==(e['source_id'],e['security_id']);assert r['latest_input_available_at']==e['effective_available_at'];assert r['latest_input_available_at']is None or datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']);assert r['direction']is None and not any(k in r for k in('score','label','ret_exc','oriented_value'))
for k in['dependency_authorization','proposal','input_cache','source_refs','quality_cache','public_source']:assert sha(C[k]['path'])==C[k]['sha256']
for f in json.loads((BASE/'delivery_manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']and Path(f['path']).stat().st_size==f['bytes']
ni=BASE/'NI6_diagnostic_v1'
for f in json.loads((ni/'manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']
ps=subprocess.run(['ps','-p','9970,9986','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip();write('process_readback.json',{'status':'NO_TASK_PIDS_EXIST','command':['ps','-p','9970,9986','-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()})
coverage=[]
for s in C['sources']:
 rr=[r for r in rows if r['source_id']==s['source_id']];bb=[r for r in branches if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(Counter(r['value_status']for r in rr)),'branch_statuses':dict(Counter(r['state']for r in bb)),'nulls':[{'security_id':r['security_id'],'reasons':r['reason_codes']}for r in rr if r['raw_value']is None],'author_equivalence':False})
write('formula_coverage.json',coverage)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite','statuses','nulls'])
 for r in coverage:w.writerow([r['source_id'],r['keys'],r['finite'],json.dumps(r['statuses']),json.dumps(r['nulls'])])
routes=json.loads((BASE/'coverage_routes_169_current.json').read_text());selected={s['source_id']for s in C['sources']}
for r in routes['rows']:
 if r['source_id']in selected:r['route']='V7_SIGNED_HELPER6_IDS_18KEYS_DELIVERED_WAIT_CONTROLLER'
 elif r['route']=='V6_PROJECT11_IDS_33KEYS_DELIVERED_WAIT_CONTROLLER':r['route']='PRIOR11_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
write('coverage_routes_169_current.json',{'status':'FULL169_ROUTES_RETAINED','rows':routes['rows'],'route_counts':dict(Counter(r['route']for r in routes['rows'])),'current6':'WAIT_CONTROLLER','remaining_not_implemented_or_validated':99,'registry533_modified':False})
r=read('run_receipt.json');normalized=dict(r);normalized['status_counts']={k:int(v)for k,v in r['status_counts'].items()};normalized['original_receipt']=pin(P/'run_receipt.json');write('run_receipt_normalized.json',normalized)
checks=read('manual_checks.json');assert checks['checks']==22 and checks['guard_checks']==8
write('delivery_readback.json',{'status':'PASS_LOCAL_SIGNED6_PROJECT_CASES_WAIT_CONTROLLER','source_ids':6,'merged_keys':18,'branch_keys':36,'merged_counts':dict(Counter(r['value_status']for r in rows)),'branch_counts':dict(Counter(r['state']for r in branches)),'independent_merged_checks':18,'independent_branch_checks':36,'independent_combined_clocks':18,'manual_checks':22,'negative_permission_scope_guards':8,'effective_role_entries':len(read('actual_guard_evidence.json')['decisions']),'pre_read_guard':read('actual_guard_evidence.json')['status'],'actual_execution':exe,'peak_RSS_bytes':r['peak_RSS_bytes'],'Arrow_threads':2,'source_fact_reads':0,'source_quality_reads':0,'ART_rows_consumed':0,'parent39_and_NI17_frozen_files_unchanged':True,'errata':'4880->4883 referenceonly, originalproposalhashunchanged','actual_currency':'native reportingcurrency notrowcertified; USDsnapshotonly, noFX','no_effects_or_scores':True})
write('input_manifest.json',{'status':'BOUND_INPUTS','bindings':[pin(Path(C[k]['path']))for k in['dependency_authorization','proposal','input_cache','source_refs','quality_cache','public_source','context_reuse','accepted_operator_reuse']]+[pin(BASE/'operators.py'),pin(BASE/'delivery_manifest.json'),pin(CONTROL/'JKP11组合33合并66分支中控验收_v1.json'),pin(CONTROL/'NI六候选108记录诊断输入中控验收_v1.json')],'stage5_effective_registry':read('actual_guard_evidence.json')['identity'],'role_scope':'sixIDs only, notregistryreplacement','large_sources':'notread orrehashed','not_full_transitive_runtime_closure':True})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER_ACCEPTANCE','resolved_in_scope':[{'id':'SIX_HELPER_OPERAND_BINDINGS','status':'AUTHORIZED_IMPLEMENTED_LOCALLY_CHECKED','authorization':C['dependency_authorization'],'guard':'original8rolequalifications preserved plusstrict6 perID operanddelta, nootherIDs enabled'},{'id':'OA_REFERENCE_LINE','status':'ERRATA_4883_APPROVED','evidence':'errata.json','originalproposalbytesunchanged':True}],'remaining':[{'id':'FULL_HELPERS','status':'UNBOUND_FALLBACK_HELD_WHEN_NEEDED','scope':'at_x/ca_x/cl_x directonly, no unspecifiedleaves0'},{'id':'AUTHOR_EQ_FX','status':'NOT_ACCEPTED','scope':'historicalcurrency/FX/cohort/link/fullpreparation unproven'},{'id':'CACHE36','status':'LIMITED_INPUT_WINDOW','merged_NULLs':6,'scope':'cached36monthdependencynotfullsourceabsence'},{'id':'NIQ','status':'NI6_DIAGNOSTIC_ONLY','scope':'rootacceptedcache notIBQmapping orNIQformulaadoption'},{'id':'D169_REMAINDER','status':'99_NOT_IMPLEMENTED_OR_VALIDATED','route_table':'coverage_routes_169_current.json'}]})
(P/'README.md').write_text('''# 六项JKP helper依赖受控适配 v7

6个精确JKP-EXT251 ID已按中控授权落实，状态为本地检查通过、等待独立验收。结果入口raw_values.json保留18个合并键，branch_values.json保留36个年季分支。12个有限项目值、6个当前缓存36月依赖不足NULL，均由独立Fraction/Decimal80 oracle核对匹配，18个combined时钟也一致。

NCA使用at_x-ca_x，NCL使用lt-cl_x，OA严格先算coa与ncoa再相加。nativeassetsnc与liabilitiesnc只作先前原始余额诊断，本轮计算不读作helper替代；OA不约掉ca_x，不扣ivst。仅源码明确的ivao源NULL置0，坏质量/非依赖及缺helper回退不能置0或用旧好值。

signed_role_delta.py在缓存body读取前检查授权SHA、原proposal及公共源码SHA、6ID白名单、当前Stage5 registry identity、目的、固定nativeIDs、202012/决策时钟、AR维度及单位合同。8个原注册角色资格仍由真实Stage5Reader核对，再将6个授权角色替换为准确operands，OA的两个AT角色保持原样。guard拒绝其他sourceID、旧聚合字段替代、新目的、旧月份格式、提前时钟、虚假已认证FX单位及ART。没有修改A、全局registry或原specs。

22项人工检查包含8个权限/身份/时间/单位负例，另14项数学与缺失边界。OA在ca_x缺失时held，即使化简式能给出数字也不能绕过；NCA/NCL不受诊断native聚合字段扰动影响；ivao源NULL0与domain错误分开。所有人工输入均明确标记为人工，不是新增研究证券。

生产PID9970、oracle PID9986均exit0，峰值RSS315867136bytes，Arrow线程2。sourcefact与quality读取0，ART消费0。实际命令见execution.json，实时ps核实上述PID已不存在。公共latest_input_available_at采用native与模型最大时刻；native报告币种仍是未逐行认证的原报告单位，仅有USD元数据快照限定，无额外FX或scale转换。

errata.json按签收收据将原proposal的OA源码引用4880更正为4883，只修引用不改公式。原proposal与父39文件、NI6诊断17文件全部回读未变。NI6已经中控诊断输入验收，仍未批准IBQ映射或NIQ公式，不能外发原值给其他厂商。

全169条路线见coverage_routes_169_current.json。此前64条已有中控限定案例验收，本6条待验，余99条继续保留具体类别。当前局部project版本不声明完整helper、原作者cohort/link或历史FX等价，不计算评分、标签、收益、IC或效果。READY.json绑定本次交付。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in['manifest.json','READY.json']];write('manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files,'file_count':len(files),'no_global_registry_change':True});write('READY.json',{'status':'READY_SIGNED_SIX_18MERGED36BRANCH_WAIT_CONTROLLER','manifest':pin(P/'manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'original_author_equivalence':False,'next':'CONTROLLER_INDEPENDENT_ACCEPTANCE'});print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'manifest.json'),'READY_sha256':sha(P/'READY.json')}))
