import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;BASE=P.parent;BOARD=BASE.parents[1]
if(P/'READY.json').exists():raise FileExistsError('frozen')
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
for f in read('runtime_bindings.json')['files']:assert pin(f['path'])==f
C=read('batch_contract.json');R=read('raw_values.json');B=read('branch_values.json');E=read('calculation_evidence.json');X=read('execution.json');O=read('independent_checks.json');M=read('manual_checks.json');receipt=read('run_receipt.json');Q=read('field_purpose_evidence.json');assert all(x['exit']==0 for x in X);assert len(R)==48 and len(B)==96 and len(O['merged_checks'])==48 and len(O['branch_checks'])==96;assert M['status']=='PASS';assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E))
proc=[]
for x in X:
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'no_owned_active_processes':True,'checks':proc})
cover=[]
for s in C['sources']:
 rr=[r for r in R if r['source_id']==s['source_id']];cover.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'expression':s['expression'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'status_counts':dict(collections.Counter(r['value_status']for r in rr)),'controller_acceptance':'PENDING','author_equivalence':False})
assert len(cover)==16 and all(c['finite']>=1 for c in cover);write('formula_coverage.json',cover);write('null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'state':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None])
r=json.loads((BASE/'D_JKP效率周转算子_v11_NULL复核_v1/coverage_routes_169_current.json').read_text());accepted=json.loads((BOARD/'中控/新中控接手_2026-12-01/JKP效率周转8项真实计算中控验收_v1.json').read_text());ids=set(accepted['accepted_source_ids']);new={s['source_id']for s in C['sources']}
for row in r['rows']:
 if row['source_id']in ids:row['route']='V11_8_SCOPED_PROJECT_CONTROLLER_ACCEPTED'
 if row['source_id']in new:row['route']='V12_16_GROWTH_PROJECT_REAL_CASES_WAIT_CONTROLLER'
 if row['source_id']=='JKP-EXT251:cash_conversion':row['route']='PENDING_REAL_FINITE_CCC_V13_TARGETED_ATTEMPT_SEPARATE'
r['counts']={'original_D_partition':169,'controller_scoped_cases_accepted':104,'remaining_including_current':65,'V12_current_candidates':16,'other_remaining_including_tax_pi_CCC':49};r['note']='Noformalcoverage selfincrement; all16 haveatleastoneboundedrealfinitecasebutrootacceptancepending. CurrentNULLsreflectspecificcacheorformula,notallsourcedataabsence.';write('coverage_routes_169_current.json',r)
write('delivery_readback.json',{'status':'PASS_LOCAL16_GROWTH_WAIT_CONTROLLER','source_IDs':16,'merged_keys':48,'branch_keys':96,'finite':29,'source_NULL':3,'missing_cache_dependency':16,'IDs_with_real_finite':16,'manual_checks':len(M['checks']),'quality_pairs':len(Q['quality_pairs']),'native_fact_pointers':len(Q['native_facts']),'merged_dimensions':dict(collections.Counter(e['merged_dimension']for e in E)),'actual_execution':X,'RSS_bytes':receipt['peak_RSS_bytes'],'original_fact_reads':0,'original_quality_reads':0,'ART_rows_consumed':0,'author_equivalence':False})
write('input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'cache':C['input_cache'],'quality':C['quality_cache'],'public_source':C['public_source'],'refs':C['source_refs'],'accepted_reuse':C['reuse_boundary'],'source_body_reads':0})
(P/'README.md').write_text('''# V12 JKP 流量增长16项

本地自验PASS，待中控独立验收，不自行增加正式覆盖。固定3native IDs、202012、决策2021-01-04T21:00Z；16精确来源ID见formula_coverage.json。

48合并键、96年季分支：29有限、3源条件NULL、16当前缓存依赖不足；16项均至少有1个真实有限案例。缺36月lag/先前4Q等仅指此108行缓存，不能解释成原源全历史无数据。所有NULL/held原因留存，不换证券求有效。

原源4960..5005：普通growth须lagflow>0且完整月格count>h；资产缩放差分须currentasset>0且count>h，h=12/36日历月。季度流量严格四个真实财政季度累计，余额资产不累计，不用ART。SGNA和DP明确在源4457..4495季度累计列表，本批只扩展既有可复用四季字段集；缺季、来源NULL、坏质量及Q4YTD未绑定分别保留，不能统一填0。GP年度原GP优先/源NULL回退，季度原GP已清空->4Qsales-4Qcogs。EBIT/EBITDA/DP等native组成仍是显式项目映射，不冒充完整Compustat预处理等价。

27人工检查PASS。生产22541 exit0，独立oracle22572 exit0；从原缓存独立选择最新当时可用披露、重建财政四季、精确报告月lag/count、Fraction算式和年季合并，并逐键核combinedmax(native+model)时钟。原fact/quality读取0，RSS及命令见delivery_readback/execution。

原作者完整helper回退、真实历史币种/FX、所有参数/全历史仍未证明。真实发布时刻不伪造，沿用已签收AR假设及4..18模型共同约束。无NIQ/IBQ替代，无收益/标签/评分/IC/回测。

169责任ID逐一保留：104已获根限定案例验收，当前16待审，另49含tax_pi/CCC。这些是计算案例，不是有效性结论。
''')
files=[pin(f)for f in sorted(P.rglob('*'))if f.is_file()and f.name not in('delivery_manifest.json','READY.json')and '__pycache__'not in f.parts];write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files});write('READY.json',{'status':'READY16_PROJECT_48_KEYS96_BRANCHES','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'formal_coverage_self_increment':False})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
