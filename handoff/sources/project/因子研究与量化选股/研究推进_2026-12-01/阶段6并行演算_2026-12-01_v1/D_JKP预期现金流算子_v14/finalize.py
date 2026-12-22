import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent;BASE=P.parent
if(P/'READY.json').exists():raise FileExistsError('frozen')
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
for f in read('runtime_bindings.json')['files']:assert pin(f['path'])==f
C=read('batch_contract.json');R=read('raw_values.json');B=read('branch_values.json');E=read('calculation_evidence.json');X=read('execution.json');O=read('independent_checks.json');M=read('manual_checks.json');receipt=read('run_receipt.json');Q=read('field_purpose_evidence.json');assert all(x['exit']==0 for x in X);assert len(R)==51 and len(B)==102 and len(O['merged_checks'])==51 and len(O['branch_checks'])==102;assert M['status']=='PASS';assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E))
proc=[]
for x in X:
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'no_owned_active_processes':True,'checks':proc})
cover=[]
for s in C['sources']:
 rr=[r for r in R if r['source_id']==s['source_id']];cover.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'status_counts':dict(collections.Counter(r['value_status']for r in rr)),'controller_acceptance':'PENDING','author_equivalence':False})
write('formula_coverage.json',cover);write('null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'state':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None])
r=json.loads((BASE/'D_JKP流量增长算子_v12/coverage_routes_169_current.json').read_text());new={s['source_id']for s in C['sources']}
for row in r['rows']:
 if row['source_id']in new:row['route']='V14_17_NATIVE_EXPECTED_CASHFLOW_SCOPED_CASES_WAIT_CONTROLLER'
r['note']='104scopedcases acceptedasofV11receipt; V12andCCCindependentreview externalrootdecisionnotselfinferred. Original47 afterV12:17currentIDs,30others. dsale_dinvhasnorealfinitecase, remainspendingevenifother16accepted.';r['counts']={'original_D_partition':169,'prior_controller_accepted_asof_V11':104,'V12_candidate_IDs':16,'CCC_finite_edge_candidate':1,'tax_pi_smallpack_plan_only':1,'V14_current_candidate_IDs':17,'V14_with_real_finite':16,'V14_no_real_finite':1,'other_original47_after_current17':30};write('coverage_routes_169_current.json',r)
write('delivery_readback.json',{'status':'PASS_LOCAL17_WAIT_CONTROLLER','source_IDs':17,'merged_keys':51,'branch_keys':102,'finite':32,'source_NULL':3,'missing_cache_dependency':16,'IDs_with_real_finite':16,'no_real_finite_source_IDs':['JKP153:dsale_dinv'],'manual_checks':len(M['checks']),'field_quality_pairs':len(Q['quality_pairs']),'native_fact_pointers':len(Q['native_facts']),'merged_dimensions':dict(collections.Counter(e['merged_dimension']for e in E)),'actual_execution':X,'RSS_bytes':receipt['peak_RSS_bytes'],'original_fact_reads':0,'original_quality_reads':0,'ART_rows_consumed':0,'author_equivalence':False})
write('input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'cache':C['input_cache'],'quality':C['quality_cache'],'source':C['public_source'],'refs':C['source_refs'],'reused_semantic_evidence':C['reuse_boundary'],'source_body_reads':0})
write('remaining_mapping_notes.json',{'status':'LOCAL_DEPENDENCY_NOTES_NOT_SILENT_EXCLUSION','issues':[{'IDs':['JKP153:op_at','JKP153:op_atl1'],'source':'aux_functions.py4861 op_x=ebitda_x+coalesce(xrd,0)','current_binding':'OP->opinc only','gap':'OPINC isnot EBITDAplusRD. NeedcontrolledperIDrole delta proposal, notsilentsubstitution; inputs ebitda/rnd alreadypresentbutunboundforOP.'},{'IDs':['JKP153:opex_at','JKP-EXT251:opex_gr1','JKP-EXT251:opex_gr3'],'source':'aux_functions.py4798 opex_x=coalesce(xopr,cogs+xsga)','current_binding':'OPEX->nativeopex only','gap':'Nativeopex excludesCOGS inknownsamplegp-opinc relationship; cannotdeclarexopr equivalence byname. Needofficialdictionarycompositioncheck andexplicitcor+opex orotherprojectrole proposal, no computationyet.'},{'IDs':['JKP153:cop_at','JKP153:cop_atl1'],'source':'cop_x=EBITDA+RD-oacc_x; oacc_x mayNI-CFOorbalancefallback','gap':'NI/IBQandfullaccrualchainunbound; no shortcutusingGP-SGNAonly.'},{'IDs':['JKP153:niq_at_chg1'],'gap':'stillunprovenIBQ; noNI6identitypromotion'}]})
(P/'README.md').write_text('''# V14 预期变化与现金流共享17项

本地自验完成，待根独立验收。51合并/102年季分支：32有限、3源条件NULL、16当前缓存依赖缺口。16项有真实有限值；dsale_dinv三例无有限结果，不能当已验收定义。精确ID及逐键原因在formula_coverage/null_diagnostics。

生产25006、独立oracle25049均exit0，峰值RSS397803520 bytes，2Arrow线程。29人工检查通过；原fact/quality读取0、ART消费0。独立Fraction/Decimal80重建缓存latestavailable版本、财政四季和、月格lag/count、17字面表达式、年季合并和combinedmax时钟，全键一致。

CE=当前/((lag12+lag24)/2)-1，仅count>24且两旧值严格和>0；一旧0另一正允许，源NULL不准套mean_year回退。四个差为saleCE-invCE/saleCE-recCE/gpCE-saleCE/saleCE-SGACE。sale_nwc严格ca_x-cl_x>0，nativeworkingcapital不作捷径。profit_cl=EBITDA/cl_x，mode1非0。

RD5权重1,.8,.6,.4,.2，lag0/12/24/36/48，count>48且当前资产正；不R&D填0。CFO年度用ARY，季度ARQ是已签收单季流，四季累计一次，不做第二次YTD差分，不拿ART当单季。NCFO/NCFF直接native项目分支，源NI/accrual/issuance等fallback缺证时held，不把NI6改成IBQ。OCF比率、12/60月比率差、12/36月资产缩放差分别按源码guard；FINCF_AT按原mode1。源5628..5652的五年变化helper已独立读取绑定。

Native币种历史/FX、完整Compustat准备器和各CFO组成等价尚未证明，只是同源native项目变体固定案例。缺缓存窗口不是源全历史无数据，未换证券或调分母。无收益/标签/IC/score/回测。

原169责任精确队列保留；V12/CCC正式计数由根最新收据决定，不凭运行自加。本批之后原47尚有30项，另dsale_dinv无有限分支仍pending。OP/OPEX/COP/NIQ等具体角色缺口另存remaining_mapping_notes.json，未无声排除。
''')
files=[pin(f)for f in sorted(P.rglob('*'))if f.is_file()and f.name not in('delivery_manifest.json','READY.json')and '__pycache__'not in f.parts];write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files});write('READY.json',{'status':'READY17_PROJECT_51_KEYS102_BRANCHES_16_FINITE_IDS','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'formal_coverage_self_increment':False})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
