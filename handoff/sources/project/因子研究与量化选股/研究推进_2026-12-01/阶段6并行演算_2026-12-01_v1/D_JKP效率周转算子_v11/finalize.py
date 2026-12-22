"""Freeze actual V11 evidence and explicit metadata overlays, never replay producer."""
import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
if(P/'READY.json').exists():raise FileExistsError('frozen')
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f.resolve()),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
for f in read('runtime_bindings.json')['files']:assert pin(f['path'])==f
C=read('batch_contract.json');R=read('raw_values.json');B=read('branch_values.json');E=read('calculation_evidence.json');X=read('execution.json');Y=read('oracle_recheck_execution.json');O=read('independent_checks.json');M=read('manual_checks.json');receipt=read('run_receipt.json')
assert X[0]['exit']==0 and X[1]['exit']==1 and Y['exit']==0;assert len(R)==27 and len(B)==54 and len(O['merged_checks'])==27 and len(O['branch_checks'])==54;assert M['status']=='PASS'
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in R})==27
assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E))
process=[]
for x in X+[Y]:
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();process.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'checks':process,'no_owned_active_processes':True})
# Preserve producer output and bind a metadata-only unit repair: source365days vs ratios.
units=[]
for row in R:
 fixed=dict(row);n=row['source_id'].split(':')[-1];fixed['unit_basis']='days; original365day coefficient; native issuer snapshot; noFX'if n.endswith('_days')or n=='cash_conversion'else'dimensionless ratio; annual orstrict4Q income/nativebalances; saleq_gr1singlequarter; noFX'
 fixed['kernel_version']='D.jkp-efficiency9.11.units1';assert {k:v for k,v in fixed.items()if k not in('unit_basis','kernel_version')}=={k:v for k,v in row.items()if k not in('unit_basis','kernel_version')};units.append(fixed)
write('raw_values_units_v11_1.json',units);write('unit_metadata_overlay.json',{'status':'METADATA_ONLY_UNIT_CORRECTION','original':pin(P/'raw_values.json'),'corrected':pin(P/'raw_values_units_v11_1.json'),'allowed_changed_fields':['unit_basis','kernel_version'],'why':'Inheriteddimensionlesslabelincorrectfororiginal365dayoutput; actual arithmetic andallrawvalues/states/clocks/evidence unchanged. No realrerun.','checked_keys':27})
write('active_interface.json',{'status':'PROPOSED_WAIT_CONTROLLER','contract_entry':'load_contract.py:load_contract','contract_metadata':pin(P/'contract_metadata_errata.json'),'effective_contract':pin(P/'effective_contract.json'),'raw_entry':pin(P/'raw_values_units_v11_1.json'),'unit_overlay':pin(P/'unit_metadata_overlay.json'),'original_parameter_hash_retained':True})
coverage=[]
for s in C['sources']:
 rr=[r for r in R if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'statuses':dict(collections.Counter(r['value_status']for r in rr)),'author_equivalence':False,'controller_acceptance':'PENDING','finite_real_case':any(r['raw_value']is not None for r in rr)})
write('formula_coverage.json',coverage);write('null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'state':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None])
quality=read('field_purpose_evidence.json');write('delivery_readback.json',{'status':'PASS_LOCAL9_PROJECT_WAIT_CONTROLLER','source_IDs':9,'merged_keys':27,'branch_keys':54,'finite':15,'source_NULL':12,'IDs_with_finite_real_case':8,'ID_without_realfinite':'JKP-EXT251:cash_conversion','manual_checks':len(M['checks']),'native_field_quality_pairs':len(quality['quality_pairs']),'native_fact_pointers':len(quality['native_facts']),'combined_clock_keys':27,'merge_counts':dict(collections.Counter(e['merged_dimension']for e in E)),'initial_execution':X,'oracle_recheck_execution':Y,'peak_RSS_bytes':receipt['peak_RSS_bytes'],'original_fact_reads':0,'original_quality_reads':0,'ART_rows_consumed':0,'producer_replay':False,'no_owned_active_processes':True,'author_equivalence':False,'unit_overlay_only':True})
write('input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'new_oracle':pin(P/'independent_oracle_v11_1.py'),'oracle_revision':pin(P/'oracle_revision.json'),'public_source':C['public_source'],'cache':C['input_cache'],'quality_cache':C['quality_cache'],'source_refs':C['source_refs'],'V10_reuse':C['reuse_boundary'],'source_body_reads':0})
write('issues_and_changes.json',{'status':'BOUNDARIES_RETAINED','items':[{'issue':'ORACLE_INTERMEDIATE_NEGATIVE_RETAINED','status':'REPAIRED_RECHECK_EXIT0','evidence':['execution.json','oracle_failure_diagnostic.json','oracle_revision.json','oracle_recheck_execution.json'],'producer_changed':False},{'issue':'INHERITED_ZERO_RULE_DESCRIPTION','status':'CORRECTED_METADATA_ONLY','entry':'load_contract.py:load_contract','originalcorecontract_preserved':True},{'issue':'DAYS_UNIT_LABEL','status':'CORRECTED_METADATA_ONLY','entry':'active_interface.json','rawnumericunchanged':True},{'issue':'CASH_CONVERSION_NO_REALFINITE','status':'NOT_VERIFIED_FINITE_BRANCH','detail':'107345negativecycle->NULL; other2 zero-flow denominators->NULL; positivefinite artificialonly'},{'issue':'V10_REUSE','status':'NO_ACCEPTANCE_INHERITANCE','detail':'copiedpinned fiscal4Q primitive, noV10factoroutputs; standalone sourcecontract/literaloracle revalidated. V10stillpendingasreported.'},{'issue':'PREPARER_FX_AND_FULL_HISTORY','status':'UNPROVEN','detail':'nativeprojectonly; no originalhelperfull/actualhistoricalcurrency/FX equivalence; same3IDs/month only.'}]})
(P/'README.md').write_text('''# JKP 效率周转 V11

本地数值自验完成，等待中控独立验收；不自行增加正式覆盖。

9个精确ID见formula_coverage.json。固定107345/108317/108939与202012、决策2021-01-04T21:00Z。27合并键、54年季分支；15有限、12源条件NULL。8项有真实有限值，cash_conversion仅负周期过滤或零分母NULL，正有限分支仅人工验证。

合同先固定，之后producer20754 exit0，峰值RSS385679360 bytes，2Arrow线程。复用已验108行小缓存及38字段质量，不读原fact/quality、不用ART。348消费字段质量/事实指针保留。

8效率定义区分年度流量/季度连续四季流量与期末余额。mean_year用当前/精确12月lag均值，真正源NULL可取另一端，缺缓存/坏质量不得当NULL回退。AP周转分子为COGS+当前库存-lag12库存；现金转换周期=库存天数+应收天数-应付天数，负值源NULL。单季度saleq_gr1绕过TTM，只用保存前的原单季收入；年度sale_qtr明确NULL，lag单季收入须正，当前负收入不被TTM负收入清理误删。对应源码5830..5910、6357..6387、6748..6758及准备器全有精确引用。

22人工检查PASS。独立oracle不导入生产算子，从Decimal缓存独立选最新披露、构造季序/四季和、年季月格/count、手写Fraction公式和combinedmax时钟。首次oracle20785 exit1：现金转换周期负值已判NULL却未清除中间value；保留原script/log/诊断，独立修订20984 exit0，27/54逐值状态时钟全匹配。未重跑producer。

唯一建议消费入口active_interface.json：合同比对入口load_contract.py:load_contract()；值入口raw_values_units_v11_1.json。原producer通用文字把天数标dimensionless，更正overlay只改unit_basis及kernel版本；全部数值/状态/clock/来源不变。原合同沿用上一组zero_rules说明，实际9算子未读取该文字；effective_contract只更正该说明，原运行合同及parameter_hash保留。以上更正都在冻结前独立列明，待中控签收。

V10无输出被消费、无待审结论被继承。只复制并绑定通用财政四季代码，当前源规则/真实数据/独立算术在本包单独验证。原始Compustat全准备器、真实历史币种/FX、所有fallback及全历史适用仍未证明。

169条精确责任队列完整保留：83先前已获限定案例验收、V10的14待审、本组9待审、其他63继续推进；无真实有限案例不声称该定义已获有限值验收。本批没有效果、标签、评分、IC或回测。
''')
files=[pin(f)for f in sorted(P.rglob('*'))if f.is_file()and f.name not in('delivery_manifest.json','READY.json')and '__pycache__'not in f.parts];write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER','version':C['version'],'files':files});write('READY.json',{'status':'READY9_PROJECT_27_MERGED54_BRANCH_WAIT_CONTROLLER','manifest':pin(P/'delivery_manifest.json'),'active_interface':pin(P/'active_interface.json'),'real_finite_IDs':8,'nonfinite_case_only_IDs':['JKP-EXT251:cash_conversion'],'formal_coverage_self_increment':False})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
