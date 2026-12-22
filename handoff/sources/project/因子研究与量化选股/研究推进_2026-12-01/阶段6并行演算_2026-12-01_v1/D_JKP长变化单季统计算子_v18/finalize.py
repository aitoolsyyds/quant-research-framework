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
C=read('batch_contract.json');R=read('raw_values.json');B=read('branch_values.json');E=read('calculation_evidence.json');X=read('execution_manualfix.json');O=read('independent_checks.json');M=read('manual_checks.json');receipt=read('run_receipt.json');assert all(x['exit']==0 for x in X);assert len(R)==12 and len(B)==24 and len(O['merged_checks'])==12 and len(O['branch_checks'])==24;assert read('guard_order_checks.json')['status']=='PASS_REAL_ALLOW_DENY_BEFORE_BODY';assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E))
proc=[]
for x in X+read('execution.json'):
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'checks':proc,'no_owned_active_processes':True})
cover=[]
for s in C['sources']:
 rr=[r for r in R if r['source_id']==s['source_id']];cover.append({'source_id':s['source_id'],'keys':3,'finite':sum(r['raw_value']is not None for r in rr),'states':dict(collections.Counter(r['value_status']for r in rr)),'single_quarter':s['single_quarter'],'project_version':s['project_definition_version'],'root_acceptance':'PENDING','author_equivalence':False})
assert all(c['finite']==1 for c in cover);write('formula_coverage.json',cover);write('null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'status':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None]);windows=[{'source_id':e['source_id'],'security_id':e['security_id'],'dimension':dim,'statistics':b['window_statistics'],'logical_join_nulls':b['logical_join_nulls']}for e in E for dim,b in e['branches'].items()if b.get('window_statistics')or b.get('logical_join_nulls')];write('window_diagnostics.json',windows)
write('delivery_readback.json',{'status':'PASS_LOCAL4_SCOPED_CASES_WAIT_ROOT_NUMERIC_ACCEPTANCE','source_IDs':4,'merged_keys':12,'branch_keys':24,'finite':4,'missing_cache_dependency':8,'manual_checks':len(M['checks']),'actual_good_execution':X,'failed_initial_manual_gate':read('execution.json'),'peak_RSS_bytes':receipt['peak_RSS_bytes'],'source_fact_reads':0,'source_quality_reads':0,'old_actual_producer_guard_order':'POST_DECODE_RETAINED_HISTORICAL_EVIDENCE','new_default_entry':'active_entry.json -> launch_guardfirst_v18_1.py','new_entry_allow_deny_checks':'PASS_REAL_STAGE5_GUARDS_NO_CACHE_HASH_DECODE_ROOT_VERIFIED','new_entry_feature_values_recomputed':False,'future_adoption_observed':False,'original_Polars_fullruntime':False,'author_equivalence':False})
write('input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'source':C['public_source'],'cache':C['input_cache'],'quality':C['quality_cache'],'source_refs':C['source_refs'],'complete_selector_evidence':C['closure_evidence'],'default_entry':pin(P/'active_entry.json'),'guardfirst_root_acceptance':read('active_entry.json')['controller_order_acceptance'],'source_body_reads':0})
(P/'README.md').write_text('''# V18 五年变化与单季统计4项

本地数值自验通过，等待根/C独立验收，不自行增加正式计数。12合并键/24年季分支，4有限、8当前缓存依赖缺口；每项只有108939在本期有有限值。固定原3nativeIDs、202012、decision2021-01-04T21Z；没有换样本求有效。

五年毛利率/毛利资产比按源码5628..5652：count>60、当前和lag60分母正、两个比率相减。ARY用年度，ARQGP用连续四季收入-成本，资产余额不累计。单季统计绝不TTM化：ocfq_saleq_std是NCFOq/SALEq正分母比率16个日历季度位置的sampleSD(ddof1)，count>45,n>=8；saleq_su用当前同比差减去先前一季时点8个历史同比差的均值，再除样本SD，count>36,n>6，旧SD0输出NULL。年度sale_qtr/ocf_qtr是源明确NULL，合并使用季度；std0保留。

小缓存完整性只指已签收33字段一次完整177parts/528RG扫描的固定3当前ticker/AR维度/截止日期选择器，并非全部发行人/历史alias或Compustat源准备集合等价。源月格leftjoin没有该reportmonth时标LOGICAL_SOURCE_JOIN_NULL，来源ordinal/enum留None；按原drop_nulls计数。已有行坏质量、native未来、未绑NCFO fallback不得冒充NULL丢掉。具体窗口/n/精确variance/逻辑空槽见window_diagnostics。原范围和闭包hash在batch_contract；不是按见到结果再选缺失政策。

22人工检查PASS。首个测试负数预期在默认Decimal28位舍入而失败，原脚本保留，修订v18_1只在100位环境计算预期负号。首次生产30847因缺manualPASS文件退出，未加载cache；修复后第一次缓存执行31002 exit0，独立oracle31009 exit0。两者12/24值、状态和combinedmax时钟均匹配。producerFraction/Decimal80，独立Fraction方差平方差/Decimal120，输出60位，公差relative1e-58，原fact/quality读取0，RSS394756096bytes。没有声称完整Polars程序运行等价。

## 默认入口与历史证据

唯一新默认：active_entry.json -> launch_guardfirst_v18_1.py -> run_formulas_guardfirst_v18_1.py。真实Stage5 read_for_use先于任何cache/quality哈希或解码。真实允许/坏字段拒绝两路径和0decode已测试；根另独立拦截Path.read_bytes/read_table验证0cachehash/0decode，验收收据绑定active_entry。原run_formulas.py及两个旧launcher是已执行历史，不再作后续模板。旧V16/本组历史数学值没有为顺序问题重算；不得把旧运行谎称guard前置。新入口实际完整feature生产及未来默认采用尚未观察，不把配置建立等同长期采用通过。

额外guard测试harness两次失败分别是runpy的sys.path和原生GateError捕获类型，原脚本/原因保留；均未改生产授权、未读取缓存。新launcher拒绝重放既有raw输出。后续批次应从新guardfirst模板生成并保存真实preflight先于解码证据。

历史FX/币种实际时点、原Compustat全部helper/NIQ分支仍未证明。Native.available_at表示假设，不是实际publishedtimestamp；无score/label/收益/IC/backtest。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in('delivery_manifest.json','READY.json')];write('delivery_manifest.json',{'status':'FROZEN_V18_MATH_WAIT_ROOT_NEW_DEFAULT_GUARDFIRST','files':files});write('READY.json',{'status':'READY4_PROJECT12_KEYS24_BRANCHES_WAIT_ROOT','manifest':pin(P/'delivery_manifest.json'),'default_entry':pin(P/'active_entry.json'),'numeric_formal_acceptance':'PENDING','future_guard_adoption':'NOT_YET_OBSERVED'})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
