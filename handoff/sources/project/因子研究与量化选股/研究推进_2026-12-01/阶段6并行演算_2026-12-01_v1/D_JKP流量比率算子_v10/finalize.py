"""Freeze actual outputs without rerunning any formula or source read."""
import collections,hashlib,json,subprocess,sys
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
if(P/'READY.json').exists():raise FileExistsError('frozen package; no rewrite')
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(f):
 f=Path(f);b=f.read_bytes();return {'path':str(f.resolve()),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()}
for v in read('runtime_bindings.json')['files']:assert pin(v['path'])==v
C=read('batch_contract.json');R=read('raw_values.json');B=read('branch_values.json');E=read('calculation_evidence.json');X=read('execution.json');O=read('independent_checks.json');M=read('manual_checks.json');assert all(x['exit']==0 for x in X);assert len(R)==42 and len(B)==84 and len(O['merged_checks'])==42 and len(O['branch_checks'])==84;assert M['status']=='PASS'
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in R})==42
assert all(r['latest_input_available_at']==e['effective_available_at']for r,e in zip(R,E))
proc=[]
for x in X:
 q=subprocess.run(['ps','-p',str(x['PID']),'-o','pid=,command='],capture_output=True,text=True);assert q.returncode==1 and not q.stdout.strip();proc.append({'PID':x['PID'],'ps_exit':q.returncode,'stdout':q.stdout,'confirmed_no_owned_active_process':True})
write('process_readback.json',{'at_utc':datetime.now(timezone.utc).isoformat(),'checks':proc})
coverage=[]
for s in C['sources']:
 rows=[r for r in R if r['source_id']==s['source_id']];coverage.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':3,'finite':sum(r['raw_value']is not None for r in rows),'statuses':dict(collections.Counter(r['value_status']for r in rows)),'original_author_equivalence':False,'controller_acceptance':'PENDING','actual_source_branch_limit':'tax_pi actual cache onlynegativePI ->NULL; finite branch manual-only'if s['name']=='tax_pi'else'native direct accounting role, strict4Q; incomplete sourcefallback andhistoricalcurrency held/unproven'})
write('formula_coverage.json',coverage)
write('null_diagnostics.json',[{'source_id':r['source_id'],'security_id':r['security_id'],'state':r['value_status'],'reasons':r['reason_codes']}for r in R if r['raw_value']is None])
receipt=read('run_receipt.json');write('run_receipt_normalized.json',{'original_receipt':pin(P/'run_receipt.json'),'source_IDs':14,'merged_rows':42,'branch_rows':84,'status_counts':dict(collections.Counter(r['value_status']for r in R)),'peak_RSS_bytes':receipt['peak_RSS_bytes'],'erratum':'Original receipt source_IDs literal11 inherited fromprior producer; actual contract14,42/84keys verified. Original producer/output bytes retained, not rerun. All numeric values/states unaffected.'})
quality=read('field_purpose_evidence.json');write('delivery_readback.json',{'status':'PASS_LOCAL_PROJECT14_WAIT_CONTROLLER_REVIEW','source_IDs':14,'merged_keys':42,'branch_keys':84,'finite':33,'source_NULL':9,'manual_checks':len(M['checks']),'native_field_quality_pairs':len(quality['quality_pairs']),'native_fact_pointers':len(quality['native_facts']),'combined_clock_keys':42,'branch_merge_counts':dict(collections.Counter(e['merged_dimension']for e in E)),'actual_commands':X,'original_fact_reads':0,'original_quality_reads':0,'peak_RSS_bytes':receipt['peak_RSS_bytes'],'no_owned_active_processes':True,'original_source_equivalence':False,'notes':['13 IDs have at leastone real finite case; tax_pi real negativePI branch NULL all3, finite result manual only','Only cached3nativeclasses/month202012; strict4Q model notfull original preparer','runreceipt original source_IDs11 is knownmetadata typo; normalized14 bound separately']})
write('input_manifest.json',{'runtime':pin(P/'runtime_bindings.json'),'public_source':C['public_source'],'cache':C['input_cache'],'quality_cache':C['quality_cache'],'source_refs':C['source_refs'],'prior_v9_readback':pin(P/'prior_v9_frozen_readback.json'),'source_body_reads':0,'full_transitive_dependency_rehash':False})
(P/'README.md').write_text('''# JKP 流量比率项目组 V10

当前状态：本地数值自验通过，等待中控独立验收；不自行增加正式覆盖计数。

14个精确登记ID见 `formula_coverage.json`。固定SHARADAR:107345、108317、108939，202012，决策时刻2021-01-04T21:00Z。42合并键、84年季分支，33有限值、9按源除法条件NULL；13项有真实有限案例，tax_pi三例均为税前分母负值，有限分支只有人工验证。

## 实际执行

命令及精确PID/exit在execution.json；producer19610和独立oracle19636均exit0。25人工检查通过。独立oracle不导入producer/context/算子；从原108行缓存自行选择当时最新可用版本、构造四季累计、月格/count、按表达式Fraction及Decimal80复核，再核合并与combinedmax时钟。峰值RSS396869632bytes；Arrow2线程，原fact/quality读取0。

已验收108行33数值字段及108×38质量缓存只读复用。ARQ流量使用真实连续财政季度索引的四季和，余额不累计；不拿ART替代ARQ。每一组成值都保留原字段质量/版本/来源定位。缺季不压缩，坏质量不填0，Q4原YTD回退未绑定时不造值。原始公开代码3988..4045、4457..4605、4776..4884等精确摘录和SHA见public_source_excerpts.json。

## 定义边界

这是显式SHARADAR_JKP_NATIVE_STRICT4Q项目变体。原始Compustat准备集合、oibdp/oiadp与nativeEBITDA/EBIT的组成、年度完整helperfallback、真实历史币种/FX尚未等价。季度GP按作者准备器清空GP后的sales-COGS分支，年度GP优先原GP、仅真实源NULL才回退sales-COGS。EBIT/EBITDA/EBT为声明的native直接项目分支，不把字段名称当原作者等价。没有把NI6会计恒等式当IBQ。

年度/季度4..18月模型窗口和原生AR次会话假设共同约束，输出latest_input_available_at实际取两支所消费native/model的max。真实公开时刻仍未知；不宣称实时可交易或原作者完整重现。

9个NULL的精确分母条件见null_diagnostics.json；不是全部源缺失。未在本批触发的Q4缺输入、helper回退和币种等分支保留限制。

## 失误保留与交接

manual_attempt1.json保留一次模块路径冲突ImportError，修复为append后25人工检查PASS。原run_receipt.json把source_IDs写为11的继承常量笔误保留；run_receipt_normalized.json绑定原bytes并明确正确14，42/84实际键完全吻合，未重跑。该记录错误不影响数值。

本目录freeze后不可覆盖；READY绑定manifest。169责任分区逐ID仍在coverage_routes_169_current.json：83项此前限定案例已获根签收，本批14待审，另72仍需推进。V9的40文件已逐项hash核回且引用根正式收据，未修改V9字节。

本批没有收益、标签、IC、分组或回测，没有新源扫描、下载、外发或新模型调用。
''')
files=[pin(f)for f in sorted(P.rglob('*'))if f.is_file()and f.name not in('delivery_manifest.json','READY.json')and '__pycache__'not in f.parts]
write('delivery_manifest.json',{'status':'FROZEN_WAIT_CONTROLLER_SCOPED_PROJECT_NUMERIC_ACCEPTANCE','version':C['version'],'files':files})
write('READY.json',{'status':'READY_14_PROJECT_IDS_42_MERGED_84_BRANCH_KEYS_WAIT_CONTROLLER','manifest':pin(P/'delivery_manifest.json'),'contract':pin(P/'batch_contract.json'),'readback':pin(P/'delivery_readback.json'),'source_equivalence':False,'formal_coverage_self_increment':False})
for f in files:assert pin(f['path'])==f
print(json.dumps({'status':'READY','files':len(files),'manifest':pin(P/'delivery_manifest.json')},ensure_ascii=False))
