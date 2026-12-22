"""Freeze completed cache-only calculation and readback evidence; no source body I/O."""
import csv,hashlib,json,platform,subprocess,sys
from collections import Counter
from datetime import datetime
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent; RUN=P.parents[1]; BOARD=RUN.parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def binding(p):
 p=Path(p); assert p.is_file() and p.stat().st_size<32*1024*1024
 return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not (P/'READY.json').exists(),'frozen delivery already exists'
contract=read('batch_contract_v3.json');rows=read('raw_values.json');evs=read('calculation_evidence.json');checks=read('independent_checks.json');exe=read('execution.json')
assert all(x['exit']==0 for x in exe) and checks['checks']==45 and all(x['match'] for x in checks['results'])
for pin in read('runtime_bindings_v3.json')['files']: assert sha(pin['path'])==pin['sha256']
for pin in (contract['input_cache'],contract['source_refs']):assert sha(pin['path'])==pin['sha256']
assert len(rows)==len(evs)==45 and len({(x['source_id'],x['security_id'],x['period_id'])for x in rows})==45
assert len({x['source_id']for x in rows})==15 and {x['period_id']for x in rows}=={'202012'}
assert all(x['direction']is None and x['signal_available_at']==contract['decision_at']for x in rows)
assert all(not any(k in x for k in ('score','label','ret_exc','oriented_value'))for x in rows)
for e in evs:
 assert e['effective_available_at']is None or datetime.fromisoformat(e['effective_available_at'])<=datetime.fromisoformat(contract['decision_at'])
 for cell in e['input_cells']:
  assert cell['security_id']==e['security_id'] and cell['quality_enum']==0 and cell['domain_bits']==0
  assert cell['source_ref']['dimension']=='ARY'
q=read('native_field_purpose_evidence.json');assert len(q['quality_pairs'])==204 and all(x['enum']==0 and x['domain_bits']==0 and x['nonnull']for x in q['quality_pairs'])
# Explicit small code/metadata pins. Large typed source files retain accepted SHA references only.
base=RUN/'阶段5顺序数据验收'; prior=P.parent/'D_财报真实适配_v2/real_run_v1'; control=BOARD/'中控/新中控接手_2026-12-01'
paths=[Path(contract['input_cache']['path']),Path(contract['source_refs']['path']),prior/'native_cache.py',base/'D_财报持仓/reader_increment_v1/reader.py',base/'D_财报持仓/repair_v1/financial_interface.py',base/'D_财报持仓/field_demand.json',base/'D_财报持仓/financial_ticker_coverage.csv',base/'A_阶段5统一入口收尾_v1/reader.py',RUN/'阶段6计算正确性验收/C_计算接口复用审查_v1/interface_sketch.py',RUN/'阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py',control/'阶段5总体中控验收_v1.json',control/'财报33字段共享缓存中控验收_v1.json',control/'财报年度12记录字段质量有界读取授权_v1.json',control/'财报年度12记录字段质量中控验收_v1.json']
meta=BOARD/'研究数据/Sharadar研究适用性审查_2026-12-01/derived'
paths += [meta/n for n in ['security_master_native.csv','financial_nonreliance_notices.csv','KHC_Assets_original_correction_overlay.json']]
paths += [BOARD/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz']
for s in contract['sources']:
 pin=s['source_file']; assert sha(pin['path'])==pin['sha256']; paths.append(Path(pin['path']))
public=Path(contract['sources'][0]['source_file']['path']).parents[1]
paths += [public/'DataDownloads/CompustatAnnual.py',public/'utils/stata_replication.py',public/'utils/saveplacebo.py',public/'utils/save_standardized.py']
inputs=[binding(p)for p in dict.fromkeys(paths)]
write('input_manifest.json',{'status':'SMALL_INPUT_BYTES_VERIFIED_AFTER_EXECUTION','bindings':inputs,'large_fact_body_reads':0,'large_files_hash_policy':'reuse accepted source_refs pins; no rehash','not_full_runtime_transitive_closure':True,'runtime_role_registry_identity':read('actual_guard_evidence.json')['identity']})
proc=subprocess.run(['ps','-p','1180,1182,98154','-o','pid=,ppid=,stat=,command='],capture_output=True,text=True)
assert proc.returncode==1 and not proc.stdout.strip()
write('process_readback.json',{'command':['ps','-p','1180,1182,98154','-o','pid=,ppid=,stat=,command='],'exit':proc.returncode,'stdout':proc.stdout,'stderr':proc.stderr,'interpretation':'No listed original task PIDs exist at readback; both formula subprocesses exit0 recorded','checked_at_utc':datetime.now().astimezone().isoformat()})
summary=[]
for s in contract['sources']:
 subset=[r for r in rows if r['source_id']==s['source_id']]
 summary.append({'source_id':s['source_id'],'project_definition_version':s['project_definition_version'],'keys':len(subset),'finite_values':sum(x['raw_value']is not None for x in subset),'statuses':dict(Counter(x['value_status']for x in subset)),'nulls':[{'security_id':x['security_id'],'reason_codes':x['reason_codes']}for x in subset if x['raw_value']is None],'author_equivalence':False})
write('formula_coverage.json',summary)
with(P/'formula_coverage.csv').open('w',newline='')as f:
 w=csv.writer(f);w.writerow(['source_id','keys','finite_values','null_reasons','equivalence'])
 for s in summary:w.writerow([s['source_id'],s['keys'],s['finite_values'],json.dumps(s['nulls'],ensure_ascii=False),'PROJECT_ONLY'])
import numpy,pandas,pyarrow
write('delivery_readback.json',{'status':'PASS_LOCAL_PROJECT_BATCH_WAIT_CONTROLLER_ACCEPTANCE','source_IDs':15,'native_IDs':contract['fixed_native_ids'],'period':'202012','decision_at':contract['decision_at'],'rows':45,'finite':38,'held_zero_denominator':4,'source_explicit_NULL':2,'absent_24month_cache_endpoint':1,'independent_checks':45,'manual_mechanisms':24,'SurpriseRD_source_pandas_fixtures':8,'original_equivalence':False,'quality_pairs_checked':204,'numeric_native_cells_checked':len(q['selected_native_cells']),'source_fact_reads_this_batch':0,'quality_scan_receipt':'quality_read_receipt.json','clock_checks':'all effective model/native clocks<=decision; latest_input_available_at in C FeatureRow stores native clock, effective max is calculation_evidence.effective_available_at','environment':{'python':platform.python_version(),'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__},'core_code_unchanged_from_pre_run_pins':True,'formula_runs':exe,'no_scoring_labels_IC_returns':True})
write('issues_and_changes.json',{'status':'WAIT_CONTROLLER','changes':[{'id':'SURPRISERD-EAGER-ZERO','status':'FIXED_LOCAL_RECHECK_PASS_WAIT_CONTROLLER','old':'calculator.py eager divide raises on 0/0 before explicit final0','evidence':'surprise_regression_v2_failed.log exit1','new':'calculator_v3.py preserves literal source IEEE64 comparison/final0 only for SurpriseRD','checks':'8 original pandas artificial cases PASS; 3 real cache values PASS independent','authorization':'controller message requested specific regression and new revision; no old READY existed','old_bytes_preserved':['calculator.py','batch_contract.json','runtime_bindings.json'],'time':'2026-12-01'}],'remaining':[{'id':'ORIGINAL-EQUIVALENCE','status':'HELD','reason':'Compustat preparation cohort/link and historical currency/FX not proven; use explicit Sharadar native project variants only'},{'id':'RAW-DIV-ZERO','status':'HELD_LOCAL_BRANCH','reason':'4 keys in saleinv/salerec/rd_sale retain HELD_UNBOUND_SOURCE_ZERO_DIVISION; no arbitrary NaN or infinity output policy'},{'id':'CACHE-24M','status':'LOCAL_CACHE_LIMIT','reason':'CapTurnover 107345 missing target month t-24 in accepted cache, not proof whole source lacks history'},{'id':'NULL-SEMANTICS','status':'DEFINED_NOT_MISSING_DATA','reason':'sgr 108317 is explicit zero lag NULL; rd_sale 107345 is explicit computed zero postfilter NULL'},{'id':'PIT','status':'PROJECT_ASSUMPTION_ONLY','reason':'actual publication remains NULL; approved next-session-close filing and model clocks used'},{'id':'OTHER-COVERAGE','status':'NOT_VALIDATED','reason':'No other 154 financial IDs or other cache dimensions/fields passed by this batch'}]})
(P/'README.md').write_text('''# 15项年度财报公式缓存数值交付

当前版本 D.shared-financial15.3，状态为本地数值与状态复核通过、等待中控独立验收。人工入口是本文件；合同、逐项状态、未解决问题分别见 `batch_contract_v3.json`、`formula_coverage.csv`、`issues_and_changes.json`。`READY.json` 绑定最终清单。

15个精确source ID在 `scope.json` 与冻结合同中。固定原有三个native ID及202012月，不换证券求有效值。45个键全部保留，38个有限原值、4个零分母局部分支held、2个作者显式NULL、1个缓存缺少24月端点。逐键数值在 `raw_values.json`，独立分数与输入ordinal在 `independent_checks.json`。45个值及状态逐一匹配，独立程序没有调用生产计算器、AnnualContext或native核生成预期值。

`calculator_v3.py` 仅为SurpriseRD绑定NumPy float64条件比较与原作者后赋0语义。此前eager ratio失败保存在 `surprise_regression_v2_failed.log`，旧calculator及v2合同完整保留，未用于真实45键生产。新8个人工case逐项对比原pandas算式，24项人工机制检查通过。其他14式继续用Fraction和60位Decimal展示，不统一填0或正分母过滤。SurpriseRD输入缓存仍为精确Decimal，只有其5个条件叶子显式转float64，原作者运行时等价未声明。

OperProfRDLagAT只在源码指定5字段沿用。先在实际存在的月格逐字段因果ffill，再构造精确日历lag；保留源缺失、质量异常、同一期最新坏版本的屏障及分支来源。剩余R&D源NULL按该式源码置0。人工样例验证此路径，真实12ARY记录当前字段均非NULL，不能声称真实样本已覆盖缺失ffill。

输入使用已签收108行共享缓存的12ARY行与12行质量缓存。204个字段与控制列的enum、domain、nonnull均核对；144个数值native事实保留非依赖状态、币种快照、实体范围与原始定位。质量enum是枚举而非位图；不因整行mask含无关字段异常而丢弃全部字段。ARQ与ART共96行未消费，其他字段质量不在此验收范围。该批新增fact源读取0；质量投影只发生已签收的那一次12RG扫描，随后不再扫源。

每个source角色通过真实Stage5 useguard，不使用虚构角色。原始事实实际公开时刻仍NULL。模型reportmonth+6开始的12个月沿用与原生AR申报后下一XNAS会话收盘分别保存，计算证据以二者最大值作有效约束，均不晚于2021-01-04T21:00:00+00:00。公共FeatureRow的latest_input_available_at记录native输入时钟；完整有效最大值见 `calculation_evidence.json` 的effective_available_at。模型月龄及报告月、申报日、ordinal和字段质量均在证据中。

当前均为显式Sharadar native项目变体。Compustat准备器的NI、价格、链接和cohort筛选、历史币种及FX未证等价。本批不清除NIQ/IBQ映射缺口，不扩展完整at_x回退，不把连续两份ARY称作作者月格原版。比率使用当前已接受的issuer原币金额，无新增×1e6、FX或每股分配。未应用方向、评分、标签或效果检验。

实际命令由 `execution.json` 完整保存：项目 `.venv-qlib/bin/python -B` 顺序运行 `run_formulas.py` 与 `independent_oracle.py`。PID1180与1182均exit0，生产峰值RSS400343040bytes、Arrow线程2，原PID实时ps已不存在。`launch.py` 对既有execution及原值拒绝重放，不应在本冻结目录重新运行生产。代码供中控审查，未来执行需另行授权新目录。

`runtime_bindings_v3.json` 是真实计算前代码绑定，`input_manifest.json` 核对小型源代码、合同、缓存与元数据。本批不重哈希大typed文件，其既有SHA及来源指针保存在source_refs。输入清单不是完整运行时传递依赖闭包。`delivery_manifest.json` 覆盖本目录交付文件，原v2失败证据也在清单中。旧目录、源文件、A/B/C及中控正式状态均未写入。
''')
files=[binding(f)for f in sorted(P.iterdir())if f.is_file() and f.name not in ('delivery_manifest.json','READY.json')]
write('delivery_manifest.json',{'version':'D.shared-financial15.3','status':'FROZEN_WAIT_CONTROLLER','files':files,'file_count':len(files),'excludes':['delivery_manifest.json','READY.json'],'no_original_equivalence_or_effect_claim':True})
write('READY.json',{'status':'READY_FOR_CONTROLLER_PROJECT_NUMERIC_REVIEW','version':'D.shared-financial15.3','manifest':binding(P/'delivery_manifest.json'),'contract':binding(P/'batch_contract_v3.json'),'readback':binding(P/'delivery_readback.json'),'actual_exit':[x['exit']for x in exe],'frozen':True,'next':'WAIT_CONTROLLER_NO_SOURCE_RESCAN_OR_EFFECTS'})
print(json.dumps({'status':'READY','files':len(files),'manifest_sha256':sha(P/'delivery_manifest.json'),'READY_sha256':sha(P/'READY.json')},ensure_ascii=False))
