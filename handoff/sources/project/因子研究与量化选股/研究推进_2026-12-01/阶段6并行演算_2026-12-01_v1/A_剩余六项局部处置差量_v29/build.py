from pathlib import Path
import json,csv,hashlib,os
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究');R=ROOT/'因子研究与量化选股';P=R/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';M=R/'中控/新中控接手_2026-12-01';H=Path(__file__).resolve().parent
inputs=[]
def load(p):
 b=p.read_bytes();inputs.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),role='EXISTING_DEFINITION_OR_CONTROLLER_METADATA'));return json.loads(b)
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
f=load(M/'财报五项核心输入缺口中控裁定_v1.json');age=load(M/'JKP年龄定义及局部输入缺口中控裁定_v1.json');a28=load(M/'目标池公司起点元数据中控验收_v1.json');a26=load(P/'A_JKP年龄定义与支持裁定_v26/source_definition.json');defs=load(P/'D_余七项核心与总体方案_v21/seven_dispositions.json');coverage=load(M/'当前533计算验收覆盖_v52.json')
expected={'JKP153:cop_at','JKP153:cop_atl1','JKP153:niq_at_chg1','JKP-EXT251:eqpo_gr1a','JKP-EXT251:eqpo_gr3a','JKP153:age'}
records=coverage['records'];ids=[x['source_id'] for x in records];assert len(ids)==len(set(ids))==533 and expected<=set(ids)
d={x['source_id']:x for x in defs['rows']};rows=[]
for sid in f['source_ids']:
 src=d[sid];family='INCOME_BASIS_BRIDGE' if sid.startswith('JKP153:') else 'GROSS_REPURCHASE_CASH'
 if 'cop_' in sid:
  gap='NI_x 主分支的 IB / NI−XIDO / PI−TAX−minority 收益归属及非常/终止经营口径未闭合；unknown primary 不等于 SQL NULL，不能强迫走资产负债表 fallback。'
  can='可消费已验 native EBITDA、RND、CFO、资产及部分营运资本组件；可支持这些原生组件/独立诊断，不等于原 COP 已算。'
  cannot='不能签收原 COP/AT 或 COP/lag12(AT)，不直接采用 parentNI proxy。'
  substitute='parent netNI 身份恒等式不证明原 NI_x 所需会计口径；补 debtc/debtnc 只可能帮助次级资产负债表分支，不能绕过主分支优先级。gp−sgna 也不自动等于作者 COP。'
  restore='给出具体可核验的税后利润归属/非常及终止经营桥、字段符号与 coalesce 顺序；随后复用已验组件，在主分支确为合法缺失时才接 fallback，并验证窗口/时间和数值。'
 elif 'niq_' in sid:
  gap='原单季度 IBQ（非常项之前利润）角色未被当前 NI6 归属/终止经营组件证明。'
  can='可消费已验 native 季度 parent/consolidated/common NI 及归属诊断；资产和季度时序组件可复用。'
  cannot='不能把 native netinc 或 netinc±netincdis 改名 IBQ；不能签收原 niq_at_chg1。'
  substitute='parent/consolidated/common/NCI/discontinued/preferred 的现有恒等式不等于 IBQ 的税后非常项口径；年度或 TTM NI 也不是单季度 IBQ。'
  restore='建立带税后范围、归属与符号的具体 IBQ 兼容桥，再验 AR 单季、t−3/t−15 资产、12月差分及原 count/正资产条件；不为重做 NI6 诊断重扫。'
 else:
  gap='EQPO 需要发行人 gross stock repurchase cash（PRSTKC/PURTSHR 兼容）及兼容股息；当前已证14表字段不能识别总回购。'
  can='可消费 ncfcommon 净发行/回购现金、ncfdiv 及资产，支持已另名的 net-payout 用途；不是 gross EQPO。'
  cannot='不能签收原 EQPO 的12或36月变化/当期资产；不从净额、股数变化或个人交易倒造总回购。'
  substitute='同一净现金可对应不同规模的同时发行与回购，abs/负部不能恢复 gross；持仓是投资者组合，insiders是个人交易，actions/价格/成交量不提供发行人 gross 回购现金。'
  restore='取得明确兼容的发行人 gross 回购/股息披露字段，核实体、单位、财政期、版本和可用时钟，再验12/36月 count/正资产/缺失分支；当前不授权购买、下载或新提取。'
 rows.append(dict(source_id=sid,source_version=src['source_version'],state='LOCAL_CORE_INPUT_HOLD_NUMERIC_NOT_ACCEPTED',gap_family=family,exact_formula_core=src['core'],core_gap=gap,current_package_supported_uses=can,current_package_unsupported_uses=cannot,why_substitutes_not_equivalent=substitute,recovery_conditions=restore,definition_evidence=src['formula_and_exact_source_refs'],source_file_code_refs=src.get('prior_mapping',{}).get('code_lines',[]),disposition_evidence=[str(M/'财报五项核心输入缺口中控裁定_v1.json'),str(P/'D_余七项核心与总体方案_v21/seven_dispositions.json')],same_existing_fields_reextract_resolves=False,proxy_adopted=False,numeric_pass=False,new_execution_permission=False))
rows.append(dict(source_id='JKP153:age',source_version='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be',state='LOCAL_CORE_HISTORY_ASSOCIATION_HOLD_NUMERIC_NOT_ACCEPTED',gap_family='COMPANY_HISTORY_ASSOCIATION_AND_ORIGIN',exact_formula_core=age['formula'],core_gap='尚无已采用的历史公司↔类股关联及完整公司来源起点；当前 CIK/日期关系候选和报价起点已核，但不是历史 issuer bridge。年度公司起点未投影/验证。',current_package_supported_uses='可支持2590目标的当前公司候选、2902成员来源起点/左截断和关系状态诊断；35早期直接关系候选保留，非全公司历史覆盖。原生证券观察月龄为另名用途，不能替代本定义。',current_package_unsupported_uses='不能用2026当前或目标日后关系回填2020公司；不能自动PhaseB；不能把缺公司输入假成SQL NULL触发security fallback；不宣称IPO/公司成立日期。',why_substitutes_not_equivalent='observed-row count不等零起点日历月差；类股首次报价不必等公司最早来源；firstquarter不等最早年度财报；无需原厂商同名permco/gvkey，但公司语义与时间关联仍必要。',recovery_conditions='先采用明确本地公司与时间政策，逐候选处理当前/早期/未来/未验证关联与左截断；再另授权最小年度日期投影，核公司最早报价/年度覆盖及原第三来源差异；冻结具名版本后独立数值验收。不得为解除held造证券proxy。',definition_evidence={'path':str(R/'资料整理/全量因子指标目录_2026-12-01/literature/sources/jkp/src/jkp/data/aux_functions.py'),'lines':[7159,7228],'source_definition_receipt':str(P/'A_JKP年龄定义与支持裁定_v26/source_definition.json')},metadata_support=a28,disposition_evidence=[str(M/'JKP年龄定义及局部输入缺口中控裁定_v1.json'),str(M/'目标池公司起点元数据中控验收_v1.json')],same_existing_fields_reextract_resolves=False,proxy_adopted=False,numeric_pass=False,new_execution_permission=False))
assert len(rows)==6 and {r['source_id'] for r in rows}==expected and all(not r['numeric_pass'] and not r['proxy_adopted'] for r in rows)
save('six_local_dispositions.json',dict(version='A29_SIX_LOCAL_DISPOSITION_DELTA_V1',status='PROPOSED_SCOPE_HANDOFF_INHERITS_CONTROLLER_LOCAL_HOLDS',rows=rows,scope_denominator=533,coverage_increment=0,original_sourceIDs_removed=0,all_data_ready_does_not_imply_formula_executable=True,controller_signoff=None))
cols=['source_id','state','gap_family','exact_formula_core','core_gap','current_package_supported_uses','current_package_unsupported_uses','why_substitutes_not_equivalent','recovery_conditions']
with (H/'six_local_dispositions.csv').open('w',newline='') as out:
 w=csv.DictWriter(out,fieldnames=cols);w.writeheader();w.writerows({k:r[k] for k in cols} for r in rows)
save('scope_validation.json',dict(status='PASS_METADATA_DISPOSITION_COVERAGE',sourceIDs=sorted(expected),unique_rows=6,original533_IDcount=len(ids),removed_sourceIDs=[],numeric_promotions=[],new_proxies_adopted=[],financial_rows_match_root_exact_five=set(f['source_ids'])==expected-{'JKP153:age'},baseline_reference='coverage_v52 is a pinned historical526/7 state; this six-item overlay does not settle the seventh(BetaTailRisk) or replace later controller status',original_scope_preserved=True,body_reads=0,factor_computations=0,downloads=0,effect_tests=0))
save('input_manifest.json',dict(inputs=inputs,metadata_bytes=sum(x['bytes'] for x in inputs),read_scope='existing controller receipts and definition metadata only',no_numeric_payload_read=True))
(H/'README.md').write_text('''# 剩余六项局部处置差量

**结论：533 是保留的来源定义登记范围，不是 533 个已具备完整配方输入、已算正确或有效的 alpha。** 本次只继承已有中控裁定，六项均保持局部 held；新增数值通过 0、删除来源 0、采用 proxy 0。不回退公共清洗验收，也不阻断其他独立可计算项。

| source ID | 确切核心缺口 | 当前数据可支持的部分 |
|---|---|---|
| JKP153:cop_at | 原 NI_x 主利润口径与优先 fallback 未闭合 | EBITDA/RND/CFO/资产及部分营运资本组件 |
| JKP153:cop_atl1 | 同上，另有 lag12 正资产条件 | 同上及已定义窗口组件 |
| JKP153:niq_at_chg1 | 单季度 IBQ 兼容税后/归属口径未证 | native NI6 归属诊断、季度资产时序 |
| JKP-EXT251:eqpo_gr1a | 发行人总回购现金，不能从净融资识别 | 已另名的 net-payout/资产用途 |
| JKP-EXT251:eqpo_gr3a | 同上，36月变化不改变输入缺口 | 同上 |
| JKP153:age | 历史公司关联和公司最早来源覆盖未采用 | 已验当前候选/关系日期/报价起点及左截断元数据 |

逐项公式、为何替代不等价、恢复条件和绝对证据链接在 six_local_dispositions.json/csv。COP 的未知主分支不能假成 NULL 以绕到余额 fallback；增加债务列不会修复这件事。NI/终止经营的简单加减不能自动变 IBQ。净发行现金、股数或个人交易无法唯一恢复发行人 gross 回购。证券观察月龄与公司日历年龄是不同量，供应商 ID 同名并非必要条件，但历史公司语义关联必要。

A28 的35个早期关系目标只是候选，263个仅未来关系、2288个仅当前CIK、4个CIK未验证的状态保留；2902成员资料已核不等历史桥通过。没有自行启动年度日期投影或 Phase B。

本包为六项差量，不另造完整研究状态。引用的 coverage_v52 是526/7的历史绑定；第七项 BetaTailRisk 不属于本六项，不在此裁定，也不据旧总数覆盖中控后续状态。533完整ID集已检查，本包六ID全部在册，无缩分母。

执行：项目 `.venv-qlib/bin/python <本目录>/build.py`。只读6份已有裁定/定义JSON，未读行情、财报、行动原表、付费trace或因子结果；0新body、0下载、0因子/效果计算。交付供中控最终scope验收，不自签阶段完成。在任何单因子预测能力、IC/RankIC、分组收益或回测效果测试开始前停止。
''')
save('execution_receipt.json',dict(actual_exit=0,PID=os.getpid(),command=str(ROOT/'.venv-qlib/bin/python')+' '+str(Path(__file__).resolve()),operation='metadata merge and structural checks only',new_data_body_reads=0,numeric_factor_computations=0,effect_tests=0,formal_state_modified=False,old_frozen_modified=False))
files=[]
for p in sorted(H.iterdir()):
 if not p.is_file() or p.name in ['delivery_manifest.json','DELIVERY_READY.json']:continue
 b=p.read_bytes();files.append(dict(relative_path=p.name,path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
save('delivery_manifest.json',dict(files=files,file_count=len(files),status='FROZEN_FOR_CONTROLLER_SCOPE_REVIEW',controller_signoff=None))
p=H/'delivery_manifest.json';b=p.read_bytes();save('DELIVERY_READY.json',dict(status='DELIVERY_FROZEN',manifest=str(p),sha256=hashlib.sha256(b).hexdigest(),bytes=len(b),file_count=len(files),controller_signoff=None));print(json.dumps(dict(exit=0,PID=os.getpid(),files=len(files),manifest_SHA256=hashlib.sha256(b).hexdigest(),input_metadata_bytes=sum(x['bytes'] for x in inputs))))
