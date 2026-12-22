from pathlib import Path
import json,hashlib
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;BOARD=H.parents[2]
TECH=BOARD/'资料整理/全量因子指标目录_2026-12-01/technical'
def load(p):return json.loads(Path(p).read_text())
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def main():
 m=load(TECH/'source_manifest.json');catalog=load(TECH/'talib_catalog_all.json')
 commit='092329eef3c36a7d7894cede70d8c685e0673516';assert m['commit']==catalog['source_commit']==commit
 evidence=[]
 for kind in ['sma','rsi']:
  for ext in ['c','yaml']:
   p=TECH/'sources/pinned/ta_codegen/input'/kind/(kind+'.'+ext);key=str(p.relative_to(TECH))
   entry=next(x for x in m['sources'] if x['path']==key);assert bind(p)['sha256']==entry['sha256'];evidence.append(entry)
 docs=[TECH/'sources/docs'/n for n in ['rsi.md','sma.md']]
 docs_evidence=[bind(p) for p in docs]
 for p in docs:p.read_text()
 save('source_version_proof.json',dict(commit=commit,manifest=bind(TECH/'source_manifest.json'),catalog=bind(TECH/'talib_catalog_all.json'),frozen_C_yaml_hashes_match_archive=evidence,docs=docs_evidence,note='Private C exactsource + explicitsettings; no claimfullinstalled/publicwrapper compiled. Auto/compatibility configs otherthan declareddefault are not certified'))
 save('project_preprocessing_contract.json',{'version': 'TA-finite-segments-reset-warmup-v1-DRAFT', 'status': 'PROPOSED_PENDING_C_INTERFACE_AND_CONTROLLER_ADOPTION', 'layer': 'PROJECT_PREPROCESSING_NOT_RAW_TALIB_NAN_SEMANTICS', 'operation': 'invalid/nonfinite/incomplete expected-grid slot emitsmissing andseparates finite segments; kernelpersegment startfresh; rewarmSMA30/RSI15', 'source_C_equivalence': 'finite continuous acceptedinputs only; rawNaN/Inf output is not reset-equivalent', 'raw50_is_usable': False, 'real_data_applied': False, 'earlier_version': 'oldtechnical_v1 policy mayprovide reusable evidence butnotautomatic stage6 productionadoption', 'upstream_grid': 'caller mustinsert actual missingperiodslots; no internal calendar generation', 'no_new_global_timing_requirement': True})
 spec=load(H/'indicator_specs.json');spec['project_preprocessing']=load(H/'project_preprocessing_contract.json');save('indicator_specs.json',spec)
 checks=load(H/'numeric_checks.json');probe=load(H/'raw_nonfinite_full_probe.json')
 assert checks['fixture_cases']==29 and checks['check_count']==73 and probe['cases']==18
 assert all(bind(x['path'])==x for x in load(H/'inputs_before.json'))
 (H/'README.md').write_text("""# TALIB SMA / RSI 人工独立数值基准 v1

当前入口：本README、indicator_specs.json、numeric_checks.json、raw_nonfinite_full_probe.json、numeric_limitations.json、manifest.json。
状态：**PASS_REPRESENTATIVE_FINITE_CASES_WITH_DOCUMENTED_FLOAT_LIMIT**；SMA极端数值条件存在明确ISSUE，非有限原C输出不可用。等待中控独立验收，未接真实数据。

## 原版本与默认值

绑定TA-Lib源码commit092329eef3c36a7d7894cede70d8c685e0673516，C/YAML逐文件hash与冻结source_manifest一致。SMA和RSI均来自这一个版本，不混用较早发行版。

| 函数 | 默认period | 接受范围 | lookback | 首输出所需连续bar | 首输出0基位置 |
| --- | ---: | --- | ---: | ---: | ---: |
| TALIB::SMA | 30 | 1..100000 | 29 | 30 | 29 |
| TALIB::RSI | 14 | 2..100000 | 14 | 15 | 14 |

compatibility=DEFAULT(0)、unstable=0、Auto OFF。固定两个源码片段无compatibility分支，不导入旧MetaStock seed。TA_Initialize清零global和TA_UNSTABLE宏资料保留于input bindings；测试shim固定unstable0，仅证明这一配置，不证明其他global设置。私有C无完整公共API参数验证，oracle按YAML范围拒绝非法period。

环境Python3.12.6无talib包。使用已存在Apple clang17编译冻结两段C的最小shim，没有安装库或切换发行版。命令带-O2、-fno-fast-math、-ffp-contract=off，真实编译命令/退出见compile_receipt.json。它是绑定的源码参考，不宣称完整已安装TA-Lib API的一切行为。

## 独立oracle与手算

oracle.py不导入生产实现或旧RSI计算器。输入先按实际IEEE double值转Fraction：
SMA每个完整窗口重新精确求和，不用原C滚动subtotal；
RSI以种子和指数衰减的展开加权和精确求值，不沿用原C逐步浮点状态递推。
这是小规模独立基准，非全市场生产计算框架，RSI展开算法不适合无界大表。

RSI种子用period个涨跌的简单均值，后续Wilder权重。默认14需要15个连续bar，全平为50，单边上涨100、下跌0，零变动对gain/loss均加0。冻结版本用total>0精确判断，没有旧固定epsilon带；小价格量纲不能误归为全平。较早至0.8.1全平为0的语义不混入当前版本。

手算见hand_examples.json：SMA30对1..30为465/30=15.5；明确标记非默认period3的RSI序列10,12,11,14,14,13,15，种子gain=5/3、loss=1/3、RSI=250/3，后续平移仍250/3，下一次下跌为2000/33，再上涨为235/3。

29个人工案例，683个有限输出，73项检查通过，最大绝对差约2.13e-14。固定math.isclose绝对/相对容差均1e-12，没有为极端失败例放宽容差。涵盖趋势、全平、零输入/零变动、短窗、手算、分组调用重置、缺失/Inf/未满bar、预热和追加前缀。值明细全部ARTIFICIAL，不是真实证券。

## 非有限输入必须分清两层

18个实际C探针覆盖SMA/RSI、NaN/+Inf/−Inf，分别置于索引0/5/35，随后仍有真实的人工有限尾段。raw_nonfinite_full_probe.json完整保存C输出和有效性标记。

原C实测：
- SMA受污染后保持非有限，Inf移出累计状态时还可变NaN，并不自动按窗口恢复。
- RSI的NaN通常使后续输出50；+Inf在首输入时可让随后一直输出0；−Inf进入已预热递推时先0再50。
- 所有受污染后的原C输出都标raw_output_usable=False，即使是有限0/50，也不是有效指标，更不是可用评分。
- 这些是本次精确片段的非有限输入实测行为，不推断成所有TA-Lib版本/包装器的承诺。非有限值不属于本基准声明的有效内核输入域。

项目预处理版本TA-finite-segments-reset-warmup-v1-DRAFT尚待C接口和中控采用，不是已生效生产默认。其政策是先拒绝非有限或明确invalid/incomplete bar、分段重启，再重新预热：SMA30个连续bar、RSI15个连续bar。缺口槽保留，不能drop后压缩。oracle输出None及原因。该reset语义是项目计算版本，不冒充原C自动恢复。上游必须按真实预期period插入缺口槽；本oracle不负责交易日历重建。

第一次补探针曾把原C RSI污染后统称50，遇首值+Inf断言失败。原脚本和失败说明保留于probe_nonfinite_attempt1.py及nonfinite_probe_attempt1_issue.json；已改为18例逐点实测，源C和oracle均未因此改动。

## SMA浮点限制

人工正数序列[1e16]后接60个1，默认SMA30，在0基索引30时正确窗口均值为1，而原C输出1/30。原浮点rolling subtotal丢失的小量会在大值离窗后继续留下误差，超过既定容差。

这是已确认ISSUE（numeric_limitations.json），不是正常案例通过可抹掉的结论。未读取真实数据判断暴露程度，不能宣称已解决。后续接入应明确数值条件/代表实际范围验证；若改用高精度或重新求和，需要单独版本与批准，不能无声换原源码实现。原版本复现与数学精确均值应分开验收。

## 频率、分组及后续数据合同

周/月案例在35个明确人工period上，从各period close重新计算SMA30和RSI14。period是输入bar单位；不是固定日数。示例period14的周RSI约51.4286而同周平均日RSI约43.6178，月平均日RSI也不同。详见frequency_recompute_examples.json。

这些是人工分组，非真实交易日历或完整性证据；没有机械要求每个指标做三频，也没有重建生产合成接口。实际接入须复用已验频率bar合同，按证券/版本隔离连续历史；分区边界不能无故重置，同一证券也不能跨缺口压缩。分组人工A/B分别调用，只证明纯函数调用无状态泄漏，不宣称生产分组调度已验。

数据时点、快照、复权基准、available<=signal、未满period与native identity由阶段5签收合同及C接口审查承担。本批库/公式一致性不证明这些条件，未读取付费行情body，未算真实证券值，未做IC/分组效果/回测。阶段7/8仍锁定。阶段5 guard未改。

## 可复现命令与交付

从项目根执行：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/run_checks.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/probe_nonfinite.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/finalize.py

纯函数调用：oracle.evaluate("SMA", values)或oracle.evaluate("RSI", values)，可显式period、valid_mask；结果含values、reasons和window_units。exact可取得Fraction结果。仅适用于小型独立验证，不是生产接口替代。

真实命令、Python/编译器版本和退出见environment/compile_receipt/completion。全部输入metadata hash前后不变，source_version_proof补核归档hash。manifest绑定本批脚本、人工输入输出、源码shim与参考dylib。当前无后台作业，无外部模型、下载或生产写入。完成后冻结等待中控，不进入真实行情计算或第7/8步。
""")
 save('completion.json',dict(status='DELIVERED_REPRESENTATIVE_PASS_WITH_SMA_NUMERICAL_ISSUE',representative_cases=29,representative_finite_values=683,representative_checks=73,raw_nonfinite_cases=18,source_hash_checks=4,commands_exit0=['run_checks.py','probe_nonfinite.py','finalize.py'],initial_nonfinite_assumption_failure_preserved=True,real_paid_data_body_reads=0,real_security_values=0,effects=0,external_models=0,background_jobs_started=0,stage5_guard_changed=False,stage7_8_authorized=False,at_utc=datetime.now(timezone.utc).isoformat()))
 own=[bind(p) for p in sorted(H.iterdir()) if p.is_file() and p.name!='manifest.json']
 save('manifest.json',dict(version='B-stage6-TA-representative-oracles-v1',status='FROZEN_PENDING_CONTROLLER;SMA_FLOAT_LIMIT_ISSUE',files=own,file_count=len(own),source_commit=commit,oracle_version='ta-independent-fraction-window-closed-form.1',controller_signoff=None,stage6_real_data_computation=False,stage7_8_locked=True,self_excluded=True))
 print(json.dumps(dict(status='PASS_DELIVERY_WITH_DOCUMENTED_SMA_ISSUE',files=len(own),source_commit=commit)))
if __name__=='__main__':main()
