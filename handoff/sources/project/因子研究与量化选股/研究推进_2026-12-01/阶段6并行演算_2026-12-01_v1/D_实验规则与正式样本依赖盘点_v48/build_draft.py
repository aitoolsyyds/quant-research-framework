"""D48 metadata-only draft. No numerical data, result values or evaluation imports."""
from pathlib import Path
import json,hashlib,datetime,collections,resource,os
H=Path(__file__).resolve().parent;B=H.parent;ROOT=B.parents[2];R=ROOT/'因子研究与量化选股';C=R/'中控/新中控接手_2026-12-01';reads=[];cache={}
def load(p):
 p=Path(p)
 if p not in cache:
  b=p.read_bytes();cache[p]=b;reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()})
 return json.loads(cache[p])
def save(name,x):(H/name).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def ref(path,pointer='',scope=''):
 p=Path(path);return {'path':str(p),'json_pointer_or_section':pointer,'scope':scope}
current=load(C/'当前计算验收版本.json');auth=load(R/'中控/首轮实验已授权配置_v1.json');frozen=load(C/'首批正式冻结收据_v1.json');stop=load(C/'单因子有效性测试前停止_用户最新指令_v1.json');stage=load(C/'新流程阶段标准_v2.json')
case=load(B/'D_统一REAL分批运行_v47/run_plan.json')
ids=case['source_ids'];assert len(ids)==len(set(ids))==527
placebo_names='AssetGrowth_q CapTurnover CapTurnover_q ChNCOA DelSTI GPlag GPlag_q GrGMToGrSales GrSaleToGrReceivables OPLeverage_q OperProfRDLagAT OperProfRDLagAT_q currat depr pchcurrat pchdepr pchgm_pchsale pchquick pchsaleinv quick rd_sale rd_sale_q salecash saleinv salerec sgr sgr_q'.split();placebos={'OSAP:2026.10:'+x for x in placebo_names};assert len(placebos)==27 and placebos<=set(ids)
index=[]
for s in ids:
 if s in placebos:role='OSAP_DECLARED_PLACEBO_NOT_AUTOMATIC_NEGATIVE_CONTROL'
 elif s.startswith('OSAP:'):role='OSAP_PUBLISHED_PREDICTOR_NATIVE_VERSION_CANDIDATE'
 elif s.startswith('JKP'):role='STOCK_CHARACTERISTIC_NATIVE_VERSION_CANDIDATE'
 elif s.startswith('FORMULAIC101:'):role='FORMULAIC_STOCK_EXPRESSION_CANDIDATE'
 elif s.startswith('QLIB:'):role='MODEL_INPUT_FEATURE_FAMILY_NOT_ONE_ALPHA'
 elif s.startswith('TALIB::CDL'):role='DISCRETE_PATTERN_EVENT_NOT_CONTINUOUS_RANK_BY_DEFAULT'
 else:role='TECHNICAL_FEATURE_OR_ESTIMATOR_TOOL_ROLE_TO_SELECT'
 batch=next(b for b,f in case['families'].items()if s in f['source_ids'])
 index.append({'source_id':s,'family':batch,'planning_role':role,'role_status':'PLANNING_CLASSIFICATION_FROM_EXISTING_METADATA_NOT_USER_APPROVAL','definition_ref':ref(R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json',"record[source_id='"+s+"']",'historical base spec; latest native version from current accepted family/API contract takes precedence'),'classification_ref':ref(R/'研究推进_2026-12-01/A_指标数据映射/support_matrix.json',"record[source_id='"+s+"'].indicator_type/root_category",'existing1153 metadata filtered to exact527; not newly rebuilt'),'formal_hypothesis_horizon_direction':'CONTROLLER_TO_FIX_PER_ACCEPTED_NATIVE_VERSION_BEFORE_EFFICACY','full_history_production':'NOT_PROVEN_BY_FIXED_CASE_ACCEPTANCE','current_status':'FIXED_SCOPE_NUMERIC_ACCEPTED_NOT_EFFICACY','secondary_use':'risk exposure diagnostic possible; not automatic return alpha'if s.endswith('BetaTailRisk')else None})
assert collections.Counter(s.split(':')[0]for s in ids)=={'OSAP':65,'TALIB':216,'JKP-EXT251':108,'JKP153':57,'FORMULAIC101':39,'QLIB':42}
# Observed metadata counts from bounded schema exploration, not a second full source scan.
types=[('stock_characteristic_or_raw_indicator_not_portfolio_return',108,'CHARACTERISTIC'),('stock_characteristic_not_portfolio_return',57,'CHARACTERISTIC'),('OSAP逐股Predictor；Sharadar重算另立版本',38,'PREDICTOR_CANDIDATE'),('OSAP逐股Placebo；Sharadar重算另立版本',27,'PLACEBO_REPLICATION_OR_EXPLORATORY'),('daily_stock_expression_not_validated_return_or_portfolio',39,'EXPRESSION_CANDIDATE'),('模型输入特征族（保留所有列/窗口变体）',42,'MODEL_FEATURE_FAMILY'),('离散形态事件',61,'EVENT_STUDY_CANDIDATE'),('动量/振荡/趋势状态',65,'TECHNICAL_STATE_FEATURE'),('趋势/通道/止损状态',37,'TECHNICAL_STATE_OR_EXECUTION_TOOL'),('量价/资金流描述',14,'LIQUIDITY_OR_VOLUME_FEATURE'),('描述统计/估计',14,'ESTIMATOR_OR_CONTROL'),('波动或区间描述',11,'RISK_OR_VOLATILITY_ESTIMATOR'),('周期/滤波状态',8,'STATE_FILTER_TOOL'),('价格描述/变换',6,'PRICE_TRANSFORM_TOOL')]
assert sum(x[1]for x in types)==527
role_methods={
'CHARACTERISTIC':('先固定经济方向、月格/ARQ-ART/历史cohort，再作横截面预测检验；风险类可加暴露诊断','月度1日历月主目标、3/6月诊断可作为兼容旧框架的起点，逐ID确认；不是旧规则全局已批准'),
'PREDICTOR_CANDIDATE':('仅对已采用native定义固定假设后评估排名/分组；不声称原作者同数据等价','沿原source频率/窗口，预测期限独立选择；月度方案可参考旧两因子'),
'PLACEBO_REPLICATION_OR_EXPLORATORY':('保留作者Placebo标签，单列复现或探索族；不预设必失败，也不自动作为确认性alpha','与机制相符的同样本对照；不把作者Placebo当随机零信号'),
'EXPRESSION_CANDIDATE':('日频完整历史rankpool/非输出池、预定输出归一化后横截面检验','日频5会话主目标、1/20会话诊断为可选初稿；不得与1/3/6日历月混同'),
'MODEL_FEATURE_FAMILY':('先指定Qlib模型、训练窗、泄漏控制与naive基线；做模型增量/消融，而非42项各当一个alpha','完整列/窗口变体按注册保持；线性/岭回归可作待中控选基线，不自动启动训练'),
'EVENT_STUDY_CANDIDATE':('按有事件vs同日资格可比无事件，固定bull/bear方向和重叠事件；大量合法0不当缺失','日频5会话主目标、1/20诊断可选；事件样本下限另定，不能套100分数通用门槛'),
'TECHNICAL_STATE_FEATURE':('先固定取值/方向/阈值用途，必要时按证券价格尺度归一；预测检验仅用于明确策略假设','保持native日频seed/prefix；预测期限可从5/20会话中事前选择，勿事后找赢家'),
'TECHNICAL_STATE_OR_EXECUTION_TOOL':('均线/通道/止损状态默认工具；若做预测必须先定义price-relative变换或crossing规则','工具本身不强制IC/Q5-Q1；止损工具未来需要执行端模拟，非本轮授权'),
'LIQUIDITY_OR_VOLUME_FEATURE':('流动性/资金流特征可测预测或容量，但二者目标/成本分开','日/月评分与预测期限按source单位定义；缺成交成本不妨碍毛研究但不称可交易'),
'ESTIMATOR_OR_CONTROL':('描述统计/回归估计量以校准、稳定、覆盖/风险控制用途为先；不是自身策略绩效','SHARPE/SORTINO等滚动描述不等于策略Sharpe；如转为预测特征另立假设'),
'RISK_OR_VOLATILITY_ESTIMATOR':('风险/区间估计校准、状态稳定/覆盖或风险暴露测试；不要求统一正IC','未来波动等校准同属效果检验，须用户恢复后且新目标合同已固定'),
'STATE_FILTER_TOOL':('周期/滤波状态、相位/seed与预热适用性先确认；有预测假设再测','保持全prefix/native差异限制；不把缺prefix重置或把相位当可比连续股票分数'),
'PRICE_TRANSFORM_TOOL':('纯价格变换是输入工具；单位/尺度/复权验证，不直接给alpha有效/无效结论','若需跨股排名先固定合理变换，不能直接用绝对价格大小宣称同尺度优势')}
save('source_scope527.json',{'status':'PLANNING_INDEX_NOT_NEW_REGISTRY','sources':index,'skip6':case['skip6'],'count':527,'numerical_denominator':533,'math_accepted_fixed_scope':527,'valid_alpha_count':None,'index_origin':ref(B/'D_统一REAL分批运行_v47/run_plan.json','source_ids/families','same527 source universe, current adoption from controller current-version file')})
save('test_type_matrix.json',{'status':'EXISTING_CLASSIFICATION_WITH_PROPOSED_METHODS','counts_evidence':'Actualmetadata schema exploration chunk aee707 from support_matrix filtered to D46 exact527; no re-scan to produce this draft','rows':[{'existing_indicator_type':t,'count':n,'proposed_role':k,'suitable_test_or_use':role_methods[k][0],'default_suggestion_not_approved':role_methods[k][1],'selection_owner':'controller routine methodology within authorised project scope; not blanket user parameter approval','execution_authorized':False}for t,n,k in types],'total':527,'reference_data_not_extra_alpha':'French RF/FF3 mask/market tail reference/calendar/eligibility are dependencies or baselines, not extra members of527; do not rank monthlyRF/dailyRF as candidate alpha','multioutput':'578default component selectors in D46 do not mean578 independent discoveries; preserve all outputs and pre-register multiplicity; current B46 remains scope authority'})
A=ref(R/'中控/首轮实验已授权配置_v1.json');F=ref(C/'首批正式冻结收据_v1.json');N=ref(C/'当前计算验收版本.json');S=ref(C/'单因子有效性测试前停止_用户最新指令_v1.json');G=ref(ROOT/'总体规划与验收标准.md','3/4/7')
rows=[]
def rule(id,topic,current_value,status,scope,action,owner,evidence,default=None):rows.append(dict(id=id,topic=topic,current_value=current_value,status=status,applies_to=scope,next_action=action,decision_owner=owner,evidence=evidence,suggested_default_not_effective=default))
rule('R01','市场/股票范围','US历史Nasdaq上市普通股；非Nasdaq100、非当前幸存名单；类股nativeID独立；排除ETF/优先/权证/单位/ADR/REIT按历史证据','已批准','项目研究范围','继续按当时资格与未知区间重建，foreign-direct-ordinary和ADR分类不能只凭标签互相替换','用户范围已定；中控落实',[A,ref(R/'中控/Sharadar首对研究方法独立裁定_v1.json','decisions.universe')])
rule('R02','当前数值验收','527支持定义/8family/102962分量键，固定202012及特定证券窗口，skip6保留','已批准','仅当前固定case计算正确性','不得扩称2010..2025全股票逐期原值、排名或截断重算已完成','中控版本采用',[N])
rule('R03','全研究期样本起止','2010-01-01..2025-12-31为旧首对实验批准期','待固定','当前527推广的日期范围','中控按因子最长历史/数据覆盖确定统一报告期与因子可用起点；缺样本保留，不为好结果选起点','中控常规方法选择',[A,F],['2010..2025可作兼容候选，不能当527已批准'])
rule('R04','预热/最小历史','按已签定义：完整日/月窗、recursive seed/fullprefix、真实财政年度/季度/4Q、count和lag分别处理','待固定','全样本生产加载范围','计算图推导每输出首个可用日及warmup；240日历月不改有效行数，12月lag不改连续两份ARY；不统一252天','中控固定、计算执行者落实',[N,ref(R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json','per-source minimum_history_source_rule/window_unit','旧基规格指针，已采用native合同更优先')])
rule('R05','评分频率/更新时间','旧首对月度；527含daily/月格/财报与历史cohort/工具','待固定','各类/各source','区分观察频率、信号计算频率、评分、调仓、持有期限；发布后沿用不代表每日新信息','中控常规方法选择',[A,N],'股票月度特征可月末评分；日技术保持原日频上下文；不机械日周月全跑')
rule('R06','公式窗口/参数/版本','当前case采用参数/角色/单位，不自动证明其他参数/全prefix全时期','已批准','当前native定义固定参数的受验分支','扩大日期/证券只移植原参数；改变参数注册新变体，不按效果择优','中控版本选择',[N])
rule('R07','预测期限','旧首对1日历月主目标、3/6诊断','待固定','当前527适当目标','由经济机制/统计依赖/输入频率选，工具可不设收益预测目标；同一参数建议不能冒充全部批准','中控常规方法选择',[A,F],'月度特征可沿1m+3/6diag；日技术/事件可5会话主、1/20diag，逐family采纳后生效')
rule('R08','时间/实际公开时点','观察日、filing day、modelclock、assumed可用与actualpublication分列；actualpub未知保持NULL','已批准','当前数据语义/合理应用原则','按用途合并native/model可用max且不未来取数；明确条件重建/保守delay版本，不能宣称严格实盘as-published','中控落实已准native时点；新实盘声明需另范围',[ref(R/'中控/Sharadar首对研究方法独立裁定_v1.json','decisions.availability/PIT_limits'),N],'沿现有明确假设可做具名回顾研究，不为无关外部身份考证全局停工')
rule('R09','未来标签与成交锚','旧经济财富收益：signal<entry<固定horizonexit；缺终值/权利不缩短、不填0；closeadj与open+cash财富单位分开','待固定','新实验标签版本/输入/截至时刻','只盘点旧label/wealth纯核；当前不能生成、载入或join标签；新完整目标还需绑定行动/终止覆盖','中控常规研究合同；真实成交属队友',[A,ref(C/'首批实验草案_v2.json','label_rules')])
rule('R10','基线','旧首对eligible-label EW与scored-label EW，报告全池缺失分母','待固定','新假设/新测试family','选择同资格同标签定义的简单基线；不能拿Nasdaq100/市场指数冒充本池或把priceindex当总财富','中控常规方法选择',[A,G],'scalar月度预测沿同池EW双基线；模型用naive/线性基线；风险工具以对应校准目标')
rule('R11','时间切分/已见历史','旧2010..2017开发/2018..2021验证/2022..2025历史留出复核，OSAP历史成绩已读','待固定','新527分批研究','不能称2022..2025完全未见；记录旧首对与作者历史暴露，拟新切分/复核措辞后由中控选择','中控常规方法选择',[A,ref(C/'首批实验草案_v2.json','training_validation')])
rule('R12','训练/标准化/泄漏','横截面当日rank可只用当时数据；任何拟合scaler/imputer/model须仅past train','已批准','通用合理检验方法约束','Qlib训练/特征选择不直接全样本fit；按实际label区间purge，CV如需embargo事前定交易时间单位','中控方法选择，执行者验证',[G,ref(ROOT/'.agents/skills/skill-quant-research/references/statistical-validation.md','Splits and leakage')])
rule('R13','成本/可交易性','旧首对为毛报价财富研究；费用、滑点、冲击、借券、成交由队友边界','缺数据','净收益/容量/执行声明','毛预测可明确gross；不能缺成本时宣称可成交净策略，净方案需双方冻结实际参数','中控与执行队友常规方案；付费/实盘另需用户批准',[ref(C/'首批实验草案_v2.json','cost_execution_boundary'),G])
rule('R14','判断标准','数值通过不等效果有效；不统一IC/Sharpe阈值、不事后翻Sign','待固定','每假设和用途','区分证据不足/与预期方向不符/无用工具用途/继续研究；统计拒绝须对应检验与不确定性，不仅凭均值符号','中控常规方法选择',[G,ref(ROOT/'.agents/skills/skill-quant-research/references/statistical-validation.md','Decision language')],'报告效应大小/区间/稳定性/覆盖和实施意义，p不单独作通过门')
rule('R15','旧统计家族','首对4主Holm+4次级Holm；双侧；月历HAC lag3，1/6敏感；3m lag6/6m lag12；min36','已批准','仅旧FIRST_PAIR_NATIVE_2010_2025_V1','不沿用为527家族校正。新family含source/component/parameter/frequency/horizon/alias和失败、未定义项，先登记再检验','中控常规方法选择',[F,ref(R/'研究推进_2026-12-01/D_首批指标计算/statistical_report_v2/frozen_report_plan.json','inference')])
rule('R16','新多重测试/依赖','527定义不等527独立alpha；Qlib多列、技术多输出、同源alias/经济概念相关','待固定','新检验集合','先分确认/探索/工具族；Holm控制有限确认族、BH等探索性FDR可选，不能事后缩族或只报最好；不声称全目录发现校正已完成','中控常规方法选择',[ref(ROOT/'.agents/skills/skill-quant-research/references/statistical-validation.md','Multiple testing')],'固定确认小族可Holm；探索大族可FDR并明确相关性假设，按实际测试类型定分母')
rule('R17','不确定性/重叠期限','不能把每股每bar当独立；保留缺期完整月/日历','待固定','按评分频率/标签重叠依赖','月度可HAC/按日期block-bootstrap；日频/事件按日期聚类或block。lag/最小样本要匹配horizon，不按旧lag3套全部','中控常规方法选择',[ref(ROOT/'.agents/skills/skill-quant-research/references/statistical-validation.md','Dependence and uncertainty')],'月度1m可lag3敏感1/6作起点；日频5session目标需匹配至少重叠跨度和敏感性，不机械固定')
rule('R18','原值/评分/归一化','保留raw/type/component/单位/版本；Sign只一次','待固定','新527评分规则','价格level/周期/风险工具不直接当可比横截面分数；每component声明oriented/score与训练期变换，原值不覆盖','中控常规方法选择',[A,N],'单scalar可采用当日fullpool average-tie percentile；其他输出先定义用途/变换，不统一套')
rule('R19','缺失/HELD/未知','真SOURCE_NULL、HELD资格/质量/时点未知、REJECTED分开；0是合法值，不静默drop键','已批准','输入与计算交接状态','预测检验前固定eligibility→input→raw→score→label流失链；HELD不当0/真NULL，缺未来标签不删合法score','中控落实及分实验门槛选择',[N,G],'保留每期完整参考池和输出分母；仅按预定明确条件筛选数学域')
rule('R20','分组/并列/minobs','旧5组、tie_split阻spread、min100scores/80pairs/10labelpergroup/0.8coverage','待固定','新各类检验','离散61蜡烛以事件组为优先，不为凑5组拆同值；连续候选才适用分位组，阈值事前固定不为结果降门槛','中控常规方法选择',[A],'连续月度可沿旧门槛作运行充分性初稿，事件/风险/模型不适用同一门槛')
rule('R21','稳健性/归因','旧paired-history/zero-volume报价视图；行业/规模PIT、成本不能因旧字段存在概括通过','待固定','新用途/分时期/行业规模频率','只选可支持且事前声明的视图；行业/规模未就绪则局部缺数据，不捏造暴露或对无关纯价用途全局hold','中控常规方法选择',[ref(C/'首批实验草案_v2.json','missing_outcome_diagnostics'),G])
rule('R22','6个缺数据定义','eqpo_gr1a/eqpo_gr3a/age/cop_at/cop_atl1/niq_at_chg1本轮skip','缺数据','原533中6条，不计有效alpha','保留原分母和原因；不NI=IBQ、不净额倒推gross、不native观察月龄代issuerIPO年龄；本轮不补数','用户已准跳过、中控保持范围',[N,ref(B/'D_统一REAL分批运行_v47/run_plan.json','skip6')])
rule('R23','保留用户批准事项','新市场/股票范围、付费服务/数据或外部发送、权限ACL、实盘交易/发布不由常规方法自动授权','待固定','任何范围扩大时','展示具体影响并由用户明确批准；不是要求用户逐个复批已授权的统计常规参数','用户保留批准事项',[ref(ROOT/'AGENTS.md','Default connected-tool authorization/授权与等待确认')])
rule('R24','用户有效性前停止','旧可启动效果状态被后续停止要求覆盖；current efficacy_authorized_to_start=false','已批准','当前所有527与后续检验','只交草案/依赖，不生成或载入未来标签、不启动IC/RankIC/分组/回测；准备完成由中控汇报并等待用户明确恢复','用户恢复有效性是保留边界，不因中控方法选择自动恢复',[S,N])
rule('R25','Notion流程状态','主控报告3.1..3.8未勾；6.1/6.2已勾；6.3..6.8未勾，6.4/6.8全评分日/截断重算未完成','已批准','工作进展记录，不是检验参数','区分归档清洗已验/用途PIT有条件/固定公式样例已验/全研究期尚未生产；本轮不改勾','中控维护唯一正式状态',[{'kind':'CONTROLLER_MESSAGE_LIVE_NOTION_READ','page':'42869e23-df9f-80f1-9776-ebb158d0e17f','last_edit':'2026-12-02T04:42Z','directly_read_by_D48':False}])
save('rule_matrix.json',{'status':'PROSPECTIVE_DRAFT_NO_EFFICACY_EXECUTION','rows':rows,'count':len(rows),'authority_policy':'已批准均限定applies_to；建议由中控在已授权范围内事前选取/版本化，不冒充用户新批准；范围扩大和效果恢复边界保留','unknown_parameters_frozen':False})
# Concrete reuse/extension plan. Existing fixed engine stays fixed; no new engine/platform.
deps=[
('P1','B46组合API/8family复用','固定202012已验。最小扩展为显式requests(period,ids,parameters)+prepared-contextFactory/scope，保留原entry固定模式不修改scope绕过','泛日期证券入口与实际全部requiredkeys尚未生产/验收；不能拿查询旧结果充calculate','先metadata参数化设计→人工多日/多证券/截断边界→有界真实跨日期→各需完整期生产，均属计算正确性，尚非效果'),
('P2','历史资格/日历与因子warmup','复用Stage5 current typed/qualification/context接口，一次共享必要字段投影，按source图推导最早asof；不再全局清洗','全期源/quality/identity/actual与assumed clock与nonreliance必须逐用途绑定；数据全表clean不是用途PIT全过','先写exact年度/月度reference+output pool manifest/readset预算，完整historypool不缩为输出target'),
('P3','TA-Lib/已验技术纯核','优先复用当前native/TA-Lib/pinned组件与既有特征约定，不安装新版替换；递归一次prefix→多端点流式state，可验证截断前缀一致','不能用不同library默认seed/WMA/FIR/窗口舍入替代已验project版本；Qlib环境没有TA-Lib不代表全项目没有','从当前有效组件元数据定位其已验环境/版本，先small synthetic then scoped actual; 不新增统一数学引擎'),
('P4','Qlib原有feature/model工具','环境pyqlib0.9.7；可复用D.features/既有feature纯组件与DataHandler的时间分段、Recorder/SignalRecord、后续分析工具（适配后才运行）','没有已验Sharadar→Qlib完整provider/units/status/PIT桥、全527全期panel；默认Qlib表达式/Alpha158参数不覆盖原project值','提供预计算typed panel到既有工具的薄适配、按训练窗processor和状态sidecar；不在本轮init/provider fetch/train/analysis'),
('P5','财务162/历史2','复用已准native reader+supplied fiscal月格/年季4Q；共享lookup indexed once/asof；历史2各5rank/12RD池按自己asof再carry','原作者Compustat/IBQ/FX/at_x fallback未证限制保持；全期native用途适配需事实可用与revision/nonreliance逐字段','按实际source角色/单位与会计期取必要column并有界共享；不重复每source扫描，不缓存旧factor答案'),
('P6','Age/FAM/Beta完整参考域','复用已验native policy和共享月度历史/全参考tail算法；缓存中间输入而非最终Beta值','FirmAge是vendor观察月龄非IPO；FAM/Beta price-index非总财富/CRSP；单2590输出池非完整16969参考域','按每期历史reference census/clock完整供给；120观测行先截再筛/min72，未知status局部或月级held按原policy'),
('P7','财富/标签与统计核（仅依赖盘点）','旧C财富、单独labels以及D统计纯核/HAC/Holm可作为经版本复核的再利用候选','旧首对输入/价权版本与最新Stage5用途不自动等价；不得读取或重跑旧labels/报告结果作新scope准备答案','本轮只引用config/code；恢复效果后才按新合同生成和join，标签保持独立，fullscore资格不按future删'),
('P8','结果/评分交接','沿B46字段/组件原值exact类型、nativeID、clock/actualunknown和版本；typed分part+只读查询已有','当前102962casekey不是192月全池scorepanel；没有current527全研究期排名评分完成证据','只增生成完整期FeatureRow→score adapter，不覆盖raw；符号时点侧表、空批/漏批/HELD分母明示')]
save('minimal_adaptation_dependencies.json',{'status':'PLAN_ONLY_NOT_IMPLEMENTED_NOT_GENERAL_DATE_CERTIFICATION','rows':[{'id':i,'existing_reuse':name,'minimum_adaptation':reuse,'remaining_gap':gap,'next_bounded_action':action}for i,name,reuse,gap,action in deps],'environment_observed':{'python':'project .venv-qlib','pyqlib':'0.9.7','numpy':'2.5.5','pandas':'3.1.1','pyarrow':'26.0.1','scipy':'1.18.1','TA-Lib':'NOT_INSTALLED_IN_THIS_ENV_ONLY','statsmodels':'NOT_INSTALLED_IN_THIS_ENV_ONLY','method':'importlib.metadata only, no engine loaded or data fetched','other_component_env':'not queried this task; no claim absent project-wide'},'no_new_platform':True})
save('evidence_manifest.json',{'read_control_files_this_build':reads,'metadata_bytes_this_build':sum(x['bytes']for x in reads),'earlier_exploration_budget_issue':'metadata_budget_issue.json','other_prior_read_metadata':[{'path':str(R/'研究推进_2026-12-01/A_指标数据映射/support_matrix.json'),'bytes':9579535,'sha256':None,'hash_note':'not rehashed; existing classifications actually read during earlier metadata exploration; source path/fields and native tool chunks retained in budget issue'},{'path':str(R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格_v1/numerical_specs.json'),'bytes':20046480,'sha256_reused_from_read_spec_overlay':'ed893650100f7f8e03c0e13476c248da8e3f82679906ca113cd3742e5d364db9','hash_recomputed':False},{'path':str(B/'D_REAL统一计算入口_v46/catalog.json'),'bytes':2117351,'sha256_reused_from_frozen_D47_codepin':'3fd9f3eb4ac4889f7a245751559dd7fbfd3562024a85c7ff5efe06b79faa3e6e','hash_recomputed':False}],'skill':'quant-research + statistical-validation reference read, principles only not new project approval','experience_release':'7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919','experience_revision':1,'adopted_experience_ids':['BASE-RESPONSE-STYLE'],'no_Beacon_configuration_claim':True})
checks={'source_count':len(index),'unique_source_count':len({x['source_id']for x in index}),'skip_disjoint':not set(ids)&set(case['skip6']),'scope_533':len(ids)+len(case['skip6'])==533,'classification_counts_sum':sum(x[1]for x in types),'role_counts':dict(collections.Counter(x['planning_role']for x in index)),'rule_rows':len(rows),'every_rule_has_owner_scope_evidence':all(x['decision_owner']and x['applies_to']and x['evidence']for x in rows),'unknowns_not_frozen':True,'native_PID':os.getpid(),'native_exit':0,'RSS_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'numerical_body_reads':0,'old_result_value_reads':0,'labels_generated_or_read':0,'mathematical_factor_calls':0,'efficacy_runs':0,'budget_pass':False,'status':'DRAFT_CONTENT_READY_WITH_RESOURCE_ISSUE_NOT_EXPERIMENT_FREEZE'}
assert all(checks[k]for k in ['skip_disjoint','scope_533','every_rule_has_owner_scope_evidence'])
save('validation.json',checks)
print(json.dumps({'PID':os.getpid(),'source_count':527,'rule_rows':len(rows),'taxonomy_rows':len(types),'numeric_reads':0,'budget_pass':False}))
