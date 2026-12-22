"""只装配资料卡及覆盖索引。不执行任何因子/行情/回测代码。"""
from pathlib import Path
import csv,json,hashlib,ast,re,collections,sys
OUT=Path(__file__).resolve().parent
ROOT=next(p for p in OUT.parents if (p/'总体规划与验收标准.md').exists())
DATA=ROOT/'因子研究与量化选股/数据备份'
DICT=DATA/'因子词典整理/完整因子词典.json'
DOC=DATA/'OSAP_2026.10/公开数据/SignalDoc.csv'
CODE=DATA/'OSAP_2026.10/公式源码/解压源码/CrossSection-9f053398c4995651d822e90d81526d0644c6f3e5'
SPEC=ROOT/'因子研究与量化选股/outputs/REF_REDACTED/接入规格/candidate_intake_v1.0.0.json'
COMMIT='9f053398c4995651d822e90d81526d0644c6f3e5'
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def write(name,obj):(OUT/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
def source(p):
 return dict(local_path=str(p),sha256=sha(p),url='https://github.com/OpenSourceAP/CrossSection/blob/'+COMMIT+'/'+str(p.relative_to(CODE)),version='v2.1.0',commit=COMMIT)
dictionary=json.loads(DICT.read_text())
with DOC.open(encoding='utf-8-sig',newline='') as f: docs={x['Acronym']:x for x in csv.DictReader(f)}
notes_name=sys.argv[1] if len(sys.argv)>1 else '首批50项逐项核注.tsv'
output_name=sys.argv[2] if len(sys.argv)>2 else 'batch_001_50_cards.json'
with (OUT/notes_name).open() as f: notes=list(csv.DictReader(f,delimiter='|'))
assert 1<=len(notes)<=50 and len({x['id'] for x in notes})==len(notes)
dmap={x['id']:x for x in dictionary}
assert set(dmap)==set(docs) and len(dmap)==331
spec=json.loads(SPEC.read_text());smap={f['factor_id']:f for f in spec['factors']}
econ={'valuation':'价值与估值','investment':'投资与扩张','profitability':'盈利能力','accruals':'应计与盈余质量','momentum':'价格趋势','short-term reversal':'短期反转','risk':'风险暴露','liquidity':'流动性','asset composition':'资产结构','leverage':'杠杆与融资风险','external financing':'外部融资','earnings surprise':'盈利消息','earnings growth':'盈利增长','other':'其他经济机制，逐条解释','volume':'交易量与关注','size':'规模','volatility':'波动风险','payout indicator':'股东回馈事件','sales growth':'销售与需求'}
timing={
'annual':'作者年度输入经CompustatAnnual固定延迟：报告datadate月份+6起，延用0..11月，重叠偏向新报告。此为作者处理规则，不证明实际首次披露/历史修订PIT；新研究须记录真实披露、修订版本与评分时区。',
'quarterly':'作者季度中间表一般按报告月+3与rdq月的较晚者起、延用0..2月，过晚rdq另筛；字段的实际发布与修订时点仍须取得，不把月标签当月初。',
'cash_rdq':'本脚本用rdq所在月及后2月，gvkey经SignalMasterTable接PERMNO；当月公告在月内发生，月初时间戳仅标签。还须先核特殊去重分支。',
'price':'依赖已发生交易月份的行情/股数，完整月输入结束后可形成；具体滞后见本条公式。不得把年月桶当真实可用时点，历史资格与行动调整另验。',
'daily_monthly':'需要当月有效逐股日记录，月末输入齐备后才可形成。月初截断日期是分桶标签，非日内实时可用承诺。',
'distribution':'按除息日exdt汇总分配，再与月价格/市值对齐；实时评分需真实公告/除息生效及调整版本，不能把事后分配回填到未知日期。',
'event':'需要历史证券级分拆生效日及当时可知事件标记。源码merge方式未证明历史可用性，应先排除未来事件污染。',
'drop':'只存历史定义或缺失状态，不输出评分。若另立新版本，必须取得当时已知输入和独立来源，不能把现有Drop当已验证信号。'}
timing.update({
'ownership':'机构持仓以实际13F披露时点使用，治理调查按真实公开日期与版本延用；持仓末日/调查年份不等于可用日。需历史证券映射及股类资格。',
'analyst':'需IBES历史统计日、预测目标期、分析师/共识版本、actual首次公开日期及拆股尺度；年月标签不证明月初可用。目标年滚动与未来actual修订禁止混入。',
'option':'需历史SECID-PERMNO有效区间、期权报价时刻/期限/delta及曲面版本。作者patch开关及保留旧版信号是实现的一部分；不代表本项目持有全部期权原始权限。',
'innovation':'需申请/授予/引用当时可见时间、专利公司历史链接及研发披露时点；引用不得用事后全部累积。年度信息延用另按固定代码。',
'network':'需当时已披露的客户/供应商关系及有效期，稳定公司和证券ID链接、历史行业、源公司信号实际可用时间；不回填未来关系或未来同行财报。',
'regression_monthly':'先固定训练窗、完整观测、截距、权重/目标尺度及每期可用信息集；月标签不能证明训练/求解在该月初完成。估计参数只能使用截止形成时点的资料。'})
tolerance={
'continuous':{'kind':'建议工程验收规则，非作者官方阈值','rule':'相同输入版本、币种、单位和缺失集合下，先逐项核公式及键一致；float64建议 abs(error)<=1e-10+1e-8*abs(reference)。此是待方法合同冻结的起始容差，不是本项目已通过结果。','why':'直接算术舍入可小幅差异；若来源价格/财报有四舍五入，按分子分母误差传播给逐值上界，不能硬套固定容差。近零分母、log域外和无穷先排质量问题。'},
'discrete':{'kind':'建议工程验收规则，非作者官方阈值','rule':'标签/组号/过滤/缺失掩码与同版本参考必须逐键完全相同，不能用浮点容差掩盖错组；边界先核排序、分位数算法和并列规则。','why':'0与1或不同分位组代表不同经济事件。组号差异不是可忽略浮点误差。'},
'regression':{'kind':'建议工程验收规则，非作者官方阈值','rule':'先要求回归行集合、截距、收益尺度、残差ddof和最小样本一致；良态双精度建议 abs(error)<=1e-10+1e-8*abs(reference)，病态矩阵需报告条件数和求解器差异并另约容差。','why':'回归误差依设计矩阵条件数而变；不能把一个绝对容差宣称普遍足够。'},
'blocked':{'kind':'当前不可做数值验收','rule':'缺现行完整定义或实现，不能生成数值、设通过门槛或把Detailed Definition=0当恒零信号。仅核历史原文摘录与角色、来源记录一致。','why':'不完整/撤稿/已移除来源不足以形成已批准可计算信号。'}}
allbaseline={str(p):sha(p) for p in [DICT,DOC,SPEC]}
cards=[]
for n in notes:
 id=n['id'];d=dmap[id];r=docs[id];rel='Signals/pyCode/Placebos/ZZ1_PM_ChPM.py' if id=='PM' else d['source_file'];p=CODE/rel if rel else None
 role=r['Cat.Signal'];isdrop=role=='Drop'
 source_info=source(p) if p and p.is_file() else {'status':'固定v2.1.0无现行脚本；不补造源码URL','historical_definition_source':str(DOC),'historical_definition_field':'Acronym='+id+' / Detailed Definition / Notes'}
 if p and p.is_file():allbaseline[str(p)]=sha(p)
 sign=r.get('Sign','').strip()
 direction={'Sign':int(float(sign)) if sign else '未指定','raw_preference':('高值优先' if float(sign)>0 else '低值优先') if sign else '未指定，禁止事后填方向','signed_rule':'原始值乘一次Sign；已signed值不再翻转' if sign else '无Sign不可自动定向'}
 shape='blocked' if isdrop else ('regression' if id in ['IdioVol3F','AbnormalAccruals','BetaLiquidityPS','BetaTailRisk','betaVIX','CoskewACX','Frontier','IntanBM','IntanCFP','IntanEP','IntanSP','IdioVolAHT','ResidualMomentum','Beta','BetaFP','Coskewness','PriceDelayRsq','PriceDelaySlope','PredictedFE','TrendFactor','PriceDelayTstat','VolumeTrend','BetaBDLeverage','BetaSquared','DelayAcct','DelayNonAcct','DownsideBeta','AbnormalAccrualsPercent','AccrualQuality','AccrualQualityJune','betaCC','betaCR','betaRC','betaRR','betaNet','BetaDimson','EarningsPersistence','EarningsPredictability','EarningsConservatism','EarningsTimeliness','EarningsValueRelevance','IdioVolCAPM','IdioVolQF','ReturnSkewCAPM','ReturnSkewQF','ResidualMomentum6m'] else 'discrete' if id in ['MomRev','MomVol','DebtIssuance','ShareRepurchase','Spinoff','AccrualsBM','ChForecastAccrual','ChNAnalyst','CitationsRD','ConvDebt','CredRatDG','DivInit','DivOmit','DivSeason','DivYieldST','ExchSwitch','IndIPO','MS','OScore','PatentsRD','PS','RDIPO','Recomm_ShortInterest','RIO_Disp','RIO_MB','RIO_Turnover','RIO_Volatility','ShareVol','SurpriseRD','ConsRecomm','DownRecomm','NumEarnIncrease','sinAlgo','UpRecomm','OScore_q','PS_q','securedind'] else 'continuous')
 deps=[]
 code_evidence=[]
 if p and p.exists():
  text=p.read_text(); lines=text.splitlines()
  for i,line in enumerate(lines,1):
   if re.search(r'pyData/Intermediate|from utils|import.*utils',line):deps.append({'line':i,'code':line.strip()})
  tree=ast.parse(text)
  for node in ast.walk(tree):
   # Keep assignments and data transformations as exact evidence, without executing.
   if isinstance(node,(ast.Assign,ast.AnnAssign,ast.AugAssign,ast.For,ast.If)) and getattr(node,'lineno',0)>20:
    segment='\n'.join(f'{i}: {lines[i-1]}' for i in range(node.lineno,node.end_lineno+1))
    if re.search(r'\b(df|monthly_ill|df_pd|result|qcompustat_df|expanded_df|signal_master|tempdivamt)\b',segment):
     code_evidence.append(segment)
 if p and p.is_file() and not code_evidence:
  code_evidence=['\n'.join(f'{i}: {line}' for i,line in enumerate(text.splitlines(),1) if line.strip() and not line.lstrip().startswith('#'))]
 card={
 'schema_version':'osap-source-card-1.0','source_id':'OSAP:2026.10:'+id,'id':id,'name_zh':d['name'],
 'aliases':list(dict.fromkeys([id,d['name'],r['LongDescription']])),
 'economic_category':{'code':r['Cat.Economic'] or '未指定','name_zh':econ.get(r['Cat.Economic'],r['Cat.Economic'] or '待逐条核经济机制'),'not_role':True},
 'role':role,
 'use_and_applicability':{'purpose':d['purpose'],'asset':'美股股票横截面资料；具体历史交易所、股份类型和行业约束见实现及组合设置，非全球普遍有效结论','project_scope':'仅研究参考；当前历史Nasdaq普通股需独立资格和数据检验','eligible_candidate':'否，Drop仅存档' if isdrop else 'Placebo对照，不是收益候选通过' if role=='Placebo' else '可作为研究对象，不表示预测通过'},
 'principle_and_falsification':{'principle':n['hypothesis'],'claim_type':'经济解释与待检验假设，不是原论文全文核实或本项目发现','refutation':'在预先冻结的样本与匹配基线下，所述增量效应不稳定、反向或被相应风险解释，则不支持采用；不事后翻方向。具体失效见failure_case。','failure_case':n['failure_case']},
 'definition':{'precise_implementation_formula':n['formula'],'formula_authority':'固定v2.1.0作者源码实际实现，差异保留' if not isdrop else 'SignalDoc历史记载；无当前可执行实现','required_inputs':['permno','time_avail_m']+n['input_fields'].split(),'window_and_minimum':n['history_minimum'],'units':n['units'],'direction':direction,'missing_cleaning_and_discrepancy':n['implementation_caveat'],'implementation_dependencies':deps or [{'status':'无现行依赖可核；参见历史定义与待核字段'}],'input_name_status':'required_inputs列核心依赖，含上游语义别名；精确外部字段及预处理接口以implementation_dependencies和逐行source_evidence_statements为准，未检查不存在原料的真实数据schema。','source_evidence_statements':code_evidence or ['无现行代码，禁止伪造实现证据']},
 'availability':{'timing_family':n['timing_family'],'author_assumption_and_limits':timing[n['timing_family']],'signal_output_frequency':'现行作者月度信号' if not isdrop else '历史记载月度；当前无输出','ready_signal_import':'现成信号按permno/yyyymm及本id导入，不要求先重建全部原料；仍需独立身份、时点、资格与标签。' if not isdrop and d['availability']=='公开值' else d['availability']+'；不能由作者组合收益还原逐股值。','reported_coverage_secondary':d['coverage'],'coverage_status':'沿用既有词典覆盖描述，本轮未扫描行情/特征包验证；财报延用至2026/2027非未来实现收益'},
 'signal_specific_test':{'test_design':n['specific_test'],'baseline':n['baseline'],'horizon':n['horizon'],'timing_sensitivity':n['implementation_caveat']+'；先解决上述定义/时点分歧，再检验未来收益。','method_shape':shape,'cost_and_execution_risk':n['failure_case']+'；交易测试需报告重排/成员变化、可成交延迟、价差冲击、退市和卖空可得性；当前均未计算。'},
 'acceptance_layers':{'definition_numeric':tolerance[shape],'point_in_time':'本条required_inputs逐字段有来源、单位、历史有效区间、首次可用时间与修订版本；同证券月键无重复；'+n['history_minimum']+'；违反时点/资格的样本隔离，不能用预测好坏验收数据正确性。',
 'research':'冻结股票池、方向、基线、期限与验证期；按specific_test报告效应大小、不确定性、分时期和多次比较。没有统一官方IC或p值通过线，检验不支持也保留。',
 'cost':'只有真实成员/权重/执行与费用输入就绪才能算换手、净收益或容量。现有作者毛组合差不代表可投资净值；本资料不提供虚构成本数值。'},
 'sources':{'implementation':source_info,'signal_doc':{'local_path':str(DOC),'sha256':sha(DOC),'fixed_url':'https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/dd1054254c4501776432caa6d7ce5ecd9586f6a9/SignalDoc.csv','locator':'Acronym='+id,'detailed_definition_verbatim':r['Detailed Definition'] or '字段为空；不自行补官方定义','notes_verbatim':r['Notes'] or 'SignalDoc未提供Notes','portfolio_filter':r['Filter'] or '未提供Filter','quantile_filter':r['Quantile Filter'] or '未提供Quantile Filter'},'paper_reference':{'authors':r['Authors'] or 'SignalDoc未提供','year':r['Year'] or 'SignalDoc未提供','journal':r['Journal'] or 'SignalDoc未提供','key_table':r['Key Table in OP'] or 'SignalDoc未提供','full_text_status':'未核原论文全文；以上引用由SignalDoc转引，不能视为独立全文确认'},'prior_dictionary':{'path':str(DICT),'sha256':sha(DICT),'authority':'中文名称/用途作二级释义；精确实现以本次核注及固定源码为准','id':id}},
 'status':{'资料已核':'本地SignalDoc、既有词典及固定来源已核；本条风险和方法为资料提炼','原文或实现核':{'原论文全文':'待核','现行实现':'固定源码只读精读' if not isdrop else '无现行实现；历史记载和移除原因已核'},'项目计算':'本轮未运行；旧成果有独立验收但不扩张其范围','数据可用':d['availability']+'；不代表本项目PIT数据层可用','方法冻结':'未冻结；本条检验和容差是待中控审阅建议','预测验证':'本轮未验证；不得标为有效或交易通过'}}
 if id in smap:card['existing_frozen_spec_reference']={'path':str(SPEC),'sha256':sha(SPEC),'factor_id':id,'usage':'复用既有定义核查；不改写原规格、不解除execution_export限制'}
 if (OUT/'upstream_source_supplements.json').exists():
  supplement=json.loads((OUT/'upstream_source_supplements.json').read_text()).get(id)
  if supplement:card['sources']['upstream_supplement']=supplement
 cards.append(card)
write(output_name,cards)
all_cards=[]
card_file={}
for batch in sorted(OUT.glob('batch_*_cards.json')):
 for card in json.loads(batch.read_text()):
  assert card['id'] not in card_file,card['id']
  all_cards.append(card);card_file[card['id']]=batch.name

# A registry is a coverage inventory, not fake complete cards.
registry=[]
byid={c['id']:c for c in all_cards}
for d in dictionary:
 id=d['id'];r=docs[id];rel='Signals/pyCode/Placebos/ZZ1_PM_ChPM.py' if id=='PM' else d['source_file'];p=CODE/rel if rel else None
 registry.append({'source_id':'OSAP:2026.10:'+id,'id':id,'name_zh':d['name'],'economic_category':r['Cat.Economic'] or '未指定','role':r['Cat.Signal'],'source_path':str(p) if p else '无现行源码','source_exists':bool(p and p.is_file()),'source_sha256':sha(p) if p and p.is_file() else '无现行源码','source_url':'https://github.com/OpenSourceAP/CrossSection/blob/'+COMMIT+'/'+rel if p and p.is_file() else '无现行源码URL','card_status':'已分批精读提炼，待中控审阅' if id in byid else '待精读提炼；仅来源索引，不是完整条目','card_file':card_file[id]+'#'+id if id in byid else '尚未形成完整条目'})
write('coverage_331.json',registry)
with (OUT/'coverage_331.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(registry[0]));w.writeheader();w.writerows(registry)
for c in all_cards:
 p=c['sources']['implementation'].get('local_path')
 if p:allbaseline[p]=sha(Path(p))
for rel in ['Signals/pyCode/DataDownloads/CompustatAnnual.py','Signals/pyCode/DataDownloads/CompustatQuarterly.py','Signals/pyCode/utils/stata_replication.py','Signals/pyCode/utils/save_standardized.py','Signals/pyCode/utils/saveplacebo.py','Signals/pyCode/utils/asrol.py']:
 p=CODE/rel;allbaseline[str(p)]=sha(p)
if (OUT/'upstream_source_supplements.json').exists():
 for supplements in json.loads((OUT/'upstream_source_supplements.json').read_text()).values():
  for ref in supplements:allbaseline[ref['path']]=ref['sha256']
write('source_manifest.json',{'data_commit':'dd1054254c4501776432caa6d7ce5ecd9586f6a9','code_version':'v2.1.0','code_commit':COMMIT,'read_only_sources_sha256':allbaseline,'scope':'Only OSAP source documentation; no factor execution, market-data fetch, Notion write or old Goal resume'})
counts=collections.Counter(c['role'] for c in cards)
report={'registry_items':len(registry),'complete_source_cards':len(all_cards),'pending_source_cards':len(registry)-len(all_cards),'current_batch':output_name,'batch_roles':dict(counts),'all_completed_roles':dict(collections.Counter(c['role'] for c in all_cards)),'total_roles':dict(collections.Counter(r['role'] for r in registry)),'source_readonly_unchanged':all(sha(Path(p))==h for p,h in allbaseline.items()),'no_prediction_verification':True}
write('coverage_report.json',report)
assert report['source_readonly_unchanged']
print(json.dumps(report,ensure_ascii=False))
