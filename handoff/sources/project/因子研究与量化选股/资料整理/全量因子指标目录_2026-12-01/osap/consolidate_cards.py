import json,csv,hashlib,collections
from pathlib import Path
OUT=Path(__file__).resolve().parent
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
cards=[c for p in sorted(OUT.glob('batch_*_cards.json')) for c in json.loads(p.read_text())]
tax=json.loads((OUT/'economic_taxonomy_12.json').read_text())
assign={r['id']:r for r in tax['assignments']}
# Explicit reviewed variants. They remain separate SourceIDs and definitions.
families=[
('AM',['AM','AMq'],'年度/季度资产市值比；前填和方向状态不同'),
('AssetGrowth',['AssetGrowth','AssetGrowth_q'],'年度/季度资产同比；Sign不自动继承'),
('BookToMarket',['BM','BMq','BMdec'],'账面/市值；字段、取log及市值月份不同'),
('BookLeverage',['BookLeverage','BookLeverageQuarterly'],'年度/季度账面杠杆，权益回退不同'),
('CashFlowPriceProxy',['CF','CFq'],'净利加折旧/市值；季度补零不同'),
('OperatingCashFlowPrice',['cfp','cfpq'],'经营现金流收益率；替代应计及YTD/季度差异'),
('GrossProfitAssets',['GP','GPlag','GPlag_q'],'毛利资产率：当期/滞后资产、sale/revt及季度差别'),
('AssetTurnover',['AssetTurnover','AssetTurnover_q','ChAssetTurnover'],'水平/年度变化/季度周转，字段前填及窗口不同'),
('CapitalTurnover',['CapTurnover','CapTurnover_q'],'资本周转；年度双重滞后不同季度3月分母'),
('NetProfitMargin',['PM','PM_q','ChPM'],'利润率水平/变化/季度，年度源码映射已纠正'),
('OperatingProfitEquity',['OperProf','OperProfLag','OperProfLag_q'],'年度权益经营利润、滞后分母、季度实际无lag，非相等公式'),
('OperatingProfitRD',['OperProfRD','OperProfRDLagAT','OperProfRDLagAT_q'],'研发调整经营利润，分母/筛选/前填不同'),
('CashOperatingProfit',['CBOperProf','CBOperProfLagAT','CBOperProfLagAT_q'],'现金盈利桥，季度缺xpp项、分母与BM过滤不同'),
('EnterpriseBookMarket',['EBM','EBM_q'],'企业账面/市场，季度调整腿不同'),
('EnterpriseMultiple',['EntMult','EntMult_q'],'EV/利润倍数，dc与pstk及流量频率不同'),
('EarningsPrice',['EP','EPq'],'年度/季度盈利与6月滞后市值，不同组合NYSE条件'),
('MarketLeverage',['Leverage','Leverage_q'],'总负债/市值，年度/季度'),
('NetDebtPrice',['NetDebtPrice','NetDebtPrice_q'],'净债务/市值，季度缺部分年度调整且混频筛选'),
('NetPayout',['NetPayoutYield','NetPayoutYield_q'],'净回馈，市值滞后、季度/YTD及优先股处理不同'),
('GrossPayout',['PayoutYield','PayoutYield_q'],'总回馈，优先股窗口/分红构造不同'),
('OperatingLeverage',['OPLeverage','OPLeverage_q'],'成本/资产，年度/季度'),
('OrganizationalCapital',['OrgCap','OrgCapNoAdj'],'递推组织资本，行业调整与初始化/频率不同'),
('OhlsonScore',['OScore','OScore_q'],'连续底层O后离散0/1，季度亏损/缺失分支不同'),
('PiotroskiStyle',['PS','PS_q'],'财务健康九项得分，当前代码与原始论文分支差异保留'),
('RDPrice',['RD','RD_q'],'研发/市值，季度缺失填0不同'),
('RDSales',['rd_sale','rd_sale_q'],'滞后12月研发强度，年/季与零排除'),
('ResidualMomentum',['ResidualMomentum','ResidualMomentum6m'],'同一源码明确11/6残差窗口输出，角色不同'),
('SpecificVolatility',['IdioVol3F','IdioVolCAPM','IdioVolQF','IdioVolAHT'],'特质波动模型对照；AHT长窗RMSE非同度量，作为关联变体而非数值重复'),
('SpecificSkewness',['ReturnSkew3F','ReturnSkewCAPM','ReturnSkewQF'],'日残差偏度，风险模型和样本集合不同'),
('Tangibility',['tang','tang_q'],'有形性，grossPPE与制造业/规模条件不一致'),
('TaxMeasures',['Tax','Tax_q'],'同名年/季标签，实质公式不同；仅导航关联，严禁数值合并'),
('WhitedWu',['WW','WW_Q'],'融资约束，年季缩放及增长滞后不同'),
('AltmanZ',['ZScore','ZScore_q'],'财务健康分数，年季流量与行业边界不同'),
('AbnormalAccruals',['AbnormalAccruals','AbnormalAccrualsPercent'],'同源码残差/净利缩放残差，分母域不同'),
('AccrualQuality',['AccrualQuality','AccrualQualityJune'],'同源码月更新/六月延用，前导CF依赖保留'),
('AssetLiquidity',['AssetLiquidityBook','AssetLiquidityBookQuart','AssetLiquidityMarket','AssetLiquidityMarketQuart'],'清算折扣资产四变体，账面/市场分母与年季不同'),
('BrandCapitalRelated',['BrandCapital','BrandInvest'],'同递推资本存量与投资强度，量纲不同；关联展示而非去重删除'),
('PriceDelay',['PriceDelayRsq','PriceDelaySlope','PriceDelayTstat'],'同源码价格延迟三度量，R2/系数/t比各不同'),
('AccountingDelayDecomposition',['DelayAcct','DelayNonAcct'],'同截面回归拟合/残差，两者不可删成一个变量'),
('FailureScore',['FailureProbability','FailureProbabilityJune'],'同源码月更新/六月延用，线性score非概率'),
('LiquidityRiskBetas',['betaCC','betaCR','betaRC','betaRR','betaNet'],'同源流动性风险分解腿及合成，不能当相等公式'),
('LaggedGrowthForecast',['fgr5yrLag','fgr5yrNoLag'],'长期预期：6月滞后六月重置/当期，筛选不同'),
('EarningsAR1',['EarningsPersistence','EarningsPredictability'],'同AR1回归系数/误差方差，含义不同'),
('EarningsPriceRegression',['EarningsConservatism','EarningsTimeliness','EarningsValueRelevance'],'同源盈利价格关系三个度量，含前导收益，不合并数值'),
('PensionFunding',['FR','FRbook'],'同养老金缺口按市值/资产缩放'),
('CapitalExpenditureGrowth',['grcapx','grcapx1y','grcapx3y'],'同源码2年增长/滞后增长/历史均值倍数'),
('IOIndustryMomentum',['iomom_cust','iomom_supp'],'同IO-R流程客户/供应方向，边权方向不同'),
('OptionActivity',['OptionVolume1','OptionVolume2'],'同源量比例与历史归一倍数，不能当同变量'),
('InstitutionResidualOwnership',['RIO_MB','RIO_Disp','RIO_Turnover','RIO_Volatility'],'同源残差持股分组的四种条件筛选'),
('ZeroTrade',['zerotrade1M','zerotrade6M','zerotrade12M'],'同源1/6/12月零量流动性与滞后，窗口必须保留'),
('IntangibleReturnResidual',['IntanBM','IntanCFP','IntanEP','IntanSP'],'同一残差分解模型四种基本面比率'),
('ConsensusRecommendation',['ConsRecomm','ChangeInRecommendation','UpRecomm','DownRecomm'],'同源月末IBES共识水平/变化/方向事件，不同输出并列保留')
]
fmap={}
for family,members,reason in families:
 for id in members:
  assert id not in fmap,id
  fmap[id]={'canonical_family':'OSAP-family:'+family,'relation':'明确概念变体或同源码不同输出；非等价去重','difference_to_preserve':reason,'decision_scope':'仅供中控嵌套归档，禁止删除SourceID/角色/数值定义'}
option_ids=set('CPVolSpread dVolCall dVolPut dCPVolSpread RIVolSpread SmileSlope skew1 OptionVolume1 OptionVolume2'.split())
network_ids=set('CustomerMomentum retConglomerate IndMom IndRetBig EarnSupBig iomom_cust iomom_supp'.split())
cross_ids=set('EquityDuration BetaBDLeverage BetaLiquidityPS'.split())
rows=[]
for c in cards:
 id=c['id'];t=assign[id];cat=t['category_id']
 if c['role']=='Drop':page='历史移除与定义缺口'
 elif id in option_ids:page='期权与衍生信息'
 elif id in network_ids or cat=='C11':page='持股治理与公司关联'
 elif id in cross_ids:page='定价及跨资产'
 elif cat in ['C05','C06']:page='价格趋势与反转'
 elif cat=='C01' or (cat=='C09' and ('Payout' in id or 'Div' in id or 'Repurchase' in id)):page='价值与股东回报'
 elif cat in ['C02','C04']:page='盈利与会计质量'
 elif cat=='C03':page='资产结构与风险' if t['author_economic_label']=='asset composition' else '投资增长与融资'
 elif cat=='C09':page='投资增长与融资'
 elif cat=='C07':page='成交量与交易流动性'
 elif cat=='C08':page='资产结构与风险'
 elif cat=='C10':page='事件与预期信息'
 elif cat=='C12':page='研发无形资产另类'
 else:raise AssertionError(id)
 f=fmap.get(id,{'canonical_family':'OSAP-single:'+id,'relation':'暂不合并，保留单条','difference_to_preserve':'未提出与其他条目等价或同版本的证据','decision_scope':'不凭同作者/相似名称合并'})
 rows.append({'source_id':c['source_id'],'id':id,'role':c['role'],'category_id':cat,'category_name_zh':t['category_name_zh'],'root_page_suggestion':page,**f})
rmap={r['id']:r for r in rows}
for c in cards:
 c['classification_suggestion']=rmap[c['id']]
 c['material_status_scope']='资料卡覆盖完成；非源公式无争议、非原料可得、非方法冻结、非项目因子计算/预测验证'
# Original batches are unchanged; consolidated overlay is a separate artifact.
(OUT/'osap_331_source_cards_v1.0.0.json').write_text(json.dumps(cards,ensure_ascii=False,indent=2)+'\n')
with (OUT/'canonical_family_and_root_pages_331.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
(OUT/'canonical_family_and_root_pages_331.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
caveats=[{'source_id':c['source_id'],'id':c['id'],'role':c['role'],'implementation_caveat':c['definition']['missing_cleaning_and_discrepancy'],'timing':c['availability']['author_assumption_and_limits'],'paper_status':c['sources']['paper_reference']['full_text_status']} for c in cards]
with (OUT/'implementation_and_timing_caveats_331.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(caveats[0]));w.writeheader();w.writerows(caveats)
before=OUT/'revisions/pre_final_review/before_sha256.json'
old=json.loads(before.read_text())
diff=[{'file':n,'previous_sha256':h,'current_sha256':sha(OUT/n),'change':'补精确源码语句证据、同家族区别的失效描述、离散/回归数值验收分类；未改SignalDoc或官方源码'} for n,h in old.items()]
(OUT/'revisions/final_review_changes.json').write_text(json.dumps(diff,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'cards':len(cards),'root_pages':dict(collections.Counter(r['root_page_suggestion'] for r in rows)),'explicit_family_groups':len(families),'combined_sha256':sha(OUT/'osap_331_source_cards_v1.0.0.json')},ensure_ascii=False))
