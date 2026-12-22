import json,csv,collections
from pathlib import Path
OUT=Path(__file__).resolve().parent
reg=json.loads((OUT/'coverage_331.json').read_text())
cats={
'C01':'价值与估值',
'C02':'盈利能力与经营效率',
'C03':'投资增长与资产结构',
'C04':'应计与财报质量',
'C05':'趋势与收益季节性',
'C06':'反转与价格反应速度',
'C07':'流动性与交易活动',
'C08':'风险暴露、规模与财务困境',
'C09':'外部融资与股东回馈',
'C10':'预期修正与盈利消息',
'C11':'持股治理与证券身份事件',
'C12':'研发无形资本与行业结构'}
by_econ={
'valuation':'C01','profitability':'C02','profitability alt':'C02','turnover':'C02',
'investment':'C03','investment alt':'C03','investment growth':'C03','asset composition':'C03','sales growth':'C03',
'accruals':'C04','momentum':'C05','short-term reversal':'C06','long term reversal':'C06','lead lag':'C06',
'liquidity':'C07','volume':'C07','informed trading':'C07',
'risk':'C08','market risk':'C08','volatility':'C08','cash flow risk':'C08','default risk':'C08','optionrisk':'C08','leverage':'C08','size':'C08',
'external financing':'C09','payout indicator':'C09',
'earnings forecast':'C10','earnings event':'C10','earnings growth':'C10','recommendation':'C10',
'ownership':'C11','info proxy':'C11','short sale constraints':'C11','R&D':'C12'}
override={}
def group(code,ids):
 for id in ids.split():assert id not in override;override[id]=code
group('C02','OPLeverage OPLeverage_q AssetTurnover AssetTurnover_q ChangeRoA ChangeRoE MS PS PS_q RetNOA RetNOA_q')
group('C04','ChTax Tax Tax_q ETR depr EarningsConservatism EarningsPersistence EarningsPredictability EarningsSmoothness EarningsTimeliness EarningsValueRelevance RDS ExclExp')
group('C05','Mom12mOffSeason MomOffSeason MomOffSeason06YrPlus MomOffSeason11YrPlus MomOffSeason16YrPlus MomSeason MomSeason06YrPlus MomSeason11YrPlus MomSeason16YrPlus MomSeasonShort')
group('C08','CredRatDG Price BetaFP BetaSquared KZ KZ_q WW WW_Q FR FRbook')
group('C10','AOP')
group('C11','Activism1 Governance ExchSwitch AgeIPO Spinoff')
group('C12','Herf HerfBE HerfAsset RDAbility sinAlgo sinOrig')
out=[]
for r in reg:
 code=override.get(r['id'],by_econ.get(r['economic_category']))
 assert code is not None,(r['id'],r['economic_category'])
 out.append({'source_id':r['source_id'],'id':r['id'],'category_id':code,'category_name_zh':cats[code],'author_economic_label':r['economic_category'],'role':r['role'],'classification_basis':'按具体定义人工定位' if r['id'] in override else '作者经济标签对应稳定目录类别','scope':'资料导航建议，不是有效性分组或彼此独立因子认证'})
obj={'taxonomy_version':'1.0','categories':[{'category_id':k,'name_zh':v} for k,v in cats.items()],'assignments':out,'notes':['12类为导航主类，可增加跨类标签但不复制条目。','角色Predictor/Placebo/Drop另列，不当经济类别。','同一家族窗口变体不自动合并公式，source_id保留；跨源去重由中控决定。','sinOrig在行业结构目录保留已移除/定义不全状态，不恢复收益候选。']}
(OUT/'economic_taxonomy_12.json').write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
with (OUT/'economic_taxonomy_331.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(out[0]));w.writeheader();w.writerows(out)
print(dict(collections.Counter(r['category_name_zh'] for r in out)))
