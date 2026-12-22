"""Author-portfolio definitions;separate objects from stock characteristics."""
from pathlib import Path
import json
ROOT=Path(__file__).resolve().parent
FF='https://mba.tuck.dartmouth.edu/pages/faculty/ken.french/Data_Library/'
AQ='https://www.aqr.com/Insights/Datasets/'
def entry(id,name,formula,inputs,window,minimum,hypothesis,fail,tests,url,status='AUTHOR_METHOD_PAGE_VERIFIED_NOT_REPLICATED',asset='US_STOCK_PORTFOLIO_FACTOR',issues=None):
 return dict(catalog_id=id,name_zh=name,object_type='portfolio_factor_return_not_stock_characteristic',asset_scope=asset,formula=formula,inputs=inputs,window=window,minimum_observations=minimum,unit='同一期组合收益差；原下载序列百分数/小数须读文件头，不能据网页猜单位',expected_direction='按公式定义多空；高因子实现收益不等单只股票特征方向',economic_hypothesis=hypothesis,failure_modes=fail,input_availability='排序特征仅可使用形成时点已披露值及之前市场数据；组合形成和持有期收益分开。当前修订因子收益文件不是历史可用输入快照。',missing_policy='遵作者证券资格、必要历史和缺失编码；缺组合/缺股票不填零，不把不同作者股票池补齐成同一池。',source_url=url,local_source_status=status,specialized_tests_proposed_not_run=tests,acceptance_layers={'definition':'先核排序特征/阈值参考市场/权重/再平衡/风险自由利率/方向','data':'原逐股输入、历史资格、披露时点和分母可追溯；组合文件仅能验收益对照','program':'先复算子组合，再复算多空恒等式和日期对齐','research':'固定样本外、模型解释/alpha、多重检验与置信区间；无跨因子统一官方有效阈值','implementation':'交易用途另计冲击、借券、杠杆、融资/展期成本；毛收益不是成交结果'},aliases_suggested={'relation':'RELATED_CONCEPT_DIFFERENT_OBJECT_OR_IMPLEMENTATION','rule':'与JKP/OSAP逐股指标只链接概念；不要合并为同一数值序列'},open_issues=issues or [],formal_test_executed=False)
def main():
 out=[];common=['逐只历史普通股总收益与市值','NYSE断点参考证券','形成前可用财报/价格特征','子组合价值权重收益']
 rows=[
('MKT_RF','市场超额收益','VW_return(eligible_US_CRSP_common_stocks)−RF','每月','期初CRSP sharecode10/11、有效期初价格/股数及当月收益；RF来源2024年6月前后变化','承担整体股票风险可能有风险补偿',['市场极端亏损；市场范围或RF变更影响可比性'],['核RF从Ibbotson到ICE BofA一月国库券指数的来源变化','与目标Nasdaq基准分开，核退市收益和市值权重']),
('SMB_3F','三因子规模收益','mean(Small_Value,Small_Neutral,Small_Growth)−mean(Big_Value,Big_Neutral,Big_Growth)','年度6月形成、7月至次年6月','书面市值分组对应可用账面权益；NYSE规模中位数','小公司可能获得风险/约束补偿',['微盘、流动性和再平衡成本主导'],['与SMB_5F分开版本，核仅B/M双重排序的六组合恒等式']),
('SMB_5F','五因子规模收益','[SMB_BM+SMB_OP+SMB_INV]/3','年度6月形成、7月至次年6月','B/M、OP、INV三套必要数据资格分别核','分散不同排序特征后的规模暴露',['与三因子SMB同名不同构造；缺数据引起池差'],['逐个复算三套SMB再平均，比较SMB_3F差异与缺失分母']),
('HML','价值减成长收益','(Small_Value+Big_Value−Small_Growth−Big_Growth)/2','年度6月形成、7月至次年6月','去年12月与当年6月市值、正账面权益，见作者资格段','便宜资产可能有风险补偿或低估',['价值陷阱、无形资产会计和财报修订'],['B/M分母时点、金融业/无形资产与HMLDevil当前价版本对照']),
('RMW','高减低经营盈利收益','(Small_Robust+Big_Robust−Small_Weak−Big_Weak)/2','年度6月形成','财报收入及至少一项COGS/SG&A/利息费用可得，正账面权益','盈利持久性可能被低估或补偿风险',['非常损益、行业异质、负权益筛选'],['逐项核OP分子/账面权益分母及缺费用回退；控制投资与价值']),
('CMA','保守减激进投资收益','(Small_Conservative+Big_Conservative−Small_Aggressive−Big_Aggressive)/2','年度6月形成','至少两个相邻年度总资产及相应市值','低投资可能对应较高必要收益',['并购、财年变化与资产重估'],['按真实资产增长核分组；与月度滚动AG信号版本分开']),
]
 for code,n,f,w,minimum,h,fail,tests in rows:
  url=FF+'f-f_5_factors_2x3.html';issues=['SMB_3F是从五因子页的SMB_BM构造识别，正式三因子页面未另抓；保留版本标记'] if code=='SMB_3F' else []
  out.append(entry('FRENCH:'+code,n,f,common,w,minimum,h,fail,tests,url,issues=issues))
 for code,n,look,sign,page,minobs in [
 ('MOM','French价格动量组合','prior2..12months','High−Low','det_mom_factor.html','t−13月末价格、t−2有效收益、t−1市值；t−12..t−3缺失只允许作者指定CRSP缺价编码−99，不是任意零填'),
 ('ST_REV','French短期反转组合','prior1month','Low−High','det_st_rev_factor.html','t−2月末价格、t−1有效收益与市值'),
 ('LT_REV','French长期反转组合','prior13..60months','Low−High','det_lt_rev_factor.html','t−61月末价格、t−13有效收益、t−1市值；t−60..t−14缺失按作者缺价编码条件')]:
  formula=f'mean(Small_{sign.split("−")[0]},Big_{sign.split("−")[0]})−mean(Small_{sign.split("−")[1]},Big_{sign.split("−")[1]})'
  out.append(entry('FRENCH:'+code,n,formula,['历史月收益和市值','NYSE规模中位数与收益30/70分位点','每月2×3独立排序价值权重组合'],look+'，每月形成、持有下一月',minobs,'延续或反转与投资者反应、流动性有关；按各自方向检验',['微盘和买卖价反弹；窗口/缺失编码与逐股Mom版本不同'],['逐个六组合与月度重排对照','检验跳月/非跳月，控制价差和成本；跨月重叠需依赖修正'],FF+page))
 aqr=[
 ('BAB','杠杆中和低贝塔减高贝塔','(r_L−RF)/β_L−(r_H−RF)/β_H',['滞后贝塔估计','低/高贝塔组合权重','无风险与融资利率'],'按作者定向贝塔组合并按组合贝塔缩放；网页未给所有贝塔估计窗与最低样本','贝塔估计窗、收缩与股票有效计数待原文逐项核','杠杆受限投资者可能追逐高贝塔，压低其必要收益',['融资紧缩、贝塔估计误差、杠杆与借券约束'],['核两腿美元/贝塔敞口与动态杠杆','融资压力、beta估计窗、净/毛收益和借券敏感性'],'Betting-Against-Beta-Equity-Factors-Monthly','EQUITY_PORTFOLIO_FACTOR',['不能把JKP betabab逐股贝塔直接当BAB收益；网页说明不足以认证完整权重实现']),
 ('QMJ','AQR质量减垃圾组合','(Small_Quality+Big_Quality−Small_Junk−Big_Junk)/2',['盈利、增长、安全与派付质量指标','size×quality六个价值权重组合'],'按作者质量指标和规模形成；网页只确认六组合交叉','组件完整窗口、截面阈值及缺失细则待原文/说明页核','更持久的盈利与财务安全可能未被充分定价',['昂贵质量、模型组件修订与行业暴露'],['盈利/增长/安全/派付消融与size中和','与JKP当前三组件且再z-rank版本逐项对照，保留第四组件差异'],'Quality-Minus-Junk-Factors-Monthly','EQUITY_PORTFOLIO_FACTOR',['AQR网页质量含派付，而固定JKP代码三个维度；不得自动视同一版本']),
 ('HML_DEVIL','及时价格价值组合','long(high lagged_book/current_price)−short(low lagged_book/current_price);size-balanced per paper',['必要滞后的账面值','更及时市场价格','各市场分组权重'],'保留财报滞后，价格更及时；再平衡与原论文两替代方案分开','需要实际book可用时点和当前价格；完整断点/权重待原文核','以更及时价格改善估值测量，区分价值与动量污染',['短期价格反转、财报可用性和交易成本'],['保持相同账面数据与池，仅改变价格日期的消融','同时控制传统HML、动量和短反转，检查换手提升'],'The-Devil-in-HMLs-Details-Factors-Monthly','EQUITY_PORTFOLIO_FACTOR',['网页为方法摘要，不能把所有及时价格B/P变体压成一个公式']),
 ('TSMOM','跨资产时间序列动量','signal_i=sign(past12month_excess_return_i);strategy_return=aggregate(signal_i*next_excess_return_i*risk_scale_i)',['期货/远期超额收益','过去波动率与风险权重','展期、保证金与融资规则'],'原始论文58合约；12月回看、1月持有；1985—2009原始组合','至少12个月有效收益及波动估计；精确EWMA/风险目标参数待原文核','单项资产趋势延续，与横截面相对赢家排序不同',['震荡、趋势反转、展期与风险目标放大杠杆'],['按股指/债券/货币/商品分组；检查展期与标的连续性','趋势参数/波动目标消融与极端危机期压力；不能当Nasdaq逐股验证'],'Time-Series-Momentum-Original-Paper-Data','CROSS_ASSET_GROUP_ONLY',['风险缩放式为构造示意，未证所有原文参数；不把网页原始区间当当前更新全史']),
 ('VME_VALUE','跨资产价值组合','each_asset_class: long(cheap)−short(expensive);aggregate per paper',['各资产类别专属价值定义','历史可用估值基准','组内权重与跨组风险配置'],'八市场/资产类，1972起更新组合；价值定义按资产不同','权益B/P与债券/货币/商品估值定义不同，未全文核的类不能补成同公式','价值跨资产可能共享风险或定价机制',['合约规格、购买力基准和商品期限结构变化'],['分别测八组，再核共同风险与组间相关','权益价值与跨资产组合分开；原值/标准化/汇总权重敏感性'],'Value-and-Momentum-Everywhere-Factors-Monthly','CROSS_ASSET_GROUP_ONLY',['网页未列每类价值精确构造，必须待核，不可用统一B/P代替']),
 ('VME_MOM','跨资产相对动量组合','each_asset_class: long(relative_winners)−short(relative_losers);aggregate per paper',['各资产历史收益窗口','相对排序、组内权重','跨组风险配置'],'八市场/资产类的相对动量；精确回看/跳月和组合窗口待原文核','逐资产完整收益与合约历史，不能以TSMOM单项符号信号代替','相对赢家持续性可能跨市场存在',['共振反转、拥挤及杠杆/成本'],['与TSMOM做明确不同对象对照','逐资产组及跨组相关、尾部和融资压力检验'],'Value-and-Momentum-Everywhere-Factors-Monthly','CROSS_ASSET_GROUP_ONLY',['仅作者摘要定位，窗口权重未全部复核，不标可直接实现'])]
 for code,n,f,inp,w,mi,h,fail,tests,page,asset,issues in aqr:
  out.append(entry('AQR:'+code,n,f,inp,w,mi,h,fail,tests,AQ+page,status='AUTHOR_OVERVIEW_VERIFIED_FULL_PARAMETERS_PARTLY_PENDING',asset=asset,issues=issues))
 assert len(out)==15
 (ROOT/'aqr_french_unique_portfolio_definitions.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(len(out))
if __name__=='__main__':main()
