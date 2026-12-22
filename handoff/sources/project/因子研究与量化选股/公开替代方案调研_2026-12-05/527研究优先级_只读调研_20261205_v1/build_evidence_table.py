"""Build a research inventory from frozen definitions and public metadata only."""
import collections
import csv
import hashlib
import json
import re
from pathlib import Path
from urllib.parse import quote, urljoin

from bs4 import BeautifulSoup

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
EV = HERE / "evidence"
ROOT = Path('/Users/LOCAL_USER/Documents/项目/量化研究')
OLD = BASE / '527定义_替代候选对账.csv'
old_rows = list(csv.DictReader(OLD.open()))
receipt = json.loads((BASE / 'RESEARCH_EVIDENCE.json').read_text())
index_path = Path(receipt['project_source'])
catalog_path = ROOT / '因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46/catalog.json'
catalog = json.loads(catalog_path.read_text())['records']
index = json.loads(index_path.read_text())['rows']
metadata = json.loads((BASE / 'PUBLIC_METADATA.json').read_text())
osap = {r['Acronym']: r for r in csv.DictReader((EV / 'openap_signals.csv').open())}
jkp = collections.defaultdict(list)
for r in metadata['jkp_factor_details']['rows']:
    if r.get('abr_jkp'):
        jkp[r['abr_jkp']].append(r)
manifest = json.loads((EV / 'jkp_availability.json').read_text())
us_factors = set(manifest['factors']['usa'])
us_ports = set(manifest['portfolios']['usa'])
panel_schemas = {n: set(json.loads((EV / (n + '_schema.json')).read_text())['columns'])
                 for n in ['Predictors', 'Placebos']}
summary_indexes = {n: json.loads((EV / (n + 'Summary_index.json')).read_text())
                   for n in ['Predictor', 'Placebo']}
tex = (EV / 'jkp_documentation.tex').read_text()
ta_soup = BeautifulSoup((EV / 'talib_functions.html').read_text(), 'html.parser')
ta = {}
for h in ta_soup.find_all('h2'):
    for li in h.find_next('ul').find_all('li'):
        a = li.find('a')
        if a:
            ta[a.get_text(strip=True)] = {'category': h.get_text(' ', strip=True),
                'name': li.get_text(' ', strip=True).split('—', 1)[-1].strip(),
                'url': urljoin('https://ta-lib.org', a.get('href'))}

CN_OSAP = dict(zip(
    'Mom12m Mom6m IntMom LRreversal MRreversal Mom12mOffSeason MomOffSeason MomOffSeason06YrPlus MomOffSeason11YrPlus MomOffSeason16YrPlus MomSeason MomSeason06YrPlus MomSeason11YrPlus MomSeason16YrPlus STreversal MomSeasonShort High52 BidAskSpread MaxRet Price ReturnSkew VolumeTrend FirmAge FirmAgeMom MomRev MomVol GPlag GPlag_q GrSaleToGrInv OPLeverage OPLeverage_q OperProfRDLagAT OperProfRDLagAT_q CapTurnover CapTurnover_q depr pchgm_pchsale pchsaleinv salecash saleinv salerec ChTax GrSaleToGrReceivables AssetGrowth AssetGrowth_q ChInv DelCOA DelLTI DelSTI rd_sale ChNCOA pchcurrat pchdepr pchquick sgr sgr_q GrSaleToGrOverhead currat quick GrGMToGrSales SurpriseRD rd_sale_q MeanRankRevGrowth RDAbility BetaTailRisk'.split(),
    ['一年动量','半年动量','中期动量','长期反转','中长期反转','剔除季节性的年动量','非同月长期反转','第6至10年非同月反转','第11至15年非同月反转','第16至20年非同月反转','第2至5年同月收益季节性','第6至10年同月收益季节性','第11至15年同月收益季节性','第16至20年同月收益季节性','短期反转','上年同月收益','距离一年最高价','买卖价差','月内最大日收益','股价水平','收益偏斜程度','成交量趋势','证券年龄','证券年龄与动量组合','动量与长期反转组合','高成交量股票动量','毛利润与总资产比','季度毛利润与总资产比','销售与存货增长关系','经营杠杆','季度经营杠杆','研发调整经营利润与滞后资产比','季度研发调整经营利润与滞后资产比','资本周转率','季度资本周转率','折旧与固定资产比','毛利变化与销售变化','销售与存货比的变化','销售与现金比','销售与存货比','销售与应收款比','税费变化','销售与应收款增长差','资产增长','季度资产增长','存货增长','流动经营资产变化','长期投资变化','短期投资变化','研发与销售比','非流动经营资产变化','流动比率变化','折旧比率变化','速动比率变化','年销售增长','季度销售增长','销售与管理费用增长关系','流动比率','速动比率','毛利增长与销售增长关系','意外研发增加','季度研发与销售比','销售增长排名','研发能力','尾部风险敏感度']))
CN_TA_CAT = {'Cycle Indicators': '周期与滤波', 'Momentum Indicators': '趋势与动量',
 'Overlap Studies': '均线与通道', 'Pattern Recognition': '蜡烛形态', 'Price Transform': '价格变换',
 'Statistic Functions': '波动与统计', 'Volatility Indicators': '波动与振幅', 'Volume Indicators': '量价与成交量'}
CN_TA = {'SMA':'简单移动均价','EMA':'指数移动均价','WMA':'加权移动均价','RSI':'相对强弱指标',
 'ROC':'价格变化率','ROCP':'价格变化比例','ROCR':'价格比值','ROCR100':'价格比值乘100','MOM':'价格差动量',
 'STDDEV':'价格标准差','VAR':'价格方差','ATR':'平均真实振幅','NATR':'标准化平均真实振幅',
 'OBV':'累计能量潮','ADX':'趋势强度','MACD':'均线差指标','BETA':'序列回归系数','SHARPE':'窗口收益风险比',
 'SORTINO':'窗口下行风险收益比','ZIGZAG':'之字形转折指标','HA':'平均K线'}
CN_Q = {'BETA':'价格斜率与当前价格比，非市场贝塔','CLOSE':'滞后收盘价比例','OPEN':'开盘价比例',
 'HIGH':'最高价比例','LOW':'最低价比例','VOLUME':'成交量比例','MA':'均价与当前价格比','STD':'价格标准差比例',
 'MAX':'最高价与当前价格比','MIN':'最低价与当前价格比','RSQR':'价格趋势拟合度','RESI':'价格趋势残差比例',
 'CORR':'价格与成交量相关性','CORD':'价量变化相关性','VMA':'均量与当前成交量比','VSTD':'成交量标准差比例',
 'WVMA':'量加权价格变化离散度','RSV':'价格在区间内的位置','RANK':'当前价格在历史窗口中的排名',
 'IMAX':'最高价距今天数比例','IMIN':'最低价距今天数比例','IMXD':'高低价位置差','CNTP':'上涨日占比',
 'CNTN':'下跌日占比','CNTD':'涨跌日占比差','SUMP':'上涨幅度占比','SUMN':'下跌幅度占比','SUMD':'涨跌幅度占比差',
 'VSUMP':'增量占比','VSUMN':'减量占比','VSUMD':'量增减占比差','KLEN':'日内振幅比例','KMID':'日内实体比例',
 'KMID2':'实体占振幅比例','KUP':'上影线比例','KUP2':'上影线占振幅比例','KLOW':'下影线比例','KLOW2':'下影线占振幅比例',
 'KSFT':'收盘位置偏移','KSFT2':'收盘位置偏移占振幅比例','QTLD':'价格低分位比例','QTLU':'价格高分位比例','SUM':'窗口合计'}
VARS = {'ap':'应付账款','at':'资产','ca':'流动资产','cl':'流动负债','coa':'流动经营资产','cogs':'销售成本',
 'cor':'销售成本','dbnetis':'净债务发行','dp':'折旧','ebit':'息税前利润','ebitda':'息税折旧摊销前利润',
 'eqnetis':'净股权发行','eqnpo':'净股权支付','fincf':'筹资现金流','fna':'金融资产','gp':'毛利润',
 'intan':'无形资产','inv':'存货','lt':'总负债','lti':'长期投资','nca':'非流动资产','ncl':'非流动负债',
 'ncoa':'非流动经营资产','netis':'净融资','nwc':'营运资本','oa':'经营资产','ocf':'经营现金流',
 'op':'经营利润','ope':'经营利润','opex':'经营费用','pi':'税前利润','rec':'应收账款','sale':'销售收入','sga':'销售管理费用',
 'sti':'短期投资','tax':'税费','cash':'现金','rd':'研发','ppen':'净固定资产','act':'流动资产',
 'profit':'利润','int':'利息费用','bev':'账面企业价值','be':'账面权益','atl1':'滞后资产','saleq':'季度销售收入'}
SPECIAL_JKP = {'ami_126d':'Amihud非流动性','bidaskhl_21d':'高低价估计买卖价差','prc':'股价水平',
 'prc_highprc_252d':'当前价与一年最高价比','rmax1_21d':'月内最大日收益','rmax5_21d':'月内最大五个日收益',
 'rmax5_rvol_21d':'最大五个日收益与波动率比','rvolhl_21d':'高低价估计波动率','ocfq_saleq_std':'季度经营现金流销售比的波动',
 'aliq_at':'账面资产流动性','cash_conversion':'现金转换周期','caliq_cl':'速动资产与流动负债比',
 'saleq_su':'标准化季度收入意外','rd5_at':'研发资本与资产比','cfoa_ch5':'五年经营现金流资产比变化',
 'gmar_ch5':'五年毛利率变化','gpoa_ch5':'五年毛利润资产比变化','dgp_dsale':'毛利增长与销售增长之差',
 'dsale_dinv':'销售增长与存货增长之差','dsale_drec':'销售增长与应收款增长之差','dsale_dsga':'销售增长与管理费用增长之差'}


def jkp_name(n):
    if n in SPECIAL_JKP: return SPECIAL_JKP[n]
    if re.fullmatch(r'ret_\d+_\d+', n):
        _, a, b = n.split('_'); return f'第{a}个月至第{b}个月的历史收益'
    if n.startswith('seas_'):
        match=re.fullmatch(r'seas_(\d+)_(\d+)(an|na)',n)
        a,b,part=match.groups()
        return f'第{a}至{b}年' + ('同月收益季节性' if part=='an' else '非同月收益季节性')
    if '_gr' in n:
        v, s = n.split('_gr', 1); return VARS.get(v,v) + {'1':'一年增长率','3':'三年增长率','1a':'一年变化与资产比','3a':'三年变化与资产比'}.get(s, '增长')
    if n.endswith('_at_chg1'): return '经营现金流与资产比的一年变化'
    if n.endswith('_days'): return VARS.get(n.split('_')[0],n) + '周转天数'
    if n.endswith('_turnover'): return VARS.get(n.split('_')[0],n) + '周转率'
    p = n.split('_')
    if len(p)==2: return VARS.get(p[0],p[0])+'与'+VARS.get(p[1],p[1])+'比'
    return n + '，财务特征'


def find_tex(n):
    needle = n.replace('_', r'\_')
    for i, line in enumerate(tex.splitlines(), 1):
        if needle in line and '&' in line:
            parts = re.split(r'(?<!\\)&',line)
            if len(parts)>1 and needle.strip() == parts[1].strip().strip('$').strip():
                return {'line':i, 'name':re.sub(r'\\[a-zA-Z]+|[{}$]', '', parts[0]).strip(), 'definition':line.strip()}
    return {'line':None,'name':'','definition':'表字段已匹配，独立行公式未解析；以官方正文为准'}


def inputs(contract):
    result=set()
    def visit(x):
        if isinstance(x,dict):
            for k,v in x.items():
                if k in ['actual_fields','fields'] and isinstance(v,list):
                    result.update(t for t in v if isinstance(t,str))
                elif isinstance(v,(dict,list)): visit(v)
        elif isinstance(x,list):
            for v in x:visit(v)
    visit(contract)
    return '；'.join(sorted(result)) or json.dumps(contract,ensure_ascii=False,separators=(',',':'))[:300]


def warmup(origin,n,param):
    if origin in ['OSAP','JKP153','JKP-EXT251']:
        lags=param.get('lags',param.get('all_lags',[]))
        if lags: return max(lags)+1, f'按冻结参数需覆盖至少{max(lags)+1}个月位置，缺失规则另核'
        if param.get('minimum_count'):return param['minimum_count'],f"按冻结参数最少{param['minimum_count']}个月位置"
        if re.fullmatch(r'ret_\d+_\d+',n):return int(n.split('_')[1])+1,'按收益端点窗口，缺月不可压缩'
        if n=='rd5_at':return None,'研发资本涉及多年累积；不是只取五年文件即充分'
        if n in ['RDAbility','MeanRankRevGrowth','BetaTailRisk']:return None,'需历史回归或参考池；按项目冻结版本专门核查'
        return None,'财报多期、披露延迟或历史窗口须逐项按定义核；本轮未读数据覆盖'
    return None,'见冻结参数；单位为交易日或种子历史，不能统一当月数'


P1 = {'OSAP:2026.10:'+s for s in ['Mom12m','High52','AssetGrowth','ChInv','MaxRet','ReturnSkew']} | {
       'JKP153:'+s for s in ['gp_at','op_at','ocf_at','ami_126d','saleq_su','cash_at']}
TECH_P2 = {'TALIB::'+s for s in ['RSI','ROC','NATR','STDDEV','ADX','OBV']} | {'QLIB::'+s for s in ['BETA','STD','CORR','WVMA']}
PAIR_GROUPS = {
 '一年动量':['OSAP:2026.10:Mom12m','JKP153:ret_12_1'],
 '半年动量':['OSAP:2026.10:Mom6m','JKP153:ret_6_1'],
 '长期反转':['OSAP:2026.10:LRreversal','JKP153:ret_60_12'],
 '一年最高价距离':['OSAP:2026.10:High52','JKP153:prc_highprc_252d'],
 '短期反转':['OSAP:2026.10:STreversal','JKP153:ret_1_0'],
 '资产增长':['OSAP:2026.10:AssetGrowth','OSAP:2026.10:AssetGrowth_q','JKP153:at_gr1'],
 '毛利润资产比':['OSAP:2026.10:GPlag','OSAP:2026.10:GPlag_q','JKP153:gp_at','JKP153:gp_atl1'],
 '存货增长':['OSAP:2026.10:ChInv','JKP153:inv_gr1','JKP153:inv_gr1a'],
 '股价水平':['OSAP:2026.10:Price','JKP153:prc'],
 '月内最大收益':['OSAP:2026.10:MaxRet','JKP153:rmax1_21d','JKP153:rmax5_21d','JKP153:rmax5_rvol_21d'],
 '研发销售比':['OSAP:2026.10:rd_sale','OSAP:2026.10:rd_sale_q','JKP153:rd_sale'],
 '资本周转':['OSAP:2026.10:CapTurnover','OSAP:2026.10:CapTurnover_q','JKP153:at_turnover'],
 '流动比率':['OSAP:2026.10:currat','JKP-EXT251:ca_cl'],
 '速动比率':['OSAP:2026.10:quick','JKP-EXT251:caliq_cl'],
}
peers={sid:(g,'；'.join(x for x in v if x!=sid))for g,v in PAIR_GROUPS.items()for sid in v}
rows=[]
for old in old_rows:
    sid=old['source_id']; origin=old['origin']; n=sid.split(':')[-1]; c=catalog[sid]
    param=c.get('parameters',{}); lookback, warm=warmup(origin,n,param)
    r={'定义ID':sid,'中文说明':'','原文名称':'','来源':origin,'项目分支':old['family'],
       '研究优先级':'','优先级理由':'','现成组合结果':'未找到本定义的官方公开逐项组合结果',
       '组合结果可直接用于什么':'不适用','现成逐股值':'未证实有匹配本定义的现成逐股面板',
       '建议获取方式':'复用已有本地结果，缺口再批量计算','是否需要自算':'未覆盖且需本项目精确版本时需要',
       '已有工具或公式':'','证据性质':'','原研究证据标签':'未核得本定义的逐项预测证据',
       '本项目数值等价已验证':'否','近五年逐股覆盖已验证':'否','本项目有效性已验证':'否',
       '主要缺口':'','所需预热':warm,'月历史位置下限':lookback if lookback is not None else '未统一量化',
       '建议下一步':'','相近概念组':peers.get(sid,('',''))[0] or '未指定跨来源对应',
       '相近定义ID':peers.get(sid,('',''))[1] or '未指定；不是没有相关项',
       '冻结参数':json.dumps(param,ensure_ascii=False,separators=(',',':')),
       '输出分量数':len(c['components']),'本地项目版本':c.get('effective_project_version','未标'),
       '本地输入字段':inputs(c.get('field_role_contract',{})),
       '当前本地完成情况':'本轮不重验生产；已有通过结果优先复用，逐项缺口按正式台账另核',
       '公式或定义证据URL':'','现成结果证据URL':'','逐股数据入口URL':'',
       '证据定位':'','适用边界':'研究顺序建议，不是有效性排名；非本项目验收；同名不等价',
       '核查日期':'2026-12-05 Australia/Melbourne'}
    if origin=='OSAP':
        d=osap[n]; cat=d['Cat.Signal']; public=next((k for k,v in panel_schemas.items()if n in v),None)
        si=summary_indexes['Predictor' if cat=='Predictor' else 'Placebo']; assert n in si
        fname='PredictorSummary.xlsx' if cat=='Predictor' else 'PlaceboSummary.xlsx'
        r.update({'中文说明':CN_OSAP[n],'原文名称':d['LongDescription'],
          '现成组合结果':f'已核实官方{cat}汇总有该项',
          '组合结果可直接用于什么':'阅读原作者统计及安排研究优先级；取得收益序列后才可另算近五年统计',
          '现成逐股值':f'已核实公开{public}.parquet实际字段' if public else '公开逐股文件不含此项；官方要求WRDS',
          '建议获取方式':'优先读官方组合汇总；逐股值可选公开导入' if public else '先用公开组合结果；逐股值走WRDS或复用本地',
          '是否需要自算':'采用作者版可省对应公式计算；坚持本项目精确版本则先比较，缺口再算',
          '已有工具或公式':'官方信号字典及公开实现；本地有冻结适配',
          '证据性质':'实际汇总条目＋实际面板字段' if public else '实际汇总条目＋官方逐股访问限制',
          '原研究证据标签':f"{cat}；原论文证据={d['Predictability in OP'] or '未标'}；复现质量={d['Signal Rep Quality'] or '未标'}",
          '主要缺口':'逐证券月份、缺失与2021—2025终点未核；PERMNO身份桥；历史Nasdaq资格；作者版与Sharadar项目版差异',
          '公式或定义证据URL':'https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/SignalDoc.csv',
          '现成结果证据URL':'https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/'+quote('Portfolios/Full Sets OP/'+fname,safe='/'),
          '逐股数据入口URL':('https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/'+quote('Firm Level Characteristics/'+public+'.parquet',safe='/')) if public else 'https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/main/README.md',
          '证据定位':f"SignalDoc.Acronym={n}；{fname}#full.signalname={n}；"+(f'{public}_schema.json.columns={n}' if public else 'README禁止公开Price/Size/STreversal逐股下载')})
        if sid in P1:
            r['研究优先级']='P1';r['优先级理由']='建议首批代表：已有外部组合结果，可覆盖一个清楚的经济主题；不依据本项目收益挑选'
        elif cat=='Placebo' or (lookback and lookback>61):
            r['研究优先级']='P3';r['优先级理由']='间接或不足的原论文证据，或需要超过五年历史；保留候选，不判定无效'
        else:
            r['研究优先级']='P2';r['优先级理由']='有逐项公开组合证据，作为首批代表之后的候选；同主题先比较定义'
        if cat=='Placebo':r['主要缺口']+='；Placebo不等于已证无效，不能按Predictor证据解释'
        if n in ['FirmAge','BetaTailRisk','RDAbility','MeanRankRevGrowth','FirmAgeMom','MomRev','MomVol']:
            r['主要缺口']+='；本地版本含特定年龄、参考池、回归或质量条件，作者结果不能直接替代'
    elif origin.startswith('JKP'):
        detail=find_tex(n); published=n in us_factors and n in us_ports
        jr=jkp.get(n,[]); r['中文说明']=jkp_name(n);r['原文名称']=jr[0].get('name_new',jr[0].get('name',''))if jr else detail['name']
        r.update({'现成组合结果':'已核实官方USA因子及分组组合发布清单均有此项' if published else '不在本次官方USA因子及组合发布清单中',
          '组合结果可直接用于什么':'原作者美国范围外部初筛；实际序列和近五年完整性未读取' if published else '不能用相近的153项结果冒充此扩展定义',
          '现成逐股值':'官方文档含该特征，逐股需WRDS及CRSP/Compustat；用户权限及实际表字段未核',
          '建议获取方式':'先用公开USA组合结果；权限具备时再接逐股值' if published else '先核WRDS实际字段与权限；不可取时复用本地程序',
          '是否需要自算':'WRDS作者版可省公式计算；无权限或需本项目版时，未覆盖部分自算',
          '已有工具或公式':'官方完整定义表；本地有冻结适配',
          '证据性质':'官方USA发布清单＋原论文映射＋定义表' if published else '官方定义字段；没有已核公开组合结果',
          '原研究证据标签':('原论文映射：'+jr[0].get('cite','未标')+'；原论文significance标签='+jr[0].get('significance','未标')) if jr else '扩展特征定义存在；本次未核得本字段独立预测论文或公开组合结果',
          '主要缺口':'用户WRDS与CRSP/Compustat权限；实际逐股表字段和日期覆盖；历史Nasdaq资格与身份对齐；Sharadar项目版差异',
          '公式或定义证据URL':'https://github.com/bkelly-lab/jkp-data/blob/main/documentation/documentation.tex',
          '现成结果证据URL':'https://jkpfactors.com/data' if published else 'https://data.jkpfactors.com/public/availability.json',
          '逐股数据入口URL':'https://jkpfactors.com/jkp-wrds-guide',
          '证据定位':f"availability.factors.usa & portfolios.usa:{n}={'present' if published else 'absent'}；documentation.tex:{detail['line'] or '未单行解析'}"})
        if sid in P1:r['研究优先级']='P1';r['优先级理由']='建议首批代表：公开USA组合可先读，补充盈利、现金流、流动性等主题；逐股权限不作为读组合的前提'
        elif published and not (lookback and lookback>61):r['研究优先级']='P2';r['优先级理由']='有逐项美国组合发布证据，先做外部证据评审，再决定是否接入逐股'
        else:r['研究优先级']='P3';r['优先级理由']='扩展定义缺公开逐项组合，或长历史要求较高；先核访问和必要性，再投入计算'
        if not published:r['主要缺口']+='；缺本字段公开组合与逐项有效性证据，不将定义存在当作有效'
    elif origin=='TALIB':
        d=ta[n]; category=d['category']; r.update({'中文说明':CN_TA.get(n,CN_TA_CAT.get(category,category)+'：'+n),
          '原文名称':d['name'],'已有工具或公式':'TA-Lib官方函数及本地冻结实现',
          '证据性质':'官方算法函数条目；不是现成股票因子结果或有效性证明',
          '主要缺口':'缺匹配本项目的逐股预计算面板和逐项预测结果；核库版本、参数、初值、缺值和价格口径；先定义如何用于横截面选股',
          '公式或定义证据URL':d['url'],'证据定位':f'Functions.{category}.{n}'})
        if sid in TECH_P2:r['研究优先级']='P2';r['优先级理由']='少量技术代表项；可用现有价格批量算，但先定义方向、尺度与用途'
        elif category in ['Cycle Indicators','Pattern Recognition'] or n in ['ZIGZAG','HA']:
            r['研究优先级']='P4';r['优先级理由']='形态、滤波或转折工具，缺本项目逐项预测证据；先完成代表因子，再决定用途'
        else:r['研究优先级']='P3';r['优先级理由']='算法可复用但未核得现成结果；同类指标先选代表，避免把函数数量当作独立信号数量'
        if category=='Pattern Recognition':r['主要缺口']+='；形态输出不等于未来上涨概率，需另外定义持有期及组合规则'
        if category=='Overlap Studies' or n in ['MOM','STDDEV','VAR','ATR']:
            r['主要缺口']+='；绝对价格或振幅尺度不能直接作为跨股票优劣排名，需先明确标准化方案'
        if n=='ZIGZAG':r['主要缺口']+='；必须审查转折确认是否依赖后续价格及历史重绘'
    elif origin=='QLIB':
        r.update({'中文说明':CN_Q.get(n,'Qlib价量特征：'+n),'原文名称':str(param.get('column',n)),
          '已有工具或公式':'Qlib Alpha158/Alpha360表达式实现；已有本地接入',
          '证据性质':'官方特征表达式，非每项单因子的独立有效性证明',
          '主要缺口':'本项目实际表达式与数据口径核对；缺匹配的逐股预计算结果及逐项预测证据；模型整组表现不证明单列有效',
          '公式或定义证据URL':'https://github.com/microsoft/qlib/blob/main/qlib/contrib/data/loader.py',
          '证据定位':f"catalog.parameters.column={param.get('column')}；formula={param.get('formula')}",
          '研究优先级':'P2' if sid in TECH_P2 else 'P3',
          '优先级理由':'先选少量规范化价量代表；其余同类特征在代表流程通过后再扩展'})
        if n=='BETA':r['主要缺口']+='；当前BETA5为Slope(close,5)/close，不能解释为相对市场的贝塔'
    else:
        r.update({'中文说明':'Formulaic Alpha #'+n,'原文名称':'101 Formulaic Alphas #'+n,
          '已有工具或公式':'原作者公式；项目冻结算子及适配',
          '证据性质':'原论文公式与整组研究；未核得当前单项、当前股票池的现成结果',
          '原研究证据标签':'原论文讨论101项整体，不能据此断言本项目该项已有效',
          '主要缺口':'缺匹配本定义的公开逐股历史值与逐项近期结果；核算子、参考池、缺值、时间与短持有期交易成本',
          '公式或定义证据URL':'https://arxiv.org/abs/1601.00991',
          '证据定位':f'原论文Alpha#{int(n)}；catalog.source_version.appendix_number',
          '研究优先级':'P3','优先级理由':'有公式但缺可直接采用的逐项结果；先做少量代表，跨股票项需完整约定参考池'})
    if lookback and lookback>61:r['主要缺口']+='；近五年检验仍需更早预热，不能只准备五年原始数据'
    r['建议下一步'] = ('先读已发布结果及原定义，不运行新检验；再决定是否采用作者版' if origin in ['OSAP','JKP153'] else
        '先核实际权限与可取字段，再决定导入或自算；保持暂停' if origin=='JKP-EXT251' else
        '先定选股用途和代表项；已有结果复用，缺口未来再用成熟库批量计算')
    if r['相近定义ID']!='未指定；不是没有相关项':r['适用边界']+='；相近概念不保证公式或数值等价，不据此删除'
    rows.append(r)

assert len(rows)==527 and len({r['定义ID']for r in rows})==527
assert {r['定义ID']for r in rows}=={r['source_id']for r in index}==set(catalog)
assert sum(r['输出分量数']for r in rows)==578
assert all(r['中文说明']and r['优先级理由']and r['主要缺口']and r['公式或定义证据URL']for r in rows)
rows.sort(key=lambda r:(r['研究优先级'],r['来源'],r['定义ID']))
with (HERE/'527项研究优先级与证据.csv').open('w',encoding='utf-8-sig',newline='')as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
(HERE/'527项完整证据.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2))
summary={'definitions':527,'components':578,'origins':dict(collections.Counter(r['来源']for r in rows)),
 'priorities':dict(collections.Counter(r['研究优先级']for r in rows)),
 'public_portfolio_results':sum(r['来源']=='OSAP' or (r['来源'].startswith('JKP') and r['定义ID'].split(':')[-1]in us_factors and r['定义ID'].split(':')[-1]in us_ports)for r in rows),
 'openap_public_stock_columns':sum(r['来源']=='OSAP'and '实际字段'in r['现成逐股值']for r in rows),
 'openap_predictors_columns':sum(r['来源']=='OSAP'and r['定义ID'].split(':')[-1]in panel_schemas['Predictors']for r in rows),
 'openap_placebos_columns':sum(r['来源']=='OSAP'and r['定义ID'].split(':')[-1]in panel_schemas['Placebos']for r in rows),
 'openap_categories':dict(collections.Counter(osap[r['定义ID'].split(':')[-1]]['Cat.Signal']for r in rows if r['来源']=='OSAP')),
 'openap_paper_evidence':dict(collections.Counter(osap[r['定义ID'].split(':')[-1]]['Predictability in OP']for r in rows if r['来源']=='OSAP')),
 'jkp_public_USA_results':sum(r['来源'].startswith('JKP')and r['定义ID'].split(':')[-1]in us_factors for r in rows),
 'jkp_extension_not_in_USA_manifest':sum(r['来源']=='JKP-EXT251'and r['定义ID'].split(':')[-1]not in us_factors for r in rows),
 'talib_functions_matched':sum(r['来源']=='TALIB'and r['定义ID'].split(':')[-1]in ta for r in rows),
 'talib_patterns':sum(r['来源']=='TALIB'and r['定义ID'].split(':')[-1].startswith('CDL')for r in rows),
 'required_month_positions_gt61':sum(isinstance(r['月历史位置下限'],int)and r['月历史位置下限']>61 for r in rows),
 'project_equivalent_verified':0,'recent5y_panel_coverage_verified':0,'project_efficacy_verified':0}
(HERE/'SUMMARY.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
source_files=[OLD,index_path,catalog_path,BASE/'PUBLIC_METADATA.json',BASE/'RESEARCH_EVIDENCE.json']
(HERE/'SOURCE_PINS.json').write_text(json.dumps({'scope':'read-only source review; only new research artifacts written',
 'experience':{'release':'7392ceb2389bc9af64f36685043ca92d097c61b83d9e5318af01a8f5a3e48919','revision':1,'adopted':['BASE-RESPONSE-STYLE','BASE-GOOGLE-ACCOUNT']},
 'files':{str(p):sha(p)for p in source_files},'calculators_imported':False,'dependency_windows_read':False,
 'factor_values_downloaded':False,'future_labels_generated':False,'goals_changed':False,
 'classification':'public metadata membership and analyst recommendations, not measured performance ranking'},ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False,indent=2))

def md_cell(s):return str(s).replace('|','\\|').replace('\n',' ')
first=[r for r in rows if r['研究优先级']=='P1']
first_table='\n'.join('| '+ ' | '.join(md_cell(r[k])for k in ['定义ID','中文说明','现成组合结果','现成逐股值'])+' |'for r in first)
report=f'''# 527项指标研究优先级与现成证据

2026-12-05，Australia/Melbourne。已逐项覆盖527项冻结定义、578个输出分量。本轮为文献、目录、字段与发布元数据调研，未计算因子、生成未来标签、检验有效性或恢复Goal。只新增本调研目录文件，原定义、主数据、已有结果和正式台账保持原样。

## 已查清的结果

122项有对应的官方公开组合结果证据：OpenAP65项已经在官方汇总工作簿的实际条目中找到，JKP57项已经在美国因子与分组组合的官方发布清单中找到。它们可用于阅读外部历史证据和安排优先级。尚未读取收益序列、计算近五年指标，也未证明适用于本项目Nasdaq股票池。

OpenAP63项已经在实际逐股Parquet文件的字段中找到，其中Predictors36项、Placebos27项。Price与STreversal在本项目65项中，但不在公开逐股面板，官方要求WRDS。字段存在不证明每只证券每个月都有值。

JKP165项有官方定义对应。57项同时有公开美国组合，另108项扩展定义未出现在本次官方美国组合清单。逐股特征访问需WRDS及CRSP、Compustat权限；本轮未登录，未证实用户权限或实际可取字段。

剩余297项为TA-Lib216、Qlib42、Formulaic39。已找到函数或公式，未在本次官方来源核对中找到可直接采用的本项目逐股历史面板或逐项近期筛选结果。建议先复用已有结果，对真正需要的缺口再批量计算，不把297项理解成必须全部重算。

| 来源 | 定义数 | 公开组合结果证据 | 逐股现成数据 | 默认处理 |
| --- | ---: | --- | --- | --- |
| OpenAP | 65 | 65项实际汇总条目 | 63项实际公开字段，2项需WRDS | 先读外部结果；选择作者版时可省对应公式计算 |
| JKP153 | 57 | 57项实际USA发布清单 | 授权逐股库候选，权限与实际字段未核 | 先读公开组合，后核逐股权限 |
| JKP扩展 | 108 | 不在已核USA发布清单 | 官方定义存在，权限与实际字段未核 | 先核访问和用途，无可用值时才安排自算 |
| TA-Lib | 216 | 本次未找到逐项匹配结果 | 未证实，已有成熟计算实现 | 先选代表项并明确选股规则 |
| Qlib | 42 | 未证实单列独立有效性 | 未证实匹配面板，已有表达式 | 复用现有数据及表达式，不能拿模型整组表现替代单列证据 |
| Formulaic | 39 | 有原论文，未证实本项目逐项结果 | 未证实匹配面板，已有公式与适配 | 先核短持有期用途、参考池与成本 |
| 合计 | 527 | 122项外部结果证据 | 63项公开实际字段，167项需核授权路线，297项默认本地缺口路线 | 这些是获取路线，不是已验证替代数量 |

## 建议的研究优先级

优先级是本轮研究建议，以证据可得性、主题代表性、接入负担和用途明确程度安排，不是收益排名，不是有效性结论，也不批准启动任何实验。

| 级别 | 项数 | 含义 |
| --- | ---: | --- |
| P1 | {summary['priorities']['P1']} | 建议先读的代表项，覆盖动量、盈利、现金流、投资、流动性和收益分布 |
| P2 | {summary['priorities']['P2']} | 有公开组合证据的其他候选，以及少量技术代表，优先于大批同类扩展 |
| P3 | {summary['priorities']['P3']} | 扩展、相近、长预热或间接证据项，先核必要性，不判为无效 |
| P4 | {summary['priorities']['P4']} | 形态、周期滤波和部分转折工具，先明确选股用途，再考虑投入 |

P1建议如下。与其相近的其他定义仍在完整表中保留，并未去重删除。

| 定义ID | 简单解释 | 组合证据 | 逐股获取 |
| --- | --- | --- | --- |
{first_table}

完整表每行还列出冻结参数、输出分量数、本地项目版本、输入字段、相近概念、预热要求、证据定位、主要缺口及建议下一步。

## 需要特别保留的证据边界

- OpenAP65项中，38项为Predictor，27项为Placebo。原论文标签分别为明确30、可能8、间接25、未显示预测性2。标签属于外部原研究，不是本项目结论；Placebo不能统一解释成已证无效。
- TA-Lib216项中有61项蜡烛形态。函数存在只证明有算法，形态数值不等于未来上涨概率。
- Qlib的BETA5在当前冻结定义中为Slope(close,5)/close，衡量价格斜率比例，不是股票相对市场的贝塔。
- 本轮按显式月度参数已识别至少12项需超过61个月历史位置，部分达到240个月。近五年检验期不能自动把这些指标的原始输入缩为五年。其余财报累积或回归需求尚未统一量化。
- FirmAge、BetaTailRisk、RDAbility、MeanRankRevGrowth等项目版本含特定年龄、质量条件、历史回归或参考池。公开同名值不能直接宣称与本项目数值一致。
- 公开组合通常按作者证券范围、方向、权重和形成规则构建。它不能还原本项目逐股分数，也不能证明Nasdaq子池或扣费后选股表现。
- 本轮逐股等价验证0项、近五年逐股覆盖验证0项、项目有效性验证0项。没有下载逐股值，没有给出五年收益排名。

## 当前缺口与关闭条件

| 编号 | 缺口 | 影响与下一步证据 | 状态 |
| --- | --- | --- | --- |
| R01 | 证券月份与近五年终点未核 | 导入前核字段逐证券日期、缺失和退市；当前不以字段存在冒充覆盖 | 未验证 |
| R02 | 作者版与本地项目版不一定等价 | 比较公式、价格、财报、时点、参考池和预定数值样本；采用新版本需明确决策 | 未验证 |
| R03 | WRDS及基础库权限未知 | 以后在授权范围核真实账号权限与实际可取字段；无权限不采购或切换账号 | 未验证 |
| R04 | 公共组合与本项目证券范围不同 | 可以读外部证据；若要证明本项目有效，需另行批准本地检验 | 未验证 |
| R05 | 多指标选择与保留测试期尚未设计 | 启动有效性前确定用途、时间划分、试验次数和多重比较处理 | 未开始 |
| R06 | 已有本地结果的逐项五年缺口未盘点 | 本轮不重验或改正式账；后续先盘点已有结果，禁止全部重算 | 待只读盘点 |
| R07 | P1—P4为建议 | 可用于审阅，不自动改原交付范围、不删除低优先级、不启动计算 | 待用户决定 |

## 证据来源与核查方式

- [OpenAP官方说明及文件目录](https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/main/README.md)。逐股只读取Predictors与Placebos的文件尾元数据，共约1.66MB；没有读取任何数据页。
- [OpenAP Predictor汇总](https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/Portfolios/Full%20Sets%20OP/PredictorSummary.xlsx)及[Placebo汇总](https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/Data-Release-2026.10/Portfolios/Full%20Sets%20OP/PlaceboSummary.xlsx)。只提取名称和发布范围以确认条目，不按收益统计排序。字典、发布日期和例外保存在evidence目录。
- [JKP官方数据页](https://jkpfactors.com/data)、[实际发布清单](https://data.jkpfactors.com/public/availability.json)、[逐股访问指南](https://jkpfactors.com/jkp-wrds-guide)及[定义表](https://github.com/bkelly-lab/jkp-data/blob/main/documentation/documentation.tex)。57项按USA清单精确匹配，未下载组合收益文件。
- [TA-Lib逐函数官方目录](https://ta-lib.org/functions/)、[Qlib官方表达式](https://github.com/microsoft/qlib/blob/main/qlib/contrib/data/loader.py)、[Formulaic原论文](https://arxiv.org/abs/1601.00991)。只确认算法与来源，不把工具当作现成结果。

OpenAP信号字典、JKP因子元数据和定义正文的新取回哈希与上一轮保存材料一致。初次读取固定分支README返回404，已保留失败记录，改读官方main README；固定数据发布分支与数据文件未变。元数据快照及请求回执见FETCH_RECEIPTS.json，来源文件哈希见SOURCE_PINS.json。

## 文件

- [527项完整表](527项研究优先级与证据.csv)：UTF-8 BOM，便于Excel打开。优先用定义ID定位，按优先级、来源或现成数据列筛选。
- [完整机器可读证据](527项完整证据.json)：与CSV同一527行，保留完整来源字段。
- [核查记录](VALIDATION.json)：登记覆盖、计数、来源哈希与代表行复核，不代表研究或业务验收。
'''
(HERE/'研究优先级与证据说明.md').write_text(report)
