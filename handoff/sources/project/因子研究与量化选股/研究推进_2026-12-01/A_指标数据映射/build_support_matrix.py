"""Read frozen definitions and metadata only. No market data, factors or networking.

The mapping is a conservative semantic dependency review, not numerical acceptance.
Every rule is applied to card inputs, never inferred from a factor's name.
"""
from pathlib import Path
import collections
import csv
import hashlib
import json
import re
import sys

OUT = Path(__file__).resolve().parent
ROOT = OUT.parents[1]
CAT = ROOT / '资料整理/全量因子指标目录_2026-12-01'
DATA = ROOT / '研究数据/Sharadar全历史_2026-12-01'
FIELDS = ROOT / '研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv'
VERSION = 'support-mapping-1.0.0'
receipts = {}


def read(path):
    path = Path(path)
    raw = path.read_bytes()
    receipts[str(path)] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    return json.loads(raw)


def load(relative):
    return read(CAT / relative)


def save(name, obj):
    (OUT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2) + '\n')


def records(x):
    return x['records'] if isinstance(x, dict) else x


def unique(xs):
    return list(dict.fromkeys(xs))


field_rows = list(csv.DictReader(FIELDS.open(encoding='utf-8-sig', newline='')))
field_index = {r['table'] + '.' + r['field']: (i + 2, r) for i, r in enumerate(field_rows)}
receipts[str(FIELDS)] = {'sha256': hashlib.sha256(FIELDS.read_bytes()).hexdigest(), 'bytes': FIELDS.stat().st_size}

# Candidate accounting substitutions. These deliberately require adaptation:
# provider conventions differ from Compustat/JKP; names do not establish equality.
financial = {}


def fin(symbols, fields, note='核会计归属、币种尺度及作者回退；ARY/ARQ/ART按当时可用date接入，MR不得回填历史'):
    for symbol in symbols.split():
        financial[symbol] = (['fundamentals.' + f for f in fields.split()], note)


fin('at assets AT', 'assets')
fin('act CA ACT', 'assetsc')
fin('NCA', 'assetsnc')
fin('lct CL', 'liabilitiesc')
fin('lt LT', 'liabilities')
fin('NCL', 'liabilitiesnc')
fin('sale revt SALE', 'revenue')
fin('ni NI', 'netinc')
fin('ib', 'netinccmn netinc netincdis', '非常项前利润/普通股归属不是同义字段；先核作者IB/NI*与供应商净利润组成，不能直接替换')
fin('NIX', 'netinc', '作者含非常项净利润；核总利润/普通股归属/终止经营，不与NI*非常项前利润混同')
financial['NI* / ni_x'] = financial['ib']
fin('NI_QTR NIq niq ni_qtr', 'netinc netinccmn', 'ARQ单季利润候选；核作者IBQ/NIq归属、季度连续和真实date，不能ART冒充单季')
fin('SALE_QTR SALEq sale_qtr', 'revenue', 'ARQ单季收入；不可把YTD或ART当单季，扩展到月不增加独立季度数')
fin('OCF_QTR ocf_qtr', 'ncfo', 'ARQ单季经营现金流候选；核YTD转单季和披露date')
fin('OCF oancf', 'ncfo')
fin('BE ceq SEQ seq', 'equity', '总权益不是已确认作者普通股账面权益；优先股、递延税、少数权益回退按公式另核')
fin('GP', 'gp revenue cor')
fin('COGS cogs', 'cor')
fin('CASH che', 'cashneq')
fin('DEBT', 'debt')
fin('dltt DLTT DEBTLT', 'debtnc', '非流动债务与长期债务到期分类可能不同，核债务口径')
fin('dlc DEBTST', 'debtc', '流动债务与作者短债含义核对，不用流动负债总额替代')
fin('capx CAPX', 'capex', '供应商资本支出符号与作者CAPX正支出口径需核，不静默取绝对值')
fin('dp DP', 'depamor', '折旧加摊销与作者折旧字段组成需核')
fin('INV invt', 'inventory')
fin('PPEN ppent', 'ppnenet')
fin('REC rect', 'receivables')
fin('AP ap', 'payables')
fin('xrd XRD', 'rnd')
fin('xsga XSGA', 'sgna')
fin('xint INT', 'intexp')
fin('txt TAX', 'taxexp')
fin('re RE', 'retearn')
fin('intan INTAN', 'intangibles')
fin('OPEX', 'opex', '核是否包含COGS和SG&A及作者opex_x回退，不能重复扣费用')
fin('ebit EBIT', 'ebit')
fin('EBITDA oibdp', 'ebitda', 'EBITDA和operating income before depreciation仍需组成核对')
fin('oiadp OP', 'opinc')
fin('FCF', 'fcf ncfo capex', '核资本支出符号和作者FCF定义，不叠加供应商已算的FCF')
fin('SHARES shares csho', 'sharesbas sharefactor', '基本股数不是加权平均股数；核拆股基准和多类股归属，不二次复权')
fin('EPS epspx', 'eps', '普通股/稀释/非常项前EPS需按卡片指定选择；拆股口径一致')
fin('dvc DVC DIV dv dvt DIV_TOT', 'ncfdiv dps', '现金流分红符号、普通/优先/总分红与每股分红区分，actions可辅助事件，不承诺相等')
fin('fincf FINCF', 'ncff')
fin('ivncf', 'ncfi')
fin('IVST ivst', 'investmentsc')
fin('LTI ivao', 'investmentsnc', '作者投资与预付款/长期投资定义需核，供应商分类不保证等价')
fin('WC NWC', 'workingcapital assetsc liabilitiesc')
fin('PI pi', 'ebt', '作者税前收入与供应商税前利润组成核对')
fin('BEV', 'equity debt cashneq', '账面企业价值须按卡片净债/优先股/少数权益定义重建，不能将市值EV当BEV')
fin('MEV', 'ev', '供应商EV只是候选；核与作者公司市值、净债和币种日期定义')
fin('NETDEBT', 'debt cashneq')
fin('FX fx FXUSD', 'fxusd', '核换汇方向、金额单位与月度/财报日期；美股上市不代表所有报表原币USD')
fin('OPE', 'revenue cor sgna intexp', '按作者经营利润分子及缺项回退重建，不能直接替换opinc')
fin('COP', 'gp sgna receivables inventory payables', '现金经营利润需按作者营运资本调整式重建；字段候选不等公式相等')
fin('NOA', 'assets cashneq liabilities debt', '按卡片经营/融资资产负债拆分重建；当前候选未证作者精细分类完全覆盖')
fin('OACC', 'netinc ncfo', '经营应计的现金流/资产负债版本须分别核，不自动等同NI-OCF')
fin('TACC', 'netinc ncfo ncfi', '总应计的投资/融资调整与作者公式逐项核')
fin('CALIQ', 'assetsc inventory cashneq receivables', '按卡片CA-INV及现金+应收有序回退，不把所有备选并列必需')
fin('COA', 'assetsc cashneq investmentsc')
fin('COL', 'liabilitiesc debtc')
fin('COWC', 'assetsc cashneq liabilitiesc debtc')
fin('NCOA', 'assets assetsc investmentsnc')
fin('NCOL', 'liabilities liabilitiesc debtnc')
fin('NNCOA LNOA', 'assets assetsc investmentsnc liabilities liabilitiesc debtnc')
fin('FNA', 'cashneq investmentsc investmentsnc')
fin('FNL', 'debt')
fin('NFNA', 'cashneq investmentsc investmentsnc debt')
fin('OA', 'assets cashneq investmentsc investmentsnc')
fin('OL', 'liabilities debt')
fin('ALIQ', 'cashneq assetsc assets intangibles', '按作者资产流动性权重重建，商誉/无形资产细分是否足够另核，不能只用currentratio')
fin('MAT', 'assets equity marketcap', '市场资产价值按卡片资产-账面权益+公司市值，核币种/日期与优先股回退')
fin('FI', 'netinc intexp')
fin('EQNETIS', 'ncfcommon', '净权益融资候选；普通股/全部权益、股份支付和优先股调整按作者公式核')
fin('DBNETIS', 'ncfdebt', '净债务现金融资候选；不能拆成未经提供的总发行/偿还或长短期分项')
fin('NETIS', 'ncfcommon ncfdebt', '净总融资为按定义的净权益与净债之和，币种/符号一致')
fin('EQPO EQNPO', 'ncfdiv ncfcommon', '股东总/净派现依作者定义核；ncfcommon为净融资，不能视为总回购')
fin('prcc_f prccq', 'price', '财年/季度末所用价格按报告期对应；fundamentals.price日期/复权含义须另核')
fin('epspiq', 'eps epsdil', '作者季度包含非常项EPS与供应商基本/稀释EPS组成另核')
fin('dvpsx_c dvpsxq', 'dps', '核每股排除特别股息/股数调整口径；普通dps不保证排除特别股息')
fin('dvp dvpa', 'prefdivis', '优先股分红利润表影响与现金实际分红/拖欠金额不同，必须适配不直接等同')
fin('oancfyq fopt foptyq', 'ncfo', '作者YTD经营现金流/营运资金来源与供应商单季现金流组成有别；按来源公式重建YTD，不自动等价')
fin('mib', 'netincnci', '此仅候选辅助：netincnci是少数股东损益，不能作资产负债表少数股东权益；所需权益缺口另列')
financial.pop('mib')
fin('drc', 'deferredrev', '供应商递延收入未分流动/长期；若原式只需要两者之和可适配，单独分项缺口另列')

identity = {
    'permno': ['tickers.permaticker', 'tickers.ticker'],
    'PERMNO': ['tickers.permaticker', 'tickers.ticker'],
    'stable_security_id': ['tickers.permaticker', 'tickers.ticker'],
    'gvkey': ['tickers.permaticker', 'tickers.relatedtickers'],
    'ticker': ['tickers.ticker'], 'symbol': ['tickers.ticker'],
    'sic': ['tickers.siccode'], 'sicCRSP': ['tickers.siccode'],
    'industry': ['tickers.industry'], 'NAICS': [],
    'exchcd': ['tickers.exchange', 'actions.action'],
    'shrcd': ['tickers.category'],
}
market = {
    'ret': ['stocks.closeadj', 'stocks.date'],
    'daily_ret': ['stocks.closeadj', 'stocks.date'],
    'raw_ret': ['stocks.closeadj', 'stocks.date'],
    'monthly_total_return': ['stocks.closeadj', 'stocks.date'],
    'RI': ['stocks.closeadj', 'stocks.date'],
    'P_adj': ['stocks.closeadj'], 'prc': ['stocks.close'],
    'price': ['stocks.close'], 'price_USD': ['stocks.close'],
    'close': ['stocks.close'], 'high': ['stocks.high'], 'low': ['stocks.low'],
    'THIPRC': ['stocks.high'], 'TLOPRC': ['stocks.low'],
    'LHIPRC': ['stocks.high'], 'LLOPRC': ['stocks.low'],
    'vol': ['stocks.volume'], 'volume': ['stocks.volume'],
    'shrout': ['fundamentals.sharesbas', 'fundamentals.sharefactor'],
    'mve_permco': ['daily.marketcap', 'fundamentals.marketcap', 'tickers.relatedtickers'],
    'mve_c': ['daily.marketcap'], 'ME': ['daily.marketcap'],
    'ME_COMPANY': ['daily.marketcap', 'tickers.relatedtickers'],
    'ME_company': ['daily.marketcap', 'tickers.relatedtickers'],
    'ME_FISCAL': ['fundamentals.marketcap'],
    'divamt': ['actions.action', 'actions.date', 'actions.value'],
    'exdt': ['actions.date', 'actions.action'], 'exdate': ['actions.date', 'actions.action'],
    'ADJFCT': ['stocks.close', 'stocks.closeunadj'],
    'ajex': ['stocks.close', 'stocks.closeunadj'],
    'cfacpr': ['stocks.close', 'stocks.closeunadj'],
    'cfacshr': ['actions.action', 'actions.value'],
    'inReal': ['stocks.close'],
    'inOpen': ['stocks.open'], 'inHigh': ['stocks.high'],
    'inLow': ['stocks.low'], 'inClose': ['stocks.close'], 'inVolume': ['stocks.volume'],
    'O': ['stocks.open'], 'H': ['stocks.high'], 'L': ['stocks.low'],
    'C': ['stocks.close'], 'V': ['stocks.volume'],
    'K': ['daily.marketcap'],
}

# Explicit absent data classes, checked against all 14 table schemas.
absent = {
    'W': '真实成交VWAP；日OHLCV不能反推出成交价量加权VWAP',
    'vwap': '真实成交VWAP；日OHLCV和typical-price VWAP不等原卡真实VWAP',
    'rf': '独立无风险收益率序列', 'mktrf': '作者市场超额收益基准序列',
    'mktrf_lag,current,lead': '作者市场超额收益的lead/lag序列；lead回归估计窗终点必须早于评分',
    'ret_exc': '按作者口径匹配的无风险收益序列以构建超额收益',
    'ret_exc_3l': '三日超额收益及风险自由利率', 'mktrf_3l': '三日市场超额收益基准',
    'smb': '作者SMB组合序列', 'smb_ff': 'French SMB组合序列',
    'smb_hxz': 'HXZ规模因子序列', 'hml': '作者HML组合序列',
    'roe': 'HXZ ROE组合收益序列', 'inv': 'HXZ投资组合收益序列',
    'mktvol_252d': '作者市场收益序列以计算市场波动',
    'corr_1260d': '证券与指定市场收益相关序列',
    'market_ret': '指定全市场收益基准；S&P500变动记录不是指数收益',
    'ewretd': '指定市场等权收益序列', 'MKT': '指定MKT模型收益',
    'rf_US': '独立无风险收益率序列',
    'emp': '员工数，fundamentals/tickers均无该字段',
    'EMP': '员工数，fundamentals/tickers均无该字段',
    'XAD': '单列广告费用，不能用SG&A总额代替',
    'xad': '单列广告费用，不能用SG&A总额代替',
    'XLR': '员工劳动费用', 'PPEGT': '固定资产原值，ppnenet是净额',
    'PPEG': '固定资产原值，ppnenet是净额', 'ppegt': '固定资产原值，ppnenet是净额',
    'PSTK': '优先股账面/赎回/清算价值，prefdivis是利润表分红费用',
    'pstk': '优先股账面价值，prefdivis不是优先股资本',
    'pstkrv': '优先股赎回价值', 'pstkl': '优先股清算价值',
    'TXP': '应付税款单列', 'txp': '应付税款单列',
    'TXDITC': '递延税及投资税抵免，taxliabilities不保证等价',
    'txditc': '递延税及投资税抵免，taxliabilities不保证等价',
}
for symbol in ('fpi statpers meanest tickerIBES fpedats ireccd numest actual medest '
               'fgr5yr fy0a int0a analyst_error SG BM AOP LTG stdev '
               'impl_vol delta days cp_flag imp_vol impl_volC impl_volP impvol '
               'strike_price impl_volatility option_volume open_interest best_bid best_offer '
               'dVIX pin espread_pct_mean ESpreadPct_VW1 ESpreadPct_VW0 '
               'EffectiveSpread_Percent_DW BestBid2 BestOfr2 '
               'credrat anydowngrade ctype cnms customer_gvkey cust_ret '
               'BEA_IO_weights retmatchcustomer retmatchsupplier segment_sic segment_sale '
               'segment_naics msic_returns broker_assets broker_liabilities TB3MS '
               'gnpdefl pbnaa pbnvv pplao pplau pbpro pbpru ncit ncitscale '
               'FoundingYear IPOdate ob fatb fatl ppenb ppenl').split():
    absent[symbol] = '该卡所需专用原料未见于14表字段；分析师/期权/逐笔/供应链/分部/宏观等来源不得用行情或估值比率代替'
for symbols, reason in [
    ('EQBB prstkc prstkcc prstkcyq', '总权益回购金额，ncfcommon仅净融资，无法唯一分离总发行与总回购'),
    ('EQIS sstk sstkyq', '总权益发行金额，ncfcommon仅净融资，无法唯一分离总发行与总回购'),
    ('DLTNETIS DSTNETIS dltis dltr dlcch', '长期/短期债务现金发行偿还分项；ncfdebt仅合并净额，债务余额差不能替代现金流'),
    ('pstkq PSTKQ dc cshrc', '优先股或可转债/转换股份单列，现有debt/equity总额不能分离'),
    ('mib mibq', '资产负债表少数股东权益；netincnci是少数股东损益，不能替代权益存量'),
    ('txdi txdiq txditcq TXDITCQ txdb txfo txfed txpq', '作者所需递延税/税抵免/应付税/国外联邦税细项，taxexp和taxliabilities合计不够'),
    ('aco acoq ao lco lcoq lo loq xpp XPP xacc xaccq XACC', '作者所需其他资产负债/预付或应计费用细项未单列，资产负债合计不足以唯一恢复'),
    ('drlt drltq DRLT DRC', '作者流动/长期递延收入分项；deferredrev总额不能唯一拆分'),
    ('gdwl gdwlq', '商誉单列，intangibles合计不能唯一分离商誉'),
    ('SPI', '特殊项目损益单列，netinc不能唯一分离'),
    ('XIDO', '非常项加终止经营损益，netincdis仅终止经营，不能证明完整覆盖'),
    ('DIV_SPC', '特别股息单列标识，普通dividend动作和dps不保证特别股息分类'),
    ('dvy tstkp', '作者优先股股息/库存股分项，当前字段未提供'),
    ('nopi', '非经营收益单列，opinc与netinc差含税费其他项目不能直接代替'),
    ('G', '公司治理/反收购条款指数，14表未提供'),
    ('npat pcupsu paddml', '专利与引用/补充研发资本数据，14表未提供'),
    ('shortint si', '空头股数/卖空数据，13F put持仓不是short interest'),
    ('secid', '期权标的SECID链接，股权FIGI和permaticker不等OptionMetrics证券键'),
    ('ps_innov', 'Pastor-Stambaugh流动性创新基准序列'),
    ('eps_c_M eps_r_M', '现金流/折现率消息分解的模型创新序列；EPS字段不是该中间量'),
    ('dbreadth', '作者机构持仓广度变化专门序列，持仓样本历史与发布日期需外部定义匹配'),
    ('msa recta', '证券资产/应收等专门附表分项，通用investments/receivables不能证明等价'),
    ('FPI=1 FPI,forecast_fiscal_end FPI=1,forecast_fiscal_end MEANEST MEDEST', '分析师预测期限/财政期与均值或中位数预测，14表无分析师预期'),
    ('historical_sin_list', '罪恶行业历史名单及有效期'),
    ('dm', '抵押/担保债务金额单列，debt合计无法恢复'),
    ('distcd', 'CRSP分配代码及普通/特别/清算分配分类，actions.action不能直接替代完整DISTCD'),
    ('ppegtq', '季度固定资产原值，ppnenet是净值'),
]:
    for symbol in symbols.split():
        absent[symbol] = reason
absent['历史行业/罪恶名单成员与有效期，具体原始名单待核'] = absent['historical_sin_list']

# Composite inputs are resolved through their actual frozen card, preserving
# all downstream constraints rather than guessing a proxy from the factor name.
DERIVED_CARDS = {}
OSAP_DERIVED = {}
DERIVED_STACK = set()

clock = {'time_avail_m', 'time_d', 'date', 'DATE', 'MONTH', 'calendar_month', 'year',
         'quarter', 'current_month', 'fyear', 'datadate', 'unique_fiscal_period'}


def bind(symbol, provider):
    # The symbol is preserved verbatim in output even when an alias is recognized.
    key = symbol
    globalq_alias = {'DLC': 'dlc', 'IBQ': 'NI_QTR', 'INVT': 'INV', 'RECT': 'REC',
                     'REVT': 'SALE', 'PRICE': 'price', 'ME_i,t': 'ME', 'ME weights': 'ME'}
    if provider == 'GLOBALQ_AUTHOR':
        key = globalq_alias.get(key, key)
    if provider.startswith('JKP') and re.fullmatch(r'[a-z]+_x', key):
        key = key[:-2].upper()
    aliases = {'ca': 'CA', 'cl': 'CL', 'at': 'at', 'sale': 'sale', 'me_fiscal': 'ME_FISCAL',
               'ni_x': 'NIX', 'ebitda_x': 'EBITDA', 'ocf_qtr': 'OCF_QTR', 'sale_qtr': 'SALE_QTR'}
    if provider.startswith('JKP'):
        key = aliases.get(key, key)
    if key in absent:
        return {'input': symbol, 'status': '缺核心数据', 'actual_fields': [], 'note': absent[key]}
    if key in clock:
        refs = ['fundamentals.date', 'fundamentals.reportperiod', 'fundamentals.fiscalperiod'] if key in {'fyear', 'datadate', 'unique_fiscal_period'} else ['stocks.date']
        return {'input': symbol, 'status': '需适配', 'actual_fields': refs,
                'note': '作者月份/财年/日期键须从所选原料建立；reportperiod和calendardate不是信息可用日，明确美东会话及评分时钟'}
    if key in identity:
        return {'input': symbol, 'status': '需适配', 'actual_fields': identity[key],
                'note': '自行重算用本地稳定证券/发行人键及历史有效区间；permaticker不等PERMNO/GVKEY。仅导入OSAP值时才需外部键桥；当前exchange/category不回填全历史'}
    if key in market:
        note = '同一证券/快照/调整单位；stocks.close为拆股调整，closeadj再含分配调整；不可再次加分红或再乘拆股。收益按明确端点复合，退出对价另验。'
        if key in {'inReal', 'price', 'prc', 'C', 'close'}:
            note += '通用输入/close须明确选择纯拆股价格或总收益价格；选择本身构成版本约定。'
        if 'ME' in key or key.startswith('mve'):
            note += '公司与类股市值、百万单位、历史股数及FX需核；不对类股重复求和。'
        return {'input': symbol, 'status': '需适配', 'actual_fields': market[key], 'note': note}
    if key in financial:
        refs, note = financial[key]
        refs = unique(refs + ['fundamentals.date', 'fundamentals.dimension', 'fundamentals.reportperiod', 'fundamentals.fiscalperiod'])
        return {'input': symbol, 'status': '需适配', 'actual_fields': refs, 'note': note}
    derived = {
        'history_delta4q': ['NI_QTR', 'SALE_QTR'],
        'CAPX_SALE': ['CAPX', 'SALE'],
        'PPEINV': ['PPEGT', 'INV'],
        'AP_DAYS': ['AP', 'COGS'], 'INV_DAYS': ['INV', 'COGS'], 'REC_DAYS': ['REC', 'SALE'],
        'SALE_EMP': ['SALE', 'EMP'],
        'rvol_252d': ['raw_ret'], 'RealizedVol': ['ret'],
        'same_month_cross_section_returns': ['raw_ret'],
        'first_valid_month': ['stable_security_id', 'monthly_total_return'],
        'FirmAge': ['stable_security_id', 'monthly_total_return'],
        'ConsPosRet': ['ret'], 'ConsNegRet': ['ret'],
        'MarketCapitalization': ['ME'],
        'annual BE': ['BE'], 'AT_f−1,f,...,f+τ': ['AT'],
    }
    if key in derived:
        children = [bind(s, provider) for s in derived[key]]
        return {'input': symbol, 'status': summarize(children), 'actual_fields': base_fields(children),
                'note': '按卡片公式/窗口从以下依赖重建；不是供应商现成值。history_delta4q需按本卡NI或SALE选择，禁止混合。',
                'derived_dependencies': children}
    if provider == 'OSAP' and key in OSAP_DERIVED and key not in DERIVED_STACK:
        dep = OSAP_DERIVED[key]
        DERIVED_STACK.add(key)
        children = [bind(s, provider) for s in dep['definition']['required_inputs']]
        DERIVED_STACK.remove(key)
        return {'input': symbol, 'status': summarize(children), 'actual_fields': base_fields(children),
                'note': '依赖另一张OSAP冻结卡，按原卡完整公式先算；不以类似Sharadar字段代理。',
                'dependency_source_id': dep['source_id'], 'derived_dependencies': children}
    if key in DERIVED_CARDS and key not in DERIVED_STACK:
        dep = DERIVED_CARDS[key]
        DERIVED_STACK.add(key)
        children = [bind(i['symbol'], provider) for i in dep.get('inputs', [])]
        DERIVED_STACK.remove(key)
        return {'input': symbol, 'status': summarize(children), 'actual_fields': base_fields(children),
                'note': '复用冻结目录内依赖卡；需先实现该卡原公式和窗口，不以同名Sharadar比率替代。',
                'dependency_source_id': dep.get('catalog_id', dep.get('source_id')),
                'derived_dependencies': children}
    if key in {'instown_perc', 'maxinstown_perc', 'sharesclass'}:
        return {'input': symbol, 'status': '需适配',
                'actual_fields': ['holdings.units', 'holdings.value', 'holdings.date', 'holdings.investorid',
                                  'holdings_ticker.shrunits', 'fundamentals.sharesbas'],
                'note': '13F仅2013-06起（本地官方说明），不能恢复早年作者样本；期末date不等公开日，先补披露延迟/修订及股数分母。类别/重复申报与最大持有人聚合按卡片核。'}
    if key in {'SpinoffCo'}:
        return {'input': symbol, 'status': '需适配', 'actual_fields': ['actions.action', 'actions.ticker', 'actions.contraticker', 'actions.date'],
                'note': '从行动事件核是否有完整子公司分拆标识和日期，不因actions表存在宣称已覆盖原名单。'}
    if key in {'rdq'}:
        return {'input': symbol, 'status': '定义待明确', 'actual_fields': ['fundamentals.date', 'events.date', 'events.eventcodes'],
                'note': '财报提交日与原作者盈利公告日不同；events是否含所需盈利公告日及可用延迟须按事件码解释，不能把date直接当RDQ。'}
    if key in {'ceqt'}:
        return {'input': symbol, 'status': '需适配', 'actual_fields': ['fundamentals.equity'],
                'note': '按原卡优先普通权益字段回退和滞后，不直接将总权益当同名普通权益。'}
    if key == 'hlspread':
        return {'input': symbol, 'status': '需适配', 'actual_fields': ['stocks.high', 'stocks.low', 'stocks.date'],
                'note': '按本卡Corwin-Schultz日高低价公式及月内N1>=12聚合；是日线估计价差，不是TAQ真实有效价差。'}
    if key == 'cshprq':
        return {'input': symbol, 'status': '需适配', 'actual_fields': ['fundamentals.shareswa', 'fundamentals.sharefactor', 'fundamentals.dimension', 'fundamentals.date'],
                'note': '作者季度加权平均基本股数候选，须核shareswa拆股口径及季度维度，不用sharesbas期末股数直接代替。'}
    if key in {'inReal0', 'inReal1', 'inPeriods'}:
        return {'input': symbol, 'status': '定义待明确', 'actual_fields': [] if key == 'inPeriods' else ['stocks.close', 'funds.close'],
                'note': '通用函数需显式选择输入资产/序列或逐bar参数；BETA的市场解释与响应角色须固定，不能默认任意两只证券。'}
    # OSAP quarterly fields explicitly inherit the financial component mapping;
    # YTD suffix is not silently stripped.
    if provider == 'OSAP' and key.endswith('q') and key[:-1] in financial:
        refs, note = financial[key[:-1]]
        refs = unique(refs + ['fundamentals.date', 'fundamentals.dimension', 'fundamentals.reportperiod', 'fundamentals.fiscalperiod'])
        return {'input': symbol, 'status': '需适配', 'actual_fields': refs,
                'note': 'ARQ实际季度；资产负债为存量、流量单季化按定义核。' + note}
    if re.fullmatch(r'A_\d+', key):
        return {'input': symbol, 'status': '缺核心数据', 'actual_fields': ['stocks.volume'],
                'note': '论文adv为日成交额均值，需逐日实际VWAP×股数；stocks无真实VWAP/成交额，不能直接把volume或close×volume冒充原定义'}
    if key in {'g_industry', 'g_sector', 'g_subindustry'}:
        return {'input': symbol, 'status': '缺核心数据', 'actual_fields': ['tickers.sector', 'tickers.industry'],
                'note': '原卡历史行业/子行业分组；当前tickers分类不足以恢复所需历史体系，需分组有效区间及层级映射'}
    if key == 'r':
        return {'input': symbol, 'status': '需适配', 'actual_fields': ['stocks.close', 'stocks.closeadj'],
                'note': '论文未逐项确定日收益是否含分配；先冻结价格收益/总收益版本与端点，不能混用'}
    return {'input': symbol, 'status': '定义待明确', 'actual_fields': [],
            'note': '卡片中间量/专门字段尚无审定的Sharadar对应；保留原符号和定义定位，不凭名称补成已支持，见unresolved_inputs.json'}


def base_fields(reqs):
    return sorted({f for b in reqs for f in b['actual_fields']})


def summarize(reqs):
    states = {b['status'] for b in reqs}
    if '缺核心数据' in states:
        return '缺核心数据'
    if '定义待明确' in states or not reqs:
        return '定义待明确'
    return '需适配'


def main():
    expected = load('final_notionset_readback_current.json')
    pages = {sid: pg['title'] for pg in expected['pages'] for sid in pg['source_ids']}
    cards, locations, overlays = {}, {}, collections.defaultdict(list)

    def add(fn):
        for card in records(load(fn)):
            sid = card.get('source_id') or card.get('catalog_id') or card.get('id')
            if sid not in pages:
                raise ValueError(('unrecognized card id', sid, fn))
            cards[sid] = card
            locations[sid] = str(CAT / fn)

    for fn in ['osap/osap_331_source_cards_v1.0.0.json', 'literature/jkp153_root_reviewed_v3.json',
               'literature/extension/jkp_extension251_complete_cards.json',
               'technical/talib_catalog_all_v3.json', 'composite/qlib_feature_families.json',
               'literature/formulaic101/formulaic101_complete.json',
               'literature/portfolio_definitions_root_v3.json',
               'literature/globalq_followup/author_unique_definition_cards.json']:
        add(fn)
    original_talib = {k: v for k, v in cards.items() if k.startswith('TALIB:')}
    for fn in ['technical/publication_40_v3.json', 'technical/publication_remaining_v4.json']:
        for card in records(load(fn)):
            sid = card['id']
            cards[sid] = dict(cards[sid], **card)
            overlays[sid].append(str(CAT / fn))
    for patch in load('root_definition_closeout/six_priority_card_corrections.json'):
        sid = patch['source_id']
        cards[sid] = dict(cards[sid])
        cards[sid]['inputs'] = [{'symbol': s} for s in patch['direct_inputs']]
        if patch.get('new_formula'):
            cards[sid]['formula'] = patch['new_formula']
        overlays[sid].append(str(CAT / 'root_definition_closeout/six_priority_card_corrections.json'))
    DERIVED_CARDS.update({c['catalog_id'].split(':')[-1]: c for c in cards.values()
                         if c.get('catalog_id', '').startswith(('JKP153:', 'JKP-EXT251:'))})
    OSAP_DERIVED.update({c['id']: c for c in cards.values() if c.get('source_id', '').startswith('OSAP:')})
    # Static supplements retain ordered alternatives rather than treating all
    # Compustat fallbacks as simultaneous essential requirements.
    supplements = {c['catalog_id']: c for c in load('literature/primary153_definition_closeout/primary153_static_supplements.json')}
    load('literature/primary153_definition_closeout/ordered_field_expression_paths.json')
    lookbacks = {c['id']: c for c in load('root_definition_closeout/talib136_publication_values.json')}
    families = {c['source_id']: c for c in load('osap/canonical_family_and_root_pages_331.json')}
    conflicts = load('technical/VERSION_CONFLICTS_v4.json')
    unreleased = set(next(c['functions'] for c in conflicts['records'] if c['topic'] == 'unreleased_functions'))
    rows = []
    for sid in pages:
        c = cards[sid]
        provider = sid.split(':')[0]
        evidence = [locations[sid], *overlays[sid], str(FIELDS)]
        formula = c.get('formula', c.get('mathematical_definition', c.get('formula_or_rule', c.get('formula_variants', ''))))
        non_test = False
        limitations = ['本矩阵仅依据定义与实际schema；未执行该项数值计算/覆盖率/PIT/预测效果验收。',
                        '历史Nasdaq上市普通股资格按用途区间核；不以当前存续名单或Nasdaq100代替。']
        if provider == 'OSAP':
            inputs = c['definition']['required_inputs']
            formula = c['definition']['precise_implementation_formula']
            window = c['definition']['window_and_minimum']
            timing = c['availability']
            kind = 'OSAP逐股' + c['role'] + '；Sharadar重算另立版本'
            family = families[sid]['canonical_family']
            non_test = c['role'] not in {'Predictor', 'Placebo'}
            source_version = c['sources']['implementation'].get('commit', c['sources']['implementation'].get('version'))
            if not source_version:
                source_version = {'namespace': 'OSAP:2026.10', 'implementation_version': '卡片未给实现版本；原作者Drop条目', 'card_sha256': receipts[locations[sid]]['sha256']}
            frequency = '作者月度评分；原料依本卡日行情/年季财报/事件，窗口不强制换算交易日'
        elif provider == 'TALIB':
            inputs = re.findall(r'`(in\w+)`', c['inputs'])
            window = lookbacks.get(sid, c.get('lookback'))
            timing = c.get('timing', c.get('information_timing'))
            kind = original_talib[sid]['role']
            family = c.get('identity', {}).get('family', sid)
            non_test = bool(original_talib[sid].get('auxiliary_only'))
            source_version = original_talib[sid].get('source', {}).get('implementation_commit', '092329eef3c36a7d7894cede70d8c685e0673516')
            frequency = '选定日/周/月bar后在完整bar可得时评分；Lookback单位bar，默认期数不等日历日'
            if c.get('name', sid.split(':')[-1]) in unreleased:
                limitations.append('固定提交CHANGELOG为Not Released Yet；源码定义不证明本机已发行库可调用。')
            evidence.append(str(CAT / 'technical/VERSION_CONFLICTS_v4.json'))
            if sid in lookbacks:
                evidence.append(str(CAT / 'root_definition_closeout/talib136_publication_values.json'))
        elif provider == 'QLIB':
            inputs = c['input_fields']
            window, timing = c['history_rule'], c['frequency']
            kind, family = '模型输入特征族（保留所有列/窗口变体）', sid
            source_version = c['source_version']
            frequency = c['frequency'] + '；评分须晚于所用当前bar，训练变换仅拟合训练期'
            limitations.append('43族覆盖默认518列/510条唯一表达式，不是43个已有效逐股alpha；所有formula_variants保留于本行。')
        else:
            inputs = [v['symbol'] if isinstance(v, dict) else v for v in c.get('inputs', [])]
            window = c.get('window', c.get('minimum_history'))
            timing = c.get('availability', c.get('input_availability'))
            kind = c.get('object_type', '未注明对象类型')
            family = pages[sid]
            source_version = c.get('source_version', c.get('source', {}))
            if not source_version:
                source_version = {'author_version': '卡片未单列版本号', 'source_url': c.get('source_url'), 'frozen_card_sha256': receipts[locations[sid]]['sha256']}
            non_test = ('portfolio_factor_return' in kind or 'helper_not_alpha' in kind or 'target_not_signal' in kind)
            frequency = '作者月度特征/组合；会计窗口按独立年/季报告，市场窗口依卡片标注交易日或日历月'
            if provider == 'FORMULAIC101':
                frequency = '原料日bar，完整当日输入收妥后评分；嵌套窗口交易日数逐节点计算，浮点窗/算子/缺失先冻结'
                limitations.extend(c.get('open_operator_issues', []))
            if provider.startswith('JKP'):
                limitations.append('JKP标准化字段及coalesce为有序回退而非并列必需；Sharadar替代是新数据版本，非Compustat数值复制。')
                if sid in supplements:
                    evidence.append(str(CAT / 'literature/primary153_definition_closeout/primary153_static_supplements.json'))
                    evidence.append(str(CAT / 'literature/primary153_definition_closeout/ordered_field_expression_paths.json'))
        reqs = [bind(s, provider) for s in inputs]
        if sid in {'JKP153:niq_su', 'JKP153:saleq_su'}:
            dep = 'NI_QTR' if sid.endswith(':niq_su') else 'SALE_QTR'
            for b in reqs:
                if b['input'] == 'history_delta4q':
                    child = bind(dep, provider)
                    b.update(status=child['status'], actual_fields=child['actual_fields'],
                             derived_dependencies=[child], note='仅由本卡' + dep + '重建季度同比变化与历史分布；不混用另一种利润/销售原料。')
        support = summarize(reqs)
        # Direct OHLCV-only Qlib families have all raw schema inputs. Operator
        # implementation and observed numbers remain explicitly unvalidated.
        if provider == 'QLIB' and set(inputs) <= {'open', 'high', 'low', 'close', 'volume'}:
            support = '可支持'
            for b in reqs:
                b['status'] = '可支持'
                b['actual_fields'] = ['stocks.' + b['input']]
                b['note'] = '所需原始日bar字段具备；同一调整基准与历史连续性在用途批次核，未计算特征。'
        if non_test:
            support = '非待测指标'
            limitations.append('组合收益/辅助算子/数据构造/未来训练目标单独归档，不能直接充当逐股评分；未来目标绝不能进入评分输入。')
        raw_data_support = support
        if provider == 'FORMULAIC101' and c.get('ambiguous_minmax_calls'):
            support = '定义待明确'
            limitations.append('本编号min/max第二参数为序列表达式，论文未明确逐元素重载；在裁定前禁止当作完整可执行原定义，原料缺口仍见raw_data_support_status。')
        actual = base_fields(reqs)
        field_evidence = []
        for f in actual:
            if f not in field_index:
                raise ValueError(('invented field', sid, f))
            line, meta = field_index[f]
            field_evidence.append({'field': f, 'path': str(FIELDS), 'line': line,
                                   'unit': meta['unit'], 'description': meta['description']})
        row = {'source_id': sid, 'name': c.get('name_zh', c.get('name', sid)),
               'source_group': provider, 'concept_family': family, 'root_category': pages[sid],
               'indicator_type': kind, 'source_version': source_version,
               'required_fields': inputs, 'input_bindings': reqs, 'actual_table_fields': actual,
               'data_support_status': support, 'evidence_paths': unique(evidence),
               'raw_data_support_status': raw_data_support,
               'field_evidence': field_evidence, 'definition': formula,
               'input_score_frequency_notes': frequency, 'window_unit_notes': window,
               'availability_notes': timing, 'specific_limits': limitations,
               'numerically_validated_in_this_task': False,
               'support_scope': 'Sharadar字段及语义依赖，不代表数值/效果通过'}
        if provider == 'OSAP':
            row['osap_precomputed_route'] = {
                'version': 'OSAP:2026.10原作者逐股值，不以Sharadar替代',
                'required': ['permno', 'yyyymm/time_avail_m', c['id']],
                'state': '现成值来源入口已有；本批未扫描逐股包、未验证单项覆盖/数值',
                'note': c['availability']['ready_signal_import'],
                'independent_of_sharadar_recompute': True,
                'recompute_version': 'Sharadar-recompute:' + sid,
            }
        if sid in supplements:
            row['jkp_static_dependency_supplement'] = supplements[sid]
        if provider == 'TALIB':
            row['implementation_release_status'] = ('固定未发行源码条目；运行库可用性未验' if c.get('name', sid.split(':')[-1]) in unreleased else '固定源码/网页版本；本机调用未验')
        if provider == 'FORMULAIC101':
            row['definition_constraints'] = {
                'ambiguous_minmax_calls': c.get('ambiguous_minmax_calls', []),
                'open_operator_issues': c.get('open_operator_issues', []),
                'fractional_windows': c.get('fractional_windows', []),
                'executable_definition_accepted': False,
            }
        rows.append(row)
    expected_ids = list(pages)
    actual_ids = [r['source_id'] for r in rows]
    assert len(rows) == len(set(actual_ids)) == 1153
    assert set(expected_ids) == set(actual_ids) == set(cards)
    save('support_matrix.json', rows)
    with (OUT / 'support_matrix.csv').open('w', encoding='utf-8-sig', newline='') as f:
        cols = list(rows[0])
        cols = unique(cols + [k for r in rows for k in r])
        writer = csv.DictWriter(f, fieldnames=cols)
        writer.writeheader()
        for r in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v for k, v in r.items()})
    unresolved = collections.defaultdict(list)
    missing = collections.defaultdict(list)
    for r in rows:
        for b in r['input_bindings']:
            if b['status'] == '定义待明确':
                unresolved[b['input']].append(r['source_id'])
            if b['status'] == '缺核心数据':
                missing[b['input']].append(r['source_id'])
    save('unresolved_inputs.json', dict(sorted(unresolved.items())))
    save('missing_core_inputs.json', dict(sorted(missing.items())))
    stats = dict(collections.Counter(r['data_support_status'] for r in rows))
    report = {'version': VERSION, 'status': 'ISSUES' if unresolved else 'PASS',
              'expected': 1153, 'actual': len(rows), 'unique': len(set(actual_ids)),
              'missing_ids': sorted(set(expected_ids) - set(actual_ids)), 'extra_ids': sorted(set(actual_ids) - set(expected_ids)),
              'duplicates': [k for k, n in collections.Counter(actual_ids).items() if n > 1],
              'source_counts': dict(collections.Counter(r['source_group'] for r in rows)),
              'support_counts': stats,
              'source_support_counts': {p: dict(collections.Counter(r['data_support_status'] for r in rows if r['source_group'] == p)) for p in sorted({r['source_group'] for r in rows})},
              'unresolved_input_symbols': len(unresolved),
              'unresolved_rows_including_non_test': sum(any(b['status'] == '定义待明确' for b in r['input_bindings']) for r in rows),
              'remaining_unmapped_source_ids': 0,
              'tables': sorted({r['table'] for r in field_rows}),
              'table_count': len({r['table'] for r in field_rows}),
              'no_silent_loss': True,
              'count_explanation': '1153为冻结来源定义/版本/族ID；Qlib43族覆盖518列/510唯一表达式。组合/工具/训练目标保留行但不当逐股待测信号。OSAP现成值与Sharadar重算是分支，不扩增冻结ID计数。',
              'check_scope': '逐项提取实际卡片依赖并核字段存在；分类可含明确待定义依赖，不等所有指标已完成可执行语义适配。',
              'not_done': ['未读或哈希数GB原表', '未计算因子、IC、分组、回测', '未数值或预测验收', '未下载/付费/浏览器/外部模型/Notion或Drive写入'],
              'command': 'python3 ' + str(Path(__file__).resolve()),
              'python_version': sys.version,
              'code_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    save('coverage_report.json', report)
    table_roles = {
        'descriptions': '字段元数据', 'tickers': '身份分类与证券元数据，历史区间另核',
        'fundamentals': '年/季/TTM财报，按AR及时点适配', 'daily': '日估值比率，不是OHLCV',
        'actions': '公司行动/代码上市变更辅助', 'events': '事件码，具体事件含义另核',
        'sp500': 'S&P500成员变动，不是Nasdaq资格', 'stocks': '股票OHLCV',
        'funds': '基金OHLCV，不补普通股池', 'metrics': '预计算指标，不保证作者同窗口同定义',
        'insiders': '内部人申报，非13F持仓', 'holdings': '机构13F逐项持仓',
        'holdings_ticker': '13F证券聚合', 'holdings_investor': '13F投资人聚合',
    }
    save('table_support_inventory.json', [
        {'table': t, 'role': table_roles[t],
         'referencing_source_rows': sum(any(f.startswith(t + '.') for f in r['actual_table_fields']) for r in rows)}
        for t in report['tables']])
    for name in ['docs_stocks.html', 'docs_fundamentals.html', 'docs_holdings.html',
                 'docs_insiders.html', 'docs_daily.html', 'docs_tickers.html', 'source_manifest.json']:
        path = DATA / 'source_docs' / name
        raw = path.read_bytes()
        receipts[str(path)] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    for path in [ROOT / '研究框架/sharadar_adapter.py', ROOT / '研究框架/Sharadar适配工程交付_v3.md']:
        raw = path.read_bytes()
        receipts[str(path)] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    save('input_manifest.json', {'version': VERSION, 'files': receipts,
                                'official_docs_root': str(DATA / 'source_docs'),
                                'existing_adapter_readonly': str(ROOT / '研究框架/sharadar_adapter.py')})
    save('source_entrypoints.json', [{'source_group': p, 'count': report['source_counts'][p],
                                    'card_paths': unique(locations[r['source_id']] for r in rows if r['source_group'] == p),
                                    'source_ids': [r['source_id'] for r in rows if r['source_group'] == p]}
                                   for p in report['source_counts']])
    priorities = [
        ('OSAP:2026.10:Mom12m', '量价', '已有mom12m适配器和月末端点工程检查，先核11个滞后月与总收益口径。', 'stocks.closeadj/date，交易会话表及历史合格区间；窗口12个月末端点形成11个月收益。'),
        ('OSAP:2026.10:AssetGrowth', '财报', '已有asset_growth适配器，结构简单，可与量价共用评分接口验证复用。', 'fundamentals ARY assets/date/reportperiod/fiscalperiod，连续两个财年、币种和发行人键；月度延用按披露date。'),
        ('QLIB::CLOSE', '量价特征族', '只用close，先验证Ref方向及当前价归一，再扩至多窗口。', 'stocks.close/date，完整bar，按formula_variants最长59滞后准备60点；非独立alpha方向声明。'),
        ('TALIB::RSI', '量价', '单一价格输入，检查预热、平价版本和零涨跌边界。', 'stocks.close/date，选定周期及固定TA版本；默认14周期至少15点，收盘可得后评分。'),
        ('JKP153:at_gr1', '财报', '与OSAP资产增长保留版本差异，检查会计模型合并和一年滞后。', 'fundamentals assets/ARY或作者年季模型所需ARQ，按period与date对齐，不直接把12月行当独立年报。'),
        ('JKP153:gp_at', '财报', '引入利润流量与资产存量的比率，验证第二种财报公式及单位。', 'fundamentals gp/revenue/cor/assets、dimension、披露date、币种；核年度/TTM分子和当期资产分母。'),
    ]
    by_id = {r['source_id']: r for r in rows}
    save('representative_priority.json', [{'order': i, 'source_id': sid, 'type': typ, 'reason': reason,
                                         'required_data_and_window': needed, 'support_status': by_id[sid]['data_support_status'],
                                         'evidence_paths': by_id[sid]['evidence_paths'],
                                         'selection_basis': '依赖简单、可独立复算及既有适配器复用；未按预期收益挑选',
                                         'numerical_acceptance': '未在本任务执行'}
                                        for i, (sid, typ, reason, needed) in enumerate(priorities, 1)])
    save('first_batch_support.json', {
        'status': '可冻结支持信息；数值及用途数据验收未做', 'version': VERSION,
        'selection_basis': '既有适配器与简单依赖，非预期收益',
        'rows': [by_id[sid] for sid in ['OSAP:2026.10:Mom12m', 'OSAP:2026.10:AssetGrowth', 'QLIB::CLOSE', 'TALIB::RSI']],
        'existing_kernels': {'Mom12m': '研究框架/sharadar_adapter.py::mom12m', 'AssetGrowth': '研究框架/sharadar_adapter.py::asset_growth'},
        'required_common_inputs': ['用途股票历史合格区间', '同证券/快照和调整基准', '实际美东交易会话与评分时刻'],
        'release_boundary': '本支持冻结不授权跑IC/分组/回测；其他项按缺口单独处理，不作全局阻断。'})
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
