"""Chinese labels keyed by source identifier. They never override the original definitions."""
NAMES={}
def names(keys,labels):
    for key,label in zip(keys.split(),labels.split(),strict=True):
        if key in NAMES:raise ValueError(key)
        NAMES[key]=label

names('table indicator isfilter isprimarykey title description unittype',
      '所属表或代码组 字段或条目标识 可用作筛选条件 是否为主键组成部分 条目标题 条目说明 单位类型')
names('permaticker ticker name exchange isdelisted category cusips siccode sicsector sicindustry figi famaindustry sector industry scalemarketcap scalerevenue relatedtickers currency location lastupdated firstadded firstpricedate lastpricedate firstquarter lastquarter secfilings companysite',
      '供应商永久编号 证券代码 发行人名称 主上市交易所标签 退市标记 发行人或产品分类 CUSIP列表 SIC代码 SIC板块 SIC行业 综合FIGI Fama行业 板块 行业 市值规模档 营收规模档 关联代码 报表币种 注册地点 最近更新日 首次收录日 首个行情日 最后行情日 首个可用财季 最后可用财季 SEC文件链接 公司网站')
names('open high low close volume closeadj closeunadj',
      '拆股调整开盘价 拆股调整最高价 拆股调整最低价 拆股调整收盘价 调整后成交量 拆股分红及分拆调整收盘价 未调整收盘价')
names('dimension calendardate reportperiod fiscalperiod accoci assets assetsavg assetsc assetsnc assetturnover bvps capex cashneq cashnequsd cor consolinc currentratio de debt debtc debtnc debtusd deferredrev depamor deposits divyield dps',
      '报表披露及期间维度 对齐自然日历的日期 财务报告期末 财务期间 累计其他综合收益 总资产 平均资产 流动资产 非流动资产 资产周转率 每股账面价值 资本支出 现金及等价物 现金及等价物美元值 营业成本 合并损益 流动比率 债务权益比 债务总额 流动债务 非流动债务 债务美元值 递延收入 折旧摊销及增值 存款负债 股息率 每股普通股股息')
names('ebit ebitda ebitdamargin ebitdausd ebitusd ebt eps epsdil epsusd equity equityavg equityusd ev evebit evebitda fcf fcfps fxusd gp grossmargin intangibles intexp invcap invcapavg inventory investments investmentsc investmentsnc liabilities liabilitiesc liabilitiesnc marketcap',
      '息税前利润 息税折旧摊销前利润 EBITDA利润率 EBITDA美元值 EBIT美元值 税前利润 基本每股收益 稀释每股收益 基本每股收益美元值 归母股东权益 平均股东权益 股东权益美元值 企业价值 企业价值除以EBIT 企业价值除以EBITDA 自由现金流 每股自由现金流 美元换算汇率 毛利 毛利率 商誉及无形资产 利息费用 投入资本 平均投入资本 存货 投资总额 流动投资 非流动投资 负债总额 流动负债 非流动负债 市值')
names('ncf ncfbus ncfcommon ncfdebt ncfdiv ncff ncfi ncfinv ncfo ncfx netinc netinccmn netinccmnusd netincdis netincnci netmargin opex opinc payables payoutratio pb pe pe1 ppnenet prefdivis price ps ps1',
      '现金净变化 收购处置业务净现金流 股权发行回购净额 债务发行偿还净额 股息及其他现金分配 筹资净现金流 投资活动净现金流 买卖投资净现金流 经营净现金流 汇率对现金的影响 净利润 普通股股东净利润 普通股股东净利润美元值 终止经营损益 少数股东损益 净利率 经营费用 营业利润 各类应付款 股息支付率 市净率 市值口径市盈率 每股口径市盈率 固定资产净额 优先股股息损益影响 调整后收盘价 市值口径市销率 每股口径市销率')
names('receivables retearn revenue revenueusd rnd roa roe roic ros sbcomp sgna sharefactor sharesbas shareswa shareswadil sps tangibles taxassets taxexp taxliabilities tbvps workingcapital',
      '各类应收款 累计留存收益或亏损 营业收入 营业收入美元值 研发费用 平均资产收益率 平均净资产收益率 投入资本回报率 销售回报率 股份支付 销售及管理费用 股份换算因子 基本股数 加权平均股数 稀释加权平均股数 每股销售额 有形资产价值 税项资产 所得税费用 税项负债 每股有形资产账面价值 营运资本')
names('action contraticker contraname eventcodes note formtype ownername officertitle isdirector isofficer istenpercentowner transactiondate securityadcode transactioncode sharesownedbeforetransaction transactionshares sharesownedfollowingtransaction transactionpricepershare transactionvalue securitytitle directorindirect natureofownership dateexercisable priceexercisable expirationdate rownum',
      '行动类型 关联方代码 关联方名称 事件代码列表 备注 申报表类型 持有人姓名或名称 高管职务 董事标记 高管标记 持股百分之十股东标记 交易日 取得或处置代码 交易代码 交易前持股数 交易股数 交易后持股数 每股交易价格 交易金额 证券名称 直接或间接持有 持有性质 可行权日期 行权价格 到期日 申报记录序号')
names('investorid securitytype units investorname totalvalue percentoftotal',
      '机构投资者代码 证券类型 持有单位数 机构名称 全部证券持有价值 占季度机构持仓总额比例')
for code,label in zip('shr cll put wnt dbt prf fnd und'.split(),'普通股 看涨期权 看跌期权 权证 债务证券 优先股 基金 未识别证券'.split(),strict=True):
    for suffix,metric in zip(['holders','holdings','units','value'],['持有机构数','不同持仓数','持有单位数','持有价值'],strict=True):
        NAMES[code+suffix]=label+metric
names('beta1y beta5y dividendyieldforward dividendyieldtrailing high52w high5y low52w low5y ma200d ma200w ma50d ma50w return1y return5y returnytd volumeavg1m volumeavg3m',
      '一年日频贝塔 五年月频贝塔 预期股息率 历史股息率 52周最高价 五年最高价 52周最低价 五年最低价 200日均价 200周均价 50日均价 50周均价 一年总回报 五年总回报 年初至今总回报 一个月平均成交量 三个月平均成交量')
DATE={'stocks':'交易日','funds':'交易日','fundamentals':'AR申报日或MR报告期末','daily':'定价交易日',
      'actions':'公司行动日期','events':'公司事件申报日','insiders':'申报日','sp500':'指数行动日期','metrics':'最近行情日',
      'holdings':'自然季度末','holdings_ticker':'自然季度末','holdings_investor':'自然季度末'}
def label(t,c):
    if c=='date':return DATE[t]
    if c=='value':return {'holdings':'持有价值','actions':'按行动类型解释的数值'}[t]
    if (t,c)==('metrics','price'):return '价格'
    if t=='tickers' and c in ('name','ticker'):return {'name':'主体名称','ticker':'证券或机构代码'}[c]
    return NAMES[c]
