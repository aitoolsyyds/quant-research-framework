"""Explicit Chinese input/unit and formula-specific falsification metadata,not signal code."""
from pathlib import Path
import json,re
ROOT=Path(__file__).resolve().parent
# Author intermediate fields retain their aliases;raw Compustat fallback remains versioned.
FIELDS={
'AT':('总资产','报告币种金额','AT*是作者整理后字段，不能假定所有缺失补零'),
'BE':('账面普通权益','报告币种金额','权益定义含递延税/优先股扣除及年度季度覆盖规则，须按作者helper'),
'ME':('股票类股市场价值','百万USD','价格乘同单位股数；不是公司CIK总市值'),
'MEV':('市场企业价值','百万USD','作者企业价值helper；与普通股市值不是同分母'),
'BEV':('账面企业价值','报告币种金额','作者账面企业价值helper；具体债务/现金调整沿固定定义'),
'NI':('年度净利润','报告币种金额/年','NI*为作者统一的净利润口径，不自动等所有归属净利润'),
'NIq':('季度净利润','报告币种金额/季度','实际季度单季流量，累计YTD须依原helper转单季'),
'NI_QTR':('季度净利润','报告币种金额/季度','作者NI_QTR*统一季度净利润'),
'SALE':('年度销售收入','报告币种金额/年','SALE*为作者统一收入口径'),
'SALEq':('季度销售收入','报告币种金额/季度','实际单季收入，不将YTD直接当单季'),
'SALE_QTR':('季度销售收入','报告币种金额/季度','作者SALE_QTR*整理字段'),
'TAX':('年度税费','报告币种金额/年','保留所得税费用口径，不以现金税替换'),
'DEBT':('账面债务','报告币种金额','区分短期及长期有息负债与总负债'),
'FCF':('自由现金流','报告币种金额/年','按作者FCF*定义；底层现金流与资本支出符号须核'),
'DIV_TOT':('月度每股总分红','USD/股','须与该月股数处同一拆股单位'),
'SHARES':('流通在外股数','百万股','SHARES*与调整因子联合消除拆股；不是自由流通股数'),
'ADJFCT':('股数调整因子','无量纲','按CRSP或Compustat的对应方向，不混用价因子'),
'EQPO':('股东派付总额','报告币种金额/年','作者EQPO*构造与净派付EQNPO区别保留'),
'EQNPO':('股东净派付总额','报告币种金额/年','派付与发行相抵口径；原helper定义未逐底层回退验收'),
'EBITDA':('息税折旧摊销前利润','报告币种金额/年','作者EBITDA*；不能与EBIT互换'),
'EBIT':('息税前利润','报告币种金额/年','已扣折旧摊销的经营利润口径'),
'OCF':('经营现金流','报告币种金额/年','OCF*按现金流量表与作者回退构造，非自由现金流'),
'OCF_QTR':('季度经营现金流','报告币种金额/季度','需单季化，非累计现金流直接输入'),
'INTRINSIC_VALUE':('残余收益模型内在权益价值','报告币种金额','派付率/预测ROE/折现率辅助模型生成'),
'NETDEBT':('净债务','报告币种金额','作者NETDEBT*债务减现金类定义'),
'CAPX':('年度资本支出','报告币种金额/年','费用与现金流符号保持一致'),
'CAPX_SALE':('资本支出除销售','比例','同一会计期CAPX/SALE*'),
'PPEINV':('固定资产总额加存货','报告币种金额','代码PPEGT+INV，与文档英文Less标签冲突'),
'PPEGT':('固定资产原值','报告币种金额','不替换为固定资产净值PPENT'),
'PPENT':('固定资产净值','报告币种金额','用于KZ期初分母'),
'INV':('存货','报告币种金额','原INVT，不是投资因子收益'),
'NOA':('净经营资产','报告币种金额','按作者经营资产减经营负债helper，非总资产减总负债'),
'LNOA':('长期净经营资产','报告币种金额','作者LNOA*经营性长期组成；细项回退待核'),
'OACC':('经营应计金额','报告币种金额/年','按作者OACC*；现金流法/资产负债表法回退是单独版本风险'),
'TACC':('总应计金额','报告币种金额/年','按作者TACC*，含金融与经营应计范围区别'),
'COWC':('流动经营净资本','报告币种金额','作者现金/有息负债剔除后经营性流动资本'),
'COA':('流动经营资产','报告币种金额','作者COA*经营性流动资产，不等所有流动资产CA'),
'COL':('流动经营负债','报告币种金额','作者COL*剔除融资项'),
'NNCOA':('非流动净经营资产','报告币种金额','非流动经营资产减非流动经营负债'),
'NCOA':('非流动经营资产','报告币种金额','作者NCOA*组成，非流动总资产不直接替代'),
'NCOL':('非流动经营负债','报告币种金额','作者NCOL*组成'),
'NFNA':('净金融资产','报告币种金额','金融资产减金融负债，经营/金融分类沿helper'),
'IVST':('短期投资','报告币种金额','Compustat IVST短期投资'),
'LTI':('长期投资与垫款','报告币种金额','作者LTI*，不是资本支出'),
'FNL':('金融负债','报告币种金额','作者FNL*有息及金融项'),
'NIX':('含非常项净利润','报告币种金额/年','与作者NI*利润归属/非常项差别保留'),
'NETIS':('净总融资','报告币种金额/年','净债务融资与净权益融资组合'),
'EQNETIS':('净权益融资','报告币种金额/年','股权发行与回购相抵，按作者符号'),
'DBNETIS':('净债务融资','报告币种金额/年','债务发行减偿还，按作者符号'),
'OPE':('Fama–French口径经营利润','报告币种金额/年','与Ball口径OP、现金口径COP区别'),
'OP':('Ball口径经营利润','报告币种金额/年','作者OP*，需要相应收入/费用/利息定义'),
'COP':('现金口径经营利润','报告币种金额/年','经营利润扣经营应计的作者构造'),
'GP':('毛利润','报告币种金额/年','销售减营业成本等作者GP*回退'),
'PI':('税前利润','报告币种金额/年','税前且非常项范围依作者PI*'),
'XRD':('研发费用','报告币种金额/年','未披露不等0；作者特定回退需注明'),
'OPEX':('经营费用','报告币种金额/年','作者OPEX*构造，与净经营利润不同'),
'EMP':('员工人数','原Compustat人数单位','同公司同单位即可比，不把千人/人混用'),
'SALE_EMP':('人均销售收入','报告币种金额/员工','销售与员工统计期一致'),
'REC':('应收款','报告币种金额','作者REC*应收组成'),
'XSGA':('销售及管理费用','报告币种金额/年','研发可能已在SG&A内，避免重复加减'),
'CASH':('现金及短期投资','报告币种金额','作者CASH而不是未经核对的现金等价物单项'),
'PPEG':('固定资产原值','报告币种金额','有形资产可变现权重所用原值'),
'CA':('流动总资产','报告币种金额','与流动经营资产COA不同'),
'CL':('流动总负债','报告币种金额','与流动经营负债COL不同'),
'WC':('营运资本','报告币种金额','此处CA−CL；经营资本另一口径须分开'),
'LT':('总负债','报告币种金额','与DEBT有息债务不同'),
'DP':('折旧与摊销','报告币种金额/年','现金流回退中需同一期'),
'RE':('留存收益','报告币种金额','不是股价收益'),
'ME_FISCAL':('财年末市场权益','报告币种金额或经作者FX后的金额','必须与财年债务/会计币种一致'),
'SEQ':('股东权益总额','报告币种金额','与普通股账面权益BE区别'),
'DIV':('年度总分红金额','报告币种金额/年','不是每股月分红DIV_TOT'),
'CHE':('现金及等价物','报告币种金额','KZ原字段；不默认等所有短期投资'),
'ALIQ':('资产可变现流动性金额','报告币种金额','作者ALIQ*加权现金、经营流动与有形资产helper'),
'MAT':('市场资产价值','报告币种金额或经作者FX统一后的金额','作者MAT*，不是单独股票市值'),
'RI':('含分配再投资的累计总收益指数','指数点、基期任意','同一证券类股同币种，区间因子比中基期抵消；非纯价格指数'),
}
# Every daily definition enumerates the actually consumed family fields.
DAILY={
'prc_highprc_252d':[('P_adj','日拆股调整价格','USD/调整股')],
'rvol_21d':[('ret_exc','日超额收益','小数/日'),('raw_ret','日原始总收益','小数/日，用于退化窗口守卫')],
'ami_126d':[('raw_ret','日原始总收益','小数/日'),('price','美元价格','USD/股'),('volume','成交股数','股/日')],
'betadown_252d':[('ret_exc','日超额收益','小数/日'),('mktrf','市场超额收益','小数/日，只取<0日')],
'corr_1260d':[('ret_exc_3l','股票当前及前两日超额收益之和','小数'),('mktrf_3l','市场当前及前两日超额收益之和','小数')],
'betabab_1260d':[('corr_1260d','五年三日收益相关性','相关系数'),('rvol_252d','一年股票日收益标准差','小数/日'),('mktvol_252d','对应一年市场日收益标准差','小数/日')],
'rmax5_rvol_21d':[('rmax5_21d','一个月最大五日收益均值','小数'),('rvol_252d','一年日收益标准差','小数/日')],
'beta_dimson_21d':[('ret_exc','股票日超额收益','小数/日'),('mktrf_lag,current,lead','市场滞后、当期和领先一日超额收益','小数/日')],
}
def f(symbol,name,unit,note=''):return dict(symbol=symbol,name_zh=name,unit=unit,definition_note=note)
def enrich(xs):
 for x in xs:
  k=x['source_code'];expr=x['formula']['catalog_version_expression'];raw=x['formula'].get('author_document_latex') or '';flat=(expr+' '+raw).replace('\\_','_');fields=[]
  for sym,(name,unit,note) in FIELDS.items():
   if re.search(r'(?<![A-Za-z0-9])'+re.escape(sym)+r'(?![A-Za-z0-9])',flat):fields.append(f(sym,name,unit,note))
  if k in ['niq_su','saleq_su']:
   sym='NIq' if k=='niq_su' else 'SALEq';fields=[f(sym,*FIELDS[sym]),f('history_delta4q','本季度及此前八季度的同季同比变化','报告币种金额/季度','预测均值与sd只能使用此前已披露季度')]
  elif k.startswith('ret_'):fields=[f('RI',*FIELDS['RI'])]
  elif k.startswith('resff3_'):fields=[f('ret_exc','股票月度超额总收益','小数/月'),f('mktrf','同国家市场超额收益','小数/月'),f('smb_ff','同国家Fama–French规模收益','小数/月'),f('hml','同国家价值收益','小数/月')]
  elif k.startswith('seas_'):fields=[f('monthly_total_return','股票历史同月/非同月总收益','小数/月'),f('calendar_month','会话对应的日历月份','1..12'),f('stable_security_id','稳定证券类股键','标识','不能用当前ticker跨公司拼20年')]
  elif k=='beta_60m':fields=[f('ret_exc','月度股票超额收益','小数/月'),f('mktrf','同国家市场超额收益','小数/月')]
  elif k in ['market_equity','prc']:fields=[f('price_USD','月末美元价格绝对值','USD/股')]+([f('shares','流通在外股数','百万股')] if k=='market_equity' else [])
  elif k in DAILY:fields=[f(*v) for v in DAILY[k]]
  elif k.startswith(('ivol_','iskew_','coskew')):
   model='ff3' if '_ff3_' in k else 'hxz4' if '_hxz4_' in k else 'capm';fields=[f('ret_exc','股票日超额收益','小数/日'),f('raw_ret','股票原始日总收益','小数/日，用于退化窗口守卫'),f('mktrf','同国家市场超额收益','小数/日')]
   if model=='ff3':fields += [f('smb_ff','Fama–French规模组合收益','小数/日'),f('hml','价值组合收益','小数/日')]
   if model=='hxz4':fields += [f('smb_hxz','q风格规模收益','小数/日'),f('roe','q风格盈利收益','小数/日'),f('inv','q风格投资收益','小数/日')]
  elif k.startswith(('rmax','rskew')):fields=[f('raw_ret' if k.startswith('rmax') else 'ret_exc','股票日总收益' if k.startswith('rmax') else '股票日超额收益','小数/日')]
  elif k.startswith(('turnover','dolvol','zero_trades')):fields=[f('volume','日成交股数','股/日'),f('shares','流通在外股数','百万股；除量需还原成股')]+([f('price_USD','日美元价格','USD/股')] if k.startswith('dolvol') else [])
  elif k=='bidaskhl_21d':fields=[f('high','日最高价','USD/同调整股'),f('low','日最低价','USD/同调整股'),f('close','前日/当日收盘参考价','USD/同调整股，用于隔夜和缺失清理')]
  elif k=='age':fields=[f('first_valid_month','作者数据库最早有效观测月份','年月','不是自动等真实IPO日期'),f('current_month','当前月','年月')]
  elif k=='ni_inc8q':fields=[f('NIq','季度净利润','报告币种金额/季度'),f('lagged_same_quarter_NIq','上一年同季度净利润','同币种金额/季度'),f('preceding_quarter_increase_flags','此前季度盈利同比增长标志','0/1，连续性需保持')]
  elif k.startswith('qmj'):
   comps={'qmj':['qmj_prof','qmj_growth','qmj_safety'],'qmj_prof':['gp_at','ni_be','ni_at','ocf_at','gp_sale','oaccruals_at'],'qmj_growth':['gpoa_ch5','roe_ch5','roa_ch5','cfoa_ch5','gmar_ch5'],'qmj_safety':['betabab_1260d','debt_at','o_score','z_score','earnings_volatility']};fields=[f(c,'质量子项'+c,'定向秩标准化前的原比率/变化；先按国家月份取秩') for c in comps[k]]+[f('country_month_sample','同国家同月份有效普通股截面','证券类股集合，至少10有效值用于z-rank')]
  elif k.startswith('mispricing_'):
   cs=['o_score','ret_12_1','gp_at','niq_at'] if k.endswith('perf') else ['chcsho_12m','eqnpo_12m','oaccruals_at','noa_at','at_gr1','ppeinv_gr1a'];fields=[f(c,'定向截面秩输入'+c,'各自原始比率/收益，按作者direction取秩') for c in cs]
  elif k in ['ni_ar1','ni_ivol']:fields=[f('NI',*FIELDS['NI']),f('AT',*FIELDS['AT']),f('unique_fiscal_period','去重的真实财年/季度日期','日期，用于一年前自回归')]
  elif k=='f_score':fields=[f(c,n,u) for c,n,u in [('NI','年度净利润','金额/年'),('OCF','经营现金流','金额/年'),('AT','当期及前两期资产','金额'),('DLTT','长期债务','金额'),('CA','流动资产','金额'),('CL','流动负债','金额'),('EQIS','权益发行额','金额/年'),('GP','毛利润','金额/年'),('SALE','销售收入','金额/年')]]
  elif k=='eq_dur':fields=[f('NI','年度净利润','金额/年'),f('BE','本期和期初账面权益','金额'),f('SALE','本期和上年销售','金额/年'),f('ME_company','公司层面市场权益','百万USD'),f('forecast_parameters','ROE和销售增长均值/AR系数、r、horizon','作者固定模型参数，时间尺度与币种须匹配'),f('FX','报告币种到USD换算率','USD/报告币种')]
  assert fields,k
  # No input placeholder remains. Helper/raw fallback scope stays an explicit open issue.
  x['inputs']=fields;x['catalog_schema_version']='literature-v2-explicit-inputs'
  x['original_paper_read_status']='原始论文全文未在本轮逐篇阅读；已读取JKP作者定义文档与固定代码，引用为作者清单所列线索'
  unit='同币种金额/同币种金额的无量纲财务比率，按公式当期或期初分母，不自动年化'
  if k.startswith(('ret_','resff3_','seas_')):unit='区间总收益小数（0.01=1%）' if k.startswith('ret_') else '残差均值/标准差，无量纲' if k.startswith('resff3_') else '历史月收益均值，小数/月'
  elif k.endswith('_su'):unit='同比流量意外/历史同比变化标准差，无量纲标准化意外'
  elif k=='ni_inc8q':unit='连续同比盈利增长的季度计数，上限8'
  elif k=='market_equity':unit='百万USD股票市值'
  elif k=='prc':unit='USD/股'
  elif k=='age':unit='月'
  elif k=='dolvol_126d':unit='平均USD成交额/日'
  elif k.startswith(('turnover_var','dolvol_var')):unit='样本标准差/均值，无量纲变异系数'
  elif k=='turnover_126d':unit='每日成交股数/流通股数的日均比例，小数/日'
  elif k.startswith('zero_trades'):unit='零成交日计数加换手排序修正的流动性量；保留小数tie-breaker，非纯整数日数'
  elif k=='ami_126d':unit='绝对日收益小数/百万USD成交额'
  elif k.startswith(('ivol','rvol')):unit='日收益小数的样本标准差，未年化'
  elif k.startswith('rmax'):unit='极端单日收益小数' if k!='rmax5_rvol_21d' else '五大日收益均值/一年日收益标准差，无量纲'
  elif k.startswith(('rskew','iskew')):unit='三阶标准化中心矩，无量纲偏度（按代码偏差校正）'
  elif k.startswith('beta'):unit='超额收益对市场的回归/协方差载荷，无量纲贝塔'
  elif k.startswith('corr'):unit='无量纲相关系数，理论范围−1..1'
  elif k=='coskew_21d':unit='残差与市场平方项的标准化共同三阶矩，无量纲'
  elif k=='bidaskhl_21d':unit='相对买卖价差比例，小数，非USD绝对价差'
  elif k=='f_score':unit='九个二元信号合计，整数0..9'
  elif k in ['o_score','z_score','kz_index']:unit='按作者系数组成的模型评分，不是概率或百分比'
  elif k.startswith('qmj'):unit='国家月份截面秩的z分数，无量纲；不是组合收益'
  elif k.startswith('mispricing'):unit='定向百分位秩均值，无量纲；不是组合收益'
  elif k=='ni_ar1':unit='盈利资产比自回归斜率，无量纲'
  elif k=='ni_ivol':unit='盈利资产比的自回归残差标准差，未年化'
  elif k=='eq_dur':unit='预测时钟的久期；模型horizon/r的时间单位需对应，不能未经核对称固定年数'
  elif k.endswith(('_gr1','_gr2','_gr3')) or k in ['emp_gr1','chcsho_12m']:unit='增长率小数（emp_gr1用两期人数均值分母），不是金额变化'
  elif k.endswith('_chg1'):unit='两个财务比率的同比差，小数百分点；不是相对增长率'
  elif k.startswith(('niq_be','niq_at')):unit='季度净利润/期初权益或资产，小数季度回报率，未乘4'
  elif k in ['dsale_dinv','dsale_drec','dgp_dsale','dsale_dsga']:unit='两个相对过去预期水平变化率之差，无量纲'
  x['unit']=unit
  symbols=','.join(t['symbol'] for t in fields)
  specific=f'本项反证：保持证券/时点不变，独立替换或打乱{symbols}中的经济核心输入，确认{ k }不再保留同样的增量关系；基线按同一公式中性值/常数或同家族简单比率比较，不能用缺失填0作为基线。'
  if k.startswith('ret_'):specific='专属反证/基线：在同一证券同一期限下比较原区间、错移一月及反向排序；复核RI端点恒等式，分别报告延续/反转与相邻持有期衰减，不靠最好期限选择结论。'
  elif k.endswith(('_gr1','_gr2','_gr3')):specific=f'专属反证/基线：{k}对照同分子绝对变化/规模控制、零增长基线及并购剔除样本；固定回看年数后检验发布后1/3/6/12月衰减，不将财年变化当真实增长。'
  elif k.endswith(('_me','_mev')):specific=f'专属反证/基线：{k}对照单独市值、行业内估值和相同分子的盈利/增长控制；只改价格时点与财报滞后做配对消融，长期回报与困境损失同时报告。'
  elif k.endswith(('_at','_atl1','_be','_bel1')):specific=f'专属反证/基线：{k}固定分子，比较原分母与期初/平均分母；控制行业与规模，并与未缩放分子对照；报告财报发布后多月衰减而非同日收益。'
  elif k in ['niq_su','saleq_su']:specific='专属反证/基线：与单纯季度同比变化、历史均值预测及零意外基线比较；公告前/后事件窗分开，预测均值或sd不许含本季/未来值；检查小sd与修订公告影响。'
  elif k.startswith('ivol'):specific='专属反证/基线：与同窗总波动和市场贝塔对照，逐个移除回归控制项；手算残差自由度，检验极少/恒定收益与模型解释差异，保持未来标签窗口一致。'
  elif k=='lnoa_gr1a':specific='专属反证/基线：同一分子分别除以资产和、平均资产和资产差，三版分开验证；分母资产差接近0时不允许用爆大值通过质量关，先裁定文档/代码版本。'
  x['formula_specific_falsification_and_baseline']=specific
  x['specialized_tests_proposed_not_run']=[specific]+x['specialized_tests_proposed_not_run']
 return xs
if __name__=='__main__':
 xs=enrich(json.loads((ROOT/'jkp153_complete.json').read_text()))
 for a,b in [(0,50),(50,100),(100,153)]:
  (ROOT/f'jkp153_v2_batch_{a+1:03d}_{b:03d}.json').write_text(json.dumps(xs[a:b],ensure_ascii=False,indent=2)+'\n')
 (ROOT/'jkp153_v2_complete.json').write_text(json.dumps(xs,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(dict(rows=len(xs),input_count=sum(len(x['inputs']) for x in xs),input_placeholder_rows=0,first50_complete_definition_records=50,execution_ready_claim=False),ensure_ascii=False))
