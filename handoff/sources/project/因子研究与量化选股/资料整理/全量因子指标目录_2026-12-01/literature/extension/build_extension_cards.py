"""Metadata extraction and Chinese definition cards only;never runs source factor code."""
import ast,csv,hashlib,json,re
from pathlib import Path
ROOT=Path(__file__).resolve().parent
PARENT=ROOT.parent
PIN='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'
SRC=PARENT/'sources/jkp'
AUX='src/jkp/data/aux_functions.py'
TEX='documentation/documentation.tex'
BASE=f'https://github.com/bkelly-lab/jkp-data/blob/{PIN}/'
source=(SRC/AUX).read_text();sourcelines=source.splitlines();tree=ast.parse(source)
functions={n.name:n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef)}
tex=(SRC/TEX).read_text();texlines=tex.splitlines()
primary=json.loads((PARENT/'jkp153_v2_complete.json').read_text())
G={i['symbol']:i for x in primary for i in x['inputs'] if re.fullmatch('[A-Z][A-Z_]*',i['symbol'])}
def add(sym,name,unit='报告币种金额',note='保留原作者整理字段；原始数据回退/缩放需逐字段字典核对'):
 G[sym]=dict(symbol=sym,name_zh=name,unit=unit,definition_note=note)
for sym,name in {
'XAD':'广告费用','AP':'应付账款','COGS':'销售成本','CALIQ':'速动资产金额（CA−存货，缺失时现金加应收）','DEBTLT':'长期债务','DEBTST':'短期债务','DVC':'普通股股息金额','DIV_SPC':'月度每股特别股息','DLTNETIS':'长期债务净发行额','DSTNETIS':'短期债务净发行额','EQBB':'权益回购金额','EQIS':'权益发行金额','FI':'公司总利润（含非常项净利润加利息费用）','FINCF':'融资活动现金流','FNA':'金融资产','INT':'利息费用','INTAN':'无形资产','ACT':'原始流动总资产','PPEN':'固定资产净值','NCA':'非流动总资产','NCL':'非流动总负债','NWC':'净营运资本','OA':'经营资产','OL':'经营负债','PSTK':'优先股账面价值','SPI':'特殊项目损益','TXDITC':'递延所得税和投资税收抵免','TXP':'应付税费','XIDO':'非常项目与终止经营损益','XLR':'员工薪资相关费用'}.items():add(sym,name)
add('DIV_SPC','月度每股特别股息','USD/股','与月度股数使用相同拆股单位，不与年度分红总金额混用')
for sym,name in [('AP_DAYS','应付账款周转天数'),('INV_DAYS','存货周转天数'),('REC_DAYS','应收账款周转天数')]:add(sym,name,'天','由相应资产负债期初期末平均额/年度流量×365构造')
# Source helper input aliases,not separate signals.
ALIASES={'adv':'XAD','staff':'XLR','rd':'XRD','profit':'EBITDA','sga':'XSGA','che':'CASH','ppent':'PPEN','dltt':'DEBTLT','dlc':'DEBTST','invt':'INV','rect':'REC','xint':'INT','act':'ACT','xrd':'XRD','xad':'XAD','xlr':'XLR','xsga':'XSGA','pstk_x':'PSTK'}
for key in list(G):ALIASES.setdefault(key.lower()+'_x',key);ALIASES.setdefault(key.lower(),key)

def ref(fn):
 n=functions[fn];return dict(function=fn,line_start=n.lineno,line_end=n.end_lineno,url=BASE+AUX+f'#L{n.lineno}-L{n.end_lineno}')
SAFE={}
for n in ast.walk(tree):
 if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='safe_div' and len(n.args)>=3 and all(isinstance(x,ast.Constant) and isinstance(x.value,str) for x in n.args[:3]):
  num,den,key=[x.value for x in n.args[:3]];mode=n.args[3].value if len(n.args)>3 and isinstance(n.args[3],ast.Constant) else 1
  SAFE.setdefault(key,[]).append(dict(numerator_code=num,denominator_code=den,mode=mode,line=n.lineno,source_url=BASE+AUX+f'#L{n.lineno}'))
MODES={1:'分母非零',2:'分母非零且取绝对值',3:'分母为正',4:'期初12月分母为正且扩展月count>12',5:'金额分子先乘FX换到分母币种，分母非零',6:'期初12月分母非零',7:'比例滞后12月且对应分母为正',8:'分子和分母均为正',9:'期初3月分母为正且count>3'}

# Economic translation by actual formula symbols and operation,not English-name guessing.
def row_name(k,line):
 if line:
  raw=texlines[line-1].split('&')[0].strip();return re.sub(r'\\[A-Za-z]+(?:\{[^}]*\})?', '',raw).replace('\\&','&') or k
 return k

def direct_inputs(form):
 flat=(form or '').replace('\\_','_');tokens={x.rstrip('_') for x in re.findall(r'(?<![A-Za-z])[A-Z][A-Z_]*(?![A-Za-z])',flat)}-{'M','Q'}
 missing=sorted(tokens-set(G));return [G[s] for s in sorted(tokens) if s in G],missing

def zh_symbol(k):
 sym=ALIASES.get(k,k.upper())
 return G.get(sym,{}).get('name_zh',k)

def make():
 pending=json.loads((PARENT/'jkp_extension251_pending_directory.json').read_text());out=[]
 for pos,d in enumerate(pending,1):
  k=d['source_code'];form=d['author_formula_latex_located'];line=d['document_line'];inputs,unmapped=direct_inputs(form);refs=list(d['literal_code_refs']);notes=[]
  family='accounting_ratio';name_en=row_name(k,line);name_zh='';unit='同币种金额/同币种金额的财务比率（小数，不是百分数）';window='本期可用会计字段及公式列明的滞后期';formula=form;minimum='公式所列每个必要分子/分母有效；具体非零/正分母守卫优先采用下列safe_div映射';guard={};tests=[];hypothesis='该财务结构可反映盈利、资金占用或经营约束；首先是状态指标，不自动声称独立收益alpha。';fail=['财报修订、年度季度混合、会计归属和币种不一致','小分母、共同分母和行业结构可能制造表面关系'];ready='DEFINITION_CARD_WITH_EXPLICIT_SOURCE_AND_LIMITS'
  growth=re.fullmatch(r'(.+)_gr([13])(a?)',k)
  ratio=re.fullmatch(r'(.+)_(at|be|bev|me|mev|cl|lt|debt|debtlt|ppen|sale|ocf|ni|pi|emp|act|nwc|int)',k)
  if growth:
   base,years,scaled=growth.groups();h=int(years)*12;sym=ALIASES.get(base,base.upper());x=G.get(sym)
   if x is None:unmapped.append(sym)
   else:inputs=[x]+([G['AT']] if scaled else [])
   family='asset_scaled_change' if scaled else 'growth_rate';name_zh=zh_symbol(base)+f'{years}年变化'+('相对当期总资产' if scaled else '率')
   formula=f'({sym}_t−{sym}_t−{h})/AT_t' if scaled else f'{sym}_t/{sym}_t−{h}−1'
   window=f'{h}个月跨度；真实财期和币种匹配，不按行号随意跳过缺失期'
   unit='金额变化/当期资产，无量纲比率；不是自身增长率' if scaled else '自身多年度增长率小数，未折成年化复合增长率'
   minimum=f'当前和{h}个月前原字段有效；扩展月count>{h}，'+('当期AT>0' if scaled else '期初原字段>0')+'；count不是独立财报样本数'
   refs=[ref('chg_to_assets' if scaled else 'var_growth')]+refs
   guard={'primitive':'chg_to_assets' if scaled else 'var_growth','horizon_months':h,'condition':minimum}
   hypothesis=zh_symbol(base)+'的扩张/收缩可能反映投资、融资或经营预期；收益方向依当前theme元数据与未来研究，不先认定所有扩张都负向。'
   tests=[f'固定{years}年跨度，对比绝对变化、规模控制与零变化基线；不从1/3年变体里按最好收益选择',f'对{zh_symbol(base)}的并购、会计重分类和小期初值做反证；比较发布后1/3/6/12月衰减']
  elif k.startswith('ret_'):
   a,b=map(int,k.split('_')[1:]);formula=f'RI[t−{b}]/RI[t−{a}]−1';inputs=[G['RI']];unmapped=[];family='return_window_variant';name_zh=f'月滞后{a}至{b}区间总收益';window=f'{a}月历史，剔除最近{b}月';unit='区间含分配再投资收益小数';minimum='两个端点有效、同一稳定类股及币种；区间缺失/退出权利完整性另核，不根据两个端点冒称完整路径';refs=[ref('market_chars_monthly')]+refs;hypothesis='不同期限可能反映短期反转、信息扩散动量或长期反转，代码窗口本身不证明收益方向。';tests=['端点恒等式、错移一月/反向排序基线；同一历史池下比较窗口家族并做多重检验','核退市、分红和快照复权因子的区间一致性，分原窗口与未来持有期报告衰减']
  elif k.startswith('chcsho_'):
   h=int(re.search(r'_(\d+)m',k).group(1));inputs=[G['SHARES'],G['ADJFCT']];unmapped=[];family='share_issuance';name_zh=f'{h}月调整后流通股数变化率';window=f'{h}个月';unit='拆股调整股数的增长率小数';minimum=f'本期与{h}月前股数、调整因子有效，期初乘积为正；不把拆股当发行';refs=[ref('market_chars_monthly')]+refs;tests=['纯拆股应接近零变化的单位反证；与回购/权益发行原件配对','与未调整股数、规模和净派付对照，检验融资而非单位变化解释']
  elif re.fullmatch('eqnpo_[136]m',k):
   h=int(re.search(r'_(\d+)m',k).group(1));inputs=[G['RI'],G['ME']];unmapped=[];name_zh=f'{h}月总收益与市值增长隐含净派付';family='implied_net_payout';unit='两个对数增长之差，无量纲';window=f'{h}个月';minimum='两个时点RI和ME均为正；同类股、拆股与币种一致';refs=[ref('market_chars_monthly')]+refs;tests=['无发行且价格变化时，收益/市值的对数变化相抵反证','与实际回购、股息及发行记录对照；不要把总收益指数变化和市值变化各当独立现金流叠加']
  elif k.startswith(('div1m_','div3m_','div6m_','divspc')):
   h=12 if '12m' in k else int(re.search(r'(\d+)m',k).group(1));special=k.startswith('divspc');inputs=[G['DIV_SPC'] if special else G['DIV_TOT'],G['SHARES'],G['ME']];unmapped=[];name_zh=f'过去{h}月'+('特别股息' if special else '总股息')+'收益率';family='dividend_yield';unit='区间分红总金额/当前市场价值，小数；不自动年化';window=f'当前及前{h-1}月';minimum='对应月每股分红/股数同拆股单位，当前ME>0；源缺分红回退须区分已证无分配与缺数据';refs=[ref('market_chars_monthly')]+refs;tests=['将每股分红×当期股数独立核成总金额，纯拆股前后应一致','与年度DIV/ME分开版本；特别股息与普通股息双计及除息价格调整做反证']
  elif k in ['assets','book_equity','net_income','sales','enterprise_value']:
   sym={'assets':'AT','book_equity':'BE','net_income':'NI','sales':'SALE','enterprise_value':'MEV'}[k];inputs=[G[sym],dict(symbol='FX',name_zh='作者public_date币种换算率',unit='USD/报告币种',definition_note='如果上游已USD不得再乘一次')];unmapped=[];name_zh='美元口径'+G[sym]['name_zh'];family='raw_financial_level';unit='作者输出的百万USD金额'+('/会计年度' if k in ['net_income','sales'] else '');window='最近按作者规则可用的真实会计期';minimum='相应源字段和必要FX有效；金额水平不要求任意统一正值，enterprise_value另遵源正值保护';refs=[ref('convert_vars_to_usd') if 'convert_vars_to_usd' in functions else ref('create_acc_chars')]+refs;hypothesis='用于描述规模/财务水平或其他比率输入，不能只因进入特征目录便声称它是独立alpha。';tests=['对报告币种和百万单位做乘除恒等式及重复FX反证','与市值/资产规模基线比较；收益关系需控制规模和行业，不把原金额作跨币种排名']
  elif ratio:
   num,den=ratio.groups();name_zh=zh_symbol(num)+'相对'+zh_symbol(den);hypothesis=zh_symbol(num)+'与'+zh_symbol(den)+'的相对关系可能描述估值、经营效率或融资结构；是否预测收益需独立验证。'
   tests=[f'以单独{zh_symbol(num)}和{zh_symbol(den)}作基线，控制共同分母/规模暴露，确认不是分母机械关系',f'对{zh_symbol(den)}接近零、负值及会计重分类分层；原公式不允许时保留缺失，不通过截尾伪造稳定性']
   if den in ['me','mev']:inputs+= [dict(symbol='FX',name_zh='财报币种至市值USD的换算率',unit='USD/报告币种',definition_note='固定作者按public_date换算，若输入已USD禁止重复转换')];refs=[ref('add_me_data_and_compute_me_mev_mat_eqdur_vars')]+refs
   if den=='emp':unit='报告币种金额/原员工人数单位；人数千人/人因子须统一，非无量纲'
   elif den in ['at','be','bev','ppen'] and num in ['sale','ni','nix','ocf','ebit','ebitda','fcf','gp','cop']:unit='年度会计流量/时点存量的回报或周转比率，未额外年化'
  if k.endswith('_days') or k=='cash_conversion':
   name_zh={'ap_days':'应付账款周转天数','rec_days':'应收账款周转天数','inv_days':'存货周转天数','cash_conversion':'现金转换周期'}[k];family='operating_days';unit='天，公式按年度流量×365，不是观测交易日数';window='当期与前一年资产负债平均额及当前年度流量';minimum='公式所列资产负债期初/期末与流量有效；流量分母非零条件依实际safe_div/比率实现';tests=['核周转比率×对应天数与365的恒等关系（仅同分子分母时适用）','现金周期拆解存货/应收/应付三部分；年度变长变短或季报不得机械乘365']
  if k.endswith('_turnover'):
   name_zh=zh_symbol(k.split('_')[0])+'周转率';family='operating_turnover';unit='年度流量/期初期末平均存量，次数/年';window='当前年度流量和两期存量';minimum='期初/期末存量和流量有效，平均分母满足实际保护';tests=['与相应周转天数配对核恒等式；AP_turnover分子另含存货变化，不套用COGS/AP_days同一恒等式','保持行业与财年长度一致，检查促销/存货减记和季节性反例']
  if k.endswith('_ch5'):
   family='five_year_profit_change';name_zh={'cfoa_ch5':'经营现金流资产比五年变化','gmar_ch5':'毛利率五年变化','gpoa_ch5':'毛利润资产比五年变化','roa_ch5':'净利润资产比五年变化','roe_ch5':'权益回报率五年变化'}[k];unit='两个财务比率之差（小数百分点），非五年相对增长率';window='60个月、当前和五年前同会计定义';minimum='两期分子分母有效，源chg_var1_to_var2的分母及count守卫，不把每个月扩展值当五年财报';refs=[ref('chg_var1_to_var2'),ref('add_accounting_misc_cols_2')]+refs;tests=['当前比率减五年前比率手算，区别相除减1；与当前盈利水平做成对消融','五年覆盖与存续选择偏差分层；并购/财年转换与会计准则变化作反例']
  if k in ['beta_21d','beta_252d','rvol_252d','ivol_capm_60m','rvolhl_21d']:
   family='market_statistic';inputs=[dict(symbol='ret_exc',name_zh='股票超额收益',unit='小数/日；60m项为月'),dict(symbol='mktrf',name_zh='同市场超额收益',unit='小数/日；60m项为月')];unmapped=[]
   if k.startswith('beta_'):
    h=21 if k=='beta_21d' else 252;name_zh=f'{h}d标识市场贝塔';formula='OLS_slope(ret_exc~1+mktrf)' if h==21 else 'cov(ret_exc,mktrf)/var(mktrf)';unit='无量纲回归载荷';minimum=f'config基础至少{15 if h==21 else 120}有效日；退化窗口收益std>1e-6，零收益比例<90%';window=f'固定代码按{1 if h==21 else 12}完整日历月分组，不承诺恰{h}个交易日';refs=[ref('capm_ext' if h==21 else 'capm'),ref('gen_aux_windows')];notes.append('同名beta短/长窗不同函数；252d协方差载荷与带截距OLS在相同样本下应一致，数值守卫另核')
   elif k=='rvol_252d':name_zh='一年日收益波动';formula='sample_sd(daily ret_exc)';unit='日收益小数的样本标准差，未年化';window='12个完整日历月';minimum='config至少120有效日；恒定/90%零收益等退化窗口NULL';refs=[ref('rvol'),ref('gen_aux_windows')];inputs=inputs[:1]
   elif k=='ivol_capm_60m':name_zh='六十个月CAPM残差波动';formula='sd(monthly ret_exc−β*mktrf) from market_beta implementation';unit='月收益小数标准差，未年化';window='60月';minimum='main.py market_beta窗口60、至少36有效月；回归自由度/截距规则按该函数';refs=[ref('market_beta')];notes.append('此字段是否确由同一market_beta输出必须核实际alias，不能仅因名字与窗口相似放行');ready='PARAMETERIZED_CODE_MAPPING_REQUIRES_OUTPUT_ALIAS_CHECK'
   else:name_zh='高低价收益波动估计';formula='Corwin–Schultz high/low volatility estimator;exact expression in bidask_hl';unit='价格对数波动率估计，未自动年化';inputs=[dict(symbol='high',name_zh='日最高价',unit='同币种同调整股价格'),dict(symbol='low',name_zh='日最低价',unit='同币种同调整股价格'),dict(symbol='close',name_zh='参考收盘价',unit='同调整股价格，用于隔夜跳空及数据清理')];window='两日高低价估计后按月汇总';minimum='main.py bidask_hl传入最少10；exact有效估计计数与截断规则待完整核';refs=[ref('bidask_hl')];ready='EXACT_ESTIMATOR_EXPRESSION_AND_CLEANING_PENDING'
   tests=['用独立OLS/样本标准差或原始高低价估计核同窗口数值；恒定/奇异输入应缺失而非爆值','对比同窗总波动/贝塔，非同步交易及报价中点、微盘、零量剔除敏感性；未来收益期限固定']
  if k in ['niq_saleq_std','roe_be_std','roeq_be_std']:
   family='financial_volatility';spec={'niq_saleq_std':('季度净利率波动',16,8,'NI_QTR','SALE_QTR','volq'),'roeq_be_std':('季度权益回报波动',20,12,'NI_QTR','BE','volq'),'roe_be_std':('年度权益回报波动',5,5,'NI','BE','vola')}[k];name_zh,n,mi,num,den,fn=spec;inputs=[G[num],G[den]];unmapped=[];formula=f'sample_sd({num}/{den}) over {n} '+('quarters' if fn=='volq' else 'annual observations');unit='会计盈利比率的样本标准差，未年化';window=f'{n}'+('季度' if fn=='volq' else '年度观测，按12月间隔抽样');minimum=f'至少{mi}有效比率；代码{fn}附加扩展月计数保护，非独立月样本';refs=[ref(fn),ref('add_accounting_misc_cols_2')];tests=['对单季/年度原始比率先去重再独立手算样本sd；不能在前向扩展月上算重复波动','比较期初/当期BE与异常小权益；控制盈利水平后再检验稳定性增量']
   if k!='roe_be_std':notes.append('文档窗口与当前代码不同：niq_saleq_std表8Q而代码16Q；roeq_be_std表16Q而代码20Q，按当前代码独立版本');ready='PINNED_CODE_VARIANT_DOCUMENT_WINDOW_CONFLICT'
  if k=='intrinsic_value':
   family='valuation_model';name_zh='残余收益内在权益价值';formula='BE+(ROE−.12)*BE/1.12+(ROE−.12)*BE1/(1.12*.12);BE1=(1+(1−payout)*ROE)*BE';inputs=[G['BE'],G['NIX'],G['DIV'],G['AT'],dict(symbol='r',name_zh='固定折现率',unit='0.12/模型年度')];unmapped=[];unit='报告币种内在权益金额，非内在价值/市场价值比';window='本期/期初BE与年度盈利/分红；预测一步BE1及永续项';minimum='ROE平均权益分母为正且count>12；负利润payout回退DIV/(AT*.06)；估值<=0则NULL';refs=[ref('intrinsic_value')];tests=['比较原始BE和固定ROE基线；独立手算折现/终值单位与负盈利派付回退','折现率、ROE预测和终值敏感性预先声明；不能通过事后折现率选最高alpha']
  if ratio and ratio.group(2) in ['me','mev']:
   num,den=ratio.groups();ns=ALIASES.get(num,num.upper())
   company=dict(symbol='ME_COMPANY',name_zh='公司层面市场权益',unit='百万USD',definition_note='CRSP按PERMCO合并类股；不得拿单一类股ME替代作者会计特征分母')
   fx=dict(symbol='FX',name_zh='会计金额至USD的换算率',unit='USD/报告币种',definition_note='按public_date匹配，已USD输入禁止再换一次')
   dv=company if den=='me' else dict(symbol='MEV',name_zh='公司层面市场企业价值',unit='百万USD',definition_note='代码ME_COMPANY+NETDEBT*FX，正值保护；不只是单类股市值加债务')
   inputs=([G[ns]] if ns in G else inputs)+[dv,fx];unmapped=[] if ns in G else unmapped
   formula=f'{ns}_t*FX_t/'+('ME_COMPANY_t' if den=='me' else 'MEV_t');minimum='必要会计字段与FX可得，公司市值/企业价值上游须>0；scale函数分母非零；同public_date公司键'
   refs=[ref('scale_me' if den=='me' else 'scale_mev'),ref('add_me_data_and_compute_me_mev_mat_eqdur_vars')]+refs
   notes.append('文档简写ME/MEV，固定代码实际为公司层面市值/企业价值；多股类时不能无条件当类股ME')
  if k in ['ap_days','rec_days','inv_days','ap_turnover','rec_turnover','inv_turnover']:
   minimum='扩展月count>12；mean_year使用当期/上年均值，若仅一端有效则回退该端；流量或均值分母非零，见共同helper'
   refs=[ref('mean_year'),ref('temp_liq_rat' if k.endswith('_days') else 'temp_rat_other_spc' if k=='ap_turnover' else 'temp_rat_other')]+refs
   notes.append('文档给双端平均，代码mean_year允许单端回退；严格双端平均为另一版本，不能静默混用')
  if k=='cash_conversion':
   formula='INV_DAYS+REC_DAYS−AP_DAYS if result>=0 else NULL';minimum='三天数字段均有效且合计>=0；每个组成项沿mean_year和count>12规则';notes.append('文档未列负周期过滤，代码把负值设NULL；这不是现实中现金周期不可能为负');refs=[ref('add_liq_and_efficiency_ratios')]+refs
  if k=='ivol_capm_60m':
   ready='DEFINITION_CARD_WITH_EXPLICIT_SOURCE_AND_LIMITS';notes=['已核market_beta输出alias ivol_capm_{__n}m及main __n=60/__min=36；prep_data_factor_regs先对月超额收益做同月截面分位裁剪，不能冒充未裁剪原收益版本']
   refs=[ref('market_beta'),ref('capm'),ref('prep_data_factor_regs')];formula='sample_sd(winsorized_monthly_ret_exc−beta*mktrf),beta=cov(winsorized_ret_exc,mktrf)/var(mktrf)'
  if k=='rvolhl_21d':
   formula='monthly_mean(max(sigma,0));sigma=[sqrt(B/2)−sqrt(B)]/[sqrt(8/pi)*(3−2sqrt(2))]+sqrt(G/[(8/pi)*(3−2sqrt(2))]);B=log(H_t/L_t)^2+log(H_t−1/L_t−1)^2;G=log(H_2day/L_2day)^2'
   minimum='compute_bidask_spread要求当月非空spread_0计数>10（不是>=10，也非独立sigma有效计数）；正价格范围与隔夜/高低价清理按前置helper';refs=[ref('compute_bidask_spread'),ref('bidask_hl')];ready='DEFINITION_EXPRESSION_LOCATED_PRICE_CLEANING_LIMITS_RETAINED';notes.append('实际是日两日估计后日历月平均；低/高价缺失和隔夜清理代码须按完整前置链，不由日线close单独重建')
  if k=='nri_at':name_zh='非经常损益相对总资产'
  if k in ['beta_21d','beta_252d','rvol_252d','ivol_capm_60m']:
   inputs.append(dict(symbol='raw_ret',name_zh='股票原始总收益（退化窗口守卫输入）',unit='小数/日，60m项为月',definition_note='不是超额收益；判断恒定或90%零收益，不允许用ret_exc替代'))
  if k=='ivol_capm_60m':inputs.append(dict(symbol='same_month_cross_section_returns',name_zh='同月股票截面超额收益分布',unit='小数/月',definition_note='prep_data_factor_regs分位裁剪需要截面；仅一只股票时间序列不足复刻'))
  stem=k.split('_')[0]
  economic_context={
   'ap':('应付账款体现供应商信用与付款节奏，变动可能来自融资能力或拖欠，方向须结合销售成本与现金状况。','付款期限重谈/供应链压力可使相同AP变化代表不同经济含义'),
   'rec':('应收账款相对销售和规模可反映收款效率或信用扩张，异常增长可能削弱盈利现金支持。','赊销政策、坏账核销和季节性可把账面应收下降误判为改善'),
   'inv':('存货变化和周转反映需求预期与资金占用，扩张可为备货也可为滞销。','存货减值、计价法和并购会改变存货而不等实际销量变化'),
   'cash':('现金缓冲与资金占用同时存在，需在流动性保险和低效现金持有之间区分。','金融公司业务现金与非金融现金含义不同，回购前囤现金可能产生反向解释'),
   'debt':('债务相对资产/权益/企业价值或多期变化反映杠杆与融资选择，不把债务全当经营负债。','债转股、租赁准则与并购承债可使融资指标跳变'),
   'debtlt':('长期融资结构影响再融资压力和期限错配，单位相同比率不能替代债务到期分布。','长短债重分类会改变期限比率但不改变总债务'),
   'debtst':('短期债务比例或增长可反映资金周转与滚续风险，需结合现金和经营周期。','长债进入一年内到期部分会制造短债扩张而非新借款'),
   'eqbb':('权益回购可能返还富余资金也可能用于抵消员工股权稀释，须比较净发行和股数。','公告回购额度不等实际回购，回购也可能完全被期权行权抵消'),
   'eqis':('权益发行可能支持投资或反映融资时机，收益假设需区分有机筹资与并购换股。','并购换股和员工激励发行不等公开增发'),
   'eqnetis':('净权益融资合并发行与回购，假设关注融资方向而非单项交易量。','两项大额相抵可能同净额却有不同稀释与交易成本'),
   'div':('分红水平、增长和派付比例体现资金返还与约束，不能把高派付直接等安全。','特别分红、负盈利和公司行动可能制造异常派付比'),
   'capx':('资本支出扩张相对资产反映投资需求和资本配置，须区分维护性与扩张性支出。','资本化政策与并购购买资产可能替代资本支出而低估总投资'),
   'rd':('研发投入可能形成未入账无形资本，也可能是持续亏损，行业与会计政策至关重要。','未披露研发不是0，资本化研发与费用化研发不可直接混排'),
   'adv':('广告投入可能形成品牌与获客资产，销售缩放衡量强度但不证明回报。','广告并入其他费用或未单列会造成非随机缺失'),
   'staff':('员工相关费用销售比反映劳动投入强度，组织资本与经营杠杆可给相反收益解释。','外包员工与自聘员工费用归类不同，跨国工资水平影响可比性'),
  }
  if stem in economic_context:
   hypothesis=economic_context[stem][0];fail=fail+[economic_context[stem][1]]
  if not name_zh:name_zh=name_en if re.search('[\u4e00-\u9fff]',name_en) else k+'（作者扩展定义，中文语义见逐字段输入与公式）'
  if not tests:tests=[f'独立手算{k}的每项分子、分母及滞后，改变币种/百万因子时应保持比率或金额的预期尺度',f'以原输入单变量/同家族简单比率为基线，对{k}的共同分母、行业和披露延迟作反证，固定未来1/3/6月检验并做多重校正']
  if not inputs or unmapped:ready='INPUT_SYMBOL_MAPPING_PENDING';notes.append('未映射原公式符号：'+','.join(sorted(set(unmapped))) if unmapped else '原公式不足以拆出输入；禁止自动补默认值')
  safe=SAFE.get(k,[])
  if safe:
   guard={'safe_div_source_calls':safe,'conditions':[MODES.get(x['mode'],'未核mode') for x in safe]};refs=[ref('safe_div')]+refs
   minimum='；'.join(sorted(set(MODES.get(x['mode'],'mode待核') for x in safe)))+'；真实字段及公式滞后期必需；年度季度合并/扩展月计数另按create_acc_chars'
  refs=list({(x['function'],x['line_start']):x for x in refs}.values())
  if not refs:refs=[ref('create_acc_chars')];notes.append('没有逐项literal输出定位；这里只提供会计builder，参数化输出链仍需核');ready='PARAMETERIZED_CODE_MAPPING_PENDING'
  out.append(dict(catalog_id='JKP-EXT251:'+k,source_code=k,catalog_schema_version='literature-v2-explicit-inputs',scope='CURRENT404_EXTENSION_NOT_ORIGINAL153',source_version=PIN,name_zh=name_zh,name_en=name_en,object_type='stock_characteristic_or_raw_indicator_not_portfolio_return',definition_status=ready,universe='作者全球股票数据构造；不是当前Nasdaq池，也不保证所有国家/年代都有本字段',source_group=family,current_theme_metadata=d.get('current_theme_metadata',{}),economic_explanation_zh='本项以具体输入'+','.join(x['name_zh'] for x in inputs)+'按列明公式度量'+name_zh+'。',hypothesis_zh=hypothesis,formula={'author_document_latex':form,'catalog_version_expression':formula,'code_refs':refs,'guard_details':guard},inputs=inputs,window=window,minimum_observations=minimum,unit=unit,direction={'current_author_theme_sign':d.get('current_theme_metadata',{}).get('factor_sign'),'meaning':'当前theme定向元数据，不是独立原文实证有效性或通用收益保证；无theme时方向待核'},availability='会计字段按作者public_date建模（main传lag4月/max18月），不等实际历史公告时刻；期末不是可用日，修订与年季合并需PIT另验。市场输入只在观察收妥后使用。',missing_policy='按列明safe_div/窗口最小数/源helper回退，分母无效或必要字段缺失记NULL；未证回退不擅自零填，缺失分母单列。',failure_modes=fail,specialized_tests_proposed_not_run=tests,formula_specific_falsification_and_baseline=tests[0],acceptance_layers={'L0_definition':'作者公式/版本、具体字段、窗口、单位、方向、缺失一致；标pending项不得自动执行','L1_data':'稳定证券类股、真实可用时间/币种、调整/退出与缺失覆盖可追溯','L2_program':'独立手算、滞后/缺失/小分母/参数边界核验；此任务不运行信号','L3_research':'专属基线与反证、样本外、依赖修正和多重检验；报告失败，不以收录代表有效','L4_implementation':'拟交易时另核成本/借券/融资/容量；本目录不授实盘','official_universal_threshold':'无跨指标统一官方有效阈值；程序min_obs不是研究显著性要求'},aliases_suggested={'concept_family':family,'related_primary153':'共享分子/分母或回看窗口时为候选家族关系；由root跨OSAP/原153逐项合并','rule':'参数、尺度、可用时点不同保留version；raw财务金额不是独立alpha认证'},source_locator={'document':BASE+TEX+(f'#L{line}' if line else ''),'document_line':line,'code_refs':refs,'characteristics_list':BASE+'src/jkp/data/resources/characteristics.csv'},original_paper_read_status='仅核作者库定义/代码；未给本扩展项造独立论文或声称逐篇全文已读',open_issues=notes,formal_test_executed=False))
 assert len(out)==251
 for lo,hi in [(1,50),(51,100),(101,150),(151,200),(201,251)]:
  (ROOT/f'jkp_extension_batch_{lo:03d}_{hi:03d}.json').write_text(json.dumps(out[lo-1:hi],ensure_ascii=False,indent=2)+'\n')
 (ROOT/'jkp_extension251_complete_cards.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
 from collections import Counter
 summary={'cards':len(out),'status_counts':dict(Counter(x['definition_status'] for x in out)),'input_objects':sum(len(x['inputs']) for x in out),'missing_or_unmapped_inputs':[x['source_code'] for x in out if x['definition_status']=='INPUT_SYMBOL_MAPPING_PENDING'],'structural_pass_only':True,'not_251_independent_alphas':True}
 (ROOT/'coverage_summary.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');print(json.dumps(summary,ensure_ascii=False))
if __name__=='__main__':make()
