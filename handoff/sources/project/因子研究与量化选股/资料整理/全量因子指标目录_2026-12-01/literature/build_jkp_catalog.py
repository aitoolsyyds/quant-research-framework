"""Documentation-only catalog from pinned author sources;does not calculate factors."""
import ast,csv,hashlib,json,re
from pathlib import Path
ROOT=Path(__file__).resolve().parent
SRC=ROOT/'sources/jkp'
SHA='8477adf3071e5e79bcae18d0c11e2cf2fd1f84be'
BASE=f'https://github.com/bkelly-lab/jkp-data/blob/{SHA}/'
TEX='documentation/documentation.tex';AUX='src/jkp/data/aux_functions.py'
tex=(SRC/TEX).read_text();aux=(SRC/AUX).read_text();lines=aux.splitlines()
funcs=[n for n in ast.walk(ast.parse(aux)) if isinstance(n,(ast.FunctionDef,ast.AsyncFunctionDef))]
byfunc={n.name:n for n in funcs}
meta=[x for x in json.loads((ROOT/'jkp_factor_details_extracted.json').read_text()) if x.get('abr_jkp')]
zh=dict(line.split('\t',1) for line in (ROOT/'jkp_names_zh.tsv').read_text().splitlines() if line)
zh['ebit_sale']='息税前利润销售比'
themes={x['characteristic']:x for x in csv.DictReader((SRC/'src/jkp/data/resources/themes/themes.csv').open())}

def ref(fn):
 n=byfunc.get(fn)
 return dict(function=fn,line_start=n.lineno,line_end=n.end_lineno,url=BASE+AUX+f'#L{n.lineno}-L{n.end_lineno}') if n else None

def text_formula(key):
 pat=r'&\s*'+re.escape(key.replace('_',r'\_'))+r'\s*&';matches=list(re.finditer(pat,tex));m=next((x for x in matches if x.start()<tex.find('\\begin{section}{Detailed Characteristic Construction}')),None)
 if m is None:return None,None
 start=m.end();end=tex.find(r'\\',start)
 if '\\begin{aligned}' in tex[start:end]:end=tex.find('\\end{aligned}',start)+len('\\end{aligned}')
 if end<0 or end-start>2000:end=tex.find('\n',start)
 raw=tex[start:end].strip();line=tex.count('\n',0,m.start())+1
 if '\\cite' in raw or re.search(r'&\s*(19|20)\d{2}',raw):return None,line
 return raw,line

special={
 'niq_su':('standardized_unexpected','(NIq_t−NIq_t−4q−mean_past8q(Δ4q NIq))/sd_past8q(Δ4q NIq)','季度同比盈利变化减此前八季度同比变化均值，再除此前变化标准差。使用滞后三个月的预测分布，不用未来季度。'),
 'saleq_su':('standardized_unexpected','(SALEq_t−SALEq_t−4q−mean_past8q(Δ4q SALEq))/sd_past8q(Δ4q SALEq)','与盈利意外同样的预测分布，但输入是季度销售。'),
 'f_score':('pitroski_f','1(ROA>0)+1(CFOA>0)+1(ΔROA>0)+1(CFOA>ROA)+1(Δleverage<0)+1(Δcurrent_ratio>0)+1(no_equity_issue)+1(Δgross_margin>0)+1(Δasset_turnover>0)','逐项计算九个财务健康信号再求和；缺关键子项不能默认为不满足。'),
 'o_score':('ohlson_o','−1.32−.407*log(AT)+6.03*DEBT/AT−1.43*WC/AT+.076*CL/CA−1.72*1(LT>AT)−2.37*NIX/AT−1.83*(PI+DP)/LT+.285*1(two_losses)−.52*ΔNIX/(|NIX_t|+|NIX_t−1|)','用规模、杠杆、营运资本、盈利和连续亏损刻画财务困境；本实现规模定义需与原文经济币值版本分开。'),
 'z_score':('altman_z','1.2*WC/AT+1.4*RE/AT+3.3*EBITDA*/AT+.6*ME_FISCAL/LT+SALE*/AT','作者库实现使用EBITDA*输入；不得与常见Altman原始EBIT口径直接合并。'),
 'kz_index':('kz_index','−1.002*(NI*+DP)/PPE_lag+.283*Q+3.139*DEBT/(DEBT+SEQ)−39.368*DIV/PPE_lag−1.315*CASH/PPE_lag','现金流、估值、债务、分红和现金构成融资约束评分；模型系数不是当前融资概率。'),
 'ival_me':('intrinsic_value','[BE+(ROE−r)*BE/(1+r)+(ROE−r)*BE1/((1+r)*r)]/ME; r=.12; BE1=(1+(1−payout)*ROE)*BE','残余收益估值与市场价值相比；预测ROE与派付规则、负盈利回退和折现率是模型参数。'),
 'eq_dur':('equity_duration_cd','D=PV_time_weighted_distributions/ME_company+[H+(1+r)/r]*(ME_company−PV_distributions)/ME_company','通过预测权益增长、ROE和现金分配估算权益现金流久期；需同时复核预测递归和终值参数。'),
 'ni_ivol':('earnings_persistence','sd(residuals of NI*/AT* ~ 1 + lag_1yr(NI*/AT*))','对盈利资产比作年度滞后自回归，用残差标准差衡量不可预测盈利。'),
 'ni_ar1':('earnings_persistence','slope of NI*/AT* ~ 1 + lag_1yr(NI*/AT*)','自回归斜率衡量盈利持续性，不能把月度扩展后的重复财报当独立观测。'),
 'lnoa_gr1a':('chg_to_avgassets','(LNOA_t−LNOA_t−12)/(AT_t+AT_t−12)','当前固定代码分母是两期资产之和，没有除以2；文档印成资产之差，必须保留独立版本。'),
 'noa_gr1a':('chg_to_lagassets','(NOA_t−NOA_t−12)/AT_t−12','固定代码按期初资产缩放，文档表印为当期资产，不能无声选择。'),
 'ppeinv_gr1a':('chg_to_lagassets','[(PPEGT+INV)_t−(PPEGT+INV)_t−12]/AT_t−12','代码输入是固定资产与存货之和；表格英文标题的Less Inventories与之不符。'),
 'qmj_prof':('quality_minus_junk','Zrank(mean[Zrank(gp_at),Zrank(ni_be),Zrank(ni_at),Zrank(ocf_at),Zrank(gp_sale),Zrank(−oaccruals_at)])','先按国家月份定向秩标准化各盈利指标，均值后再秩标准化。'),
 'qmj_growth':('quality_minus_junk','Zrank(mean[Zrank(gpoa_ch5),Zrank(roe_ch5),Zrank(roa_ch5),Zrank(cfoa_ch5),Zrank(gmar_ch5)])','按五年盈利能力变化构成增长质量；与简单销售增长不同。'),
 'qmj_safety':('quality_minus_junk','Zrank(mean[Zrank(−betabab),Zrank(−debt_at),Zrank(−o_score),Zrank(z_score),Zrank(−earnings_vol)]))','低贝塔、低杠杆、低困境与低盈利波动组合，方向先统一。'),
 'qmj':('quality_minus_junk','Zrank(mean[qmj_prof,qmj_growth,qmj_safety])','三个质量子评分平均后再秩标准化；这仍是逐股评分，不是可直接相加的QMJ组合收益。'),
 'mispricing_perf':('mispricing_factors','mean(available directed percentile ranks of o_score,ret_12_1,gp_at,niq_at;≥3 components)','按业绩/盈利信号的定向截面秩合成，缺子因子规则是定义的一部分。'),
 'mispricing_mgmt':('mispricing_factors','mean(available directed percentile ranks of chcsho_12m,eqnpo_12m,oaccruals_at,noa_at,at_gr1,ppeinv_gr1a;≥3 components)','管理融资与投资行为合成错价分数，不能把净派付方向误当发行方向。'),
 'bidaskhl_21d':('bidask_hl','Corwin–Schultz two-day high/low estimator; s=2*(exp(alpha)−1)/(1+exp(alpha));alpha per author implementation','利用一日与两日高低价范围拆分波动和价差；负估计截断、隔夜跳空与停牌规则必须固定。'),
}
# Some helper function spelling varies; preserve located exact implementation.
for k,(fn,_,_) in list(special.items()):
 if fn not in byfunc:
  match=next((x for x in byfunc if ('earnings' in x and 'persist' in x) and 'ni_' in k),None)
  if match:special[k]=(match,*special[k][1:])

daily_form={
'prc_highprc_252d':('prc_to_high','P_adj_last/max(P_adj_d in preceding12calendar-month block)','股价接近此前高点的程度。'),
'ivol_ff3_21d':('ff3','sd(ε_FF3;ddof=3)','股票超额收益对当国市场、规模、价值回归的残差波动。'),
'ivol_hxz4_21d':('hxz4','sd(ε_HXZ4;ddof=4)','股票超额收益对当国q模型四因子回归的残差波动。'),
'ivol_capm_21d':('capm_ext','sd(ε_CAPM)','股票超额收益对市场回归后的残差波动。'),
'ivol_capm_252d':('capm','sd(ε_CAPM) using current capm implementation','较长窗口CAPM残差波动，估计式与短窗扩展函数须分开核。'),
'rvol_21d':('rvol','sample_sd(daily excess_returns)','日收益离散程度，不自动乘sqrt(252)。'),
'beta_dimson_21d':('dimsonbeta','β_lag+β_current+β_lead from r_excess~M_lag+M_current+M_lead','加总滞后、当期、领先市场载荷，缓解不同时交易；领先项必须已在评分时观察完毕。'),
'betadown_252d':('downbeta','cov(r_excess,M | M<0)/var(M | M<0)','只在市场较弱日估计敏感度，条件阈值按固定代码复核。'),
'corr_1260d':('mktcorr','corr(r_excess_d+r_excess_d−1+r_excess_d−2,M_d+M_d−1+M_d−2)','用三日相加收益估计市场相关性，区别单日相关。'),
'betabab_1260d':('finish_daily_chars','corr_1260d*rvol_252d/mktvol_252d','长窗相关性乘短窗相对波动得到贝塔；并非已构成杠杆中和BAB收益。'),
'ami_126d':('ami','mean(abs(raw_ret_d)/dollar_volume_d)*10^6','每百万美元交易引发的绝对收益幅度，成交额单位决定尺度。'),
'rmax1_21d':('rmax','max(raw_daily_return)','月内极端上涨衡量彩票特征。'),
'rmax5_21d':('rmax','mean(top5 raw_daily_returns)','使用五个最大单日收益均值，不是连续五日累计收益。'),
'rmax5_rvol_21d':('finish_daily_chars','rmax5_21d/rvol_252d','当前代码分母为一年波动；标识含21d不代表所有输入都是21日。'),
'rskew_21d':('skew','unbiased_sample_skew(daily excess_returns)','日收益右尾不对称性。'),
'coskew_21d':('capm_ext','E[ε_CAPM*(M−mean(M))^2]/(sqrt(E[ε_CAPM^2])*E[(M−mean(M))^2])','股票市场尾部的非对称共同变化；精确标准化按固定函数复核。'),
}
for model,fn in [('capm','capm_ext'),('ff3','ff3'),('hxz4','hxz4')]:daily_form[f'iskew_{model}_21d']=(fn,f'unbiased_sample_skew(ε_{model.upper()})','因子模型无法解释的收益偏度，控制项变化会产生不同因子版本。')
for n in [21,126,252]:daily_form[f'zero_trades_{n}d']=('zero_trades','rank(zero_volume_day_count, turnover_tiebreaker) normalized per Liu implementation','无交易日数量相同时用换手率细分；不能把数值取整丢掉排序信息。')
for pre,fn in [('turnover','turnover'),('dolvol','dolvol')]:
 daily_form[pre+'_126d']=(fn,'mean(volume/shares)' if pre=='turnover' else 'mean(volume*price_USD)','交易活跃程度，股数单位和历史Nasdaq成交量修正均会改变数值。')
 daily_form[pre+'_var_126d']=(fn,('sd(turnover)/mean(turnover)' if pre=='turnover' else 'sd(dollar_volume)/mean(dollar_volume)'),'交易活跃度的不稳定程度，均值接近零时不可无限放大。')
special.update(daily_form)

families={
 'Momentum':('信息缓慢扩散、业绩延续或价格反应滞后可能形成可预测性；短反转和长期反转方向独立核。',['动量崩溃、反弹行情和拥挤交易使延续失效','检验跳月与不同持有期；将公告后漂移和价格延续区分'],['按原窗口对照跳月/不跳月、衰减曲线和市场反弹阶段','控制规模、价值、行业；用滚动样本外及成本后收益验证']),
 'Value':('相对价格较低的资产可能补偿风险或被低估；收益方向不是估值便宜的机械保证。',['价值陷阱、负账面值、不同无形资产会计口径','金融与非金融资产负债定义不可混用'],['双重排序控制盈利/投资；对账面/市值币种和时点做敏感性','比较估值修复与困境暴露，使用长期持有衰减及子样本']),
 'Investment':('扩张、应计和外部融资可能反映低预期收益或盈余质量问题。',['并购或资产重估造成非有机增长','分母很小、财年变化、缺失研发错误填零'],['拆分有机扩张与并购，控制盈利、规模和价值','检验年度发布延迟、期初/平均资产分母、微盘剔除敏感性']),
 'Profitability':('更持久、现金支持更充分的经营盈利可能得到补偿或低估。',['会计修订、一次性收益、同行财务口径差异','盈利与资产规模非同期或共同分母制造伪关系'],['按行业、规模、投资控制的双重排序与截面回归','对年度/季度、当期/期初分母和现金/应计盈利作成对消融']),
 'Intangibles':('研发、组织资本和运营效率难以在账面价值充分反映，可能影响未来现金流。',['行业结构、资本化政策和研发缺失代表未披露而非零','陈旧员工数和长历史覆盖选择偏差'],['行业内排序并对研发披露缺失单独分层','检验资本化衰减、财报延迟、公司年龄与覆盖期限的敏感性']),
 'Frictions':('交易限制、杠杆约束、非同步交易与彩票偏好可能使风险或流动性被错价。',['微盘和陈旧报价造成表面收益','借券、价差、冲击和退市缺失吞没毛收益'],['按流动性/规模分层，隔离零量、停牌和报价中点','使用现实借券与成本压力、成交延迟及短腿可执行性检验'])}

def build():
 out=[]
 for index,m in enumerate(meta):
  k=m['abr_jkp'];raw,loc=text_formula(k);theme=themes.get(k,{});group=m.get('group','Other');research_group=('Momentum' if k.startswith(('ret_','resff3_','seas_')) else 'Profitability' if k.startswith(('qmj','ni_be','ocf_at')) else 'Investment' if k=='mispricing_mgmt' else 'Profitability' if k=='mispricing_perf' else group);family=next((v for key,v in families.items() if key.lower() in research_group.lower()),families['Frictions'])
  formula=raw;fn=None;explanation='以'+zh[k]+'描述公司或证券的相对状态；具体字段代数见本项公式。';notes=[];conflict=False
  if k in special:fn,formula,explanation=special[k]
  if k.startswith('ret_'):
   a,b=map(int,k.split('_')[1:]);formula=f'RI[t−{b}]/RI[t−{a}]−1';explanation=f'累计收益指数在月滞后{a}与{b}之间的比值减1；最近{b}个月不进入该区间。';fn='market_chars_monthly'
  if k.startswith('resff3_'):
   incl,skip=map(int,k.split('_')[1:]);formula=f'mean(FF3 residuals over monthly lags {skip}..{incl-1})/sd(same residuals);OLS fit previous36months';fn='res_mom';explanation='先剔除市场、规模、价值共同收益，再按被评分残差的波动标准化。';notes.append('文档表印复合残差，固定代码为残差均值/标准差；保留代码版本，不把两式合并');conflict=True
  if k.startswith('seas_'):
   _,lo,hi,mode=re.match(r'(seas)_(\d+)_(\d+)(an|na)',k).groups();formula=f'mean(monthly returns at same-calendar-month annual lags {lo}..{hi} years)' if mode=='an' else f'mean(monthly returns at nonannual lags within year blocks {lo}..{hi})';explanation='比较相同日历月份的历史收益模式；非同月版本用于区分年度季节性与一般收益持续性。';fn='market_chars_monthly'
  if k=='beta_60m':fn='market_beta';formula='cov(stock monthly excess_return,market excess_return)/var(market excess_return);60months,≥36obs'
  if k in ['market_equity','prc']:formula='abs(price_USD)*shares_outstanding_in_millions' if k=='market_equity' else 'abs(price_USD)';fn='market_chars_monthly'
  if k in ['lnoa_gr1a','noa_gr1a','ppeinv_gr1a','z_score'] or k.startswith('qmj'):
   conflict=True;notes.append('本项文档公式/标签与固定代码存在口径或处理差异；本条明确是固定commit实现版本，原始论文同名概念只作待核alias')
  if k=='ni_inc8q':notes.append('连续增长而非八季度内任意增长次数；需核遇非增长时重置与同比/环比基准，不用名字替代函数定义')
  if k in ['niq_su','saleq_su']:notes.append('作者文档盈利/销售表行英文标签互换；按变量NIq/SALEq及实现映射，不能照错标签互换输入')
  if formula is None:formula='待逐项核；已有作者定义表和固定代码线索，禁止仅凭名称执行'
  refs=[]
  if fn and ref(fn):refs.append(ref(fn))
  literal=[]
  for n in funcs:
   segment='\n'.join(lines[n.lineno-1:n.end_lineno])
   if re.search(r'["\']'+re.escape(k)+r'["\']',segment):literal.append(n)
  for n in sorted(literal,key=lambda n:n.end_lineno-n.lineno)[:3]:
   rr=ref(n.name)
   if rr not in refs:refs.append(rr)
  # Parameterized accounting families link both builder and shared primitive.
  if not refs:refs=[ref('create_acc_chars'),ref('market_chars_monthly')]
  refs=[x for x in refs if x]
  inputs=sorted(set(re.findall(r'(?<![A-Za-z])[A-Z][A-Z_0-9]*(?![A-Za-z])',(formula or '').replace('\\_','_')))-{'SUR','ZV','OLS','USD'})
  if k in daily_form:inputs=['daily raw/ excess return','price/volume/shares as required by formula','country-specific market/factors as required'];window=re.search(r'_(\d+)d$',k);days=int(window.group(1)) if window else 0;minobs={21:15,126:60,252:120,1260:750}.get(days);window_note=f'标识{days}d；固定gen_aux_windows实际为'+str({21:1,126:6,252:12,1260:60}.get(days))+'个完整日历月分组，非固定交易日条数';minnote=f'ROLLING_DAILY_SPECS基础最少{minobs}条有效日观测；downbeta另仅下跌条件样本≥基础门槛/2；衍生beta/ratio须所有输入各自满足窗口。'
  elif k.startswith('ret_'):
   a,b=map(int,k.split('_')[1:]);inputs=['RI total-return cumulative index','security class identity','corporate actions/delisting rights'];window_note=f'{a}个月历史，跳过最近{b}个月';minnote='数学最低为两个有效端点；严格可交易研究另核区间权利链，不能据端点存在冒称中间完整。源连续月历与允许缺失细节见market_chars_monthly。'
  elif k.startswith('resff3_'):inputs=['monthly excess returns','same-country market/HML/SMB'];window_note='36个月拟合FF3；评分窗口见公式';minnote='main.py调用回归窗口36月至少24有效月；代码n门槛针对拟合组，不冒充每个残差评分月都满样本；残差sd>1e-6。'
  elif k.startswith('seas_'):window_note='年度同月/非同月窗口见公式，最长20年';minnote='至少需公式指定历史月份中非缺失收益；固定程序的逐项有效计数门槛未逐一证明，标待核；不能把1条历史观测当20年稳定性证据。'
  elif k=='beta_60m':inputs=['monthly stock excess return','same-country market excess return'];window_note='60个月';minnote='main.py明确至少36有效月；市场方差为0则缺失。'
  elif k in ['niq_su','saleq_su']:window_note='季度同比变化的过去8季度分布；预测均值和sd滞后一季度';minnote='源standardized_unexpected(qtrs=8,qtrs_min=6)：有效变化数>6，月扩展计数>36；零sd缺失，月扩展数不是独立季度数。'
  elif k in ['qmj','qmj_prof','qmj_growth','qmj_safety']:window_note='盈利水平/五年增长/安全性复合，按国家月份秩标准化';minnote='main.py min_stks=10；各输入独立有效计数；mean_horizontal允许部分子项，不能自动要求16项全有或将缺项填0。'
  elif k.startswith('mispricing'):window_note='每个国家月份截面秩；各底层字段保留自身历史窗口';minnote='main.py截面至少10股票；min_fcts=3，未满足的复合值缺失。'
  elif k=='rd5_at':window_note='当前及前4个年度研发，权重1,.8,.6,.4,.2';minnote='五年字段及期末正资产；原作者研发缺失回退与披露语义需要单独核对，不能擅自全零。'
  elif k in ['ni_ar1','ni_ivol']:window_note='代码earnings_persistence的年度/季度去重历史自回归';minnote='按实际财年/季度去重；lagged NI/AT sd>1e-6；具体年度/季度回归窗门槛见固定函数，未抽查参数处不造一个统一数。'
  else:
   h=re.search(r'_gr([123])',k);window_note=(str(int(h.group(1))*12)+'个月同比/多年度跨度' if h else '当前可用会计期及公式列明滞后；含年/季合并版本')
   minnote='所列分子/分母和滞后会计期需有效；月扩展count与独立财报数不同。safe_div按调用mode区分非零/正分母/滞后3或12月，不把所有比率统一设正分母；本条具体mode若未逐项复核保留待核。'
  direction=int(float(m.get('direction','0') or 0));dr='高值对应作者预期较高收益' if direction>0 else '低值对应作者预期较高收益' if direction<0 else '待核'
  unit='无量纲比率/评分，不能把百分数与小数混用'
  if k=='market_equity' or k=='dolvol_126d':unit='百万USD市值' if k=='market_equity' else '美元成交额；标准股数还原后USD/日，不自动按百万缩放'
  if k=='prc':unit='USD/股；公司跨币种先按作者FX口径'
  if k=='age':unit='月'
  if k=='ami_126d':unit='每百万USD成交额对应的绝对收益，1e6缩放'
  if k=='eq_dur':unit='预测时钟对应的久期；代码horizon时间单位须与参数核对，未证不写固定年数'
  if k.startswith(('ivol','rvol')) or k=='ni_ivol':unit='收益或盈利比率的样本标准差，未自动年化'
  if k.startswith('beta') or k.startswith('corr'):unit='无量纲载荷/相关系数'
  if k=='f_score':unit='整数0..9（仅在九项有效/定义允许例外时）'
  if not inputs:inputs=['公式中所列会计/市场/复合变量；定义见作者Variables和helper functions，需逐字段映射']
  tests=list(family[2]);tests.append('逐项以本条formula、window、方向和code_refs构造独立手算样例；这属于未来验收要求，本轮未执行因子测试。')
  if k.startswith(('ivol','iskew','beta','corr','coskew','resff3')):tests+=['对比模型控制项、回归截距/自由度、非同步交易和有效观测数；重估稳定性与极端/零方差窗口隔离。']
  if k.startswith('seas_'):tests+=['比较同月与非同月、错移日历月安慰剂、分年份留出；稀疏20年历史与幸存者样本单列。']
  if k.startswith('qmj') or k.startswith('mispricing'):tests+=['成分/方向/部分缺失的消融；单成分与复合评分对照；跨国家先秩后汇总，避免最大市场支配。']
  if k in ['niq_su','saleq_su']:tests+=['以真实公告时刻做公告后漂移事件窗，剔除公告前收益；比较含/不含分析师预期的不同版本。']
  obj=dict(catalog_id='JKP153:'+k,source_code=k,name_zh=zh[k],name_en=m.get('name_new') or m['name'],object_type='stock_characteristic_not_portfolio_return',universe='JKP作者全球股票库；原论文93国。不得等同Nasdaq普通股池或单一国家连续覆盖。',source_version=SHA,original_paper_citation=m.get('cite',''),original_sample=m.get('in-sample period',''),paper_significance_metadata_not_acceptance=dict(t_stat=m.get('t-stat'),p_value=m.get('p-value'),significance_flag=m.get('significance')),source_group=group,catalog_research_family=research_group,current_theme_metadata=theme,economic_explanation_zh=explanation,hypothesis_zh=family[0],formula=dict(author_document_latex=raw,catalog_version_expression=formula,expression_status='PINNED_CODE_VARIANT_WITH_DOCUMENT_CONFLICT' if conflict else 'AUTHOR_DEFINITION_LOCATED_NOT_INDEPENDENT_IMPLEMENTATION_ACCEPTANCE',code_refs=refs),inputs=inputs,window=window_note,minimum_observations=minnote,unit=unit,direction=dict(original_expected_sign=direction,meaning=dr,source='factor_details.xlsx direction；实证假设不是普遍定律',current_theme_factor_sign=theme.get('factor_sign')),availability='市场输入只能在观察收妥后使用；会计字段按作者public_date/报告滞后建模，period_end不是披露日，当前Compustat版本不证明历史首次值。研究时需实际公告/acceptance或显式保守延迟，修订与年季合并不能未来回填。',missing_policy='继承相应固定函数的NULL/安全除法/最低数/回退；此目录不授权额外零填。日序列恒定或≥90%零收益的退化窗口、回归奇异与无法确认单位分别缺失。',failure_modes=family[1],specialized_tests_proposed_not_run=tests,acceptance_layers=dict(L0_definition='作者固定公式/输入/方向/单位与版本一致；冲突处先裁定，不得仅有名字',L1_data='稳定类股/历史资格、公告可用时间、币种单位、拆股/分红/退出及缺失分母可追溯',L2_program='手算样例、边界/缺失/回归自由度/窗口去未来；本轮仅目录结构核验，不声称通过',L3_research='按本项专属测试进行样本外、相关性依赖与多重检验校正，报告置信区间和失败结果',L4_implementation='若拟交易再核成本、换手、冲击、借券与容量；组合收益库不替代逐股成交',official_universal_threshold='未发现跨全部因素通用的官方有效性阈值；代码min_obs与原文t统计不等项目批准门槛'),aliases_suggested=dict(concept=m.get('name_new') or m['name'],relation='CANDIDATE_CONCEPT_ALIAS_ONLY',rule='供root与OSAP按原论文/字段/窗口/分母/方向逐项核对；未读取或重整OSAP；实现不同保留独立version'),source_locator=dict(factor_details=BASE+'src/jkp/data/resources/factor_details.xlsx',factor_details_row=index+2,document=BASE+TEX+(f'#L{loc}' if loc else ''),document_line=loc,code_refs=refs),open_issues=notes+(['精确逐项safe_div模式、底层会计回退、独立文献全文未全面逐行验收；不得标已可执行研究'] if not k.startswith(('ret_','resff3_')) and k not in daily_form else []))
  # Excel row locator uses the actual sparse factor_details sheet row,not this filtered-list position.
  allrows=json.loads((ROOT/'jkp_factor_details_extracted.json').read_text());obj['source_locator']['factor_details_row']=next(i+2 for i,x in enumerate(allrows) if x.get('abr_jkp')==k)
  out.append(obj)
 assert len(out)==len({x['source_code'] for x in out})==153
 assert set(zh)=={x['source_code'] for x in out}
 for start,end in [(0,50),(50,100),(100,153)]:
  (ROOT/f'jkp153_batch_{start+1:03d}_{end:03d}.json').write_text(json.dumps(out[start:end],ensure_ascii=False,indent=2)+'\n')
 (ROOT/'jkp153_complete.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps(dict(entries=len(out),with_formula=sum(bool(x['formula']['catalog_version_expression']) for x in out),with_code_ref=sum(bool(x['formula']['code_refs']) for x in out),explicit_conflict=sum(x['formula']['expression_status']=='PINNED_CODE_VARIANT_WITH_DOCUMENT_CONFLICT' for x in out),no_document_line=[x['source_code'] for x in out if not x['source_locator']['document_line']]),ensure_ascii=False))
if __name__=='__main__':build()
