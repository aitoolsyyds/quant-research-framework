"""Dimensional analysis and function-specific review cases; not empirical results."""
UNITS={}
def group(names,unit):
    for n in names.split():UNITS[n]=unit

group('AC AO APO DPO ERI GATOR MACD MACDEXT MACDFIX MINUS_DM MOM PLUS_DM QSTICK WAD HT_PHASOR SWAK_2PHP SWAK_BP SWAK_HP','价格/输入单位；多输出差值保持此单位')
group('ADX ADXR AROON DX IMI CRSI MFI MINUS_DI PLUS_DI RSI STC STOCH STOCHF STOCHRSI ULTOSC RVI RVIR','无量纲指数点；主要0..100（精确值域及退化分支见outputs/notes）')
group('AROONOSC CMO CMOU SMI TSI','无量纲指数点；主要-100..100，依outputs逐输出核')
group('BOP CTI PSO','无量纲比值，通常[-1,1]，不是概率')
group('CHOP CHOPTR COPPOCK FOSC KST KSTEXT MACDV PPO ROC ROCR100 TRIX PVO BBW CVI PERCENTRANK','无量纲百分数/指数点；100倍尺度按公式，非一律[0,100]')
group('CG ER FISHER IBS VHF VORTEX WAVETREND MASSI PERCENTB CMF','无量纲比值/振荡值；具体值域、零分母和缩放常数以公式为准')
group('CCI','无量纲；按平均绝对偏差和0.015归一，非0..100')
group('DOSC','RSI指数点差，无量纲')
group('FRACTAL','outSwingHigh/outSwingLow为0或100事件码；不是价格或概率')
group('KDJ','K/D为随机指数点；J=3K-2D，可超出0..100')
group('SQZMOM','outMomentum为价格单位；outSqueeze为离散压缩状态码3/2/1/-1/0')
group('SI ASI','按optInLimitMove的单位定义标定的Swing Index及其累积；不是简单收益率；limit move须与价格同尺度')
group('ROCP ROCR BETA CORREL KURTOSIS SKEW SHARPE SORTINO','无量纲；ROCP为小数变化，ROCR为比值，BETA为简单收益斜率，CORREL为相关，其余是各自矩/风险比率')
group('HT_DCPERIOD','bar数')
group('HT_DCPHASE','角度（度）')
group('HT_SINE','outSine/outLeadSine均无量纲正弦值[-1,1]')
group('HT_TRENDMODE','离散趋势/周期状态码')
group('ATR TRANGE ADR','价格单位，不是方差或收益标准差')
group('NATR','ATR/当前close*100，百分数')
group('ROGERSSATCHELL','对数收益波动单位；年化因子按参数，不是价格单位')
group('VAR','输入单位平方；收益输入时为收益平方')
group('STDDEV','输入单位乘nbDev，非自动年化')
group('LINEARREG LINEARREG_INTERCEPT MEDIAN PERCENTILE TSF AVGDEV AVGPRICE HA MEDPRICE TYPPRICE WCLPRICE','价格/输入单位；HA为合成OHLC，不是可成交报价')
group('LINEARREG_SLOPE','输入单位/bar')
group('LINEARREG_ANGLE','度；atan(价格单位/bar)随输入尺度改变')
group('AD ADOSC KVO OBV PVT','成交量单位及其带符号累积/平滑；KVO缩放系数见公式')
group('EFI','价格单位*成交量单位')
group('EMV','价格单位平方/成交量单位，另按公式volume缩放常数')
group('MARKETFI','价格单位/成交量单位')
group('NVI PVI','无量纲累计指数点；本版本种子1000')
group('RVOL','成交量比，当前量/前窗均量')
group('VWAP','价格单位；从输入range首bar累计，非自动每日重置')
group('MAXINDEX MININDEX MINMAXINDEX','输入绝对bar索引；整数')
group('ADD SUB','与输入相同单位；两个输入须量纲可相加减')
group('CUMSUM MAX MIN MINMAX SUM','输入单位；累加/窗口值，不自动年化')
group('DIV','输入0单位/输入1单位；同单位时无量纲')
group('MULT','输入0单位*输入1单位')
group('ACOS ASIN ATAN','弧度；反三角输入无量纲且满足定义域')
group('COS SIN TAN','无量纲；输入为弧度')
group('COSH SINH TANH EXP LN LOG10','无量纲数学变换；输入应有数学意义和正确归一，log/exp不能给带量纲价格自动赋经济含义')
group('CEIL FLOOR','保留输入数值量纲，向上/下取整')
group('SQRT','输入单位的平方根，输入非负')

EXTRA={
 'AC':'核AO再减其短期SMA，不能把AC与AO同一条重复计数。',
 'AO':'核median price=(H+L)/2及快慢SMA，非close默认MACD。',
 'ASI':'核SI逐bar累积、limitMove参数和开始bar种子，不能比较不同起点的累计水平。',
 'SI':'逐项核Wilder A/B/C/D/R/K分支及limitMove分母，等值分支顺序不可更改。',
 'BOP':'核(C-O)/(H-L)，H=L零分支，区别实体与前收盘。',
 'CCI':'核typical price、SMA及平均绝对偏差（不是标准差），常数窗分支。',
 'CG':'核负加权价格和/价格和的权重方向，线性/常数及零和窗口。',
 'CHOP':'核log10(sum(TR)/range)/log10(n)*100，平台平价及range=0分支。',
 'CHOPTR':'核True Range Box与传统CHOP分母差异，跳空和前收盘窗边界。',
 'CMO':'核Wilder平滑gain-loss归一，不能与非平滑CMOU混用。',
 'CMOU':'核滚动未平滑涨跌和及移出差分端点，与CMO隔离。',
 'COPPOCK':'核两项ROC周期及WMA组合，单位百分数，periods不膨胀为独立因子数量。',
 'CRSI':'核价格RSI、连续涨跌长度RSI及percent-rank三分量，平价重置/延续与ties。',
 'CTI':'核价格对时间递增ramp的Pearson相关，方向与常数窗，不能当资产间相关。',
 'DOSC':'核RSI两级EMA后减SMA，系数和三级预热及平价RSI新版本规则。',
 'DPO':'核此实现SMA与滞后价格的对齐，图示中心化不得倒填信号。',
 'DX':'核abs(+DI--DI)/(+DI+-DI)*100，零分母和平滑TR依赖。',
 'ER':'核abs(x[t]-x[t-n])/sum(abs(diff))，平价分支和n+1输入。',
 'ERI':'核high/low减close EMA双输出，二者同价格单位；不能输出混为一条线。',
 'FISHER':'核窗口中价极值归一、截断边界、递推和平价分支；trigger是前barFisher。',
 'FOSC':'核当前close对前bar预测值偏离（注意预测时点），并非当前窗口端点拟合残差。',
 'GATOR':'核Alligator三线绘图位移和上下带绝对差的符号，不能据显示位置提前使用。',
 'IBS':'核(C-L)/(H-L)，H=L官方退化值，日内位置不是未来收益概率。',
 'IMI':'核上涨/下跌实体(O,C)之和，不混用RSI的close-to-close差分。',
 'KDJ':'逐条核随机K/D的MA类型、周期及J=3K-2D，J不截到0..100。',
 'KST':'四级ROC平滑和1/2/3/4加权及信号线，核全部Lookback依赖。',
 'KSTEXT':'逐MA类型核四分量及signal的组合预热，SMA特例与KST对照。',
 'MACDV':'核MACD差/ATR*100、ATR零分支及signal EMA；不是普通MACD换名称。',
 'MINUS_DI':'核互斥-DM和TR平滑，周期1特殊与零TR；不能把-DM直接当-DI。',
 'MINUS_DM':'核下移大于上移且>0的选择，周期1及Wilder平滑种子。',
 'PLUS_DI':'核互斥+DM和TR平滑，零TR和周期1边界。',
 'PLUS_DM':'核上移大于下移且>0的选择，上下移动相等不双计。',
 'PSO':'核随机指标平滑后指数归一、溢出/边界及输出-1..1，非胜率。',
 'QSTICK':'核SMA(C-O)，成交量不参与；周期1输出实体。',
 'SMI':'核close-高低中点与区间宽度各自双EMA，归一和signal，零区间分支。',
 'SQZMOM':'分别核Momentum线性回归和Squeeze压缩状态码，BB/KC多档边界及released态，不能全当连续值。',
 'STC':'核MACD后两级随机/平滑递推，平价区间保留规则及参数组合。',
 'TRIX':'核三重EMA的一期百分比变化，不是TEMA或n期ROC；EMA累积预热+1差分。',
 'TSI':'核价格diff与abs(diff)分别双EMA，再比值*100，零分母。',
 'ULTOSC':'核BuyingPressure/TrueRange在三窗口的加权，周期重排和权重。',
 'VHF':'核极差/sum绝对差，窗端点和零分母，趋势强度不自动给方向。',
 'VORTEX':'核跨bar abs(H-Lprev)/abs(L-Hprev)各滚动和除TR和，跳空案例。',
 'WAD':'核前收盘与true high/low规则、close平价不累加，和AD量加权公式分开。',
 'WAVETREND':'核TP→EMA绝对偏差→0.015归一→EMA→SMA信号，零偏差和初始化。',
 'WILLR':'核-100*(HH-C)/(HH-LL)，和随机指标尺度转换及HH=LL分支。',
 'ACCBANDS':'核high/low的范围缩放再SMA，与BBANDS的标准差带不同。',
 'ALLIGATOR':'分别核Jaw/Teeth/Lips RMA和DisplayShift，画到未来不产生未来数据。',
 'CE':'核HH-m*ATR与LL+m*ATR两个停止水平，不在跳空时假设可按止损线成交。',
 'CKSP':'核第一层ATR止损再第二层窗口极值，两个窗口和long/short图线语义。',
 'FRAMA':'核分形维数、alpha夹限、奇偶窗口及seed，不能把适应系数当常数。',
 'HT_TRENDLINE':'核dominant cycle估计与周期取整后的平滑，平价和短历史。',
 'KC':'核typical price EMA中心与ATR通道，两个周期和MA种子；非close SMA通道。',
 'MA':'按选定MA类型逐项路由验证，周期1可能有special行为，按精确定义。',
 'MAENV':'核中心MA乘1+up/100和1-down/100，上下参数不混方向。',
 'MAVP':'核每bar变化窗口的取整/截断到min/max、非有限periods预先拒绝、固定类型。',
 'MCGD':'核前值及price/prev四次方分母、零值保护，非EMA固定alpha。',
 'MIDPOINT':'核同一输入窗(min+max)/2，不是逐barHL中点。',
 'MIDPRICE':'核max(high,n)与min(low,n)中点，区别MEDPRICE逐bar中点。',
 'SSF':'核两极SuperSmoother系数和两初值；正弦幅相及超越函数容差。',
 'SUPERTREND':'核ATR基本带/最终带夹限、反转和+1/-1趋势状态，种子路径单列。',
 'SWAK_BUTTER':'核滤波系数、递推初值和截止周期，正弦通带及脉冲响应。',
 'SWAK_GAUSS':'核Gaussian滤波系数/极点/种子，阶跃与脉冲响应和相位延迟。',
 'VIDYA':'核abs(CMO)调节EMA系数、启动期、平价与单调极限。',
 'ZLEMA':'核lag的整数取法和de-lag输入2*x-xlag后EMA，不能把输出向前位移。',
 'AVGDEV':'核均值绝对偏差而非标准差/中位绝对偏差。',
 'AVGPRICE':'核(O+H+L+C)/4，非HLC3。',
 'HA':'核HAClose=OHLC4、递推HAOpen及高低包络种子，合成OHLC不用于成交。',
 'MEDPRICE':'核(H+L)/2，不是窗口中位数MEDIAN。',
 'TYPPRICE':'核(H+L+C)/3，非OHLC4或加权close。',
 'WCLPRICE':'核(H+L+2C)/4，close权重2。',
 'ADR':'核SMA(H-L)，不含与前收盘的跳空项，区别ATR。',
 'BBW':'核(upper-lower)/middle*100，middle=0和上下偏差参数，不能当标准差直接年化。',
 'CVI':'核high-low先EMA再指定滞后百分比变化，零滞后基准。',
 'MASSI':'核range双EMA比值滚动sum，周期和零range；高值无内生上涨方向。',
 'PERCENTB':'核(price-lower)/(upper-lower)，越界可<0或>1，带宽0分支。',
 'RVI':'核标准差变化按close方向分派再平滑，非RSI也非Rogers-Satchell。',
 'RVIR':'核high和low两个RVI分别计算再平均，不能直接用close RVI代替。',
 'CMF':'核sum(MFV)/sum(V)，H=L与全零V窗分支，区别AD累积。',
 'EFI':'核(C-Cprev)*V再EMA，EMA种子及n+1输入需求。',
 'EMV':'核midpoint变化乘range/volume及体积缩放，零volume行为。',
 'KVO':'核价格趋势判断、累积测度CM、volume force和快慢EMA及signal，趋势相等分支。',
 'MARKETFI':'核(H-L)/V，零V分支；此MFI为Market Facilitation而非Money Flow Index。',
 'NVI':'核仅量下降日累积简单收益乘前指数，种子1000及等量不更新。',
 'PVI':'核仅量上升日更新指数，种子1000及等量不更新。',
 'PVO':'核快慢volume MA差/慢MA*100，不能用价格代入或当量的绝对差。',
 'RVOL':'核分母前窗排除当前量，周期n需当前+此前n条，零均量分支。',
 'SWAK_2PHP':'核两极高通递推系数与两初值、DC抑制及截止周期。',
 'SWAK_BP':'核带通周期/带宽系数与递推，正弦频率响应、DC抑制。',
 'SWAK_HP':'核高通alpha与种子、常数输入衰减及低频抑制。',
 'CUMSUM':'核anchor及种子、逐bar累积，不误作滑动SUM。',
 'MAX':'核n窗最高值和移出最高值后的更新，极值重复及最短长度。',
 'MIN':'核n窗最低值和移出最低值后的更新，极值重复及最短长度。',
 'MINMAX':'双输出逐窗min/max独立核对，常数/并列及窗端点。',
 'SUM':'核n窗总和及移入移出，不误作CUMSUM。',
 'ADD':'逐元素核a+b、巨大相反数近消减和对齐，不能错做笛卡尔组合。',
 'SUB':'逐元素核a-b，反序输入应相反，保留符号。',
 'MULT':'逐元素核a*b，零值和溢出域预先校验。',
 'DIV':'逐元素核a/b及b=0时源码IEEE NaN/Inf行为，不自行用0替换。',
}
