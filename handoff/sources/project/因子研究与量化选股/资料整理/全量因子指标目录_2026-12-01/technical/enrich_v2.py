"""Non-destructive Chinese publication supplement to the source catalog."""
from pathlib import Path
import hashlib,json
from research_extensions import EXT
BASE=Path(__file__).resolve().parent
VERSION='v3'
COMPACT_FORMULAS={
 'LINEARREG':'''令 y_j=X[t-n+1+j], j=0..n-1；jbar=(n-1)/2，ybar=sum(y_j)/n。
m=sum((j-jbar)*(y_j-ybar))/sum((j-jbar)^2)，b=ybar-m*jbar。
LINEARREG_t=b+m*(n-1)。本函数n>=2。源码使用代数等价滚动和及定期重建减少舍入误差；不要把x=n的一步外推TSF混为本值。''',
 'CDLHAMMER':'''令 B_i=abs(C_i-O_i)，LS_i=min(C_i,O_i)-L_i，US_i=H_i-max(C_i,O_i)，R_i=H_i-L_i。
默认蜡烛设置下：A_B(i)=mean(B_{i-10}..B_{i-1})；A_VS(i)=0.1*mean(R_{i-10}..R_{i-1})；A_N(i-1)=0.2*mean(R_{i-6}..R_{i-2})。
当且仅当 B_i<A_B(i) 且 LS_i>B_i 且 US_i<A_VS(i) 且 min(C_i,O_i)<=L_{i-1}+A_N(i-1)，输出+100；否则0。
ShadowLong默认avgPeriod=0、range=RealBody、factor=1，故长下影比较当前实体B_i；其余均值排除各自比较bar本身。严格/非严格不等号如上。
默认Lookback=max(10,0,10,5)+1=11，首输出最少12根；更改candle settings必须重算阈值及Lookback。函数不检测此前下降趋势。''',
 'CDLENGULFING':'''定义 s_i=+1 当 C_i>=O_i（含十字），否则-1。
多头条件：s_i=+1且s_{i-1}=-1，且[(C_i>=O_{i-1}且O_i<C_{i-1})或(C_i>O_{i-1}且O_i<=C_{i-1})]。
空头条件：s_i=-1且s_{i-1}=+1，且[(O_i>=C_{i-1}且C_i<O_{i-1})或(O_i>C_{i-1}且C_i<=O_{i-1})]。
两条件均不成立输出0；若成立且O_i!=C_{i-1}且C_i!=O_{i-1}，输出100*s_i，否则80*s_i。两端均相等不满足吞没条件。
本函数不依赖自适应蜡烛阈值；Lookback源码固定2，即首输出需3根，虽然形态只比较当前和前一根，不能自行缩成2根。''',
}

NAMES={}
def names(text):
    for row in text.strip().splitlines():
        key,value=row.split(' ',1);NAMES[key]=value
names('''RSI 相对强弱指数
EMA 指数移动平均
SMA 简单移动平均
WMA 线性加权移动平均
RMA 怀尔德平滑移动平均
DEMA 双指数移动平均
TEMA 三指数移动平均
T3 蒂尔森T3平滑均线
MACD 平滑异同移动平均
MACDEXT 可选均线类型的MACD
MACDFIX 固定12/26参数MACD
APO 绝对价格振荡器
PPO 百分比价格振荡器
MOM 价格动量差
ROC 百分比变化率
ROCP 小数变化率
ROCR 价格变化比
ROCR100 百分尺度价格变化比
ATR 平均真实波幅
NATR 归一化平均真实波幅
TRANGE 真实波幅
BETA 两输入简单收益回归斜率
CORREL 皮尔逊相关系数
VAR 总体方差
STDDEV 标准差
LINEARREG 滚动线性回归末端拟合值
LINEARREG_SLOPE 滚动线性回归斜率
LINEARREG_INTERCEPT 滚动线性回归截距
LINEARREG_ANGLE 滚动线性回归角度
TSF 线性回归一步外推
OBV 能量潮
AD 量价累积派发线
ADOSC 佳庆量价累积振荡器
VWAP 区间累计成交量加权典型价格
STOCH 慢速随机指标
STOCHF 快速随机指标
STOCHRSI RSI随机指标
MFI 资金流量指数
ADX 平均趋向强度指数
ADXR 平均趋向强度评级
AROON 阿隆指标
AROONOSC 阿隆振荡器
ICHIMOKU 一目均衡表
ZIGZAG 因果转折状态
HT_DCPERIOD 希尔伯特主导周期长度
HT_DCPHASE 希尔伯特主导周期相位
HT_PHASOR 希尔伯特同相与正交分量
HT_SINE 希尔伯特正弦波
HT_TRENDMODE 希尔伯特趋势周期状态
HT_TRENDLINE 希尔伯特瞬时趋势线
SWAK_2PHP 双极高通滤波器
SWAK_BP 带通滤波器
SWAK_HP 高通滤波器
SWAK_BUTTER 巴特沃斯滤波器
SWAK_GAUSS 高斯滤波器
AC 加速减速振荡器
AO 动量震荡指标
ASI 累积摆动指数
BOP 多空力量平衡
CCI 顺势指标
CG 重心振荡器
CHOP 价格区间震荡指数
CHOPTR 真实区间震荡指数
CMO 钱德动量振荡器
CMOU 未平滑钱德动量振荡器
COPPOCK 科波克曲线
CRSI 康纳斯相对强弱指数
CTI 相关趋势指标
DOSC RSI导数振荡器
DPO 去趋势价格振荡器
DX 趋向变动强度
ER 考夫曼效率比
ERI 埃尔德多空力量指数
FISHER 费雪变换
FOSC 预测偏离振荡器
FRACTAL 威廉斯分形确认事件
GATOR 鳄鱼振荡器
IBS 日内强弱比
IMI 日内动量指数
KDJ KDJ随机指标
KST 确认趋势指标
KSTEXT 可选均线类型的确认趋势指标
MACDV 波幅归一化MACD
MINUS_DI 负向趋向指标
MINUS_DM 负向趋向变动
PLUS_DI 正向趋向指标
PLUS_DM 正向趋向变动
PSO 首选随机振荡器
QSTICK 蜡烛实体均值
SI 摆动指数
SMI 随机动量指数
SQZMOM 挤压动量与压缩状态
STC 沙夫趋势周期
TRIX 三重指数平滑变化率
TSI 真实强弱指数
ULTOSC 终极振荡器
VHF 垂直水平过滤比
VORTEX 涡旋趋向指标
WAD 威廉斯累积派发线
WAVETREND 波浪趋势振荡器
WILLR 威廉斯百分比区间位置
ACCBANDS 加速带
ALLIGATOR 威廉斯鳄鱼线
ALMA 阿诺勒古移动平均
BBANDS 布林带
CE 吊灯止损水平
CKSP 钱德克罗止损水平
DONCHIAN 唐奇安通道
FRAMA 分形自适应移动平均
HMA 赫尔移动平均
KAMA 考夫曼自适应移动平均
KC 肯特纳通道
MA 可选类型移动平均
MAENV 移动平均包络
MAMA 梅萨自适应移动平均
MAVP 可变周期移动平均
MCGD 麦金利动态均线
MIDPOINT 单序列窗口极值中点
MIDPRICE 高低价窗口极值中点
SAR 抛物线止损转向
SAREXT 扩展抛物线止损转向
SSF 超级平滑滤波器
SUPERTREND 超级趋势线与状态
TRIMA 三角移动平均
VIDYA 可变指数动态均线
VWMA 成交量加权移动平均
ZLEMA 零滞后指数移动平均
AVGDEV 平均绝对偏差
AVGPRICE OHLC均价
HA 平均K线
MEDPRICE 单根高低价中点
TYPPRICE 典型价格
WCLPRICE 收盘加权价格
KURTOSIS 超额峰度
MEDIAN 滚动中位数
PERCENTILE 最近秩百分位
PERCENTRANK 前窗百分秩
SHARPE 滚动年化夏普比率
SKEW 滚动偏度
SORTINO 滚动年化索提诺比率
ADR 平均日内振幅
BBW 布林带宽度
CVI 佳庆波动变化率
MASSI 梅斯指数
PERCENTB 布林带相对位置
ROGERSSATCHELL 罗杰斯萨切尔波动率
RVI 相对波动指数
RVIR 高低价改进相对波动指数
CMF 佳庆资金流比
EFI 埃尔德力量指数
EMV 简易波动指标
KVO 克林格成交量振荡器
MARKETFI 市场便利度指数
NVI 负量指数
PVI 正量指数
PVO 成交量百分比振荡器
PVT 价量趋势累计线
RVOL 相对成交量
ADD 逐元素加法
CUMSUM 锚定累计和
DIV 逐元素除法
MAX 滚动最大值
MAXINDEX 滚动最大值绝对索引
MIN 滚动最小值
MININDEX 滚动最小值绝对索引
MINMAX 滚动最大最小值
MINMAXINDEX 滚动最大最小值绝对索引
MULT 逐元素乘法
SUB 逐元素减法
SUM 滚动和
ACOS 反余弦
ASIN 反正弦
ATAN 反正切
CEIL 向上取整
COS 余弦
COSH 双曲余弦
EXP 指数变换
FLOOR 向下取整
LN 自然对数
LOG10 常用对数
SIN 正弦
SINH 双曲正弦
SQRT 平方根
TAN 正切
TANH 双曲正切
CDL2CROWS 两只乌鸦
CDL3BLACKCROWS 三只黑乌鸦
CDL3INSIDE 内孕三线
CDL3LINESTRIKE 三线打击
CDL3OUTSIDE 外包三线
CDL3STARSINSOUTH 南方三星
CDL3WHITESOLDIERS 三个白兵
CDLABANDONEDBABY 弃婴
CDLADVANCEBLOCK 上升受阻
CDLBELTHOLD 捉腰带
CDLBREAKAWAY 脱离形态
CDLCLOSINGMARUBOZU 收盘光头光脚
CDLCONCEALBABYSWALL 藏婴吞没
CDLCOUNTERATTACK 反击线
CDLDARKCLOUDCOVER 乌云盖顶
CDLDOJI 十字星
CDLDOJISTAR 十字星线
CDLDRAGONFLYDOJI 蜻蜓十字
CDLENGULFING 吞没形态
CDLEVENINGDOJISTAR 黄昏十字星
CDLEVENINGSTAR 黄昏之星
CDLGAPSIDESIDEWHITE 跳空并列白线
CDLGRAVESTONEDOJI 墓碑十字
CDLHAMMER 锤头
CDLHANGINGMAN 上吊线
CDLHARAMI 孕线
CDLHARAMICROSS 十字孕线
CDLHIGHWAVE 高浪线
CDLHIKKAKE 陷阱突破形态
CDLHIKKAKEMOD 修正陷阱突破形态
CDLHOMINGPIGEON 归巢鸽
CDLIDENTICAL3CROWS 相同三乌鸦
CDLINNECK 颈内线
CDLINVERTEDHAMMER 倒锤头
CDLKICKING 反冲形态
CDLKICKINGBYLENGTH 按实体长度定向反冲形态
CDLLADDERBOTTOM 梯底
CDLLONGLEGGEDDOJI 长脚十字
CDLLONGLINE 长实体线
CDLMARUBOZU 光头光脚线
CDLMATCHINGLOW 相同低价
CDLMATHOLD 铺垫延续形态
CDLMORNINGDOJISTAR 早晨十字星
CDLMORNINGSTAR 早晨之星
CDLONNECK 颈上线
CDLPIERCING 刺透形态
CDLRICKSHAWMAN 黄包车夫十字
CDLRISEFALL3METHODS 上升下降三法
CDLSEPARATINGLINES 分离线
CDLSHOOTINGSTAR 流星线
CDLSHORTLINE 短实体线
CDLSPINNINGTOP 纺锤线
CDLSTALLEDPATTERN 停顿形态
CDLSTICKSANDWICH 条形三明治
CDLTAKURI 深探下影十字
CDLTASUKIGAP 跳空并列阴阳线
CDLTHRUSTING 插入形态
CDLTRISTAR 三星形态
CDLUNIQUE3RIVER 独特三河底
CDLUPSIDEGAP2CROWS 向上跳空两乌鸦
CDLXSIDEGAP3METHODS 跳空三法''')

# question / target / baseline / falsification. All are proposed methods, never observed results.
R={}
PRINCIPLES={
 'WMA':'最近n条按由旧到新1..n线性加权，再除权重和，较同窗SMA更重视近期。',
 'DEMA':'以2倍一级EMA减去二级EMA，抵消部分平滑滞后，可能出现过冲。',
 'TEMA':'组合3倍一级EMA、减3倍二级EMA、加三级EMA，区别于直接三次EMA。',
 'T3':'对六级EMA按vFactor对应的系数组合，调节平滑和响应程度。',
 'MACD':'快EMA减慢EMA形成趋势差，再以该差的EMA作信号线；柱值为差线减信号线。',
 'MACDEXT':'快线、慢线和信号线可分别选均线类型，仍输出快慢差、信号及两者之差。',
 'APO':'快均线减慢均线，以价格差表示短长趋势偏离，绝对尺度随报价变化。',
 'PPO':'把快慢均线差除以慢线再乘100，消除普通APO的价格尺度。',
 'MOM':'当前输入减去n条以前输入，得到绝对变化；若输入是价格，输出仍是价格差。',
 'ROC':'当前值相对n条以前值的变化比例乘100，以百分数表示。',
 'ROCP':'当前值相对n条以前值的变化比例，以小数表示，与ROC仅差100倍。',
 'ROCR':'当前值除以n条以前值，未变化时为1。',
 'ROCR100':'当前值与n条以前值的比值乘100，未变化时为100。',
 'NATR':'把ATR除以当前收盘再乘100，表达相对当前价格的波幅尺度。',
 'TRANGE':'取H-L、abs(H-Cprev)、abs(L-Cprev)三者最大值，把隔夜缺口纳入当bar价格跨度。',
 'CORREL':'以窗口内两个输入水平的协方差除各自标准差，衡量线性共同变动；函数不自动将水平转为收益。',
 'VAR':'计算窗口总体二阶中心矩，分母是n，不是样本方差的n-1。nbDev参数不改变本函数结果。',
 'STDDEV':'取总体方差平方根并乘nbDev，量纲与输入相同；年化不是自动得到。',
 'LINEARREG':'把窗口内输入对0..n-1的bar序号作OLS，输出在当前窗口末端x=n-1的拟合值。',
 'LINEARREG_SLOPE':'输出窗口输入对bar序号的OLS斜率，单位为输入单位/bar，价格输入时不是百分比涨速。',
 'LINEARREG_ANGLE':'把OLS斜率取反正切并转为度，报价尺度改变会改变角度。',
 'TSF':'用当前窗口OLS直线在x=n处作一步外推，比LINEARREG端点多走一个bar。',
 'OBV':'首bar量作为累计种子；收盘上涨加量、下跌减量、相等不增减，以量累计刻画价格方向。',
 'AD':'按收盘在高低区间内的位置计算资金流乘数，乘成交量后逐bar累计；平价区间按代码处理。',
 'ADOSC':'对AD累计线分别作快慢EMA并相减，描述量价累计流的加速与放缓。',
 'VWAP':'从本次输入range首bar起累计HLC3乘成交量，再除累计量，不自动在交易日边界重置。',
 'STOCH':'以当前收盘在过去高低区间内的位置得到原始%K，再逐级平滑成慢K和慢D。',
 'MFI':'典型价乘量形成money flow，按典型价上涨或下跌分到正负流，滚动比值归一成指数。',
 'ADX':'正负方向移动相对真实波幅归一，再把方向强弱差作平滑，衡量趋势强度而非上涨方向。',
 'AROON':'用最高点与最低点距当前的bar数分别构造Up/Down，最近出现极值时对应线更高。',
 'ICHIMOKU':'把不同窗口高低极值中点组成转换线、基准线与两条云线；显示偏移与计算可用时间分开。',
 'ZIGZAG':'维护当前摆动极点、极点索引及趋势；达到百分比反向阈值和最短bar间隔时转向。本版本输出当前因果状态而非事后连线。',
 'CDLHAMMER':'小实体、长下影、很短上影，实体靠近此前低点时发出+100，否则0；函数不核此前下降趋势，背景须另定义。',
 'CDLENGULFING':'当前实体包住前根异色实体时识别吞没，按方向与是否边缘相接输出有区别的整数码；实际边界及码见源码/Output Values。',
}
def case(n,q,t,b,f):R[n]={'question_zh':q,'target_zh':t,'baseline_or_event_zh':b,'falsification_zh':f}
case('RSI','极低/极高RSI是否预示反转，还是在趋势中延续？两方向分别事前登记。','由下一允许成交时点起的1/3/6期总财富收益；极端事件覆盖率和衰减。','固定30/70或训练期分位阈值，分别比较不触发样本、简单过去收益与同趋势背景对照。','时间外收益差/增量IC消失，收益由规模流动性解释，或成本吃掉极端事件收益，则拒绝相应假设。')
for n,label in [('SMA','等权窗口'),('EMA','指数递推'),('WMA','线性权重'),('RMA','Wilder递推'),('DEMA','双重EMA去滞后组合'),('TEMA','三重EMA去滞后组合'),('T3','六级EMA及vFactor组合')]:
 case(n,f'{label}能在多少平滑程度下减少噪声，代价是多少相位滞后？均线本身不等于alpha。','确定性阶跃/正弦的滞后和幅值衰减；若注册价格穿越规则，另测后续收益。',f'{n}对照原始输入、同名义周期SMA及EMA；比较有效平滑程度而非只比较窗口名字。','若去滞后仅带来过冲/更高翻转，或预注册交叉规则时间外无增量且成本更高，则拒绝改进声称。')
case('MACD','快慢EMA差及hist交叉是否较单一过去收益提供趋势延续信息？','明确归一后的hist/交叉事件对应后续1/3/6期收益和换手。','价格差除当时价格或ATR后跨股比较；对照简单ROC、双均线交叉；signal参数仅训练段选择。','增量随价格尺度归一消失、交叉过密或时间外净表现不及基线则拒绝。')
case('MACDEXT','更换三段均线类型是否较固定EMA-MACD改善趋势信号而非靠多试参数？','同样标签/归一规则下的增量预测与成本，并记录所有MA类型尝试。','固定MACD作为基线，在训练段比较有限预注册MA组合，时间外只评选定组合。','只有最优回看组合有效或不同类型首输出错位造成收益，则拒绝。')
case('APO','绝对快慢均线差的趋势信息是否独立于价格水平？','单证券时序的后续收益；跨股前必须另定义除价/波幅的无量纲特征。','原始APO仅作描述；归一后对照PPO和简单ROC。','未经归一的截面差异仅反映高价股，或归一后无增量则拒绝alpha声称。')
case('PPO','百分比快慢均线差是否比同窗ROC具有增量趋势信息？','固定正负方向的后续收益及分组梯度/换手。','同池同标签的ROC及APO/slowMA*100数值恒等基线。','时间外分组不单调或效应仅来自波动暴露，延迟/成本后消失则拒绝。')
for n,desc in [('MOM','绝对价格差'),('ROC','百分数收益变化'),('ROCP','小数收益变化'),('ROCR','终初价格比'),('ROCR100','百分尺度终初价格比')]:
 case(n,f'{desc}作为动量特征是否预示延续？窗口n与预测期限事前分别固定。','从下一允许时点起的总财富收益及1/3/6期衰减，不把输入价格变化当含分红标签。','同一输入下ROC=100*ROCP、ROCR=ROCP+1、ROCR100=100*ROCR；排名相同的变体去重；MOM先检查价格尺度。','单纯尺度变换不构成新增独立因子；无时间外增量、零基价/公司行动驱动或成本过高则拒绝。')
case('ATR','过去真实波幅能否预测未来价格区间或风险尺度，而非上涨方向？','未来区间/绝对变化的同价格单位误差与分组校准；转为方差预测须另固定映射。','前一期ATR、简单平均H-L、无条件振幅；跳空期单列，不把ATR直接用于QLIKE。','未来区间误差不优基线、跳空漏估严重或错误单位造成表观改善则拒绝风险预测用途。')
case('NATR','除以当前收盘的真实波幅百分数能否跨价格尺度比较未来风险？','未来百分数区间/绝对收益的校准和MAE；不是后续收益正负。','ATR/close*100恒等对照与同窗绝对收益均值、按价格分层。','去价格尺度后无风险排序能力、close接近0主导或缩放不变性失败则拒绝。')
case('TRANGE','单bar真实波幅是否正确捕获隔夜缺口，并为后续风险平滑提供输入？','当bar已实现价格跨度描述正确性；若预测下一期风险另登记持续性假设。','H-L与三项max手算；区分跳空和非跳空样本。','跳空超过H-L却未计入，或把当期已实现波幅当未来预测成绩，计算/研究声称分别不通过。')
case('BETA','两个指定价格序列内部转换后的简单收益斜率，是否稳定描述线性共同变动？','滚动斜率的独立OLS一致性；若用风险预测则看后续共同变动/残差校准。','inReal0为解释序列，inReal1为响应序列；与同窗简单收益OLS及常数1斜率比较。基准不保证是市场，也未扣无风险。','反序输入/价格转收益两次/扣无风险口径混淆即拒绝等同性；不能从斜率正确推断alpha或CAPM超额beta。')
case('CORREL','输入水平的滚动相关是否稳定刻画共同变化？','相关系数估计误差和下一窗相关稳定性；价格水平相关与收益相关分开。','独立Pearson实现、常数0相关和更长窗估计；对照先差分后的相关。','共同趋势造成伪相关、换成收益后关系消失或常数窗处理错误，则拒绝经济关系声称。')
case('VAR','总体方差能否稳定描述当前窗口离散程度，并在指定收益输入时预测下一窗方差？','静态方差数值一致性；收益方差预测用同单位实现方差/QLIKE，价格方差只作描述。','分母n的独立两遍中心矩；未来预测另比历史无条件方差和简单持续性。','误用n-1/nbDev或大均值抵消造成差异拒绝计算；无样本外损失改善拒绝风险模型。')
case('STDDEV','输入标准差与nbDev倍数是否正确，是否适合作指定尺度估计？','同窗离散程度误差；作为收益风险时固定年化再评价下一期波动。','sqrt(VAR)*nbDev恒等、MAD和历史波动持续性，输入水平与收益区分。','把价格标准差当收益年化风险、重复乘nbDev，或未来波动校准无改善则拒绝对应用途。')
case('LINEARREG','当前窗口末端拟合价格是否仅作趋势平滑，还是可构成预先定义偏离特征？','端点拟合误差；如研究价差回归，先固定(C-fit)/尺度的后续收益。','独立OLS的x=n-1预测点、SMA与同窗口TSF；不把fit当未来预测命中。','把同期拟合精度当样本外预测、或归一偏离在时间外无关系则拒绝预测声称。')
case('LINEARREG_SLOPE','过去价格对bar序号的趋势斜率在归一后是否有延续信息？','归一斜率对下一允许时点后收益的增量预测。','独立OLS、斜率/当时价格、同窗ROC；先固定归一方式。','原值主要解释价格高低，归一后无增量或多窗口选优导致效应则拒绝。')
case('LINEARREG_ANGLE','斜率转角度是否带来任何超出斜率的研究信息？','变换单调性/单位正确性；如作信号与相同斜率排名对照。','atan(slope)*180/pi；同输入下角度与斜率的排序应一致，价格缩放敏感性单列。','把角度单调变换计为独立alpha，或宣称角度在不同报价单位下不变，则拒绝。')
case('TSF','基于过去n条价格的OLS一步外推是否优于价格不变或简单漂移预测？','从当前可用时点预测下一bar价格的时间外误差；交易用途另算可成交收益。','最后价格随机游走基线、线性漂移和LINEARREG端点；TSF使用x=n。','仅在同窗内比较拟合、误差不优最后价格或交易摩擦后无价值则拒绝预测用途。')
case('OBV','成交方向累计量的变化是否较仅价格动量提供增量信息？','固定窗口OBV变化/量尺度归一特征的后续收益；不比较不同开始日累计水平。','同窗价格ROC、volume均值和signed-volume直接和，按流动性分层。','效果由起始量/价格尺度、零量停牌或拆股量错误驱动，控制后消失则拒绝。')
case('AD','收盘在当bar区间的位置乘量的累计变化是否包含增量量价信息？','预定义AD差分/归一资金流对后续收益的预测。','同窗OBV变化、CMF与仅成交量，H=L事件单列。','累计起点产生虚假跨股排序，或控制价格位置/成交量后无增量则拒绝。')
case('ADOSC','AD的快慢EMA差是否比AD变化更快反映资金流变化？','归一ADOSC对后续收益的增量预测、信号延迟与换手。','同窗AD差分、CMF和OBV变化；EMA种子/起点一致。','优势只来自初始化、选择快慢周期或高换手，时间外净效应不优基线则拒绝。')
case('VWAP','输入range累计的HLC3量加权均价能否正确描述成交重心？','描述性加权均价；若研究close相对VWAP偏离，另固定session边界及交易假设。','逐bar累计sum(TP*V)/sum(V)、真实成交级VWAP另列非等同；按session分段重置作为独立变体。','把日bar典型价加权值当真实逐笔VWAP，或用完整session VWAP交易早期bar，即拒绝。')
case('STOCH','价格处于过去高低区间的位置在不同趋势背景中是反转还是延续？','K/D极端与交叉的事件后收益，预先分开趋势/反转方向。','未平滑fastK、RSI和同窗区间位置，趋势背景在事件前定义。','结果依赖事后择方向/阈值、极端长期钝化或加入交易延迟后消失则拒绝。')
case('MFI','按典型价涨跌分派的量加权资金流是否比RSI提供额外信息？','固定极端/分位MFI对后续收益及按流动性分层的增量。','同窗RSI、无量版价格动量、仅成交量特征；趋势与反转分别登记。','量信息消融后不差、零流/异常量主导或时间外无增量则拒绝。')
case('ADX','过去方向运动强度能否区分适合趋势规则和震荡规则的状态？','条件趋势规则的后续表现/风险，不把高ADX直接预言上涨。','同规则不设ADX门槛、ER/CHOP状态；门槛在训练段固定。','强度分层并未改善事前指定趋势规则、或只是波动率暴露，则拒绝状态筛选价值。')
case('AROON','距离最近高低点的时间是否比价格涨幅提供趋势新鲜度信息？','Up/Down及其差的后续延续收益或趋势状态判别。','同窗ROC、极值距今bar数直接实现；并列极值取最近bar。','仅反映相同ROC排序、并列点处理产生假增量或时间外不稳定则拒绝。')
case('ICHIMOKU','当前已知的转换线/基准线/云带位置是否提供超出简单通道的趋势信息？','以计算可用时点为准的预注册交叉/云带状态对后续收益。','SMA/Donchian简单通道；全部DisplayShift只用于绘图映射，不倒填。','优势来自云线向前显示或迟行线倒填、增量不优简单通道则拒绝。')
case('ZIGZAG','在当前bar确认的反转状态是否含未来信息，能否形成可执行事件？','确认时点以后的事件收益/延迟；不评价事后重绘转折到转折的理想收益。','同阈值价格突破/简单反转事件，记录极点发生bar与确认bar两时钟。','用事后极点价格成交、历史转折回填，或确认延迟后效应消失则拒绝。')
case('CDLHAMMER','小实体长下影锤头在事前下降趋势后是否有反转增量？','仅+100事件后的总财富收益；趋势背景由事件前数据定义。','同下降趋势、同波幅/流动性的无锤头样本，及仅长下影条件的消融。','无下降背景却声称经典反转、事件稀疏区间过宽，或相对匹配对照无增量则拒绝。')
case('CDLENGULFING','多/空吞没及边缘相接的不同输出级别是否对应不同后续反转？','按实际整数码正负/强度分别看事件后收益，不把80和100混成同标签。','同先前趋势、同实体长度背景的非吞没样本；方向在观察收益前固定。','形态方向被当概率、忽略边界码，或按方向分层后无稳定样本外差异则拒绝。')

def main():
    old=json.loads((BASE/'talib_catalog_all.json').read_text()); rows=old['records']
    first_names=[r['name'] for r in json.loads((BASE/'batch_01_40.json').read_text())['records']]
    assert len(NAMES)==len(rows),(len(NAMES),len(rows))
    frozen={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in [BASE/'batch_01_40.json',BASE/'talib_catalog_all.json',BASE/'source_manifest.json',BASE/'batch_01_40_v2.json',BASE/'publication_40_v2.json',BASE/'talib_catalog_all_v2.json']}
    for r in rows:
        n=r['name'];r['name_zh']=NAMES[n]
        r['principle_zh']=r['tests']['numerical_specialized'].replace('核','按定义计算',1)
        # The publication separates explanatory principle from prescriptive testing below.
        if n in ['SMA','EMA','RMA','WMA']:
            r['principle_zh']={'SMA':'把最近n条输入等权平均，以牺牲响应速度换取平滑。','EMA':'用alpha=2/(n+1)递推平滑，初始状态由首段均值建立，近期权重较高。','RMA':'以首段均值作种子，再以alpha=1/n递推；比同周期EMA更慢。','WMA':'把由旧到新1至n的线性权重用于最近窗口，近期权重更大。'}[n]
        elif n=='RSI':r['principle_zh']='将正负价格差分别作Wilder平均，再把相对平均涨幅归一到0至100；衡量近期涨跌力量，不是上涨概率。'
        elif n=='ATR':r['principle_zh']='先以日内高低和相对前收盘的缺口构造真实波幅，再作Wilder平滑；度量价格振幅而非收益方向。'
        elif n=='BETA':r['principle_zh']='将两个输入价格序列分别转为简单收益，在滚动窗内估计响应收益对解释收益的OLS斜率。没有自动选择市场基准，也没有扣无风险收益。'
        elif n.startswith('CDL'):r['principle_zh']=f'以{NAMES[n]}对应的一根或多根OHLC实体、影线、跳空和相对位置条件识别离散形态；长短阈值由固定蜡烛设置定义。精确布尔条件和返回码已收录，码的正负可能表示形态/蜡烛颜色而非收益方向，不当成功概率。'
        if n in PRINCIPLES:r['principle_zh']=PRINCIPLES[n]
        if n in COMPACT_FORMULAS:
            r['formula_or_executable_rule']['formula_markdown']=COMPACT_FORMULAS[n]
            r['formula_or_executable_rule']['compact_formula_origin']='人工由固定提交定义C/helper及默认candle settings推导；未数值执行，待独立布尔/代数审阅'
        r['deduplication']={'family_id':'TALIB::PRICE_CHANGE_RATE' if n in ['ROC','ROCP','ROCR','ROCR100'] else r['id'],'variant':n,'independent_alpha_claim':False,'note':'ROC/ROCP/ROCR/ROCR100是同族尺度/仿射变体，保留函数但不计四个独立alpha；同输入非退化时排序等价。' if n in ['ROC','ROCP','ROCR','ROCR100'] else '函数身份唯一；不同公式可能仍共享信息，交由中控跨来源/相关性审阅，不凭不同名字计独立alpha。'}
        if n=='WILLR':r['output_units']='无量纲指数点[-100,0]；零区间分支按源码'
        if n in R:research=R[n]
        elif n in EXT:research=EXT[n]
        elif n in ['CDLDOJI','CDLDOJISTAR','CDLDRAGONFLYDOJI','CDLGRAVESTONEDOJI','CDLHIGHWAVE','CDLLONGLEGGEDDOJI','CDLLONGLINE','CDLSHORTLINE','CDLMARUBOZU','CDLCLOSINGMARUBOZU','CDLRICKSHAWMAN','CDLSPINNINGTOP']:
            research={'question_zh':f'{NAMES[n]}这一蜡烛描述事件是否对应不同的后续振幅/状态？不能从输出正号直接推上涨。','target_zh':f'{n}触发后的绝对收益、区间与波动；若经典语境提出方向假设须另固定前置趋势/确认条件。','baseline_or_event_zh':f'按本函数独有实体/影线谓词识别，比较相同前趋势/波幅/流动性的非{NAMES[n]}样本，输出码分别保留。','falsification_zh':'把+100当100%概率/买入方向、稀疏触发无足够样本、形态本身仅复述当期振幅或无时间外状态增量，则拒绝预测声称。'}
        elif n.startswith('CDL'):
            research={'question_zh':f'{NAMES[n]}在其事前定义趋势背景下是否有形态以外的增量信息？','target_zh':f'{n}实际各非零输出码分开观察事件后1/3/6期收益与样本量，不对稀疏事件硬分十分组。','baseline_or_event_zh':f'按{n}独有布尔规则触发，匹配此前趋势/实体/波幅/流动性对照；逐个移除本条谓词作消融，不让其他CDL事件混为同一处理。','falsification_zh':'触发依赖未来确认回填、不同码合并才有效、条件消融后同样有效、时间外样本不足或扣成本后无差异，则拒绝本形态信号。'}
        elif r['auxiliary_only']:
            research={'question_zh':f'{NAMES[n]}是否正确完成其定义的数学运算？本算子不独立宣称alpha。','target_zh':'定义域内数值、索引、边界及输入输出量纲一致性。','baseline_or_event_zh':f'{n}公式的独立标量/逐窗口实现及恒等式；组合表达式须在组合层另登记经济假设。','falsification_zh':'若输入域、输出索引、数值/量纲不合定义则拒绝计算；仅因排列组合增加数量不能认定新增独立因子。'}
        else:
            research={'question_zh':f'{NAMES[n]}的特定构造是否对其用途提供增量，而非已有简单指标的换名/缩放？','target_zh':r['role']+'；先按本条输出意义固定描述/风险/事件/收益目标，未选定具体目标前不启动收益检验。','baseline_or_event_zh':r['tests']['numerical_specialized']+' 以上先作为数值/机制对照；若作预测，须另锁定可用时点、方向、期限和简单基线，不由官方名称决定。','falsification_zh':r['failure_modes']+' 控制相应尺度/背景后无时间外增量则拒绝预测用途，描述量计算仍可通过。'}
        r['research_protocol_zh']=research
        r['tests']['research_specific']=research
        r['publication']={'name_zh':r['name_zh'],'principle_zh':r['principle_zh'],'formula':r['formula_or_executable_rule']['formula_markdown'],'implementation_url':r['formula_or_executable_rule']['source_url'],'research_protocol_zh':research,'do_not_publish_full_definition_c':True,'review_state':'中文发布候选；方法审阅待中控，未作行情实验'}
    payload={'schema_version':'technical-catalog-'+VERSION,'supersedes_without_overwriting':frozen,'source_commit':old['source_commit'],'record_count':len(rows),'records':rows}
    (BASE/('talib_catalog_all_'+VERSION+'.json')).write_text(json.dumps(payload,ensure_ascii=False,indent=2)+'\n')
    first=[r for n in first_names for r in rows if r['name']==n]
    (BASE/('batch_01_40_'+VERSION+'.json')).write_text(json.dumps({**payload,'record_count':len(first),'records':first},ensure_ascii=False,indent=2)+'\n')
    (BASE/('publication_40_'+VERSION+'.json')).write_text(json.dumps({'record_count':len(first),'records':[{'id':r['id'],**r['publication'],'inputs':r['inputs'],'outputs':r['outputs'],'output_values':r['output_values'],'parameters':r['parameters'],'output_units':r['output_units'],'lookback':r['lookback'],'initialization':r['initialization_and_warmup'],'cleaning':r['missing_and_cleaning'],'timing':r['information_timing'],'notes':r['official_notes_and_failure_caveats'],'numerical_specialized':r['tests']['numerical_specialized'],'numerical_tolerance':r['tests']['numerical_tolerance'],'acceptance_layers':r['tests']['acceptance_layers'],'deduplication':r['deduplication'],'source':r['source']} for r in first]},ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'records':len(rows),'chinese_names':len(NAMES),'first_batch':len(first),'first40_distinct_research':len({json.dumps(r['research_protocol_zh'],sort_keys=True) for r in first}),'prior_files_preserved':all(hashlib.sha256((BASE/n).read_bytes()).hexdigest()==v for n,v in frozen.items())},ensure_ascii=False))

if __name__=='__main__':main()
