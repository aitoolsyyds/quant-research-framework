"""Extract auditable per-function records, without importing or executing TA-Lib."""
from pathlib import Path
from collections import Counter
import hashlib
import json
import re
from units_and_cases import UNITS, EXTRA

BASE = Path(__file__).resolve().parent
SHA = '092329eef3c36a7d7894cede70d8c685e0673516'

def section(text, name):
    m = re.search(r'^## '+re.escape(name)+r'\s*\n(.*?)(?=^## |\Z)',text,re.M|re.S)
    return m.group(1).strip() if m else ''

def block(text, pattern):
    m = re.search(pattern,text,re.M)
    if not m: return None
    start=m.start(); left=text.find('{',m.end()); depth=0
    if left<0:return None
    # Preserve positions while masking comments, strings, and characters.
    masked=re.sub(r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'',lambda x:' '*len(x.group()),text,flags=re.S)
    for i in range(left,len(text)):
        if masked[i]=='{':depth+=1
        elif masked[i]=='}':
            depth-=1
            if depth==0:return {'start_line':text[:start].count('\n')+1,'end_line':text[:i].count('\n')+1,'code':text[start:i+1]}
    raise ValueError('Unbalanced source '+pattern)

def params(text):
    rows=[]
    for line in section(text,'Parameters').splitlines():
        if re.match(r'\|\s*`optIn',line):
            cols=[x.strip() for x in re.split(r'(?<!\\)\|',line)[1:-1]]
            if len(cols)!=5:raise ValueError(line)
            rows.append(dict(zip(['name','type','default','accepted_values','description'],cols)))
    return rows

SPECIFIC = {
 'RSI':'核初始n个差分均值和Wilder递推；单调升/降分别100/0，完全平价本提交为50；与0.8.1及更早的平价0不可混验。',
 'EMA':'核SMA种子与alpha=2/(n+1)，改变起始历史长度检查收敛；period=1恒等。',
 'SMA':'手算窗口和/n；常数、线性序列及最短n条，下一条移出最旧值。',
 'WMA':'核由旧到新1..n权重及n(n+1)/2分母，不能误作等权。',
 'RMA':'核SMA种子及Wilder alpha=1/n；固定算术顺序，与ATR(TRANGE)恒等关系按源码前提核。',
 'DEMA':'核2EMA(x)-EMA(EMA(x))的两级种子、首输出与依赖EMA不稳定期。',
 'TEMA':'核3EMA1-3EMA2+EMA3；不能把三次EMA直接当TEMA。',
 'T3':'核六级EMA与vFactor组合系数，测试vFactor边界及累计预热。',
 'TRIMA':'奇偶窗口核三角权重不同，周期1恒等。',
 'HMA':'核半周期与sqrt周期整数取法，避免取整实现不同。',
 'ALMA':'核offset/sigma的高斯权重及中心取整，跨语言超越函数容差。',
 'MACD':'fast/slow互换、EMA共享起点、signal预热；逐条核hist=macd-signal。',
 'MACDEXT':'对各MA类型分别核组合Lookback；不要把MA类型枚举当窗口。',
 'MACDFIX':'核固定12/26系数与源码实现，不能仅改名套MACD默认结果。',
 'APO':'核fastMA-slowMA的价格单位，周期反序和MA类型。',
 'PPO':'核100*(fastMA-slowMA)/slowMA，slowMA=0分支与价格缩放不变性。',
 'ATR':'逐条手算max(H-L,abs(H-Cprev),abs(L-Cprev))，前n个TR均值种子、Wilder递推和缺前收盘；ATR不等于标准差。',
 'NATR':'核ATR/当前close*100及close=0分支；同幅度价格缩放应不改变NATR。',
 'TRANGE':'测试跳空主导与日内振幅主导、三者相等、第一条缺前收盘。',
 'BETA':'inReal0为解释变量价格、inReal1为被解释变量价格；先各算简单收益，求Cov(x,y)/Var(x)，n个收益需n+1价格；不减无风险、不自动等于CAPM超额收益beta。核反向调用、零基价和常数解释变量分支。',
 'CORREL':'核输入水平序列Pearson相关而非自动先算收益；常数窗口和巨大平移/微小变化的抵消误差。',
 'VAR':'核方差分母n和参数实际作用，不能换成样本方差n-1；用大均值小方差序列核稳定性。',
 'STDDEV':'核sqrt(VAR)*nbDev及零方差；价格输入输出是价格波动，不是自动年化收益波动。',
 'SHARPE':'输入为价格，内部算简单收益；核每bar risk-free、样本标准差n-1和sqrt(annualization)；不得输入收益后二次转收益。零方差按均值符号为+/-Inf，均值也0为NaN；零前价后一期收益按0处理。',
 'SORTINO':'输入为价格，内部算简单收益；MAR为每bar值，下行min(r-MAR,0)平方和除全窗n，不能除负收益计数或n-1。无下行为+Inf、全等MAR为NaN；sqrt年化。',
 'LINEARREG':'窗口x=0..n-1回归末端拟合值；不得当下一条预测。',
 'LINEARREG_SLOPE':'手算相对于bar序号的OLS斜率；价格单位/bar，与收益率不同。',
 'LINEARREG_INTERCEPT':'核x=0对应窗口最早bar截距，不是当前bar截距。',
 'LINEARREG_ANGLE':'核atan(slope)*180/pi；价格缩放会改变角度，不当跨股无单位强度。',
 'TSF':'核回归x=n的一步外推，与LINEARREG的x=n-1区别；预测值本身不是预测已有效。',
 'BBANDS':'核中轨MA类型、上下nbDev及标准差定义；触带不预设必然反转。',
 'DONCHIAN':'核当前bar是否包含、窗口极值并列，突破交易时避免当前high既定阈值又当成交价。',
 'AROON':'核含n+1条价格的高低点距离、并列极值取最近bar，区分0..100和差值。',
 'AROONOSC':'与AROON上下线之差独立核对，包含期与并列值规则一致。',
 'ADX':'核+/-DM互斥、TR平滑、DI、DX再平滑；ADX仅强度，不能把高ADX直接作上涨预测。',
 'ADXR':'核ADX与滞后ADX平均，精确滞后n-1或源码指定值，不能猜n。',
 'STOCH':'核原始%K和两级MA，Hmax=Lmin分支，各MA类型预热；0/100不是概率。',
 'STOCHF':'核fastK、fastD及首输出，不能与slow STOCH混用。',
 'STOCHRSI':'RSI后再随机归一和fastD，平价RSI及max=min退化；不是原价格随机指标。',
 'MOM':'核x[t]-x[t-n]，输出价格差，不能当百分比收益。',
 'ROC':'核100*(x[t]/x[t-n]-1)，零基值分支。',
 'ROCP':'核x[t]/x[t-n]-1，较ROC相差100倍。',
 'ROCR':'核x[t]/x[t-n]，平价为1而非0。',
 'ROCR100':'核100*x[t]/x[t-n]，平价为100。',
 'MFI':'核typical price方向判定、money flow=TP*volume、相等价与零负流分支。',
 'OBV':'核种子首bar volume、close相等不增减；改变起点导致累积水平不同，不要求有限预热后水平收敛。',
 'AD':'核((C-L)-(H-C))/(H-L)*V累积，H=L分支和起点依赖。',
 'ADOSC':'核AD累计后快慢EMA之差、种子和起点效应，不直接拿原始累计AD截面排序。',
 'VWAP':'核本函数窗口/累计语义及典型价口径；是否按session重置以原公式为准，不默认它就是交易所成交VWAP。',
 'VWMA':'核sum(price*volume)/sum(volume)、全零量窗口与价格量调整一致性。',
 'PVT':'核按简单收益乘量累计及首值，价格拆股与量单位不能混搭。',
 'SAR':'核初始方向、极点/加速因子、前两bar夹限及反转次序，改变开始位置允许路径差异。',
 'SAREXT':'多头空头加速、反转偏移和初始值逐参数核，不能强制与SAR默认完全相同。',
 'ZIGZAG':'本版本输出因果状态，图线另有事后重构；核先反转后延伸、并列取最近极点、极点自有bar计最短长度；不得把确认后的历史转折倒填为当时可交易信号。',
 'ICHIMOKU':'核转换/基准/云线公式和DisplayShift；未来绘图区不表示未来输入，迟行线不能倒填到过去交易时点。',
 'FRACTAL':'核中心极值需要的右侧确认bar；信号可用时间取确认时刻而非极值bar，按源码实际输出时序。',
 'HT_DCPHASE':'全周期平价时相位可受取消误差影响数百度，不套统一1e-9硬门槛；核角度环绕和退化状态。',
 'HT_SINE':'核sine和lead-sine相位关系；平价周期相位退化允许大差异并单列，不能只调容差掩盖。',
 'HT_DCPERIOD':'核周期截断/平滑、整数边界及起始依赖，周期单位bar。',
 'HT_PHASOR':'核inphase/quadrature与延迟，不能拿Hilbert相位当未来信息。',
 'HT_TRENDMODE':'输出是趋势/周期状态码，逐bar精确比较，不能按连续分数强制十分组。',
 'KAMA':'核效率比、快慢常数平方与种子，平价/单调序列及适应速度。',
 'MAMA':'核Hilbert自适应alpha边界fastLimit/slowLimit与MAMA/FAMA递推，两输出预热。',
 'ROGERSSATCHELL':'核OHLC对数项、输入严格正、日方差/波动开方和年化按参数；不是ATR替代公式。',
 'KURTOSIS':'核超额峰度减3及样本修正口径，短窗口/常数退化。',
 'SKEW':'核三阶中心矩归一及样本修正口径，常数窗口退化。',
 'PERCENTILE':'核nearest-rank端点、离散秩取整与ties，不混插值百分位。',
 'PERCENTRANK':'核等值计数和分母、当前值是否含在比较窗，不能假定与横截面百分位同义。',
 'MEDIAN':'奇偶窗口核中位数，偶数两中点平均及缺失值边界。',
 'MAXINDEX':'核返回输入绝对bar序号及极值并列规则，不能当距今bar数。',
 'MININDEX':'核返回输入绝对bar序号及极值并列规则，不能当距今bar数。',
 'MINMAXINDEX':'两索引分别核绝对输入bar序号和并列极值方向。',
}

GROUP_TESTS={
 'Pattern Recognition':('离散形态事件','按原始整数码/方向分别统计触发率、事件后1/3/6期收益及未触发对照；事前定义趋势背景/确认条件。按证券与时间聚类或block bootstrap，重叠事件去重/分层，多形态多参数控制试验次数；稀疏类别不硬切十分组。','阈值附近频繁翻转、低流动性跳空、缺趋势背景及样本稀疏；官方形态方向不是已验证收益。'),
 'Volatility Indicators':('波动或区间描述','ATR/NATR/TRANGE/ADR等先验证未来振幅/绝对波动的排序校准和MAE，只有映射为条件方差且单位一致后才用QLIKE；PERCENTB/RVI等位置/方向振荡器另注册趋势或反转假设，不强制当风险方差。','跳跃、波动突变、OHLC异常、平价及错误年化会使关系失效；不能强设高值上涨。'),
 'Statistic Functions':('描述统计/估计','用独立矩/OLS/排序实现验证估计量及偏差；相关、beta、波动用对应估计误差、稳定性与风险预测用途验收。只有另行预注册收益方向才做IC/分组，不因函数名自动声称alpha。','估计窗口短、重尾、常数解释变量、非平稳与数值抵消；估计正确不等于预测有效。'),
 'Cycle Indicators':('周期/滤波状态','对已知周期和趋势的确定性序列检验频率/相位/幅度、滤波延迟和状态切换；若后续研究收益须先固定周期择时规则、相位方向和交易延迟，再时间外检验。','短样本、混合周期、噪声、平价相位退化与端点效应；不凭拟合周期认定可预测。'),
 'Math Operators':('辅助算子','按逐元素/窗口数学恒等式核数值、索引与输入域；本算子本身无独立收益方向，不单独计alpha；组合表达式继承各子项Lookback和单位。','零除、溢出、近消减、非法输入域及索引偏移。'),
 'Math Transform':('辅助变换','按数学定义、反函数/域边界核数值与NaN/Inf；本变换不自动构成alpha，不强行做IC。','输入域越界、超越函数平台舍入、溢出与无意义价格量纲。'),
 'Price Transform':('价格描述/变换','手算OHLC组合或递推蜡烛值，核单位、滞后与起始种子；Heikin-Ashi等合成价格不得当真实成交价，若作信号须另预注册假设。','复权单位不一致、递推种子、把平滑/合成价格当成交价格。'),
 'Overlap Studies':('趋势/通道/止损状态','先数值验证平滑/通道/路径状态；收益研究事前分别定义趋势跟随与均值回归假设、价格相对位置/交叉等特征，时间外比较，不事后择方向。止损须另做路径和实际可成交性核对。','震荡中交叉频繁、趋势反转滞后、路径种子与通道端点泄漏；绝对价格不可直接跨股排序。'),
 'Momentum Indicators':('动量/振荡/趋势状态','按本函数输出意义事前区分延续与反转假设；连续分数做Rank IC/分组/衰减和暴露控制，离散状态作事件检验。ADX等强度无固有上涨方向，FRACTAL等需确认时钟；保留全部参数尝试。','震荡假突破、持续趋势导致超买长期维持、波动尺度/价格尺度混淆和短窗噪声。'),
 'Volume Indicators':('量价/资金流描述','先核符号、价量单位和累积种子；再预注册量价确认/背离特征，按流动性分层检验增量IC或事件后收益、换手和成本；累计水平不直接当跨证券可比特征。','拆股/分拆价量口径不一致、零量、停牌、成交量定义或累计起点改变。')}

def make_record(f):
    name=f['name']; low=name.lower(); docpath=BASE/'sources/docs'/f'{low}.md'
    cpath=BASE/'sources/pinned/ta_codegen/input'/low/f'{low}.c'
    ypath=cpath.with_suffix('.yaml'); doc=docpath.read_text(); code=cpath.read_text(); yaml=ypath.read_text()
    look=block(code,r'^(?:int|TA_Integer)\s+'+re.escape(low)+r'_lookback\s*\(')
    # Some no-lookback primitives define a direct constant in their generated metadata.
    look_refs=[{'line':i,'text':s.strip()} for i,s in enumerate(code.splitlines(),1) if 'lookback' in s.lower()]
    parameters=params(doc)
    flags=re.search(r'^flags:\s*(.*)$',yaml,re.M)
    stability=re.search(r'\*\*Numerical Stability:\*\*\s*\[([^]]+)',doc)
    role,test,failure=GROUP_TESTS[f['category']]
    pnames=re.findall(r'^  - name: (optIn\w+)',yaml,re.M)
    assert set(pnames)=={p['name'].strip('`') for p in parameters},(name,pnames,parameters)
    pattern=name.startswith('CDL')
    formula=section(doc,'Formula')
    notes=section(doc,'Notes')
    source_rule=code[re.search(r'^(?:int|TA_RetCode|double|void)\s+\w+\s*\(',code,re.M).start():] if re.search(r'^(?:int|TA_RetCode|double|void)\s+\w+\s*\(',code,re.M) else code
    seedlines=[{'line':i,'text':s.strip()} for i,s in enumerate(code.splitlines(),1) if re.search(r'seed|initial|first |prev\w*\s*=|PeriodTotal\s*=|TrailingIdx\s*=',s,re.I)]
    conditions=[{'line':i,'predicate':s.strip()} for i,s in enumerate(code.splitlines(),1) if re.search(r'\bif\s*\(',s)]
    known_units={'BETA':'无量纲；两输入简单收益的回归斜率','CORREL':'无量纲，[-1,1]','RSI':'指数点[0,100]，不是概率','ATR':'价格单位','NATR':'百分数（ATR/close*100）','TRANGE':'价格单位','MOM':'价格差','ROC':'百分数','ROCP':'小数收益比','ROCR':'价格比，平价=1','ROCR100':'价格比*100，平价=100','LINEARREG_SLOPE':'输入单位/bar','LINEARREG_ANGLE':'度；随输入价格尺度变化','HT_DCPERIOD':'bar数','HT_DCPHASE':'度','VAR':'输入单位平方','STDDEV':'输入单位乘nbDev','MAXINDEX':'绝对bar索引','MININDEX':'绝对bar索引','MINMAXINDEX':'绝对bar索引','HT_TRENDMODE':'离散状态码'}
    unit=UNITS.get(name,known_units.get(name))
    if pattern:unit='离散整数事件码；见output_values，幅值不是概率/收益率'
    if not unit and f['category']=='Overlap Studies':unit='价格/输入单位；各线同一输入尺度'
    if name=='SUPERTREND':unit='outSupertrend:价格单位；outTrend:+1/-1离散状态码'
    if name=='ZIGZAG':unit='outZigZag:价格单位；outTrend:+1/-1状态；outPivotIdx:输入绝对bar整数索引'
    if name=='SAREXT':unit='价格单位，正负号另编码long/short状态，不是普通带符号真实价格'
    if not unit:unit='按本条formula_or_rule与outputs逐输出推导；官方未单列SI单位，待独立逐输出单位审阅'
    rule={'formula_markdown':formula or None,'definition_c':source_rule,'definition_language':'TA-Lib code-generator C definition (requires pinned repository helpers, not a standalone C translation unit)','source_file':str(cpath),'source_url':f'https://github.com/TA-Lib/ta-lib/blob/{SHA}/ta_codegen/input/{low}/{low}.c','source_sha256':hashlib.sha256(cpath.read_bytes()).hexdigest()}
    finite='项目保守清洗规则：先按证券、频率和时间排序、去重；OHLC同一调整基准，volume按研究用途一致调整。拒绝NaN/Inf及非法OHLC；不将停牌补成平价bar。缺失后分段重启并重算预热。一般batch内部非有限输入行为无定义，个别函数显式例外按本条官方Notes和源码保留，不能默认所有函数跳过或只传播n期。'
    if name=='VWAP':finite+='官方本函数例外：非有限price/volume bar被跳过并延续前值；首个有效成交前/全零量为0，之后零量延续前值。项目清洗仍应把这类异常单列，不把延续值当真实新成交。'
    if f['category']=='Math Transform':finite+='逐函数核反三角[-1,1]、log正数、sqrt非负等输入域；见公式与代码分支。'
    if f['category']=='Volume Indicators' or name in ['MFI','VWMA']:finite+='区分真实零成交量与缺失量，零分母行为按本条源码验证。'
    special=SPECIFIC.get(name,EXTRA.get(name,'逐条执行本条公式/定义源码，按branch_boundary_cases每个实际分支构造等于阈值及上下相邻值，按initialization_source_lines核首值和窗口移入移出。'))
    if pattern:special='以本条definition_c的完整布尔条件及蜡烛阈值设置为规则，分别令每项条件单独失败、恰等于阈值及上下相邻值，验证完整整数码；不能只判断正负或只识别图形。'+special
    tolerance={'integer_or_index':'整数、事件码、bar索引及outBegIdx/outNBElement精确相等，不设浮点容差',
      'floating':'同提交、同平台/算术设置/参数/输入起点按官方等价调用契约比较；跨机器或超越函数目标abs(diff)<1e-9（|value|<1），否则相对误差<1e-9；这是官方目标非所有退化输入保证，不是本次实测结果。',
      'exceptions':'HT_DCPHASE/HT_SINE平价相位退化、不同起点的unstable/path-dependent状态不能硬套统一容差；检查notes和stability，另列退化/分支差异，不能为了通过随意放宽。',
      'source':'https://ta-lib.org/spec/versions/index.md#rd2'}
    timing='仅使用当bar及以前已知输入；完整OHLCV需收盘后才已知，最早后续交易时段使用。原始计算索引、绘图DisplayShift与确认可用时间分开，不把绘图位移当信息提前。'
    if name in ['FRACTAL','ICHIMOKU','ZIGZAG','DPO','ALLIGATOR','GATOR']:timing+='本函数尤其要按Summary/Notes/Formula核确认/显示位移与状态，禁止按图线历史位置倒填信号。'
    baseline_min=None
    if look:
        simple=re.sub(r'/\*.*?\*/|//[^\n]*','',look['code'],flags=re.S)
        expr=re.search(r'\{\s*return\s+([^;]+);\s*\}',simple,re.S)
        if expr:
            e=expr.group(1)
            for par in parameters:
                if re.fullmatch(r'\d+',par['default']):e=re.sub(r'\b'+par['name'].strip('`')+r'\b',par['default'],e)
            if re.fullmatch(r'[\d\s()+*\-/]+',e):
                try:baseline_min=int(eval(e,{'__builtins__':{}},{}))+1
                except (ValueError,ZeroDivisionError):pass
    return {'id':'TALIB::'+name,'name':name,'title':f['title'],'aliases':section(doc,'Aliases').splitlines(),'category':f['category'],'role':role,
      'count_as_standalone_alpha':False,'auxiliary_only':f['category'] in ['Math Operators','Math Transform'],
      'purpose_and_principle_official':section(doc,'Summary'),'formula_or_executable_rule':rule,
      'inputs':section(doc,'Inputs'),'outputs':section(doc,'Outputs'),'output_values':section(doc,'Output Values') or None,
      'parameters':parameters,'parameter_schema_yaml':yaml,'output_units':unit,
      'lookback':{'exact_definition':look,'source_references':look_refs,'minimum_input_rule':f'1 + TA_{name}_Lookback(explicit parameters)；固定unstable/auto-stabilization/candle settings。Lookback是首输出前消耗bar数，不等于首输出所需总bar数。','default_minimum_bars_static_simple_expression_only':baseline_min,'numeric_default_status':'静态直接表达式已代入默认值' if baseline_min is not None else '未调用库；精确定义已收录，复杂依赖/设置型的默认数值待核，不猜测','official_rule':'https://ta-lib.org/spec/lookback/index.md'},
      'initialization_and_warmup':{'stability':stability.group(1) if stability else '待核','metadata_flags':flags.group(1) if flags else None,'source_lines':seedlines,'rule':'种子和递推以definition_c为准；初始不稳定期按固定设置丢弃，path-dependent累计/反转状态不能承诺有限预热后不同起点相同；callees也可继承不稳定性。','candlestick_settings':'形态平均窗口/因子/范围类型依赖固定candle settings，见sources/pinned/src/ta_common/ta_global.c和helpers/candlestick.c' if pattern else None},
      'missing_and_cleaning':finite,'information_timing':timing,'official_notes_and_failure_caveats':notes,'failure_modes':failure,
      'tests':{'numerical_specialized':special,'branch_boundary_cases':conditions,'research_specific':test,'numerical_tolerance':tolerance,'acceptance_layers':{'data':'历史资格/退市/证券ID、时点、调整单位和输入域通过；短历史/缺失分段和排除分母留档。','calculation':'版本/设置/输入固定；按精确定义独立复算首值/边界/滚动值，整数范围和码精确，浮点按有依据容差。此目录只规定方法，未执行数值测试。','research':'与本条角色对应的事前假设、基线、时间外验证、样本量/不确定性/试验次数齐全；未显著或无增量可拒绝信号而计算仍合格。','trading':'只有明确目标/订单时序、真实成交价格、成本/容量/借券和账本联验后才判可交易；指标目录不代表策略或交易已通过。'}},
      'source':{'official_doc_url':f['url'],'official_doc_snapshot':str(docpath),'official_doc_sha256':hashlib.sha256(docpath.read_bytes()).hexdigest(),'implementation_commit':SHA,'website_tracks_main':True,'doc_code_match':'网页为2026-12-01字节哈希快照；源固定提交，参数名集合已与YAML核对，网页公式与代码完整语义一致尚须独立审阅，不能当release版本','license':'TA-Lib BSD许可证，详见sources/pinned/LICENSE原文；保留原源码版权及条款；网页文本另保留出处，发布复述而非整页转载'},
      'status':'DOCUMENTED_SOURCE_RULES_NOT_NUMERICALLY_EXECUTED','pending_independent_review':['逐输出单位的独立语义复核，尤其多输出和复合振荡器','复杂Lookback默认数值/辅助依赖和特定设置','源码与网页公式语义及中文发布释义的独立审阅']}

def main():
    inventory=json.loads((BASE/'function_inventory.json').read_text())
    records=[make_record(f) for f in inventory]
    # Materialize a mixed first batch, then the full catalog. No remote calls here.
    first=['RSI','EMA','SMA','WMA','RMA','DEMA','TEMA','T3','MACD','MACDEXT','APO','PPO','MOM','ROC','ROCP','ROCR','ROCR100','ATR','NATR','TRANGE','BETA','CORREL','VAR','STDDEV','LINEARREG','LINEARREG_SLOPE','LINEARREG_ANGLE','TSF','OBV','AD','ADOSC','VWAP','STOCH','MFI','ADX','AROON','ICHIMOKU','ZIGZAG','CDLHAMMER','CDLENGULFING']
    byname={r['name']:r for r in records}
    for filename,rows in [('batch_01_40.json',[byname[n] for n in first]),('talib_catalog_all.json',records),('auxiliary_operators.json',[r for r in records if r['auxiliary_only']])]:
        (BASE/filename).write_text(json.dumps({'schema_version':'technical-catalog-v1','source_commit':SHA,'record_count':len(rows),'records':rows},ensure_ascii=False,indent=2)+'\n')
    counts=Counter(r['category'] for r in records)
    report={'records':len(records),'unique_ids':len(set(r['id'] for r in records)),'category_counts':dict(counts),'auxiliary':sum(r['auxiliary_only'] for r in records),'formula_present':sum(bool(r['formula_or_executable_rule']['formula_markdown']) for r in records),'all_have_full_definition_code':all(r['formula_or_executable_rule']['definition_c'] for r in records),'lookback_blocks':sum(bool(r['lookback']['exact_definition']) for r in records),'simple_default_minimum_bars':sum(r['lookback']['default_minimum_bars_static_simple_expression_only'] is not None for r in records),'parameter_schema_name_checks':'PASS all functions','research_experiments_run':False,'numeric_tests_run':False,'installed_dependencies':False,'status':'SOURCE_CATALOG_COMPLETE_PENDING_SEMANTIC_REVIEW'}
    (BASE/'catalog_validation.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(report,ensure_ascii=False))

if __name__=='__main__':main()
