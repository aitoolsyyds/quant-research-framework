"""Verify finite statistics, fitted trend, price channels and simple ranges."""
from copy import deepcopy
from fractions import Fraction
import json
from math import atan, degrees, fsum, sqrt
from statistics import median

from check_priority_indicators import HERE, POINTS, PRICE, PERCENT, check_group, mean

OLS = '按近 14 根收盘以最早日线的位置为 0，拟合普通最小二乘直线 y＝截距＋斜率×位置。'
RULES = {
    'AVGDEV': ('度量收盘相对移动均值的典型偏离。', '近 14 根收盘计算算术均值，再求各收盘减均值的绝对差的平均。', 14, PRICE, (0,)),
    'VAR': ('衡量价格在滚动窗口的总体方差。', '近 5 根收盘相对均值的平方偏差之和除以 5。源码保留名为 optInNbDev 的兼容参数，它不改变 VAR 数值。', 5, '拆股调整后价格的平方', (0,)),
    'STDDEV': ('衡量近期价格围绕均值的分散程度。', '近 5 根收盘的总体方差开平方，再乘冻结参数 optInNbDev＝1。', 5, PRICE, (0,)),
    'MEDIAN': ('用中位数估计近期价格中心，减少极端点影响。', '近 30 根收盘从小到大排序，取第 15、16 个值的均值。', 30, PRICE, (83,)),
    'MIDPOINT': ('取近期收盘范围的中点。', '近 14 根收盘的最大值与最小值取平均。', 14, PRICE, (83,)),
    'MIDPRICE': ('取近期日内高低区间的中点。', '近 14 根日线的最高价中的最大值与最低价中的最小值取平均。', 14, PRICE, (83,)),
    'PERCENTILE': ('在滚动窗口读取指定经验分位价格。', '近 100 根收盘排序，使用最近秩法。冻结 50 百分位取第 50 个值，偶数长度时也只取该秩。', 100, PRICE, (83,)),
    'PERCENTRANK': ('度量收盘相对过去窗口的经验百分等级。', '数出此前 100 根收盘中严格小于当期收盘的个数，除以 100 后乘 100。并列不计入分子，当期在分母之外。', 101, PERCENT, (0,)),
    'LINEARREG': ('给出近期线性趋势在当期的位置。', OLS+'输出直线在位置 13 的拟合价格。', 14, PRICE, (83,)),
    'LINEARREG_SLOPE': ('衡量近期线性趋势每根日线的变化。', OLS+'输出斜率。', 14, PRICE+'／根', (0,)),
    'LINEARREG_ANGLE': ('将线性趋势斜率换算成度数。', OLS+'输出 arctan(斜率)×180/π，角度会随输入价格尺度改变。', 14, '度', (0,)),
    'LINEARREG_INTERCEPT': ('读取拟合价格趋势在窗口起点的水平。', OLS+'输出位置 0 的拟合价格。', 14, PRICE, (83,)),
    'TSF': ('将近期线性价格趋势外推一步。', OLS+'输出位置 14 的预测值，在本窗口末端已可计算。', 14, PRICE, (83,)),
    'FOSC': ('衡量实际收盘偏离从此前价格得到的单步预测。', '仅用当前之前的 5 个收盘拟合普通最小二乘直线，以该直线外推当期价格。输出 100×(当期收盘−预测)/当期收盘。', 6, PERCENT, (0,)),
    'TRIMA': ('使用三角形权重侧重移动窗口的中段。', '近 30 根收盘的权重依次为 1、2、…、15、15、…、2、1，除以权重和 240。', 30, PRICE, (83,)),
    'DONCHIAN': ('用近期交易区间的上下边界跟踪价格突破。', '近 20 根的最高价最大值为上轨，最低价最小值为下轨，两者均值为中轨。输出按上、中、下顺序。', 20, PRICE, (83,83,83)),
    'ADR': ('以平均每日高低差衡量日线振幅。', '对近 14 根的当日最高价减最低价取等权均值。', 14, PRICE, (0,)),
    'QSTICK': ('衡量近期实体收盘相对开盘的平均方向。', '取近 10 根日线的 (收盘价−开盘价) 的均值。', 10, PRICE, (0,)),
    'IBS': ('表示收盘在当日日内价格区间中的位置。', '输出 (收盘−最低)/(最高−最低)。高低相同返回中性值 0.5。', 1, '无量纲小数', (.5,)),
    'MAENV': ('在均线周围设置固定比例的上下边界。', '以近 20 根收盘的 SMA 为中轨，上轨＝1.10×中轨，下轨＝0.90×中轨。上下 10% 是冻结默认比例。', 20, PRICE, (91.3,83,74.7)),
}


def fit(values):
    """Use centered exact rational regression to make index and tie rules explicit."""
    values = list(map(Fraction.from_float,values))
    n = len(values)
    center = Fraction(n-1,2)
    xs = [i-center for i in range(n)]
    slope = sum(x*y for x,y in zip(xs,values))/sum(x*x for x in xs)
    return sum(values)/n-center*slope,slope


def oracle(name,bars):
    close,high,low,opened = ([r['fields'][f]['value'] for r in bars] for f in ('close','high','low','open'))
    if name in {'VAR','STDDEV','AVGDEV'}:
        window = close[-(14 if name=='AVGDEV' else 5):]
        center = mean(window)
        if name=='AVGDEV':
            return (mean([abs(x-center) for x in window]),)
        var = mean([(x-center)**2 for x in window])
        return (var if name=='VAR' else sqrt(var),)
    if name=='MEDIAN':
        return (median(close[-30:]),)
    if name=='MIDPOINT':
        return ((max(close[-14:])+min(close[-14:]))/2,)
    if name=='MIDPRICE':
        return ((max(high[-14:])+min(low[-14:]))/2,)
    if name=='PERCENTILE':
        return (sorted(close[-100:])[49],)
    if name=='PERCENTRANK':
        return (float(sum(x<close[-1] for x in close[-101:-1])),)
    if name=='FOSC':
        b,m = fit(close[-6:-1])
        return (float(100*(Fraction.from_float(close[-1])-b-5*m)/Fraction.from_float(close[-1])),)
    if name.startswith('LINEARREG') or name=='TSF':
        b,m = fit(close[-14:])
        values = {'LINEARREG':float(b+13*m),'LINEARREG_INTERCEPT':float(b),'LINEARREG_SLOPE':float(m),
                  'LINEARREG_ANGLE':degrees(atan(float(m))),'TSF':float(b+14*m)}
        return (values[name],)
    if name=='TRIMA':
        weights = list(range(1,16))+list(range(15,0,-1))
        return (fsum(w*x for w,x in zip(weights,close[-30:]))/240,)
    if name=='DONCHIAN':
        upper,lower = max(high[-20:]),min(low[-20:])
        return upper,(upper+lower)/2,lower
    if name=='ADR':
        return (mean([h-l for h,l in zip(high[-14:],low[-14:])]),)
    if name=='QSTICK':
        return (mean([c-o for c,o in zip(close[-10:],opened[-10:])]),)
    if name=='IBS':
        lo,hi=low[-1],high[-1]
        return ((close[-1]-lo)/(hi-lo) if hi!=lo else .5,)
    if name=='MAENV':
        mid = mean(close[-20:])
        return 1.1*mid,mid,.9*mid
    raise ValueError(name)


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    if name not in {'MEDIAN','PERCENTILE','PERCENTRANK','LINEARREG','LINEARREG_SLOPE','LINEARREG_INTERCEPT','LINEARREG_ANGLE','TSF','FOSC'}:
        return {}
    case = deepcopy(base)
    for i in range(t+1):
        price = 100.+i/4
        if name=='PERCENTRANK' and i==t:
            price -= .5
        for field,delta in [('open',.125),('high',1.),('low',-1.),('close',0.)]:
            fixtures.cell(case,symbol,i,field)['value'] = price+delta
    bars = [r for r in case['rows'] if r['security_id']==symbol]
    expected = oracle(name,bars)
    if name=='PERCENTRANK':
        assert expected==(98.,)
    return {'linear_prices_with_rank_tie_if_relevant':dict(expected=expected,actual=numbers(rows(case,t),expected))}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    precision = {'LINEARREG','LINEARREG_SLOPE','LINEARREG_ANGLE','LINEARREG_INTERCEPT','TSF','FOSC'}
    definitions = check_group('S01',bindings,RULES,oracle,boundaries,precision)
    assert len(definitions)==len(RULES)
    (HERE/'有限统计与价格区间20_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
