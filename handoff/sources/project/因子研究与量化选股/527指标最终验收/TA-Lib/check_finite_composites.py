"""Verify finite combinations, volatility, return ratios and confirmed pivots."""
from copy import deepcopy
import json
from math import fsum, log, sqrt
from statistics import stdev

from check_finite_statistics import fit
from check_priority_indicators import HERE, POINTS, PRICE, PERCENT, check_group, mean

KST = 'ROC 百分数用 10、15、20、30 段，依次做 SMA(10)、SMA(10)、SMA(10)、SMA(15)。乘以 1、2、3、4 后求和，信号线是其 SMA(9)。'
RULES = {
    'FRACTAL': ('标记经右侧日线确认的局部高点或低点。', '用五根日线。中间一根的最高价严格高于左右四根时高点列为 100，最低价严格更低时低点列为 100。无相应模式为 0。数值只在第二根右侧日线可用后输出，图表可以向左显示两根。', 5, '两列整数标记，各为 0 或 100', (0,0)),
    'KST': ('把四种期限的价格变化率压成两条动量线。', KST, 53, PERCENT, (0,0)),
    'KSTEXT': ('可更换均线算法的四尺度动量指标。', '默认 ROC 平滑类型和信号平滑类型均为 0，也就是 SMA。'+KST, 53, PERCENT, (0,0)),
    'KURTOSIS': ('估计近期收盘价格分布的偏差校正超额峰度。', '近 30 根收盘，设 n 为 30，样本方差 s²＝∑(x−均值)²/(n−1)。计算 n(n＋1)×∑(x−均值)⁴/[(n−1)(n−2)(n−3)s⁴]−3(n−1)²/[(n−2)(n−3)]。零方差时未定义。', 30, '无量纲', (None,)),
    'ROGERSSATCHELL': ('由单日开高低收估计价格过程波动。', '原论文式（2）的单日期间方差等于 ln(高/收)×ln(高/开)＋ln(低/收)×ln(低/开)。TA-Lib 将其作近 10 日均值后对非负结果取平方根，再乘 √252。10 日与 252 为实现默认配置。', 10, '小数年化波动率', (0,)),
    'SHARPE': ('以样本收益标准差衡量单股近期每单位波动的超额收益。', '从 21 个收盘价计算 20 段简单日收益，输出 √252×(平均日收益−日无风险利率)/样本标准差。冻结日无风险利率为 0。零标准差时不产出有限比率。', 21, '无量纲年化比率', (None,)),
    'SI': ('衡量相邻两个交易时段的有效方向变化。', '设 U、D 为当日高／低分别距前收盘的绝对值，G 为当日高低差绝对值，B 和 B前 为当期及前期收盘减开盘。分子 N＝收盘变化＋0.5×B＋0.25×B前。R＝max(U−0.5D,D−0.5U,G)＋0.25×|B前|。输出 50×N/R×max(U,D)/3，R 为零取 0。3 是冻结价格尺度参数。', 2, POINTS, (0,)),
    'SKEW': ('估计近期收盘价格分布的偏差校正样本偏度。', '近 30 根收盘，M2 和 M3 分别是围绕均值的二次及三次偏差之和。计算 n√(n−1)/(n−2)×M3/M2^(3/2)。对称平价窗口输出 0。', 30, '无量纲', (0,)),
    'SORTINO': ('衡量近期超额收益相对于下行波动的比率。', '从 21 个收盘价计算 20 段简单日收益，日最低可接受收益率冻结为 0。用所有 20 段作为分母样本数，计算低于门槛的平方差之和的均值并开方。将平均超额收益除以下行偏差，再乘 √252。零下行偏差时无有限比率。', 21, '无量纲年化比率', (None,)),
    'SQZMOM': ('同时衡量价格偏离动量与布林带压缩程度。', '每根以收盘减去两项均值的中点，两项是 20 根高低区间中点、20 根收盘均值。对最近 20 个偏离值回归，输出末端拟合值。压缩比较布林带 SMA(20)±2 倍总体标准差与同中心的 20 根真实波幅均值带。由窄至宽用 1、1.5、2 倍带宽，严格位于带内记 3、2、1，两侧严格越出最宽带记 −1，其余记 0。', 39, PRICE+'与整数压缩级别', (0,0)),
    'ULTOSC': ('合成三尺度的买盘压力与真实波幅比。', '每根买盘压力为收盘减真实低，真实低为当日最低与前收盘的较低者。将 7、14、28 根的压力和分别除以同窗真实波幅和，零和的分项取零，再以 4、2、1 加权取平均乘 100。', 29, POINTS, (0,)),
}


def oracle(name,bars):
    close,high,low,opened = ([r['fields'][f]['value'] for r in bars] for f in ('close','high','low','open'))
    if name=='FRACTAL':
        return (100*int(high[-3]>max(high[-5:-3]+high[-2:])),
                100*int(low[-3]<min(low[-5:-3]+low[-2:])))
    if name in {'KST','KSTEXT'}:
        terms = []
        for i in range(len(close)-9,len(close)):
            terms.append(fsum(weight*mean([100*(close[j]/close[j-lag]-1) for j in range(i-sma+1,i+1)])
                              for weight,lag,sma in [(1,10,10),(2,15,10),(3,20,10),(4,30,15)]))
        return terms[-1],mean(terms)
    if name in {'KURTOSIS','SKEW'}:
        n=30
        values = close[-n:]
        mu = mean(values)
        deviations = [x-mu for x in values]
        m2 = fsum(x*x for x in deviations)
        if name=='SKEW':
            return (n*sqrt(n-1)*fsum(x**3 for x in deviations)/((n-2)*m2**1.5) if m2 else 0,)
        if not m2:
            return (None,)
        variance = m2/(n-1)
        return (n*(n+1)*fsum(x**4 for x in deviations)/((n-1)*(n-2)*(n-3)*variance**2)-3*(n-1)**2/((n-2)*(n-3)),)
    if name=='ROGERSSATCHELL':
        variances = [log(h/c)*log(h/o)+log(l/c)*log(l/o) for h,l,c,o in zip(high[-10:],low[-10:],close[-10:],opened[-10:])]
        return (sqrt(252*max(0,mean(variances))),)
    if name in {'SHARPE','SORTINO'}:
        rets = [(b-a)/a for a,b in zip(close[-21:-1],close[-20:])]
        scale = stdev(rets) if name=='SHARPE' else sqrt(mean([min(0,r)**2 for r in rets]))
        return (sqrt(252)*mean(rets)/scale if scale else None,)
    if name=='SI':
        h,l,o,c = high[-1],low[-1],opened[-1],close[-1]
        p,prev_open = close[-2],opened[-2]
        u,d,g = abs(h-p),abs(l-p),abs(h-l)
        n = c-p+.5*(c-o)+.25*(p-prev_open)
        r = max(u-.5*d,d-.5*u,g)+.25*abs(p-prev_open)
        return (50*(n/r)*(max(u,d)/3) if r else 0,)
    if name in {'SQZMOM','ULTOSC'}:
        lows = [min(l,p) for l,p in zip(low[1:],close)]
        ranges = [max(h,p)-l for h,p,l in zip(high[1:],close,lows)]
        if name=='ULTOSC':
            pressures = [c-l for c,l in zip(close[1:],lows)]
            parts = []
            for n,w in [(7,4),(14,2),(28,1)]:
                width = fsum(ranges[-n:])
                parts.append(w*fsum(pressures[-n:])/width if width else 0)
            return (100*fsum(parts)/7,)
        centered = []
        for i in range(len(close)-20,len(close)):
            h,l = max(high[i-19:i+1]),min(low[i-19:i+1])
            center = mean(close[i-19:i+1])
            centered.append(close[i]-((h+l)/2+center)/2)
        intercept,slope = fit(centered)
        width = mean(ranges[-20:])
        deviation = 2*sqrt(mean([(x-center)**2 for x in close[-20:]]))
        status = next((level for level,k in [(3,1),(2,1.5),(1,2)] if deviation<k*width),-1 if deviation>2*width else 0)
        return float(intercept+19*slope),status
    raise ValueError(name)


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    case = deepcopy(base)
    if name=='FRACTAL':
        for i,(h,l) in zip(range(t-5,t+1),[(101,99),(102,98),(103,97),(109,91),(104,96),(103,97)]):
            for f,value in [('high',h),('low',l),('open',100),('close',100)]:
                fixtures.cell(case,symbol,i,f)['value'] = float(value)
        before = numbers(rows(case,t-1),(0,0))
        confirmation = numbers(rows(case,t),(100,100))
        fixtures.cell(case,symbol,t-1,'high')['value'] = 109.
        tie = numbers(rows(case,t),(0,100))
        return {'confirmation':dict(previous=before,confirmed=confirmation,strict_tie=tie,pivot_index=t-2,available_index=t)}
    if name=='SORTINO':
        for i in range(t+1):
            fixtures.cell(case,symbol,i,'close')['value'] = 80.+i/4
        return {'only_positive_returns':dict(status='HELD',actual=numbers(rows(case,t),(None,)))}
    if name=='SQZMOM':
        for i in range(t+1):
            for f,value in [('high',112),('low',88),('open',100),('close',100)]:
                fixtures.cell(case,symbol,i,f)['value'] = float(value)
        return {'compression':dict(expected=[0,3],actual=numbers(rows(case,t),(0,3)))}
    return {}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    definitions = check_group('S01',bindings,RULES,oracle,boundaries,{'SQZMOM'})
    assert len(definitions)==len(RULES)
    rs = definitions['TALIB::ROGERSSATCHELL']
    rs['original_paper'] = 'https://doi.org/10.1214/aoap/1177005835'
    rs['original_paper_equation'] = '(2)'
    rs['conventions'].append('用固定库给定的 10 日聚合与 252 日年化，并按年化波动率输出。')
    rs['status'] = 'VERIFIED_WITH_PROJECT_CONVENTION'
    rs['cloud_note'] += f' [原论文式（2）]({rs["original_paper"]})。'
    (HERE/'有限复合与风险11_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
