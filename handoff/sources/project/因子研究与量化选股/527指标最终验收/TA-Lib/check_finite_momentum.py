"""Verify finite momentum, directional range and volume arithmetic."""
from copy import deepcopy
import json
from math import exp, fsum, log, sqrt

from check_priority_indicators import HERE, POINTS, PRICE, PERCENT, check_group, mean

RATIO = '无量纲比值'
AROON = '最近 15 根日线找最高价最大值与最低价最小值，同值取最近。对距离当前 d 根日线的极值计算 100×(14−d)/14。'
RANGE = '真实波幅将前收盘包括在当前高低区间内。对近 14 根真实波幅求和，输出 100×log(波幅和/区间宽度)/log(14)。平价窗口取 100。'
RULES = {
    'AC': ('衡量快慢中轴均线差的近期偏移。', '日线中轴为 (高＋低)/2。AO 为中轴 SMA(5) 减 SMA(34)，AC 为当前 AO 减 AO 的 SMA(5)。', 38, PRICE, (0,)),
    'ACCBANDS': ('用日内高低宽度调节价格包络。', '每根计算 k＝4×(高−低)/(高＋低)。近 20 根分别对 高×(1＋k)、收盘、低×(1−k) 求等权均值，依次输出上、中、下。', 20, PRICE, (83,83,83)),
    'ALMA': ('用近端偏置的高斯权重平滑收盘价。', '近 9 根收盘，位置从旧到新为 0 至 8。m＝floor(0.85×8)＝6，s＝9/6。用 exp(−(j−m)²/(2s²)) 作归一权重。', 9, PRICE, (83,)),
    'AO': ('用快慢价格中轴均线的差衡量趋势动量。', '以 (高＋低)/2 为中轴价格，计算其 SMA(5) 减去 SMA(34)。', 34, PRICE, (0,)),
    'AROON': ('用价格极值出现的远近度量上行和下行方向。', AROON+'先输出下方向分量，再输出上方向分量。', 15, POINTS, (100,100)),
    'AROONOSC': ('将 Aroon 双线合成为单一方向差。', AROON+'输出上方向值减下方向值。', 15, POINTS, (0,)),
    'BOP': ('用蜡烛实体占当日振幅的比例衡量日内方向。', '输出 (收盘−开盘)/(最高−最低)，零振幅输出 0。', 1, RATIO, (0,)),
    'CG': ('用线性权重的价格中心衡量近期振荡。', '近 10 根收盘从旧到新施加 10 至 1 的权重，取加权和的负数除以收盘总和。平价或零总和返回 −5.5。', 10, POINTS, (-5.5,)),
    'CHOP': ('用总路径相对区间宽度衡量价格震荡。', RANGE+'分母为该 14 根的实际最高价减实际最低价。', 15, POINTS, (100,)),
    'CHOPTR': ('用包含跳空的区间盒衡量价格震荡。', RANGE+'分母为 14 根真实最高值中的最大值减真实最低值中的最小值。', 15, POINTS, (100,)),
    'CMF': ('用收盘区间位置和成交量衡量净量流。', '近 20 根，用 (2×收盘−最高−最低)/(最高−最低) 乘各日成交量，合计后除以总成交量。平价日的流量乘数为 0，总成交量为 0 时输出 0。', 20, RATIO, (0,)),
    'CMOU': ('比较近期收盘上涨和下跌的累计幅度。', '用近 14 段收盘差，分别求涨幅和跌幅绝对值之和。用 100×(涨幅和−跌幅和)/(涨幅和＋跌幅和)，无变化取 0。', 15, POINTS, (0,)),
    'COPPOCK': ('把两种较长变化率组合后平滑。', '将 11、14 周期 ROC 百分数相加，再对和做 WMA(10)，每根权重由旧到新为 1 至 10。', 24, PERCENT, (0,)),
    'CTI': ('用价格与时间的线性相关衡量趋势方向与一致性。', '取近 20 根收盘价与 0 至 19 的时间序列的 Pearson 相关系数。零方差窗口输出 0。', 20, RATIO, (0,)),
    'DPO': ('用滞后价格相对当前均线的位置去除局部趋势。', '当前计算值＝11 根之前的收盘价减当前 20 根收盘 SMA。图表可向左标示 11 根，因子按实际计算日记录。', 20, PRICE, (0,)),
    'EMV': ('用价格移动幅度与成交量描述移动难易。', '每根以高低中点与前中点之差为分子，用 (成交量/10000)/(高−低) 为分母，再对 14 根单期值取等权均值。零振幅或零成交量的单期值为 0。', 15, '按 10000 股缩放的价格平方／股', (0,)),
    'ER': ('衡量净价格位移相对于价格总路径的比率。', '用 10 段变化，取起终收盘差的绝对值除以各段绝对差之和，限制在 [0, 1]。完全平价输出 1。', 11, RATIO, (1,)),
    'HMA': ('用多层线性加权均线减少平滑滞后。', '先求 2×WMA(10)−WMA(20)，再对该序列做 WMA(4)。外层 4 是 floor(√20)。', 23, PRICE, (83,)),
    'IMI': ('用日内蜡烛实体累计值衡量动量。', '对近 14 根按 (收盘−开盘) 的正负分别累计绝对幅度。输出 100×涨幅和/(涨幅和＋跌幅和)，全平取 50。', 14, POINTS, (50,)),
    'MARKETFI': ('衡量每股成交量对应的日内价格范围。', '当前最高减最低，再除以当前成交量。成交量为零输出 0。', 1, '拆股调整后日线价格范围／拆股调整后成交股数', (0,)),
    'VHF': ('比较收盘价格区间与累计变动路径。', '近 28 根收盘的极差除以最近 28 个收盘绝对变化之和。分母的起点比极差窗口早一根，分母零时输出 0。', 29, RATIO, (0,)),
    'VORTEX': ('按标准化的跨日高低价距离表示两种趋势方向。', '近 14 段，以 ∑|当前高−前低|、∑|当前低−前高| 分别除以真实波幅之和，输出正向和负向两列。零真实波幅和时两列为 0。', 15, RATIO, (0,0)),
}


def weighted(values):
    n = len(values)
    return fsum(i*x for i,x in enumerate(values,1))/(n*(n+1)/2)


def oracle(name,bars):
    close,high,low,opened,volume = ([r['fields'][f]['value'] for r in bars] for f in ('close','high','low','open','volume'))
    if name in ('AC','AO'):
        mid = [(h+l)/2 for h,l in zip(high,low)]
        if name=='AO':
            return (mean(mid[-5:])-mean(mid[-34:]),)
        series = [mean(mid[i-4:i+1])-mean(mid[i-33:i+1]) for i in range(len(mid)-5,len(mid))]
        return (series[-1]-mean(series),)
    if name=='ACCBANDS':
        up,dn = [],[]
        for h,l in zip(high[-20:],low[-20:]):
            fraction = 4*(h-l)/(h+l)
            up.append(h*(1+fraction))
            dn.append(l*(1-fraction))
        return mean(up),mean(close[-20:]),mean(dn)
    if name=='ALMA':
        weights = [exp(-(i-6)**2/(2*(9/6)**2)) for i in range(9)]
        return (fsum(w*x for w,x in zip(weights,close[-9:]))/fsum(weights),)
    if name in ('AROON','AROONOSC'):
        since_high = high[-15:][::-1].index(max(high[-15:]))
        since_low = low[-15:][::-1].index(min(low[-15:]))
        d,u = 100*(14-since_low)/14,100*(14-since_high)/14
        return (d,u) if name=='AROON' else (u-d,)
    if name=='BOP':
        span=high[-1]-low[-1]
        return ((close[-1]-opened[-1])/span if span else 0,)
    if name=='CG':
        window = close[-10:][::-1]
        return (-fsum(i*x for i,x in enumerate(window,1))/fsum(window),)
    if name in ('CHOP','CHOPTR','VORTEX'):
        tops = [max(h,c) for h,c in zip(high[-14:],close[-15:-1])]
        bottoms = [min(l,c) for l,c in zip(low[-14:],close[-15:-1])]
        tr = fsum(h-l for h,l in zip(tops,bottoms))
        if name=='VORTEX':
            plus = fsum(abs(h-l) for h,l in zip(high[-14:],low[-15:-1]))
            minus = fsum(abs(l-h) for h,l in zip(high[-15:-1],low[-14:]))
            return (plus/tr,minus/tr) if tr else (0,0)
        width = max(tops)-min(bottoms) if name=='CHOPTR' else max(high[-14:])-min(low[-14:])
        return (100*log(tr/width)/log(14) if width and tr else 100,)
    if name=='CMF':
        bars = [(h,l,c,v) for h,l,c,v in zip(high[-20:],low[-20:],close[-20:],volume[-20:])]
        flow = fsum(v*(2*c-h-l)/(h-l) for h,l,c,v in bars if h!=l)
        total = fsum(volume[-20:])
        return (flow/total if total else 0,)
    if name in ('CMOU','IMI','ER','VHF'):
        size = 14 if name=='CMOU' else 10 if name=='ER' else 28
        diffs = ([c-o for c,o in zip(close[-14:],opened[-14:])] if name=='IMI' else
                 [b-a for a,b in zip(close[-size-1:-1],close[-size:])])
        total = fsum(map(abs,diffs))
        if name=='CMOU':
            return (100*fsum(diffs)/total if total else 0,)
        if name=='IMI':
            return (100*fsum(x for x in diffs if x>0)/total if total else 50,)
        if name=='ER':
            return (abs(close[-1]-close[-11])/total if total else 1,)
        return ((max(close[-28:])-min(close[-28:]))/total if total else 0,)
    if name=='COPPOCK':
        series = [100*((close[i]/close[i-11]-1)+(close[i]/close[i-14]-1)) for i in range(len(close)-10,len(close))]
        return (weighted(series),)
    if name=='CTI':
        window = close[-20:]
        center = mean(window)
        xs = [i-9.5 for i in range(20)]
        ys = [x-center for x in window]
        norm = sqrt(fsum(x*x for x in xs)*fsum(y*y for y in ys))
        return (fsum(x*y for x,y in zip(xs,ys))/norm if norm else 0,)
    if name=='DPO':
        return (close[-12]-mean(close[-20:]),)
    if name=='EMV':
        mid = [(h+l)/2 for h,l in zip(high[-15:],low[-15:])]
        vals = [(b-a)*(h-l)*10000/v if v else 0 for a,b,h,l,v in zip(mid,mid[1:],high[-14:],low[-14:],volume[-14:])]
        return (mean(vals),)
    if name=='HMA':
        vals = [2*weighted(close[i-9:i+1])-weighted(close[i-19:i+1]) for i in range(len(close)-4,len(close))]
        return (weighted(vals),)
    if name=='MARKETFI':
        return ((high[-1]-low[-1])/volume[-1] if volume[-1] else 0,)
    raise ValueError(name)


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    case = deepcopy(base)
    if name in {'CMF','EMV','MARKETFI'}:
        for i in range(t+1):
            fixtures.cell(case,symbol,i,'volume')['value'] = 0.
        return {'all_volume_zero':dict(status='VALID',actual=numbers(rows(case,t),(0,)))}
    if name in {'ER','CTI','CHOP','CHOPTR'}:
        result = {}
        for direction in (1,-1):
            for i in range(t+1):
                center = 100.+direction*i*.25
                if name in {'CHOP','CHOPTR'} and i>=t-13:
                    center += 12.
                for f,change in [('high',.25),('low',-.25),('close',0.)]:
                    fixtures.cell(case,symbol,i,f)['value'] = center+change
            bars = [r for r in case['rows'] if r['security_id']==symbol]
            check_name = 'rising' if direction==1 else 'falling'
            target = oracle(name,bars)
            if name=='ER':
                assert target==(1,)
            if name=='CTI':
                assert target==(direction,)
            result[check_name] = dict(expected=target,actual=numbers(rows(case,t),target))
        return result
    return {}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    definitions = check_group('S01',bindings,RULES,oracle,boundaries,{'AO','AC','DPO','EMV'})
    assert len(definitions)==len(RULES)
    (HERE/'有限动量区间与量价22_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
