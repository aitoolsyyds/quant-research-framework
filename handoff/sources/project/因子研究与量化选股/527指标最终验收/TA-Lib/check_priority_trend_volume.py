"""Verify common trend-strength, channel and volume indicators."""
from copy import deepcopy
import json
from math import fsum, sqrt

from check_priority_indicators import HERE, POINTS, PRICE, PERCENT, check_group, mean, smooth

DMI = '每期只有正向上移量、正向下移量中严格占优的一侧有效，并列取零。以首 13 段求和，此后按 S＝13/14×S前＋X 递推。'
SAR = '用最初两根高低判断初始方向，并用前一根的反向极值为初始止损。每根按 SAR＋加速因子×(趋势极值−SAR) 推进，受最近两根对应的高／低约束。价格触及止损会反向，以前趋势极值为基准并重新设置加速因子。'
RULES = {
    'PLUS_DM': ('量化向上的有效价格区间移动。', DMI+'输出向上移动量的平滑和。', 14, PRICE, (0,)),
    'MINUS_DM': ('量化向下的有效价格区间移动。', DMI+'输出向下移动量的平滑和。', 14, PRICE, (0,)),
    'PLUS_DI': ('以真实波幅归一化向上方向移动。', DMI+'输出 100×平滑正向移动量/平滑真实波幅，零波幅时为 0。', 15, POINTS, (0,)),
    'MINUS_DI': ('以真实波幅归一化向下方向移动。', DMI+'输出 100×平滑负向移动量/平滑真实波幅，零波幅时为 0。', 15, POINTS, (0,)),
    'DX': ('衡量正负价格方向移动的不均衡程度。', DMI+'输出 100×|正负 DI 之差|/(正负 DI 之和)，分母为零时初值为 0，其后保留最近 DX。', 15, POINTS, (0,)),
    'ADX': ('平滑 DX，用来衡量趋势强弱。', DMI+'先求两侧 DI，由 100×|DI 差|/(DI 和) 得 DX。首 14 个时段的 DX 取均值，随后以 1/14 权重平滑。无方向的初始化项作零，递推中相应时段延续前值。', 28, POINTS, (0,)),
    'ADXR': ('把当前与较早的 ADX 合成较慢的趋势强度。', '输出 (当期 ADX(14)＋13 根前 ADX(14))/2。ADX 采用 Wilder 平滑，先达到其自身预热要求。', 41, POINTS, (0,)),
    'SAR': ('用随趋势变化的价格水平表示潜在停止或反向点。', SAR+'加速因子的初值及增量为 0.02，上限为 0.20。', 2, PRICE, (83,)),
    'SAREXT': ('输出带方向符号的可配置抛物线止损。', SAR+'默认自动判断起始方向、反转偏移 0，多空各用初值 0.02、增量 0.02、上限 0.20。输出多向为正，空向为负。', 2, '带方向符号的'+PRICE, None),
    'SUPERTREND': ('用波幅上下带追踪趋势及其反转。', '原始带为 (高＋低)/2±3×ATR(10)。首输出从下带、方向 +1 起算。后续按前收盘与旧带、原始带与旧带分别更新上下带。多向时收盘严格跌破下带转空，空向时严格上破上带转多。多向取下带，空向取上带。', 11, PRICE+'与整数方向 ±1', (83,1)),
    'VWAP': ('衡量从固定起点累计的成交量加权典型价格。', '从固定日线起点，计算累计 ∑[(高＋低＋收)/3×成交量]/累计成交量。起点后总成交量为零时取 0，非零后当日零量延续前值。', 1, PRICE, (83,)),
    'VWMA': ('用近期成交量给收盘价加权。', '近 30 根滚动 ∑(收盘×成交量)/∑成交量。零量日权重为零，窗口合计为零时无定义。', 30, PRICE, (83,)),
    'RVOL': ('比较当根日线与此前日线的成交量。', '当根成交量除以前 20 根平均成交量，基线排除当根。基线零时作者浮点结果非有限，项目暂缓输出。', 21, '无量纲倍数', None),
    'BBW': ('用布林带的相对宽度度量波动扩张或收缩。', '默认中带为收盘 SMA(20)，上下各两倍总体标准差。输出 100×(上带−下带)/中带，平价时为零。', 20, PERCENT, (0,)),
    'PERCENTB': ('衡量收盘在布林带中的相对位置。', '默认收盘 SMA(20) 及上下两倍总体标准差。输出 (收盘−下轨)/(上轨−下轨)，两轨重合时取 0.5，可自然越出 [0, 1]。', 20, '无量纲小数', (.5,)),
    'RMA': ('以 Wilder 权重平滑价格序列。', '默认 30 根，首值为首 30 根收盘均值，后续新价格权重 1/30、旧状态权重 29/30。', 30, PRICE, (83,)),
    'DEMA': ('组合一层和二层指数均线以降低响应滞后。', '用周期 30、首窗均值起算的 EMA，输出 2×EMA1−EMA2，EMA2 对 EMA1 再平滑。', 59, PRICE, (83,)),
    'TEMA': ('组合三层指数平滑降低均线响应滞后。', '依次按周期 30 对原价、上一层序列做 EMA，输出 3×EMA1−3×EMA2＋EMA3。', 88, PRICE, (83,)),
}


def directional(name, high, low, close):
    up = [b-a for a,b in zip(high,high[1:])]
    down = [a-b for a,b in zip(low,low[1:])]
    plus_raw = [p if p>max(0,m) else 0 for p,m in zip(up,down)]
    minus_raw = [m if m>max(0,p) else 0 for p,m in zip(up,down)]
    true_ranges = [max(h-l,abs(h-c),abs(l-c)) for h,l,c in zip(high[1:],low[1:],close)]

    def wilder_sum(values):
        totals = [fsum(values[:13])]
        for x in values[13:]:
            totals.append(totals[-1]*13/14+x)
        return totals

    positives, negatives, ranges = [wilder_sum(values) for values in (plus_raw,minus_raw,true_ranges)]
    if name in ('PLUS_DM','MINUS_DM'):
        return (positives[-1] if name=='PLUS_DM' else negatives[-1],)
    plus, minus, span = positives[-1],negatives[-1],ranges[-1]
    if name in ('PLUS_DI','MINUS_DI'):
        return (100*(plus if name=='PLUS_DI' else minus)/span if span else 0,)
    observations = [100*abs(p-m)/(p+m) if t and p+m else None for p,m,t in zip(positives[1:],negatives[1:],ranges[1:])]
    if name=='DX':
        return (next((x for x in observations[::-1] if x is not None),0),)
    dx = observations[:14]
    adx = [mean([0 if x is None else x for x in dx])]
    for value in observations[14:]:
        last = adx[-1]
        adx.append(last if value is None else last+(value-last)/14)
    return ((adx[-14]+adx[-1])/2 if name=='ADXR' else adx[-1],)


def parabolic(high,low):
    long = not (low[0]-low[1]>max(0,high[1]-high[0]))
    level, extreme = (low[0],high[1]) if long else (high[0],low[1])
    acceleration = .02
    for i in range(1,len(high)):
        j = max(1,i-1)
        lo,hi = low[i],high[i]
        reversal = (lo<=level) if long else (hi>=level)
        if reversal:
            long = not long
            level = min(extreme,lo,low[j]) if long else max(extreme,hi,high[j])
            extreme, acceleration = (hi if long else lo), .02
        result = level
        if not reversal and (hi>extreme if long else lo<extreme):
            extreme = hi if long else lo
            acceleration = min(.2,acceleration+.02)
        next_level = level + acceleration*(extreme-level)
        level = min(next_level,lo,low[j]) if long else max(next_level,hi,high[j])
    return result,long


def supertrend(high,low,close):
    ranges = [max(h-l,abs(h-c),abs(l-c)) for h,l,c in zip(high[1:],low[1:],close)]
    atr = smooth(ranges,10,1/10)
    mids = [(h+l)/2 for h,l in zip(high[10:],low[10:])]
    direction = 1
    upper,lower = mids[0]+3*atr[0],mids[0]-3*atr[0]
    for i,(mid,a) in enumerate(zip(mids[1:],atr[1:]),11):
        base_upper,base_lower = mid+3*a,mid-3*a
        upper = base_upper if close[i-1]>upper else min(upper,base_upper)
        lower = base_lower if close[i-1]<lower else max(lower,base_lower)
        if direction==1 and close[i]<lower:
            direction = -1
        elif direction==-1 and close[i]>upper:
            direction = 1
    return (lower if direction==1 else upper),direction


def oracle(name,bars):
    close,high,low,volume = ([x['fields'][f]['value'] for x in bars] for f in ('close','high','low','volume'))
    if name in {'ADX','ADXR','DX','PLUS_DM','MINUS_DM','PLUS_DI','MINUS_DI'}:
        return directional(name,high,low,close)
    if name in {'SAR','SAREXT'}:
        level,long = parabolic(high,low)
        return (level if name=='SAR' or long else -level,)
    if name=='SUPERTREND':
        return supertrend(high,low,close)
    if name=='VWAP':
        return (fsum((h+l+c)*v/3 for h,l,c,v in zip(high,low,close,volume))/fsum(volume),)
    if name=='VWMA':
        return (fsum(c*v for c,v in zip(close[-30:],volume[-30:]))/fsum(volume[-30:]),)
    if name=='RVOL':
        return (volume[-1]/mean(volume[-21:-1]),)
    if name in {'BBW','PERCENTB'}:
        mid = mean(close[-20:])
        radius = 2*sqrt(mean([(x-mid)**2 for x in close[-20:]]))
        return (200*radius/mid,) if name=='BBW' else ((close[-1]-mid+radius)/(2*radius) if radius else .5,)
    if name=='RMA':
        return (smooth(close,30,1/30)[-1],)
    one = smooth(close,30,2/31)
    two = smooth(one,30,2/31)
    if name=='DEMA':
        return (2*one[-1]-two[-1],)
    if name=='TEMA':
        three = smooth(two,30,2/31)
        return (3*(one[-1]-two[-1])+three[-1],)
    raise ValueError(name)


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    if name in {'SAR','SAREXT','SUPERTREND'}:
        case = deepcopy(base)
        bars = [r for r in case['context']['rows'] if r['security_id']==symbol]
        for i,row in enumerate(bars):
            n = i%32
            center = 100+2.5*min(n,32-n)
            for field,delta in [('open',-.25),('high',1.25),('low',-1.25),('close',0)]:
                row['fields'][field]['value'] = center+delta
        checks = []
        directions = set()
        for i in (12,22,37,51,65):
            expected = oracle(name,bars[:i+1])
            direction = expected[1] if name=='SUPERTREND' else (1 if parabolic(
                [r['fields']['high']['value'] for r in bars[:i+1]],
                [r['fields']['low']['value'] for r in bars[:i+1]])[1] else -1)
            directions.add(direction)
            checks.append(dict(bars=i+1,expected=expected,actual=numbers(rows(case,i),expected),direction=direction))
        assert directions=={-1,1}, name
        return {'reversals':checks}
    if name not in {'VWAP','VWMA','RVOL'}:
        return {}
    only_today = deepcopy(base)
    fixtures.cell(only_today,symbol,t,'volume')['value'] = 0.
    if name=='RVOL':
        zero_expected = (0,)
    else:
        context = only_today['context'] if name=='VWAP' else only_today
        zero_expected = oracle(name,[r for r in context['rows'] if r['security_id']==symbol])
    no_volume = deepcopy(base)
    for i in range(t+1):
        fixtures.cell(no_volume,symbol,i,'volume')['value'] = 0.
    actual = rows(no_volume,t)
    if name=='VWAP':
        all_zero = dict(status='VALID',actual=numbers(actual,(0,)))
    else:
        assert all(r['raw'] is None and r['status'] in {'HELD','NULL'} for r in actual), (name,actual)
        all_zero = dict(status=actual[0]['status'],reason=actual[0]['reason_codes'])
    return {'zero_today':dict(expected=zero_expected,actual=numbers(rows(only_today,t),zero_expected)),'all_volume_zero':all_zero}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    definitions = {}
    for group in ('S01','S03'):
        definitions.update(check_group(group,bindings,RULES,oracle,boundaries,{'PERCENTB','SUPERTREND'}))
    assert len(definitions)==len(RULES)
    (HERE/'常见趋势量价18_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
