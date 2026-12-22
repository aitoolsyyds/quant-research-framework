"""Verify selected recursive price, range and volume definitions."""
from copy import deepcopy
from itertools import accumulate
import json
from math import fsum, prod

from check_priority_indicators import HERE, POINTS, PRICE, PERCENT, check_group, mean, smooth

SHARES = '拆股调整后股数'
FLOW = '每根以 (2×收盘−最高−最低)/(最高−最低)×成交量计算量流，零振幅贡献为零。'
DUAL = '快慢均线为 EMA(12) 和 EMA(26)，从同一起点分别用最初 12 和 26 根均值初始化。快线先递推到慢线首值，然后同步输出。'
RULES = {
    'AD': ('结合价格区间位置和成交量，累计估计资金流方向。', FLOW+'从固定起点求累计和。', 1, SHARES, (0,)),
    'ADOSC': ('比较 A/D 线的快慢平滑趋势。', FLOW+'累积成 A/D 线。快 EMA(3) 与慢 EMA(10) 都以首个 A/D 值初始化，输出快减慢。', 10, SHARES, (0,)),
    'APO': ('用两条指数均线之差度量价格短期与长期趋势。', DUAL+'输入是收盘价，输出快减慢。', 26, PRICE, (0,)),
    'PPO': ('以慢均线归一化价格快慢趋势的差。', DUAL+'输入是收盘价，输出 100×(快−慢)/慢。', 26, PERCENT, (0,)),
    'PVO': ('衡量成交量短期与长期趋势之间的相对差。', DUAL+'输入为成交股数，输出 100×(快−慢)/慢。慢线为零时取 0。', 26, PERCENT, None),
    'NVI': ('跟踪成交量较前日下降的交易日中价格的累积变化。', '起点设为 1000。仅在今量严格小于昨量时，将状态乘以当期收盘与前收盘的比值，其他日延续前值。', 1, POINTS, (1000,)),
    'PVI': ('跟踪成交量较前日上升的交易日中价格的累积变化。', '起点设为 1000。仅在今量严格大于昨量时，将状态乘以当期收盘与前收盘的比值，其他日延续前值。', 1, POINTS, (1000,)),
    'WAD': ('累积考虑跳空的价格方向性变化。', '首值为 0。收盘上涨时累加收盘减 min(当日低,前收)，收盘下跌时累加收盘减 max(当日高,前收)，平收时延续前值。', 1, PRICE, (0,)),
    'PVT': ('累计价格相对变化按当期成交量加权后的值。', '首值为 0。逐日累加 当期量×(当前收盘−前收)/前收。零前收盘在作者函数中无贡献，项目依价格质量规则处理。', 1, SHARES, (0,)),
    'EFI': ('用价格变化与成交量描述行情推动力度。', '当期原值＝(今收−前收)×今量，以 13 个原值均值起算 EMA(13)。', 14, '日线价格变化×拆股调整后股数', (0,)),
    'HA': ('重构一组递归平滑的日线蜡烛字段。', '第一根合成开盘为 (开＋收)/2，此后为前一根合成开、收的均值。合成收盘为本期 OHLC 的均值。高、低分别取当期高／低与合成开、收三者的极值。', 1, PRICE, (83,83,83,83)),
    'TRIX': ('用三重平滑后的一期相对变化衡量趋势动量。', '对收盘连续做三层 EMA(30)，各自以首 30 个有效值均值起算，输出第三层值的一期 ROC 百分数。前值为零时取 0。', 89, PERCENT, (0,)),
    'TSI': ('把双层平滑的价格变化按双层平滑绝对变化归一化。', '分别对收盘变化和其绝对值先做 EMA(25) 再做 EMA(13)，各层以首次完整窗口均值起算。输出 100×两条结果的比值，无变化时取 0。', 38, POINTS, (0,)),
    'ASI': ('累计 Wilder Swing Index 展示跨期波动方向。', '首值为 0，此后累加冻结价格尺度参数 3 的 SI。用本期与前期蜡烛实体和收盘变化构造分子，按前收距本期高低及前实体修正的真实区间项归一。', 1, POINTS, (0,)),
    'KC': ('用典型价格均线与真实波幅构造肯特纳通道。', '中轨是 (高＋低＋收)/3 的 EMA(20)。宽度为两倍 ATR(10)。两条计算在首个共同输出日对齐初始化，此后按各自递推，输出中轨加宽度、中轨、中轨减宽度。', 20, PRICE, (83,83,83)),
    'CE': ('用近期极值和真实波幅计算多头与空头波动止损。', '近 22 根日线最高价减 3×ATR(22) 为多头线。近 22 根最低价加 3×ATR(22) 为空头线。ATR 按 Wilder 平滑。', 23, PRICE, (83,83)),
    'ZLEMA': ('用先做滞后补偿的输入计算指数均线。', '周期 30，滞后长度 floor((30−1)/2)＝14。先构造 2×当前收盘−14 根前收盘，再取该序列的 EMA(30)。', 44, PRICE, (83,)),
    'KAMA': ('让均线在价格走势更集中时反应更快。', '用 30 段绝对变化的路径估计方向效率 E；完全平价时 E＝1。取平滑系数 [E×(2/3−2/31)＋2/31]²，第一个状态以首输出日前收为起点，然后向当期收盘按此系数递推。', 31, PRICE, (83,)),
    'CMO': ('比较平滑后的上涨与下跌幅度。', '对 14 段正负收盘变化幅度分别作 Wilder 平滑，先以均值起算。输出 100×(平滑涨幅−平滑跌幅)/(两者之和)，全平取 0。', 15, POINTS, (0,)),
    'CVI': ('衡量日内高低宽度平滑后的增长率。', '对当日高低差取 EMA(10)，输出该均线的 10 段 ROC 百分数。前均线值为零取 0。', 20, PERCENT, (0,)),
    'MCGD': ('随价格与均线的相对偏离动态调整平滑速度。', '以起点收盘作 M；每根更新 M＋(当日收盘−M)/[14×(当日收盘/M)⁴]，在第 14 根首次输出。作者对非有限更新延续旧值。', 14, PRICE, (83,)),
}


def ema(values,n):
    return smooth(values,n,2/(n+1))


def oracle(name,bars):
    close,high,low,opened,volume = ([r['fields'][f]['value'] for r in bars] for f in ('close','high','low','open','volume'))
    if name in {'AD','ADOSC'}:
        flows = [((c-l)-(h-c))*v/(h-l) if h>l else 0 for h,l,c,v in zip(high,low,close,volume)]
        line = list(accumulate(flows))
        if name=='AD':
            return (line[-1],)
        return (smooth(line,1,.5)[-1]-smooth(line,1,2/11)[-1],)
    if name in {'APO','PPO','PVO'}:
        values = volume if name=='PVO' else close
        fast = ema(values,12)[-1]
        slow = ema(values,26)[-1]
        return (fast-slow,) if name=='APO' else ((fast-slow)*100/slow if slow else 0,)
    if name in {'NVI','PVI'}:
        comparison = -1 if name=='NVI' else 1
        changes = [b/a for a,b,u,v in zip(close,close[1:],volume,volume[1:]) if (v-u)*comparison>0]
        return (1000*prod(changes),)
    if name=='WAD':
        terms = [c-min(l,p) if c>p else c-max(h,p) if c<p else 0 for p,c,h,l in zip(close,close[1:],high[1:],low[1:])]
        return (fsum(terms),)
    if name=='PVT':
        return (fsum((b-a)/a*v for a,b,v in zip(close,close[1:],volume[1:])),)
    if name=='EFI':
        force = [(b-a)*v for a,b,v in zip(close,close[1:],volume[1:])]
        return (ema(force,13)[-1],)
    if name=='HA':
        state_open = (opened[0]+close[0])/2
        state_close = mean([opened[0],high[0],low[0],close[0]])
        for o,h,l,c in zip(opened[1:],high[1:],low[1:],close[1:]):
            state_open,state_close = (state_open+state_close)/2,mean([o,h,l,c])
        return state_open,max(high[-1],state_open,state_close),min(low[-1],state_open,state_close),state_close
    if name=='TRIX':
        third = ema(ema(ema(close,30),30),30)
        return (100*(third[-1]/third[-2]-1) if third[-2] else 0,)
    if name in {'TSI','CMO'}:
        changes = [b-a for a,b in zip(close,close[1:])]
        if name=='TSI':
            signal = ema(ema(changes,25),13)[-1]
            magnitude = ema(ema(list(map(abs,changes)),25),13)[-1]
            return (100*signal/magnitude if magnitude else 0,)
        gain = smooth([max(0,x) for x in changes],14,1/14)[-1]
        loss = smooth([max(0,-x) for x in changes],14,1/14)[-1]
        return (100*(gain-loss)/(gain+loss) if gain+loss else 0,)
    if name=='ASI':
        swings = []
        for p,q,c,o,h,l in zip(close,opened,close[1:],opened[1:],high[1:],low[1:]):
            u,d,g = abs(h-p),abs(l-p),abs(h-l)
            n = c-p+.5*(c-o)+.25*(p-q)
            r = max(u-.5*d,d-.5*u,g)+.25*abs(p-q)
            swings.append(50*(n/r)*(max(u,d)/3) if r else 0)
        return (fsum(swings),)
    if name in {'KC','CE'}:
        ranges = [max(h-l,abs(h-p),abs(l-p)) for h,l,p in zip(high[1:],low[1:],close)]
        if name=='CE':
            width = 3*smooth(ranges,22,1/22)[-1]
            return max(high[-22:])-width,min(low[-22:])+width
        mid = ema([mean([h,l,c]) for h,l,c in zip(high,low,close)],20)[-1]
        width = 2*smooth(ranges[9:],10,1/10)[-1]
        return mid+width,mid,mid-width
    if name=='ZLEMA':
        series = [2*b-a for a,b in zip(close,close[14:])]
        return (ema(series,30)[-1],)
    if name=='KAMA':
        state = close[29]
        for i in range(30,len(close)):
            window = close[i-30:i+1]
            path = fsum(abs(b-a) for a,b in zip(window,window[1:]))
            er = abs(window[-1]-window[0])/path if path else 1
            alpha = (er*(2/3-2/31)+2/31)**2
            state += alpha*(close[i]-state)
        return (state,)
    if name=='CVI':
        avg = ema([h-l for h,l in zip(high,low)],10)
        return (100*(avg[-1]-avg[-11])/avg[-11] if avg[-11] else 0,)
    if name=='MCGD':
        state = close[0]
        for new in close[1:]:
            state += (new-state)/(14*(new/state)**4)
        return (state,)
    raise ValueError(name)


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    if name not in {'NVI','PVI','AD','ADOSC','PVO'}:
        return {}
    case = deepcopy(base)
    for i in range(t+1):
        fixtures.cell(case,symbol,i,'volume')['value'] = 0.
    target = (1000,) if name in {'NVI','PVI'} else (0,)
    return {'all_volume_equal_zero':dict(expected=target,actual=numbers(rows(case,t),target))}


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    definitions = check_group('S03',bindings,RULES,oracle,boundaries,{'APO'})
    assert len(definitions)==len(RULES)
    (HERE/'递归经典21_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
