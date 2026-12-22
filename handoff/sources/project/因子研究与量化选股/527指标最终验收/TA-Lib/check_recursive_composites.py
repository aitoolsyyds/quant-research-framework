"""Cross-check composite recursive routes against independent Decimal references."""
from copy import deepcopy
import json

from check_priority_indicators import HERE, STAGE, POINTS, PRICE, PERCENT, check_group, module

RULES = {
    'ALLIGATOR': ('用三条不同时间尺度的中轴均线观察趋势收敛和发散。', '输入为 (高＋低)/2，颚、齿、唇用 RMA(13)、RMA(8)、RMA(5)。按首个共同输出日对齐，各以自己的需求窗口起算。图表可分别向右描绘 8、5、3 根，计算日仍按当期数据可用时间。', 13, PRICE, (83,83,83)),
    'CKSP': ('用真实波幅与滚动极值生成两个跟踪止损水平。', '用同窗最高价−1×ATR(10)、同窗最低价＋1×ATR(10) 得两个初级线，再分别取各线近 9 根的最大值和最小值。', 19, PRICE, (83,83)),
    'CRSI': ('组合短期价格动量、连涨连跌动量和当日收益等级。', '取收盘价 RSI(3)、涨跌连续日数 RSI(2) 及当日简单收益相对前 100 个收益的百分秩三者等权平均。连涨连跌按方向带符号计数，平收归零。百分秩严格比较，等值不计入。', 102, POINTS, (100/3,)),
    'DOSC': ('衡量双重平滑 RSI 相对于其简单均线的偏移。', '先对收盘 RSI(14) 做 EMA(5) 后再做 EMA(3)，取所得序列减其 SMA(9)。', 29, POINTS, (0,)),
    'ERI': ('衡量当日高价及低价分别偏离趋势中轴的程度。', '以收盘 EMA(13) 为中轴，输出高价减中轴与低价减中轴，分别为多向与空向力量。', 13, PRICE, (0,0)),
    'FISHER': ('把平滑后的价格区间位置变换成更突出的振荡值。', '用 10 根高低中点序列，算当前中点在其极值范围的比例 q，平价取 0.5。状态 v＝0.66×(q−0.5)＋0.67×前 v，超过 ±0.99 时夹到对应 ±0.999。输出 0.5×ln((1＋v)/(1−v))＋0.5×前输出，第二列为前输出。首次状态和前输出为 0。', 10, '无量纲', (0,0)),
    'FRAMA': ('根据两个半窗与全窗的相对区间调整均线反应速度。', '周期为 16。按两段各 8 根的高低范围 r1、r2 和整段高低范围 r。以旧状态 16 根末端的价格中轴为种子。半窗均有幅度且 r1＋r2 大于 r 时，新价格中轴权重为 exp(−4.6×log₂((r1＋r2)/r))，其余直接使用当前价格中轴。', 17, PRICE, (83,)),
    'GATOR': ('用 Alligator 三条平滑中轴之间的差衡量发散。', 'RMA(13)、RMA(8)、RMA(5) 的图表位移分别为 8、5、3。上分量取颚和齿按相对位移对齐后的差的绝对值，下分量取齿和唇对应绝对差的负值。两个分量分别使用 3 根及 2 根的相对滞后。', 16, PRICE, (0,0)),
    'KVO': ('利用价格方向、区间变化和成交量构造快慢量流差。', '比较本期与前期高低收之和决定方向，相等延续前方向。当前区间 dm＝高−低。同趋势累计区间 cm，初始或反转时 cm＝当前与前一根区间之和。量流＝100×成交量×方向×|2dm/cm−1|，cm 为零取零。用 EMA(34)−EMA(55) 及其 EMA(13) 作两列，各在首个量流处初始化。', 56, '拆股调整后股数的缩放量流', (0,0)),
    'MACDV': ('按真实波幅归一化 MACD 的价格尺度。', '将 EMA(12) 与 EMA(26) 在初次与 ATR(26) 有共同输出的时点各自初始化，取 100×价格 EMA 差/ATR(26)，零波幅或有效零差时取零。信号为主线的 EMA(9)，第三列为主线减信号。', 35, POINTS, (0,0,0)),
    'MASSI': ('用单层与双层区间平滑的比值检测振幅变化。', '对高低差连续做两层 EMA(9)。将第一层除以第二层，双层均平时单期取 1。对近 25 个比值求和。', 41, '无量纲', (25,)),
    'PSO': ('把平滑后的随机指标压缩成有界振荡值。', '用 8 根高低范围计算快 K，平价 K＝50。对 0.1×(K−50) 连做两次 EMA(5)，设所得值为 z，输出 (exp(z)−1)/(exp(z)＋1)。', 16, '无量纲，范围 −1 至 1', (0,)),
    'RVI': ('度量波动在价格上涨与下跌方向的相对占比。', '用近 10 根收盘总体标准差，按当期收盘涨跌放入正、负两侧，平收不放入。两侧分别 Wilder(14) 平滑。输出 100×正波动/(正加负)，两侧均零取 50。', 23, POINTS, (50,)),
    'RVIR': ('分别统计高价和低价的波动方向并综合。', '在最高价、最低价两条序列上分别按 RVI 的 10 根标准差与 Wilder(14) 规则计算方向波动占比，再取两项均值。', 23, POINTS, (50,)),
    'SMI': ('衡量收盘在近期高低区间中点附近的平滑偏移。', '13 根高低区间算收盘距中点及全宽。分别先 EMA(25) 再 EMA(2)，用 200×平滑偏移/平滑全宽计算主线，零宽取 0。信号为主线 EMA(9)。', 46, POINTS, (0,0)),
    'T3': ('通过 Tillson 的六层指数均线增强平滑。', '每层长度 5，体积系数 v＝0.7。定义 G(x)＝(1＋v)×EMA(x)−v×EMA(EMA(x))，重复应用三次。六层首值分别由自身首窗口均值得到。', 25, PRICE, (83,)),
    'VIDYA': ('用近期方向动量强度动态调节指数均线速度。', '以首收盘起算。基础系数为 2/(12＋1)，乘以最近最多 9 段 unsmoothed CMO 的绝对值比例 |涨幅和−跌幅和|/(涨幅和＋跌幅和)。平价系数为 0，首正式输出等 9 段。', 10, PRICE, (83,)),
    'WAVETREND': ('用典型价格相对近期偏离的平滑值构造振荡器与信号。', '典型价的 EMA(10) 为中心，再对绝对偏离计算 EMA(10)。以 (典型价−中心)/(0.015×平滑偏离) 得到标准化序列，零偏离取 0。主线为该序列 EMA(21)，信号为主线 SMA(4)。', 42, POINTS, (0,0)),
    'ZIGZAG': ('按价格相对极值的反转幅度追踪当前波段。', '从第一根低价和下行状态起算。下行中高价离低点至少 5% 且相隔至少 1 根后转上行，上行中低价离高点至少 5% 后按同一间隔规则转下行。否则按当前方向更新极值。输出当时可知的极值价格、方向及从起点编号的极值位置。', 2, PRICE+'、整数方向及整数位置', None),
}

NATIVE = {
    'v5': module('_ref_rec_v5',STAGE/'A_复合时序与Hilbert组件_v5/oracle.py'),
    'v6': module('_ref_rec_v6',STAGE/'A_剩余18与非close接口_v6/oracle.py'),
    'v7': module('_ref_rec_v7',STAGE/'A_多字段48技术组件_v7/oracle.py'),
}
WITH_V6 = {'CRSI','DOSC','RVI','VIDYA'}


def oracle(name,bars):
    f = PROFILES[name]
    columns = {k: [r['fields'][k]['value'] for r in bars] for k in ('close','high','low','open','volume')}
    first = RULES[name][2]
    params = f['parameter_values']
    if name in WITH_V6:
        begin,values = NATIVE['v6'].series(name.lower(),columns['close'],params,first-1,'RECURSIVE')
    elif name=='T3':
        begin,values = NATIVE['v5'].series(name.lower(),columns['close'],params,first-1,'RECURSIVE')
    else:
        begin,values = NATIVE['v7'].series(name.lower(),columns,params,first-1,'RECURSIVE')
    assert begin==first-1 and len(values)==len(bars)-begin, (name,begin,len(values),len(bars))
    return tuple(int(x) if c['scalar_type']=='integer' else float(x) for x,c in zip(values[-1],f['output_mapping']))


def boundaries(name,base,symbol,t,rows,numbers,fixtures):
    if name!='ZIGZAG':
        return {}
    case = deepcopy(base)
    bars = [r for r in case['context']['rows'] if r['security_id']==symbol]
    for i,row in enumerate(bars):
        pos = i%32
        center = 100.+min(pos,32-pos)
        for f,add in [('high',.25),('low',-.25),('open',0.),('close',0.)]:
            row['fields'][f]['value'] = center+add
    points = {}
    flags = set()
    for i in (4,9,15,25,33,49,57):
        expected = oracle(name,bars[:i+1])
        flags.add(expected[1])
        assert expected[-1]<=i,expected
        points[str(i)] = dict(expected=expected,actual=numbers(rows(case,i),expected))
    assert flags=={-1,1}
    return {'swing_reversal_and_observed_pivot_index':points}


def main():
    global PROFILES
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    PROFILES = {name:bindings['TALIB::'+name] for name in RULES}
    definitions = check_group('S03',bindings,RULES,oracle,boundaries,{'ERI','GATOR','KVO','SMI','WAVETREND'})
    assert len(definitions)==len(RULES)
    for name,d in definitions.items():
        short = name.removeprefix('TALIB::')
        d['independent_numeric_reference'] = str(
            STAGE/('A_剩余18与非close接口_v6' if short in WITH_V6 else
                   'A_复合时序与Hilbert组件_v5' if short=='T3' else 'A_多字段48技术组件_v7')/'oracle.py'
        )
    (HERE/'递归复合19_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
