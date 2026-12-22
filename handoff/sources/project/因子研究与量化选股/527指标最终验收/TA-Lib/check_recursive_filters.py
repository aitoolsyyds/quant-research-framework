"""Verify recursive frequency filters and certified oscillator definitions."""
import json

from check_priority_indicators import HERE, STAGE, POINTS, PRICE, check_group, module

HILBERT = '以四期线性加权价格为输入，依 Hilbert 四抽头算去趋势与相位分量。四抽头权重为 0.0962、0.5769、−0.5769、−0.0962，对应滞后 0、2、4、6，并用前周期×0.075＋0.54 调整。'
PHASE = '在按平滑周期取整的窗口中，对平滑价格做正弦与余弦投影，再求相角，按作者公式补偿加权均线延迟并归并角域。'
PHASE_HOLDS = {'HT_DCPHASE','HT_SINE','HT_TRENDMODE'}
SWAK = '默认周期 P＝20。二阶递推的前值系数是 2(1−α) 与 −(1−α)²。设 b＝2.415×2sin²(π/P)，α＝√(b²＋2b)−b。'
RULES = {
    'HT_DCPERIOD': ('估计价格序列的主导周期长度。', HILBERT+'对相邻复振幅估计实部与虚部的相位变化，换算一周所需根数。按前周期的 0.67 至 1.5 倍及 6 至 50 根限制周期，再经新状态权重 0.20 和 0.33 的两层递推，输出第二层。', 33, '日线根数', None),
    'HT_DCPHASE': ('估计主导周期的当前相位。', HILBERT+PHASE+'两投影均精确为零时，项目将相位标为未定义并暂缓。', 64, '度', (None,)),
    'HT_PHASOR': ('输出来自去趋势价格的同相与正交分量。', HILBERT+'同相 I1 是去趋势值滞后 3 根，正交 Q1 是在去趋势序列上用同一四抽头及周期系数变换。', 33, PRICE, None),
    'HT_SINE': ('把主导周期相位转换为正弦和领先正弦两条线。', PHASE+'两列分别为 sin(相位) 和 sin(相位＋45°)。项目在输入相位未定义或无法认证时暂缓。', 64, '无量纲', (None,None)),
    'HT_TRENDLINE': ('使用估计的主导周期动态平滑价格水平。', HILBERT+'按平滑周期的最近整数取该长度的收盘均值，再将其当前及前 3 个值按 4、3、2、1 加权除以 10。', 64, PRICE, None),
    'HT_TRENDMODE': ('读出趋势模式与周期模式的整数标志。', PHASE+'两正弦线交叉重置计数，计数不足半周期或相位按周期速度推进时判 0。平滑价格偏离趋势线达 1.5% 时覆盖为 1。1 表示趋势，0 表示周期。状态分支无法认证时暂缓。', 64, '整数 0 或 1', (None,)),
    'MAMA': ('使用相位变化动态调整两条平滑价格线。', HILBERT+'相角用 Q1/I1，按前相位减当前相位得到 Δ 并以下限 1 截断。α＝max(0.05,0.5/Δ)。MAMA 用 α 混合当期价格与旧值，FAMA 用 α/2 混合当期 MAMA 与旧 FAMA。', 33, PRICE, None),
    'SSF': ('以二阶 Ehlers 滤波平滑价格。', '周期 P＝10，r＝exp(−1.414×3.14159/P)。前两输出系数 a1＝2r cos(1.414π/P)、a2＝−r²。新输入项＝(1−a1−a2)×(当期收盘＋前收)/2。前三个状态由输入价格起算。', 10, PRICE, (83,)),
    'SWAK_2PHP': ('以二阶高通保留价格的短周期变化。', SWAK+'输入项为 (1−α/2)²×(当期收盘−2×前收＋前两根收盘)。输出状态从零开始，缺少的起始滞后价用首价。', 1, PRICE, (0,)),
    'SWAK_BP': ('使价格在中心周期附近的成分通过。', 'P＝20、带宽参数 δ＝0.1。令 θ＝4πδ/P，a＝(1−sin θ)/cos θ。递推前两项系数为 cos(2π/P)×(1＋a) 和 −a。输入项为 (1−a)×(当期收盘−前两根收盘)/2，起始输出状态为零。', 1, PRICE, (0,)),
    'SWAK_BUTTER': ('用二阶 Butterworth 低通平滑高频变化。', SWAK+'输入项为 α²×(当期收盘＋2×前收＋前两根收盘)/4，起始前价及输出状态均用首价。', 1, PRICE, (83,)),
    'SWAK_GAUSS': ('用两级等系数低通获得较平滑的价格序列。', SWAK+'输入项是 α²×当期收盘。起始输出状态用首价。', 1, PRICE, (83,)),
    'SWAK_HP': ('用单阶高通削弱价格的慢变部分。', '设 h＝π/20，α＝2sin(h)×(cos(h)−sin(h))/(1−2sin²(h))。输出＝(1−α)×前输出＋(1−α/2)×(当期收盘−前收)，首状态为零。', 1, PRICE, (0,)),
    'STC': ('在 MACD 趋势差上连续做两次随机归一以衡量趋势循环。', 'EMA(23) 与 EMA(50) 在慢线首次有效时对齐起算。按 10 根范围做随机归一，零范围沿用前归一值，随后用 0.5 平滑并以首值初始化。对所得序列再做一次同样变换。项目用精确有理单位和输出区间证书。', 68, POINTS, (0,)),
}

V5 = module('_ref_filter_v5',STAGE/'A_复合时序与Hilbert组件_v5/oracle.py')
V6 = module('_ref_filter_v6',STAGE/'A_剩余18与非close接口_v6/oracle.py')
V6_IDS = PHASE_HOLDS | {'MAMA','HT_TRENDLINE','STC'}


def oracle(name,bars):
    profile = PROFILES[name]
    first = RULES[name][2]
    close = [r['fields']['close']['value'] for r in bars]
    reference = V6 if name in V6_IDS else V5
    begin,values = reference.series(name.lower(),close,profile['parameter_values'],first-1,'RECURSIVE')
    assert begin==first-1 and len(values)==len(bars)-begin,(name,begin,len(bars))
    return tuple(int(x) if o['scalar_type']=='integer' else float(x) for x,o in zip(values[-1],profile['output_mapping']))


def main():
    global PROFILES
    source = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    PROFILES = {name:source['TALIB::'+name] for name in RULES}
    precision = PHASE_HOLDS | {'HT_PHASOR','MAMA','STC'}
    definitions = check_group('S03',source,RULES,oracle,precision=precision)
    assert len(definitions)==len(RULES)
    for sid,definition in definitions.items():
        name = sid.removeprefix('TALIB::')
        definition['independent_numeric_reference'] = (V6 if name in V6_IDS else V5).__file__
    (HERE/'递归周期与滤波14_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
