"""Independently check common indicators through the frozen bounded routes."""
from copy import deepcopy
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import fsum, isclose, sqrt
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
STAGE = HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
sys.path.insert(0,str(HERE.parents[1]/'因子定义修正'))
from current import calculate_corrected, close_ratios

PRICE = '拆股调整后美元／股'
POINTS = '无量纲点数'
PERCENT = '百分数'
# purpose, exact default formula, minimum bars, unit, flat prices with nonzero volume
RULES = {
    'RSI': ('用涨跌幅度衡量价格动量。', '14 段收盘价变化的正、负幅度分别做 Wilder 平滑，初值为均值，此后新变化权重为 1/14。输出 100×平均涨幅/(平均涨幅+平均跌幅)。全平为 50，单边涨为 100，单边跌为 0。', 15, POINTS, (50,)),
    'MA': ('按指定算法平滑收盘价。', '默认类型 0 为 SMA，取近 30 根收盘价等权均值。算法类型及窗口是配置，可与不同交易软件的默认值有别。', 30, PRICE, (83,)),
    'SMA': ('平滑收盘价，为趋势提供基线。', '取近 30 根收盘价等权均值。', 30, PRICE, (83,)),
    'EMA': ('用较高的近期权重平滑收盘价。', '以首 30 根收盘价均值为初值，每多一根以 2/31 对新值加权，旧值权重 29/31。', 30, PRICE, (83,)),
    'WMA': ('用线性递增的近期权重平滑收盘价。', '近 30 根收盘价由旧到新权重为 1、2、…、30，再除以权重和 465。', 30, PRICE, (83,)),
    'MACD': ('衡量快慢价格趋势之间的差以及差的变化。', '在第 26 根对齐 EMA(12) 和 EMA(26) 的初值，分别取此前相应长度的收盘均值，按 2/13 和 2/27 递推。快减慢为 DIF，DIF 的 9 周期 EMA 为信号，柱值为 DIF 减信号，倍率为 1。', 34, PRICE, (0,0,0)),
    'MACDFIX': ('衡量固定快慢系数的趋势差。', '快慢分别由 12／26 根收盘价均值在第 26 根对齐初始化，使用固定递推系数 0.15／0.075，快减慢得 DIF。信号为 DIF 的 9 周期 EMA，柱为 DIF 减信号。', 34, PRICE, (0,0,0)),
    'MACDEXT': ('允许分别选择快、慢及信号均线类型的 MACD。', '这里的三种类型均为 0，即 SMA。DIF＝SMA(12)−SMA(26)，信号＝DIF 的 SMA(9)，柱值＝DIF−信号。', 34, PRICE, (0,0,0)),
    'BBANDS': ('用历史价格波动构造上下轨。', '中轨为近 20 根收盘价的 SMA，上／下轨为中轨加／减 2 倍同一窗口总体标准差，方差除以 20。平价窗口三轨重合。', 20, PRICE, (83,83,83)),
    'ATR': ('以包含跳空的价格区间衡量波动幅度。', '真实波幅取当日高低差及高／低各距前收盘绝对差三者最大值。首 14 段真实波幅取均值，此后 Wilder 递推，新值权重 1/14。', 15, PRICE, (0,)),
    'NATR': ('把 ATR 换算为便于跨价格比较的百分比。', '14 期 ATR 除以当期收盘价后乘 100。作者计算源码对零价给 0，项目将非正收盘列为无效输入。', 15, PERCENT, (0,)),
    'TRANGE': ('单期衡量包含跳空的真实价格范围。', '取高减低、高减前收盘的绝对值、低减前收盘的绝对值三者最大。只用当期高低及上一根收盘。', 2, PRICE, (0,)),
    'STOCH': ('用平滑后的随机指标衡量收盘在近期价格范围中的位置。', '先按 5 根最高价和最低价计算 100×(现收−最低)/(最高−最低)，空幅取 0。慢 K 为该值的 SMA(3)，慢 D 为慢 K 的 SMA(3)。', 9, POINTS, (0,0)),
    'STOCHF': ('以原始随机指标和它的信号线衡量收盘位置。', '快 K 用 5 根高低范围计算 100×(现收−最低)/(最高−最低)，空幅取 0。快 D 为快 K 的 SMA(3)。', 7, POINTS, (0,0)),
    'STOCHRSI': ('衡量 RSI 在它自身近期振荡范围内的位置。', '对 RSI(14) 做 5 期快随机指标，由这 5 个 RSI 值取高低并归一化至 100，空幅取 0。第二列为快 K 的 SMA(3)。', 21, POINTS, (0,0)),
    'KDJ': ('用平滑随机指标及其放大值衡量波段动量。', '用近 9 根高低范围计算 RSV，空幅为 0。K＝RMA(3) 的 RSV，D＝RMA(3) 的 K。各用首三个有效输入的均值起算，此后新值权重 1/3。J＝3K−2D，J 可低于 0 或高于 100。', 13, POINTS, (0,0,0)),
    'OBV': ('按收盘涨跌方向累计成交量。', '以第一根的成交量起算，收盘上涨则加当期成交量，下跌则减，平收不变。', 1, '拆股调整后股数', None),
    'MFI': ('结合方向和成交量衡量相对资金流。', '典型价格＝(高+低+收)/3，按其相较前值涨跌，将当期典型价格×成交量分入 14 期正负流量。近似相等按作者相对阈值计零流量。输出 100×正流量/(正流量+负流量)，无流量时为 0。', 15, POINTS, (0,)),
    'CCI': ('衡量典型价格偏离近期均值的程度。', '计算近 14 根典型价格 (高+低+收)/3 的均值及平均绝对偏差。输出 (当期典型价格−均值)/(0.015×平均绝对偏差)，零偏差输出 0。', 14, POINTS, (0,)),
    'WILLR': ('表示收盘相距近期最高价的相对位置。', '用近 14 根日线，输出 −100×(最高−当期收盘)/(最高−最低)。空幅为 0，一般范围 −100 到 0。', 14, POINTS, (0,)),
    'ROC': ('衡量收盘价在固定期限内的变化率。', '100×(当前收盘/10 根之前的收盘−1)。两个收盘端点为必需输入，项目要求端点价格为正。', 11, PERCENT, (0,)),
    'ROCP': ('衡量收盘价的固定期限小数收益。', '按作者数值顺序用 (当前收盘−10 根前收盘)/10 根前收盘，表示小数变化率。', 11, '无量纲小数', (0,)),
    'ROCR': ('衡量当前收盘相对于固定期限前收盘的比值。', '当前收盘/10 根前收盘。收盘没有变化时为 1。', 11, '无量纲比值', (1,)),
    'ROCR100': ('把固定期限收盘比值换算成以 100 为基准的尺度。', '100×(当前收盘/10 根前收盘)。收盘没有变化时为 100。', 11, '无量纲比值乘 100', (100,)),
    'MOM': ('衡量收盘价在固定期限内的绝对变化。', '当前收盘减 10 根之前的收盘。两个收盘端点为必需输入。', 11, PRICE, (0,)),
    'ICHIMOKU': ('用多尺度的价格区间中轴描述趋势。', '转换线、基准线分别为 9／26 期最高和最低的中点，先行 A 为这两线的均值，先行 B 为 52 期高低中点。项目按计算日输出四列，图表可将 A/B 向右显示 26 根，输入只看到计算日，本字段集无迟行线。', 52, PRICE, (83,83,83,83)),
}
PRECISION_VARIANTS = {'SMA', 'MACD', 'MACDFIX', 'MACDEXT'}
RETURN_RATIOS = {'ROC','ROCP','ROCR','ROCR100'}


def mean(values):
    return fsum(values)/len(values)


def smooth(values, n, weight):
    level = mean(values[:n])
    outputs = [level]
    for value in values[n:]:
        level += weight * (value - level)
        outputs.append(level)
    return outputs


def rsi(close):
    moves = [b-a for a,b in zip(close,close[1:])]
    gains = smooth([max(0,d) for d in moves],14,1/14)
    losses = smooth([max(0,-d) for d in moves],14,1/14)
    return [100*g/(g+l) if g+l else 50 for g,l in zip(gains,losses)]


def stochastic(high, low, close, n):
    outputs = []
    for i in range(n-1,len(close)):
        top, bottom = max(high[i-n+1:i+1]), min(low[i-n+1:i+1])
        outputs.append(100*(close[i]-bottom)/(top-bottom) if top>bottom else 0)
    return outputs


def expected(name, bars):
    close, high, low, volume = ([row['fields'][field]['value'] for row in bars] for field in ('close','high','low','volume'))
    if name=='RSI':
        return (rsi(close)[-1],)
    if name in ('MA','SMA','EMA','WMA'):
        window = close[-30:]
        if name=='EMA':
            return (smooth(close,30,2/31)[-1],)
        if name=='WMA':
            return (fsum(i*c for i,c in enumerate(window,1))/465,)
        return (mean(window),)
    if name in ('MACD','MACDFIX','MACDEXT'):
        if name=='MACDEXT':
            diffs = [mean(close[i-11:i+1])-mean(close[i-25:i+1]) for i in range(len(close)-9,len(close))]
            signal = mean(diffs)
        else:
            fast = smooth(close[14:],12,.15 if name=='MACDFIX' else 2/13)
            slow = smooth(close,26,.075 if name=='MACDFIX' else 2/27)
            diffs = [f-s for f,s in zip(fast,slow)]
            signal = smooth(diffs,9,2/10)[-1]
        return diffs[-1],signal,diffs[-1]-signal
    if name=='BBANDS':
        window = close[-20:]
        mid = mean(window)
        distance = 2*sqrt(mean([(p-mid)**2 for p in window]))
        return mid+distance,mid,mid-distance
    if name in ('ATR','NATR','TRANGE'):
        ranges = [max(h-l,abs(h-c),abs(l-c)) for h,l,c in zip(high[1:],low[1:],close[:-1])]
        if name=='TRANGE':
            return (ranges[-1],)
        atr = smooth(ranges,14,1/14)[-1]
        return (100*atr/close[-1] if name=='NATR' else atr,)
    if name in ('STOCH','STOCHF','STOCHRSI','KDJ'):
        if name=='STOCHRSI':
            values = rsi(close)
            high = low = close = values
        raw = stochastic(high,low,close,9 if name=='KDJ' else 5)
        if name=='KDJ':
            k = smooth(raw,3,1/3)
            d = smooth(k,3,1/3)[-1]
            return k[-1],d,3*k[-1]-2*d
        k = [mean(raw[i-2:i+1]) for i in range(2,len(raw))] if name=='STOCH' else raw
        return k[-1],mean(k[-3:])
    if name=='OBV':
        return (volume[0]+sum(v*((b>a)-(b<a)) for a,b,v in zip(close,close[1:],volume[1:])),)
    if name in ('MFI','CCI'):
        tp = [(h+l+c)/3 for h,l,c in zip(high,low,close)]
        if name=='CCI':
            center = mean(tp[-14:])
            mad = mean([abs(x-center) for x in tp[-14:]])
            return ((tp[-1]-center)/(.015*mad) if mad else 0,)
        signed = [(c*v if c>p else -c*v if c<p else 0) for p,c,v in zip(tp[-15:-1],tp[-14:],volume[-14:])]
        total = fsum(map(abs,signed))
        return (100*fsum(x for x in signed if x>0)/total if total else 0,)
    if name=='WILLR':
        top,bottom = max(high[-14:]),min(low[-14:])
        return (-100*(top-close[-1])/(top-bottom) if top>bottom else 0,)
    if name=='ROC':
        return (100*(close[-1]/close[-11]-1),)
    if name=='ROCP':
        return ((close[-1]-close[-11])/close[-11],)
    if name=='ROCR':
        return (close[-1]/close[-11],)
    if name=='ROCR100':
        return (100*close[-1]/close[-11],)
    if name=='MOM':
        return (close[-1]-close[-11],)
    if name=='ICHIMOKU':
        tenkan,kijun,span_b = [(max(high[-n:])+min(low[-n:]))/2 for n in (9,26,52)]
        return tenkan,kijun,(tenkan+kijun)/2,span_b
    raise ValueError(name)


def module(name, path):
    spec = spec_from_file_location(name,path)
    result = module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def select(data, t, symbol):
    c = data['calendar'][t]
    data['schedules'] = [dict(period_id=c['date'][:7].replace('-',''), index=t, signal_at=c['ready_at'], output_ids=[symbol])]


def check_group(group, bindings, rules=RULES, oracle=expected, extra_checks=None, precision=PRECISION_VARIANTS):
    recursive = group=='S03'
    folder = STAGE/('B_递归77共享上下文_v28' if recursive else 'C_有限窗口135共享上下文_v39')
    sys.path.insert(0,str(folder))
    component, fixtures = [module(f'_priority_{name}',folder/f'{name}.py') for name in ('component','fixtures')]
    nmonths = max(5,(max(r[2] for r in rules.values())+17)//16)
    base = fixtures.fixture(nmonths)
    context = base['context'] if recursive else base
    symbol = context['ids'][0]
    bars = [r for r in context['rows'] if r['security_id']==symbol]
    report = {}
    for name,(purpose,formula,first,unit,flat_expected) in rules.items():
        sid = 'TALIB::'+name
        binding = bindings[sid]
        if binding['group']!=group:
            continue
        assert binding['minimum_window_or_prefix'] in (None,first), (sid,binding['minimum_window_or_prefix'],first)
        components = [r['project'] for r in binding['output_mapping']]
        request = component.request(sid)

        def rows(data, t):
            select(data['context'] if recursive else data,t,symbol)
            if sid in close_ratios.SOURCES:
                context = component.Context(data)
                context.reset(symbol,data['schedules'][0])
                result = calculate_corrected(sid,context)
                assert result['project_version']==close_ratios.VERSION
                status = {'FINITE':'VALID','SOURCE_NULL':'NULL','HELD':'HELD'}[result['status']]
                return [dict(component_id=sid,raw=result['raw'],status=status,reason_codes=[result['reason']],
                             dependency_locators=list(context.refs.values()))]
            got = {row['component_id']:row for row in component.calculate(request,data)['rows']}
            assert set(got)==set(components), (sid,set(got),components)
            return [got[k] for k in components]

        def numbers(got, target):
            assert len(got)==len(target)
            for row, value, output in zip(got,target,binding['output_mapping']):
                if value is None:
                    assert row['status']=='HELD' and row['raw'] is None,(sid,row['status'],row['raw'])
                    continue
                if output['scalar_type']=='integer':
                    assert type(row['raw']) is int and row['raw']==value,(sid,row['raw'],value)
                assert row['status']=='VALID' and isclose(row['raw'],value,rel_tol=1e-11,abs_tol=1e-9),(sid,row['component_id'],row['status'],row['raw'],value,row['reason_codes'])
            return [r['raw'] for r in got]

        comparisons = []
        middle = max(first+5,len(bars)-17)
        for t in sorted({first-1,first,middle,len(bars)-1}):
            expected_values = oracle(name,bars[:t+1])
            got = rows(base,t)
            comparisons.append(dict(bars=t+1,expected=expected_values,actual=numbers(got,expected_values)))
        boundary = {}
        if first>1:
            got = rows(base,first-2)
            assert all(r['status']=='NULL' and r['raw'] is None for r in got), (sid,got)
            boundary['insufficient'] = dict(bars=first-1,status='NULL')
        t = len(bars)-1
        last = rows(base,t)
        ix, field = max((int(locator.split(':')[-2]),locator.split(':')[-1]) for locator in last[0]['dependency_locators'])
        for label,status in [('known_missing','NULL'),('unknown','HELD'),('late','HELD')]:
            case = deepcopy(base)
            cell = fixtures.cell(case,symbol,ix,field)
            if label=='known_missing':
                cell.update(state='SOURCE_NULL',value=None)
            elif label=='unknown':
                cell['state'] = 'UNKNOWN'
            else:
                cell['available_at'] = '2099-12-31T00:00:00Z'
            got = rows(case,t)
            assert all(r['status']==status and r['raw'] is None for r in got),(sid,label,[(r['status'],r['raw'],r['reason_codes']) for r in got])
            boundary[label] = dict(field=field,index=ix,status=status)
        flat = deepcopy(base)
        for r in (flat['context'] if recursive else flat)['rows']:
            for field in ('open','high','low','close'):
                r['fields'][field]['value'] = 83.
        flat_bars = [r for r in (flat['context'] if recursive else flat)['rows'] if r['security_id']==symbol]
        target = flat_expected if flat_expected is not None else oracle(name,flat_bars)
        flat_result = rows(flat,t)
        boundary['flat'] = dict(expected=target,actual=numbers(flat_result,target))
        if any(value is None for value in target):
            boundary['flat']['statuses'] = [r['status'] for r in flat_result]
        if name in RETURN_RATIOS | {'MOM'}:
            case = deepcopy(base)
            fixtures.cell(case,symbol,t-4,'close').update(state='SOURCE_NULL',value=None)
            boundary['unneeded_interior'] = dict(status='VALID',actual=numbers(rows(case,t),expected(name,bars[:t+1])))
            if sid in close_ratios.SOURCES:
                legacy = component.calculate(request,base)['rows'][0]
                assert legacy['status']=='VALID' and legacy['raw']==rows(base,t)[0]['raw']
                try:
                    component.calculate(request,case)
                except TypeError as error:
                    boundary['old_entry_interior_exception'] = str(error)
                else:
                    raise AssertionError(f'Expected documented old-entry defect: {sid}')
        if name in RETURN_RATIOS | {'NATR'}:
            case = deepcopy(base)
            fixtures.cell(case,symbol,t if name=='NATR' else t-10,'close')['value'] = 0.
            got = rows(case,t)
            assert all(r['status']=='NULL' and r['raw'] is None for r in got),(sid,'zero_price',got)
            boundary['zero_price'] = dict(status='NULL')
        if name=='RSI':
            for direction in (1,-1):
                case = deepcopy(base)
                for r in case['context']['rows']:
                    prices = dict(open=100,high=100.5,low=99.5,close=100)
                    for field, value in prices.items():
                        r['fields'][field]['value'] = float(value+direction*r['index']/4)
                target = (100,) if direction==1 else (0,)
                boundary['rising' if direction==1 else 'falling'] = dict(expected=target,actual=numbers(rows(case,t),target))
        conventions = []
        if recursive:
            assert binding['fixed_seed_start']
            conventions.append(f'项目递归状态从 {binding["fixed_seed_start"]} 固定种子起算，月度只取日线结果，遇已知缺项输出缺失且不重启状态。')
        if extra_checks:
            boundary.update(extra_checks(name,base,symbol,t,rows,numbers,fixtures))
        if boundary.get('all_volume_zero',{}).get('status')=='HELD':
            conventions.append('零成交量分母的非有限结果按项目质量口径暂缓输出。')
        if any(value is None for value in target):
            conventions.append('分母退化所得非有限值按项目质量口径暂缓输出。')
        if name in precision:
            conventions.append('本地使用既有同数学定义的稳定精度实现，浮点结果按容差复核。')
        if name in RETURN_RATIOS:
            conventions.append('项目将零基价视为无效并保留缺失，作者原始函数对零分母返回 0。')
        if sid in close_ratios.SOURCES:
            conventions.append('当前入口只读取作者公式所需的两个端点，修正中间缺价导致的旧入口报错。')
        if name=='ICHIMOKU':
            conventions.append('采用四列按计算日发布的口径，图表显示位移独立于因子可用时间。')
        version = close_ratios.VERSION if sid in close_ratios.SOURCES else binding['effective_project_version']
        note = (f'V1.2 定义验收。{formula} 采用固定版 TA-Lib 默认配置，至少 {first} 根日线，使用评分时点已知的拆股调整口径。'
                f'输出单位为{unit}。所需字段明确缺失时输出缺失，状态未知或晚到时暂缓。'
                + ''.join(conventions) + f'版本 <code>{version}</code>。[作者源码]({binding["official_formula"]})。')
        report[sid] = dict(purpose=purpose,formula=formula,start_bars=first,output_unit=unit,author=binding['official_formula'],
            authority_parameters=binding['official_parameters'],parameter_values=binding['parameter_values'],
            route_version=version,bound_frozen_route_id=binding['route_id'],field_roles=binding['actual_market_fields'],
            source_to_local_output=binding['output_mapping'],checks=comparisons,boundary=boundary,conventions=conventions,
            status='VERIFIED_WITH_PROJECT_CONVENTION' if conventions else 'VERIFIED_AUTHORITY_ALIGNED',cloud_note=note)
        if sid in close_ratios.SOURCES:
            report[sid]['current_entry'] = '因子定义修正/current.py:calculate_corrected'
            report[sid]['supersedes_in_current_research'] = binding['effective_project_version']
        print(sid,flush=True)
    return report


def main():
    bindings = json.loads((HERE/'非形态155_官方参数与实际绑定核对.json').read_text())['rows']
    definitions = {}
    for group in ('S01','S03'):
        definitions.update(check_group(group,bindings))
    assert len(definitions)==len(RULES)
    (HERE/'常见指标26_当前权威定义.json').write_text(json.dumps(
        dict(definitions=definitions,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
