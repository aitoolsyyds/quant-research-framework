"""Check the OSAP monthly return windows and two daily-return aggregations."""
import ast
from calendar import monthrange
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction as F
from hashlib import sha256
import json
from math import isclose, prod, sqrt
from zipfile import ZipFile

from check_market_definitions import AUTHORITY, COMMIT, FACTORS, HERE, PREFIX, ROOT, STAGE, load, make_rows

PRODUCT = {
    'IntMom': list(range(7,13)), 'LRreversal': list(range(13,37)), 'MRreversal': list(range(13,19)),
    'Mom12m': list(range(1,12)), 'Mom6m': list(range(1,6)),
}
SINGLE = {'MomSeasonShort':[11], 'STreversal':[0]}
SAME_SEASON = {
    'MomSeason':[23,35,47,59], 'MomSeason06YrPlus':list(range(71,121,12)),
    'MomSeason11YrPlus':list(range(131,181,12)), 'MomSeason16YrPlus':list(range(191,241,12)),
}
OTHER_SEASON_RANGES = {
    'Mom12mOffSeason':(1,11), 'MomOffSeason':(12,60), 'MomOffSeason06YrPlus':(60,120),
    'MomOffSeason11YrPlus':(120,180), 'MomOffSeason16YrPlus':(180,240),
}
OTHER_SEASON = {k:[v for v in range(a,b) if (v+1)%12!=0] for k,(a,b) in OTHER_SEASON_RANGES.items()}
WINDOWS = PRODUCT | SINGLE | SAME_SEASON | OTHER_SEASON
DAILY = {'MaxRet','ReturnSkew'}


def author_lags(name,source):
    if name=='STreversal':
        assert '.fill_null(0)' in source and '.alias("STreversal")' in source
        return [0]
    tree = ast.parse(source)
    literals = {}
    for node in ast.walk(tree):
        if not isinstance(node,ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target,ast.Tuple) and [v.id for v in target.elts if isinstance(v,ast.Name)]==['lag_start','lag_end']:
                literals['lag_start'],literals['lag_end'] = ast.literal_eval(node.value)
            if isinstance(target,ast.Name) and target.id in {'lag_start','lag_end','lag_periods','years_range'}:
                try:
                    literals[target.id] = ast.literal_eval(node.value)
                except ValueError:
                    if isinstance(node.value,ast.Call) and isinstance(node.value.func,ast.Name) and node.value.func.id=='list':
                        arg = node.value.args[0]
                        if isinstance(arg,ast.Call) and isinstance(arg.func,ast.Name) and arg.func.id=='range':
                            literals[target.id] = list(range(*(ast.literal_eval(v) for v in arg.args)))
    if name in SAME_SEASON:
        assert 'retTemp1' in source and '.notna().sum(axis=1)' in source
        return literals['lag_periods']
    if name in OTHER_SEASON_RANGES:
        assert '(lag + 1) % 12 != 0' in source and '.mean(axis=1)' in source
        if name=='Mom12mOffSeason':
            a,b = 1,11
        else:
            assert 'lag_start = (years_range[0] - 1) * 12' in source and 'lag_end = years_range[1] * 12' in source
            a,b = (literals['years_range'][0]-1)*12,literals['years_range'][1]*12
        return [v for v in range(a,b) if (v+1)%12!=0]
    lag_calls = [node for node in ast.walk(tree) if isinstance(node,ast.Call)
                 and isinstance(node.func,ast.Name) and node.func.id=='stata_multi_lag']
    found = next(c.args[4] for c in lag_calls if len(c.args)>=5 and isinstance(c.args[3],ast.Constant) and c.args[3].value=='ret')
    if isinstance(found,ast.List):
        return ast.literal_eval(found)
    assert isinstance(found,ast.Call) and found.func.id=='list'
    arg = found.args[0]
    assert isinstance(arg,ast.Call) and arg.func.id=='range'
    return list(range(*(ast.literal_eval(v) for v in arg.args)))


def synthetic(native,start=1998,month_days=20):
    out = make_rows(native,base_year=start)
    for i,r in enumerate(out):
        price = 50.+i/64+((i*i+i*13)%79)/8
        r.update(open=price-.125,high=price+.25,low=price-.25,close=price,
                 closeadj=price*1.25,closeunadj=price*2,volume=1250.+i%40)
    anchor = deepcopy(out[-1])
    out = [r for r in out if r['session_date'].month!=12 or r['session_date'].year!=2020]
    for i in range(1,min(month_days,monthrange(2020,12)[1])+1):
        price = 88.+(i*i*3%53)/8
        r = dict(anchor,session_date=date(2020,12,i),close=price,closeadj=price*1.25,closeunadj=price*2,
                 high=price+1.,low=price-1.,open=price-.125,volume=1200.+i)
        out.append(r)
    for i,r in enumerate(out):
        nxt = out[i+1]['session_date'] if i+1<len(out) else date(2021,1,4)
        clock = datetime.combine(nxt,datetime.min.time(),timezone.utc)+timedelta(hours=21)
        r.update(assumed_available_at=clock,calendar_assumed_available_at=clock)
    return out


def mindex(d):
    return 12*d.year+d.month


def monthly_values(data):
    prices = {mindex(r['session_date']):F(r['closeadj']) for r in data}
    return {m:val/prices[m-1]-1 for m,val in prices.items() if m-1 in prices}


def expectation(name,data,lags):
    if name in WINDOWS:
        m = mindex(data[-1]['session_date'])
        monthly = monthly_values(data)
        values = [monthly.get(m-k) for k in lags]
        if name in PRODUCT:
            return None if None in values else float(prod(1+v for v in values)-1)
        if name in SINGLE:
            return None if values[0] is None else float(values[0])
        usable = [v for v in values if v is not None]
        return float(sum(usable)/len(usable)) if usable else None
    daily = [F(b['closeadj'])/F(a['closeadj'])-1 for a,b in zip(data,data[1:]) if b['session_date']>=date(2020,12,1)]
    if name=='MaxRet':
        return float(max(daily))
    if len(daily)<15:
        return None
    mu = sum(daily)/len(daily)
    second = sum((v-mu)**2 for v in daily)/len(daily)
    third = sum((v-mu)**3 for v in daily)/len(daily)
    return float(third)/(float(second)*sqrt(float(second))) if second else None


def lag_text(name,lags):
    if name=='STreversal':
        return '当月'
    if name=='MomSeasonShort':
        return '滞后 11 个月'
    if name in OTHER_SEASON_RANGES and name!='Mom12mOffSeason':
        a,b = OTHER_SEASON_RANGES[name]
        return f'滞后 {a} 至 {b-1} 月，去除滞后数加一为 12 的倍数的月份'
    if name in SAME_SEASON:
        return '滞后 '+ '、'.join(str(i) for i in lags) + ' 个月'
    return f'滞后 {lags[0]} 至 {lags[-1]} 月'


def main():
    bridge = load(STAGE/'C_REAL月窗与市场56共享接入_v45/bridge.py')
    native = bridge.PLAN['ids'][0]
    registry = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    cards = {r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    report = {}
    datasets = {'complete':synthetic(native),'short_sample':synthetic(native,start=2011,month_days=8)}
    e = bridge.Engine()
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for name in sorted(set(WINDOWS)|DAILY):
            sid = PREFIX+name
            card,registered = cards[sid],registry[sid]
            src = card['sources']['implementation']
            locator = ROOT+src['local_path'].split(ROOT,1)[1]
            body = archive.read(locator)
            assert src['commit']==COMMIT and sha256(body).hexdigest()==src['sha256']
            lags = WINDOWS.get(name,[])
            if name not in DAILY:
                assert author_lags(name,body.decode())==lags
                assert registered['parameters']['lags']==bridge.PLAN['monthly48'][sid]['parameters']['lags']==lags
            else:
                assert '["ret"].max()' in body.decode() if name=='MaxRet' else '.skew()' in body.decode() and '>= 15' in body.decode()
            checks = []
            for label,data in datasets.items():
                observed = e.prepare(data,[],test_only=True).calculate(sid,native)
                target = expectation(name,data,lags)
                first_return_needed = mindex(data[-1]['session_date'])-mindex(data[0]['session_date']) in lags
                if first_return_needed:
                    assert observed['status']=='HELD' and observed['raw'] is None,(sid,label,observed['status'],observed['raw'])
                    target = None
                elif target is None:
                    assert observed['status']=='SOURCE_NULL' and observed['raw'] is None,(sid,label,observed['status'],observed['raw'])
                else:
                    assert observed['status']=='FINITE' and isclose(target,observed['raw'],rel_tol=1e-11,abs_tol=1e-11),(sid,label,observed['status'],observed['raw'],target)
                checks.append(dict(scenario=label,expected=target,actual=[observed['raw']],status=observed['status']))
            baseline = datasets['complete']
            missing = deepcopy(baseline)
            observed_month = mindex(baseline[-1]['session_date'])-(lags[0] if lags else 0)
            k = max(i for i,r in enumerate(missing) if mindex(r['session_date'])==observed_month)
            missing[k]['closeadj'] = None
            missing[k]['closeadj_purpose_quality_ready'] = False
            rejected = e.prepare(missing,[],test_only=True).calculate(sid,native)
            assert rejected['status']=='HELD' and rejected['raw'] is None,(sid,rejected['status'],rejected['raw'])
            if name in PRODUCT:
                detail = lag_text(name,lags)
                formula = f'对{detail}的月收益逐个计算 1＋收益，连乘后减 1。'
            elif name in SINGLE:
                formula = f'取{lag_text(name,lags)}的单月收益。'
            elif name in WINDOWS:
                formula = f'对{lag_text(name,lags)}的有效月收益取均值，全部缺失时结果为空。'
            elif name=='MaxRet':
                formula = '取当月至少一个可用日收益中的最大值。'
            else:
                formula = '保留月内至少 15 条交易观察的月份，计算当月日收益的总体偏度，标准化中心三阶矩。零方差无定义。'
            version = registered['effective_project_version']
            base = '项目用供应商 closeadj 价格指数的相邻期比值减 1。无法核实的端点暂缓。'
            if name in WINDOWS:
                base += '按日历月取所需的指定月末会话。'
                if name!='IntMom':
                    base += '作者对符合原脚本条件的已观察空收益使用置零规则，不能把项目价格端点缺失当作该情形。'
            if name=='MRreversal':
                base += '作者明确保留所有原收益均缺失时的空值。'
            unit = '无量纲总体偏度' if name=='ReturnSkew' else '小数收益'
            note = f'V1.2 定义验收。{formula}{base} 输出为{unit}。版本 <code>{version}</code>。[作者源码]({src["url"]})。'
            report[sid] = dict(purpose=card['use_and_applicability']['purpose'],formula=formula,author=src['url'],
                author_source_sha256=src['sha256'],calendar_lags=lags,actual_field='stocks.closeadj',output_unit=unit,
                route_version=version,source_to_local_output=[{'project':registered['components'][0],'scalar_type':'real'}],
                status='VERIFIED_WITH_PROJECT_CONVENTION',checks=checks,
                boundary={'missing_price_not_treated_as_source_return_zero':rejected['status']},cloud_note=note)
    assert len(report)==18
    (HERE/'月窗与日收益18_当前权威定义.json').write_text(json.dumps(dict(definitions=report,full_history_run_started=False),
                                                          ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
