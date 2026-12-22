"""Verify spread aggregation and two monthly cross-sectional OSAP definitions."""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from math import exp, fsum, isclose, log, sqrt
import sys
from zipfile import ZipFile

from check_market_definitions import AUTHORITY, COMMIT, FACTORS, HERE, PREFIX, ROOT, STAGE, load
from check_return_definitions import synthetic

RULES = {
    'BidAskSpread': ('按 Corwin–Schultz 双日高低价推算价差。先按有效交易锚点处理零量或无范围日，再用前收盘消除不重合的隔夜区间。算两日对数区间平方和与两日联合区间平方，按作者公式转换并将负估计取为零。月内至少 12 个有效价差才取均值。',
                     '价差比例',['stocks.high','stocks.low','stocks.close','stocks.volume']),
    'MomRev': ('分别按近端滞后 1 至 5 月复合收益、远端滞后 13 至 36 月复合收益，在当月有效池分五组。短组最高且长组最低为 1，反向极端为 0，其他组合保留缺失。',
               '整数分类 0 或 1',['stocks.closeadj','项目当月证券资格池']),
    'MomVol': ('以滞后 1 至 5 月复合收益分 10 组，用含当月在内最近六个月的平均月交易量分三组。只保留成交量最高组的动量组号。量均值至少 5 个月，要求至少 24 个已观察月。',
               '整数动量组号 1 至 10',['stocks.closeadj','stocks.volume','项目已观察月计数及证券资格池']),
}


def spread(bridge,native):
    e = bridge.Engine()
    results = []
    for n in (11,12,20):
        sample = synthetic(native,start=2020,month_days=n)
        sample = [r for r in sample if r['session_date']>=date(2020,11,23)]
        for i,r in enumerate(sample):
            mid = 90.+(i%3)/10
            r.update(high=mid+2.,low=mid-2.,close=mid,open=mid,volume=800.+i)
        expected = []
        scale = 3-2*sqrt(2)
        for a,b in zip(sample,sample[1:]):
            assert b['low']<a['close']<b['high']
            beta = log(a['high']/a['low'])**2+log(b['high']/b['low'])**2
            gamma = log(max(a['high'],b['high'])/min(a['low'],b['low']))**2
            alpha = (sqrt(2*beta)-sqrt(beta))/scale-sqrt(gamma/scale)
            x = exp(alpha)
            expected.append(max(0,2*(x-1)/(1+x)))
        actual = e.prepare(sample,[],test_only=True).calculate(PREFIX+'BidAskSpread',native)
        if n<12:
            assert actual['status']=='SOURCE_NULL' and actual['raw'] is None
        else:
            assert actual['status']=='FINITE' and isclose(actual['raw'],fsum(expected)/len(expected),abs_tol=1e-12)
        results.append(dict(bars_with_estimate=n,status=actual['status'],actual=[actual['raw']],expected=fsum(expected)/len(expected) if n>=12 else None))
    bad = deepcopy(sample)
    bad[-1]['low_purpose_quality_ready']=False
    rejected = e.prepare(bad,[],test_only=True).calculate(PREFIX+'BidAskSpread',native)
    assert rejected['status']=='HELD' and rejected['raw'] is None
    return results,{'unresolved_required_low':'HELD','minimum_month_estimates':12}


def group_checks():
    sys.path.insert(0,str(STAGE/'C_REAL动态截面34接入_v47'))
    from native033_overlay import NativeRuntime
    from runtime import RealContext
    rt = NativeRuntime()
    ids = [f'SHARADAR:{98000+i}' for i in range(20)]
    target = 37
    calendar = []
    for i in range(target+1):
        yy,mm = divmod(2017*12+10+i,12)
        month = f'{yy:04d}{mm+1:02d}'
        calendar.append(dict(period_id=month,close_at=f'{yy:04d}-{mm+1:02d}-01T20:00:00+00:00',
                             input_ready_at=f'{yy:04d}-{mm+1:02d}-01T21:00:00+00:00'))
    pools = [dict(members=ids,expected_members=ids,unknown_candidates=[],known_at=x['close_at'],
                  bound=True,source_binding='ARTIFICIAL_QCUT_POOL') for x in calendar]
    prices = {}
    for j,p in enumerate(ids):
        v=100.
        for i in range(target+1):
            if 1<=i<=24:
                v *= 1-.0005*(j+1)
            if 32<=i<=36:
                v *= 1+.001*(j+1)
            prices[p,i] = v
    def fake_ctx(output=None,young=False,late=False):
        schedule = dict(period_id='202012',asof_index=target,signal_available_at='2021-01-04T21:00:00+00:00',
                        output_ids=ids if output is None else output,eligibility_known_at=calendar[-1]['close_at'])
        ctx = RealContext(ids,calendar,deepcopy(pools),schedule,'monthly',test_only=True,snapshots=['ARTIFICIAL_OSAP_TEST'])
        def leaf(p,i,f):
            value = prices[p,i] if f=='price_index' else float(1000+ids.index(p)*10+i)
            time = '2099-12-31T21:00:00+00:00' if late and p==ids[-1] and i==target and f=='monthly_volume' else calendar[i]['input_ready_at']
            return value,'VALID',time,('ARTIFICIAL',p,i,f)
        ctx.leaf_provider=leaf
        ctx.count_provider=lambda p,i:(23 if young and p==ids[-1] else 38,
                                       23 if young and p==ids[-1] else 38,calendar[i]['input_ready_at'],('ARTIFICIAL_COUNT',p))
        return ctx
    result = {}
    for name in ('MomRev','MomVol'):
        sid = PREFIX+name
        actual = {r['security_id']:r for r in rt.calculate(sid,fake_ctx())['rows']}
        expected = ({p:0 if j<4 else 1 if j>=16 else None for j,p in enumerate(ids)} if name=='MomRev' else
                    {p:j//2+1 if j>=13 else None for j,p in enumerate(ids)})
        assert set(actual)==set(expected)
        checks = []
        for key,value in expected.items():
            got=actual[key]
            assert got['status']==('NULL' if value is None else 'VALID') and got['raw']==value,(sid,key,value,got['status'],got['raw'])
            checks.append(dict(key=key,expected=value,actual=[got['raw']],status=got['status']))
        one = rt.calculate(sid,fake_ctx([ids[-1]]))['rows'][0]
        assert one['raw']==expected[ids[-1]] and one['status']=='VALID'
        boundary=dict(unchanged_for_one_target_with_full_reference_pool=True,reference_members=len(ids))
        if name=='MomVol':
            young = rt.calculate(sid,fake_ctx([ids[-1]],young=True))['rows'][0]
            late = rt.calculate(sid,fake_ctx([ids[-1]],late=True))['rows'][0]
            assert young['status']=='NULL' and young['raw'] is None
            assert late['status']=='HELD' and late['raw'] is None
            boundary.update(only_23_observations=young['status'],late_reference_volume=late['status'])
        result[name] = checks,boundary
    return result


def main():
    bridge = load(STAGE/'C_REAL月窗与市场56共享接入_v45/bridge.py')
    results = {'BidAskSpread':spread(bridge,bridge.PLAN['ids'][0])}
    results.update(group_checks())
    registry = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    cards = {r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    out = {}
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for name,(formula,unit,fields) in RULES.items():
            sid = PREFIX+name
            entry,card = registry[sid],cards[sid]
            s = card['sources']['implementation']
            locator = ROOT+s['local_path'].split(ROOT,1)[1]
            assert s['commit']==COMMIT and sha256(archive.read(locator)).hexdigest()==s['sha256']
            v = entry['effective_project_version']
            if name=='BidAskSpread':
                sas = ROOT+'Signals/pyCode/PrepScripts/corwin_schultz_edit.sas'
                body = archive.read(sas)
                assert b'IF N1>=12' in body and b'rename mspread_0 = hlspread' in body
                sas_link = f'https://github.com/OpenSourceAP/CrossSection/blob/{COMMIT}/Signals/pyCode/PrepScripts/corwin_schultz_edit.sas#L185-L250'
                links = f'[作者整理与输出]({s["url"]}) · [作者 SAS 计算]({sas_link})'
                extra = '本地使用同一拆股口径的日最高、最低、收盘价与成交量，坏质量暂停。'
            else:
                links = f'[作者源码]({s["url"]})'
                extra = '项目以指定月末的价格指数相邻比值估计月收益，按当前符合资格的完整参考池分组。'
            note = f'V1.2 定义验收。{formula}{extra} 输出为{unit}。版本 <code>{v}</code>。{links}。'
            checks,boundary = results[name]
            row = dict(purpose=card['use_and_applicability']['purpose'],formula=formula,author=s['url'],
                      author_source_sha256=s['sha256'],actual_fields=fields,output_unit=unit,route_version=v,
                      source_to_local_output=[{'project':entry['components'][0],'scalar_type':entry['raw_kind_contract']}],
                      status='VERIFIED_WITH_PROJECT_CONVENTION',checks=checks,boundary=boundary,cloud_note=note)
            if name=='BidAskSpread':
                row.update(author_sas=sas_link,author_sas_sha256=sha256(body).hexdigest())
            out[sid]=row
    (HERE/'价差与分组三项_当前权威定义.json').write_text(json.dumps(dict(definitions=out,full_history_run_started=False),
                                                          ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
