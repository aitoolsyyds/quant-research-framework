"""Verify OSAP market inputs using the frozen monthly entry and artificial values."""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from fractions import Fraction as F
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import isclose, log
from pathlib import Path
from zipfile import ZipFile

HERE = Path(__file__).resolve().parent
FACTORS = HERE.parents[1]
STAGE = FACTORS/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
AUTHORITY = FACTORS/'定义权威复核_2026-12-10'
COMMIT = '9f053398c4995651d822e90d81526d0644c6f3e5'
ROOT = f'CrossSection-{COMMIT}/'
PREFIX = 'OSAP:2026.10:'

RULES = {
    'Price': ('月末名义股价的自然对数。作者从 CRSP 的带符号报价取绝对值，并在 CRSP 股份类别和交易所内计算。项目从指定月末会话读取已确认为正的未复权收盘价，证券资格由项目样本定义提供。',
              '自然对数（名义美元／股）','stocks.closeunadj'),
    'High52': ('当前月最后一笔已知有效拆股调整收盘价，除以从当前月到 11 个月前的最高日收盘价。作者以 CRSP 绝对价格除复权因子，项目直接使用已按同一拆股基准调整的收盘。已知缺价允许略过，未知质量将暂缓。',
               '无量纲价格比例','stocks.close'),
    'VolumeTrend': ('用最近 60 个已观察月的月交易量对真实日历月编号作含截距回归，斜率除以截至当月最近 60 个日历月的平均月量，两边各至少 30 个有效月。作者按全样本修剪 1% 与 99% 尾部。项目按拆股调整量聚合，只输出原始比率。',
                    '每月的归一化成交量变化','stocks.volume'),
}


def load(path):
    spec = spec_from_file_location('_verify_osap_month_v45',path)
    m = module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def make_rows(native,base_year=2014,skip=()):
    sessions = []
    for y in range(base_year,2021):
        for m in range(1,13):
            index = (y-2014)*12+m-1
            if index not in skip:
                sessions.extend([(index,date(y,m,8)),(index,date(y,m,23))])
    out = []
    for j,(index,d) in enumerate(sessions):
        day = sessions[j+1][1] if j+1<len(sessions) else date(2021,1,4)
        clock = datetime.combine(day,datetime.min.time(),timezone.utc)+timedelta(hours=21)
        price = 70.+index/4+(j%2)
        if index==69 and d.day==8:
            price += 30
        if index==79 and d.day==8:
            price += 13
        qty = 500+index*5+(0 if d.day==8 else 120)
        values = dict(open=price-.125,high=price+2,low=price-2,close=price,closeadj=price/2,closeunadj=price*3,volume=float(qty))
        out.append(dict(origin='REAL',source_snapshot_id='ARTIFICIAL_OSAP_MONTH_BOUNDARY',source_observation_present=True,
                        native_security_id=native,security_id=f'SHARADAR:{native}',session_date=d,published_at=None,available_at=None,
                        assumed_available_at=clock,calendar_assumed_available_at=clock,field_issue_mask=0,native_key_state='EXACT_SNAPSHOT_JOIN',
                        **values,**{f+'_purpose_quality_ready':True for f in values}))
    return out


def numbers(data):
    latest = data[-1]['session_date']
    def ordinal(d):
        return d.year*12+d.month
    target = ordinal(latest)
    totals = {}
    for row in data:
        key = ordinal(row['session_date'])
        totals[key] = totals.get(key,0)+F(row['volume'])
    obs = sorted(totals.items())[-60:]
    weights = [v for month,v in totals.items() if month>=target-59]
    x = sum(k for k,v in obs)/F(len(obs))
    y = sum(v for k,v in obs)/len(obs)
    slope = sum((k-x)*(v-y) for k,v in obs)/sum((k-x)**2 for k,v in obs)
    volume = slope/(sum(weights)/len(weights))
    high = max(r['close'] for r in data if target-11<=ordinal(r['session_date']) and r['close'] is not None)
    last = next(r['close'] for r in data[::-1] if r['close'] is not None)
    return {'Price':log(data[-1]['closeunadj']),'High52':last/high,'VolumeTrend':float(volume)}


def main():
    bridge = load(STAGE/'C_REAL月窗与市场56共享接入_v45/bridge.py')
    native = bridge.PLAN['ids'][0]
    registry = json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    cards = {r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    normal = make_rows(native)
    with_gap = make_rows(native,skip=(60,73))
    expected = {key:numbers(data) for key,data in [('full',normal),('months_gap',with_gap)]}
    engine = bridge.Engine()
    report = {}
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for name,(formula,unit,field) in RULES.items():
            sid = PREFIX+name
            card = cards[sid]
            src = card['sources']['implementation']
            locator = ROOT+src['local_path'].split(ROOT,1)[1]
            assert src['commit']==COMMIT and sha256(archive.read(locator)).hexdigest()==src['sha256']
            proof = []
            version = registry[sid]['effective_project_version']
            for label,d in [('full',normal),('months_gap',with_gap)]:
                row = engine.prepare(d,[],test_only=True).calculate(sid,native)
                assert row['status']=='FINITE' and row['test_only'] and isclose(row['raw'],expected[label][name],rel_tol=1e-12,abs_tol=1e-12),(sid,row['raw'],expected[label][name])
                proof.append(dict(fixture=label,expected=expected[label][name],actual=[row['raw']],entry_runtime_version=row['project_version']))
            field_name = field.split('.')[-1]
            late = deepcopy(normal)
            late[-1]['assumed_available_at'] = datetime(2099,1,1,tzinfo=timezone.utc)
            row = engine.prepare(late,[],test_only=True).calculate(sid,native)
            assert row['status']=='HELD' and row['raw'] is None,(sid,row['status'],row['raw'])
            edge = dict(late='HELD')
            known = deepcopy(normal)
            known[-1][field_name] = None
            known[-1][field_name+'_purpose_quality_ready'] = False
            if name=='High52':
                known[-1]['field_issue_mask'] = 8
                row = engine.prepare(known,[],test_only=True).calculate(sid,native)
                assert row['status']=='FINITE' and isclose(row['raw'],numbers(known)[name],abs_tol=1e-12)
                edge['known_last_day_price_missing'] = dict(status=row['status'],fallback=row['raw'])
            else:
                row = engine.prepare(known,[],test_only=True).calculate(sid,native)
                assert row['status']=='HELD' and row['raw'] is None
                edge['known_missing_required_endpoint_or_month_volume'] = dict(status=row['status'],reason=row['reason'])
            if name=='VolumeTrend':
                short = make_rows(native,base_year=2020)
                row = engine.prepare(short,[],test_only=True).calculate(sid,native)
                assert row['status']=='SOURCE_NULL' and row['raw'] is None
                edge['fewer_than_30_months'] = 'SOURCE_NULL'
            note = (f'V1.2 定义验收。{formula} 输出单位为{unit}。所需输入须达到项目评分可用时点。'
                    f'版本 <code>{version}</code>。[作者源码]({src["url"]})。')
            report[sid] = dict(purpose=card['use_and_applicability']['purpose'],formula=formula,author=src['url'],
                author_source_sha256=src['sha256'],actual_field=field,output_unit=unit,route_version=version,
                source_to_local_output=[{'project':registry[sid]['components'][0],'scalar_type':'real'}],
                status='VERIFIED_WITH_PROJECT_CONVENTION',checks=proof,boundary=edge,cloud_note=note)
    (HERE/'市场字段3_当前权威定义.json').write_text(json.dumps(
        dict(definitions=report,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
