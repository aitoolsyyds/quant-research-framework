"""Check the five remaining OSAP definitions on bounded supplied inputs."""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from math import isclose, log, prod
import sys
from zipfile import ZipFile

from check_market_definitions import AUTHORITY, COMMIT, FACTORS, HERE, PREFIX, ROOT, STAGE

CLOCK = datetime(2021, 1, 4, 21, tzinfo=timezone.utc)
AGE_DIR = STAGE/'A_REAL月龄FAMBeta三项接入_v46'
BETA_DIR = STAGE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1'
HISTORY_DIR = STAGE/'D_REAL历史均秩研发恢复_v43'

CONVENTIONS = {
    'FirmAge': ('每个证券按实际观察到的月记录累加，从 1 开始。作者排除其 CRSP 早期边界中的不可辨月龄，'
                '项目排除供应商历史起点 1997-12-31 的左截断证券。按 Sharadar 股份类别 ID 计算，月龄不等于上市年龄。'),
    'FirmAgeMom': ('按项目当月完整资格池在年龄 ≥12 个已观察月且绝对名义股价 ≥5 美元的证券中分五组。'
                   '只计算最年轻组，将过滤后表中日历 t−1 至 t−5 的价格指数收益连乘减一。'
                   '作者接受名义价格缺值并将源收益空值填零，项目对没有确认质量的价格或所需收益暂缓给值。'),
    'BetaTailRisk': ('全参考范围内各期日简单收益以 5% 分位的 lower 下标找阈值，纳入阈值并列，逐笔计算 '
                     'log(日收益／阈值) 后求均值。对同月证券收益作含截距回归，先取 120 个观察月，'
                     '再删已知无效对，至少 72 对。项目用 Sharadar 拆股及分红调整价格指数和独立参考范围，'
                     '同时保留交易日时钟与未知质量暂缓规则。'),
    'MeanRankRevGrowth': ('按历史参考月对正营业收入的 12 月增长做降序整数排名，取 t−12、24、36、48、60 '
                           '的排名以 5、4、3、2、1 加权后除以 15。项目使用年度 ARY 的美元营业收入，'
                           '以精确正收入比排序，与对数增长单调次序相同。精确并列按证券数字 ID，缺任一排名不出值。'
                           '年度数据经六个月模型门槛和项目逐字段可用时点筛选，排名需历史完整参考池。'),
    'RDAbility': ('五个独立 1 至 5 年观察行滞后的含截距回归，以 log(1+研发／营业收入) 解释对数收入增长。'
                  '回归最近 8 个年度观察行且至少 6 个有效配对，同财年连续段研发出现频率低于 50% 的斜率剔除。'
                  '可用斜率求等权均值，仅正研发强度样本的最高三分位输出。项目强度用同币种 rnd／revenue，'
                  '增长用 revenueusd，按项目历史报告同批和六个月模型门槛分组，再受逐字段可用时点约束。'),
}


def load(label, path):
    spec = spec_from_file_location(label, path)
    module = module_from_spec(spec)
    sys.modules[label] = module
    spec.loader.exec_module(module)
    return module


def month_id(index):
    year, month = divmod(index, 12)
    return f'{year:04}-{month+1:02}'


def check_age(entry):
    rows = [dict(permaticker=n, month=f'2020-{m:02}', vendor_observed_month_count=6+m+n,
                 vendor_history_origin=date(2010, n, 1), vendor_left_censored=False,
                 last_observed_closeunadj=(-5. if n==1 else (4. if n==10 else 7.)),
                 nominal_price_quality_ready=True, monthly_price_index_return_last_observed=n*m/10000,
                 monthly_return_status=0, endpoint_field_issue_mask=0, assumed_available_at=CLOCK,
                 v16_locator={'label':'ARTIFICIAL','m':m}, endpoint_source_row_id=n*100+m)
            for n in range(1,11) for m in range(7,13)]
    ids = list(range(1,11))

    def run(values):
        return entry.compute(values, ids, '2020-12', CLOCK, {'kind':'ARTIFICIAL_COMPLETE_FIXTURE'})

    age, fam = run(rows)
    assert [r['value'] for r in age] == list(range(19,29))
    assert [r['permaticker'] for r in fam if r['value'] is not None] == [1,2]
    expected = [float(prod(1+Fraction(n*m,10000) for m in range(7,12))-1) for n in (1,2)]
    assert all(isclose(r['value'], v, rel_tol=1e-12) for r,v in zip(fam[:2],expected))
    assert fam[-1]['status']=='EXCLUDED_ABS_NOMINAL_LT5'
    values = deepcopy(rows)
    values[5].update(vendor_history_origin=date(1997,12,31),vendor_left_censored=True)
    assert run(values)[0][0]['status']=='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'
    values[5].update(assumed_available_at=CLOCK+timedelta(seconds=1))
    altered_age,altered_fam=run(values)
    assert altered_age[0]['status']=='HELD_INPUT_CLOCK'
    assert all(x['value'] is None for x in altered_fam)
    values = deepcopy(rows)
    values[0].update(monthly_return_status=99,monthly_price_index_return_last_observed=None)
    assert run(values)[1][0]['status'].startswith('HELD_REQUIRED_LAG_')
    assert run(rows[1:])[1][0]['value'] is None
    return {
        'FirmAge': dict(expected=list(range(19,29)), actual=[r['value'] for r in age],
                        boundary=['vendor_left_boundary_excluded','late_endpoint_held']),
        'FirmAgeMom': dict(expected=expected,actual=[r['value'] for r in fam[:2]],
                           boundary=['absolute_price_exactly_five','below_five_excluded',
                                     'calendar_lag_missing','unknown_required_return','late_member_rank_held']),
    }


def check_beta(entry):
    # In forty observations the lower rank is position one. Both cutoff ties count.
    daily = [dict(price_index_return=value,return_status=0,field_issue_mask=0,assumed_available_at=CLOCK,
                  v16_bucket=0,v16_file_ordinal=i)
             for i,value in enumerate([-.75,-.25,-.25]+[.0625]*37)]
    daily_expected = log(3)/3
    tail = entry.tail_stream(daily,CLOCK,accepted_v16_rules=True)
    assert tail['cutoff']==-.25 and tail['n']==3 and isclose(float(tail['value']),daily_expected,rel_tol=1e-14)
    unknown=deepcopy(daily); unknown[-1]['return_status']=99
    assert entry.tail_stream(unknown,CLOCK,accepted_v16_rules=True)['status']=='HELD_REFERENCE_MONTH'
    rows=[]; factors={}; clocks={}
    for j in range(141):
        if j==55:
            continue
        m=month_id(2009*12+j)
        x=Fraction(j%8,16)
        y=2*x+Fraction(1,8)
        if j<20:
            y=Fraction(-1,2)
        rows.append(dict(month=m,monthly_price_index_return_last_observed=float(y),monthly_return_status=0,
                         endpoint_field_issue_mask=0,assumed_available_at=CLOCK,v16_bucket=0,v16_file_ordinal=j))
        factors[m]=dict(status='FINITE_ARTIFICIAL',value=str(float(x)))
        clocks[m]=CLOCK
    for i in range(20,68):
        rows[i].update(monthly_price_index_return_last_observed=None,monthly_return_status=2)
    result=entry.beta_window(rows,factors,clocks,accepted_v16_rules=True)
    assert (result['window_observed_rows'],result['pairs'],result['exact_beta'],result['intercept'])==(120,72,'2',.125)
    rows[68].update(monthly_price_index_return_last_observed=None,monthly_return_status=2)
    insufficient=entry.beta_window(rows,factors,clocks,accepted_v16_rules=True)
    assert (insufficient['status'],insufficient['pairs'])==('NATIVE_LT72_VALID_PAIRS',71)
    rows[-1]['monthly_return_status']=99
    assert entry.beta_window(rows,factors,clocks,accepted_v16_rules=True)['status']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT'
    return dict(expected=[daily_expected,2,.125], actual=[float(tail['value']),result['value'],result['intercept']],
                boundary=['cutoff_ties','unknown_market_ref_held','120_observed_before_pair_filter',
                          '72_pairs_valid_71_rejected','unknown_pair_held'])


class SuppliedIndex:
    def __init__(self, values):
        self.values=values

    def select(self, sid, clock):
        return [record for record in self.values[sid] if record['assumed_available_at']<=clock]


def check_history(entry):
    ids=[f'SHARADAR:{900000+i}' for i in range(1,7)]
    data={sid:[] for sid in ids}
    months={}
    for y in range(2008,2021):
        asof=f'{y+1}-01-04T21:00:00+00:00'
        months[entry.shared.month(f'{y}12')]=dict(period_id=f'{y}12',model_at=asof,asof_at=asof,
                                                 pool=dict(members=ids,known_at=asof,complete=True))
    for j,sid in enumerate(ids,1):
        for year in range(2008,2021):
            i=year-2008
            values=dict(revenue=100,rnd=100*(2**(i+j)-1),revenueusd=2**((1 if j%2 else 2)*i*(i+1)//2))
            for field,value in values.items():
                data[sid].append(dict(security_id=sid,reportperiod=f'{year}-06-30',fiscalperiod=f'{year}-FY',
                    field=field,value=str(value),status='valid_native_fact',assumed_available_at=f'{year}-08-03T20:00:00+00:00',
                    filing_date=f'{year}-08-01',quality_enum=0,quality_domain=0,
                    source_ref=dict(cache_source_part_index=1,parquet_physical_ordinal=j*10000+year, source_column=field),
                    value_currency_basis='USD',currency_snapshot='USD'))
    coverage={sid:dict(state='CONFIRMED_NATIVE_NONEMPTY_FULL_PROJECTION',evidence='ARTIFICIAL_GRID') for sid in ids}
    proof=dict(origin='REAL',input_kind='D22_1_ACCEPTED_PREPARED_ARY',coverage_evidence=['ARTIFICIAL_REQUIRED_DTO_SCHEMA'],
               fields=['revenue','revenueusd','rnd'])

    def context(values=data,snapshots=months):
        return entry.RealFinancialContext(SuppliedIndex(values),snapshots,coverage,proof)

    t=entry.shared.month('202012')
    rank_data=deepcopy(data)
    for j,sid in enumerate(ids,1):
        revs={r['reportperiod']:r for r in rank_data[sid] if r['field']=='revenueusd'}
        revs['2019-06-30']['value']=str(int(revs['2018-06-30']['value'])*(16 if j%2 else 1))
    rank_ctx=context(rank_data)
    rank_parts=[rank_ctx.ranks(t-lag) for lag in [12,24,36,48,60]]
    assert all(p[1] is None for p in rank_parts)
    # Same-year growth is greater for even IDs. Equal ratios rank by ascending ID.
    early=dict(zip([ids[i] for i in [1,3,5,0,2,4]],range(1,7)))
    recent=dict(zip([ids[i] for i in [0,2,4,1,3,5]],range(1,7)))
    target={sid:Fraction(5*recent[sid]+10*early[sid],15) for sid in ids}
    observed=[entry.weighted_result(rank_ctx,rank_parts,sid,t) for sid in ids]
    assert all(row[1]=='FINITE' and Fraction(row[-1])==target[sid] for sid,row in zip(ids,observed))
    ctx=context()
    grouped,error,refs,_=ctx.rdcohort(t)
    assert error is None and {k for k,r in grouped.items() if r['value'] is not None}==set(ids[-2:])
    assert all(abs(Decimal(grouped[sid]['value'])-i)<Decimal('1e-60') for i,sid in enumerate(ids[-2:],1))
    assert all(len(grouped[sid]['gammas'])==5 for sid in ids[-2:])
    assert all(len(g['window_row_positions'])==8 for sid in ids[-2:] for g in grouped[sid]['gammas'])
    assert {(r['source_ref']['parquet_physical_ordinal'],r['field']) for r in refs if r['reportperiod']=='2020-06-30'} >= {
        (j*10000+2020,f) for j in range(1,7) for f in ['revenue','rnd']}
    snapshots=deepcopy(months);snapshots[t-48]['pool']['complete']=False
    incompatible=context(snapshots=snapshots)
    p=[incompatible.ranks(t-lag) for lag in [12,24,36,48,60]]
    assert entry.weighted_result(incompatible,p,ids[0],t)[1:3]==('HELD','HELD_INCOMPLETE_REFERENCE_POOL')
    values=deepcopy(data);values[ids[0]][-2].update(status='ambiguous_latest_vintage',value=None)
    assert context(values).rdcohort(t)[1]=='HELD_UNKNOWN_RD_COHORT'
    return {
        'MeanRankRevGrowth':dict(expected=[str(target[sid]) for sid in ids],actual=[r[-1] for r in observed],
                                 boundary=['exact_ordinal_ties','distinct_recent_rank_weight','incomplete_historical_pool_held']),
        'RDAbility':dict(expected=['1','2'],actual=[grouped[sid]['value'] for sid in ids[-2:]],
                         boundary=['top_tercile_only','all_current_qualification_refs','unknown_reference_held']),
    }


def main():
    route_paths={n:AGE_DIR/'real_context.py' for n in ('FirmAge','FirmAgeMom')}
    route_paths['BetaTailRisk']=BETA_DIR/'native_policy.py'
    route_paths.update({n:HISTORY_DIR/'real_context.py' for n in ('MeanRankRevGrowth','RDAbility')})
    proofs=check_age(load('_osap_final_age',route_paths['FirmAge']))
    proofs['BetaTailRisk']=check_beta(load('_osap_final_beta',route_paths['BetaTailRisk']))
    proofs.update(check_history(load('_osap_final_history',route_paths['RDAbility'])))
    catalog=json.loads((STAGE/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
    cards={r['source_id']:r for r in json.loads((FACTORS/'资料整理/全量因子指标目录_2026-12-01/osap/osap_331_source_cards_v1.0.0.json').read_text())}
    records={}
    with ZipFile(AUTHORITY/'osap_official_pinned.zip') as archive:
        for name,result in proofs.items():
            sid=PREFIX+name
            card=cards[sid]
            source=card['sources']['implementation']
            author_bytes=archive.read(ROOT+source['local_path'].split(ROOT,1)[1])
            assert source['commit']==COMMIT and sha256(author_bytes).hexdigest()==source['sha256']
            local=catalog[sid]
            version=local['effective_project_version']
            path=route_paths[name]
            note=f'V1.2 定义验收。{CONVENTIONS[name]} 版本 <code>{version}</code>。[作者源码]({source["url"]})。'
            records[sid]=dict(purpose=card['use_and_applicability']['purpose'],formula=card['definition']['precise_implementation_formula'],
                              verified_formula=CONVENTIONS[name],author=source['url'],author_source_sha256=source['sha256'],
                              author_fields=card['definition']['required_inputs'],author_windows=card['definition']['window_and_minimum'],
                              author_missing=card['definition']['missing_cleaning_and_discrepancy'],route_version=version,
                              local_route=str(path.relative_to(FACTORS)),local_sha256=sha256(path.read_bytes()).hexdigest(),
                              source_to_local_output=[{'project':component,'scalar_type':local['raw_kind_contract']} for component in local['components']],
                              checks=[result],status='VERIFIED_WITH_PROJECT_CONVENTION',cloud_note=note)
            print(sid,flush=True)
    (HERE/'月龄尾部风险与财报历史5_当前权威定义.json').write_text(
        json.dumps(dict(definitions=records,real_payload_reads=0,full_history_run_started=False),ensure_ascii=False,indent=2)+'\n')


if __name__=='__main__':
    main()
