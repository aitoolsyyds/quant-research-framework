"""Generate neutral artificial tables and independent exact expectations."""
import hashlib
import json
import os
import resource
import sys
from datetime import date, timedelta
from fractions import Fraction as F
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
MONTH = 'C_REAL月窗与市场56共享接入_v45/plan.json'
REF = 'C_参考日期RF五项共享上下文_v37/five_specs.json'
INPUTS = (
    MONTH, REF, 'B_正式范围八类最小适配审计_v47/source_index527.json',
    'B_最终计算组合入口候选_v46/README.md',
    'A_市场66与月窗组件_v8/high52.py',
    'A_市场66与月窗组件_v8/local_volume_HL_project_v1/components.py',
    'A_市场66与月窗组件_v8/OSAP16_monthly_operator_components_v1/operators.py',
    'A_市场66与月窗组件_v8/JKP_daily_FF3_mask_components_v1/daily_stats.py',
    'C_参考日期RF五项共享上下文_v37/component.py',
)
IDS = ['SHARADAR:990001', 'SHARADAR:990002']


def weekday_grid(start, stop):
    return [d for i in range((stop-start).days + 1)
            if (d := start + timedelta(days=i)).weekday() < 5]


def month(i):
    y, m = divmod(i, 12)
    return f'{2015+y:04d}{m+1:02d}'


def save(name, value):
    with (HERE / name).open('x') as out:
        json.dump(value, out, ensure_ascii=False, indent=2)
        out.write('\n')


def main():
    blobs = {name: (ROOT / name).read_bytes() for name in INPUTS}
    pins = [{'path': str(ROOT/name), 'bytes': len(b), 'sha256': hashlib.sha256(b).hexdigest()} for name,b in blobs.items()]
    monthly = json.loads(blobs[MONTH])
    ref = json.loads(blobs[REF])
    ref_ids = [row['source_id'] for row in ref]
    sources = sorted(set(monthly['monthly48']) | set(monthly['economic8']) | set(ref_ids))
    index = json.loads(blobs[INPUTS[2]])['rows']
    registered = {r['source_id']:r for r in index} if isinstance(index,list) else index
    assert len(sources) == 61 and len(ref_ids) == 5 and set(sources) <= set(registered)
    schedules = [
        {'period_id':'201912', 'score_at':'2020-01-02T21:00:00Z'},
        {'period_id':'202104', 'score_at':'2021-05-03T21:00:00Z'},
    ]
    # Distinct roles and independent mini-tables. The eventual API binding may
    # use separate cases rather than merging their economic meanings.
    opens = []
    expected = []
    for k, pid in enumerate(IDS):
        for i in range(76):
            opens.append({'id':pid,'month':month(i),'price_index':100 + (k+2)*i,
                          'observed_volume':None if i==55 else 100+i*i+7*k,
                          'volume_month_observed':i!=55})
        for t in (59,75):
            ri = lambda i: F(100+(k+2)*i)
            expected.extend([
                {'id':pid,'period':month(t),'source':'JKP153:ret_3_1','exact':str(ri(t-1)/ri(t-3)-1)},
                {'id':pid,'period':month(t),'source':'OSAP:2026.10:Mom12m','exact':str(ri(t-1)/ri(t-12)-1)},
                {'id':pid,'period':month(t),'source':'OSAP:2026.10:MomSeason16YrPlus','state':'SOURCE_NULL','reason':'all lags structurally before declared origin'},
            ])
            obs = [i for i in range(t+1) if i!=55][-60:]
            cal = [i for i in range(t-59,t+1) if i!=55]
            vals = lambda i: 100+i*i+7*k
            # Pairwise covariance identity, independent of centered production OLS.
            pairs = [(a,b) for j,a in enumerate(obs) for b in obs[j+1:]]
            slope = F(sum((b-a)*(vals(b)-vals(a)) for a,b in pairs),sum((b-a)**2 for a,b in pairs))
            mean = F(sum(vals(i) for i in cal),len(cal))
            expected.append({'id':pid,'period':month(t),'source':'OSAP:2026.10:VolumeTrend','exact':str(slope/mean),'fit_months':[month(i) for i in obs],'mean_months':[month(i) for i in cal]})
    high, daily, masks = [], [], []
    for end, start, finish, rf in [('201912',date(2019,12,1),date(2019,12,31),'0.42'),('202104',date(2021,4,1),date(2021,4,30),'0.84')]:
        sessions = weekday_grid(start,finish)
        previous = start-timedelta(days=1)
        while previous.weekday()>=5: previous-=timedelta(days=1)
        rf_proxy = F(rf)/2100
        for i,d in enumerate([previous]+sessions):
            masks.append({'date':str(d),'known':True,'market_nonmissing':i in range(1,17) and i!=16})
        for k,pid in enumerate(IDS):
            max_p = 100*(k+1)
            last_p = (80 if end=='201912' else 55)*(k+1)
            high.extend({'id':pid,'date':str(d),'split_close':p,'state':state}
                        for d,p,state in [(previous,max_p,'VALID'),(sessions[0],last_p+5,'VALID'),
                                          (sessions[-2],last_p,'VALID'),(sessions[-1],None,'PROVED_SOURCE_NULL')])
            expected.append({'id':pid,'period':end,'source':'OSAP:2026.10:High52','exact':str(F(last_p,max_p)),'numerator_date':str(sessions[-2]),'maximum_date':str(previous)})
            level = F(100 + 11*k)
            for i,d in enumerate([previous]+sessions):
                if i: level*=1+F(i*(k+1),10000)
                daily.append({'id':pid,'date':str(d),'price_index_exact':str(level)})
            expected.extend([
                {'id':pid,'period':end,'source':'JKP153:rmax1_21d','exact':str(F(15*(k+1),10000))},
                {'id':pid,'period':end,'source':'JKP153:rmax5_21d','exact':str(F(13*(k+1),10000))},
                {'id':pid,'period':end,'role':'MONTHLY_PERCENT_RF_PROXY','rf_percent':rf,'daily_proxy_exact':str(rf_proxy),'included_example_excess_exact':str(F(15*(k+1),10000)-rf_proxy)},
            ])
    assert F('0.42')/2100==F(1,5000) and F('0.84')/2100==F(1,2500)
    assert any(len(x['fit_months'])!=len(x['mean_months']) for x in expected if 'fit_months' in x)
    assert {x['period'] for x in expected}=={'201912','202104'}
    save('artificial_cases.json',{'origin':'ARTIFICIAL','ids':IDS,'schedules':schedules,'monthly':opens,'high52':high,'rf_price_index':daily,'ff3_boolean_mask':masks,'expected':expected,
         'mutations':{'unknown_month':'Remove price index at t-1 for second ID in JKP; missing required carrier stays unresolved, never bridge to earlier observation. For OSAP use a missing endpoint feeding a required in-grid return, expect HELD.',
                      'known_false_threshold':'Set one more eligible FF3 date false, leaving fourteen. RMAX becomes known NULL with minobs evidence. Unknown mask or RF is a separate unresolved dependency.',
                      'future_append':{'date':'2021-05-04','assumed_available_at':'2021-05-04T22:00:00Z','split_close':1000000000,'price_index':2000000000,'volume':9000000000},
                      'unused_field':'Attach bad quality to volume for High52 and verify role-local behavior.'}})
    save('scope.json',{'expected_sources':sources,'months':schedules,'targets':IDS,
          'expanded_key_rule':'Cartesian requested 61 x two periods x two IDs x registered component; 244 if each remains scalar, including NULL/HELD. Bind component IDs to frozen B48 registrations, never infer from rows.',
          'controls':pins,'explicit_read_bytes':sum(len(v) for v in blobs.values()),
          'status':'PUBLIC_PREPARATION_ONLY','B48_open_count':0,'real_value_reads':0,'labels_reads':0,
          'caps':{'control':32*1024**2,'RSS':1024**3,'output':8*1024**2,'threads':2}})
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    receipt={'pid':os.getpid(),'native_exit':0,'sources':len(sources),'closed_form_expectations':len(expected),'RSS_peak_bytes':rss,'formula_kernel_calls':0}
    save('public_receipt.json',receipt)
    print(json.dumps(receipt),flush=True)


if __name__=='__main__':
    main()
