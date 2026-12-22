"""Artificial literal checks, including real branch wiring over synthetic versions."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from fractions import Fraction as F

import statistics_oracle as o

T=o.T
checks=[]
def equal(name,actual,expected):
    assert actual==expected,(name,actual,expected)
    checks.append(name)

def absent(name,action,state,reason):
    try:
        action()
    except o.Missing as e:
        equal(name,(e.state,e.reason),(state,reason))
    else:
        raise AssertionError(name)

def run(name,count,values,dim='ARQ'):
    stats={}
    out=o.evaluate(name,dim,count,lambda f,t,r:values[f,t],lambda f,t:values.get((f,t)),stats)
    return out,stats

for f,count in o.LIMIT.items():
    absent('strict_span_'+f,lambda:run(f,count,{}),'HELD','CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(count))
absent('annual_is_explicit_single_quarter_null',lambda:run('saleq_su',99,{},'ARY'),
       'SOURCE_NULL','SOURCE_ANNUAL_SINGLE_QUARTER_FIELDS_EXPLICIT_NULL')
equal('ddof1_not_population',o.mean_variance([F(0),F(1),F(2)]),(F(1),F(1)))

s={('revenue',t):F(4) for t in range(0,24,3)}
s.update({('ncfo',t):F(0) for t in range(0,24,3)})
r,notes=run('ocfq_saleq_std',46,s)
equal('eight_valid_zero_pairs_are_finite',(r,notes['effective_n'],notes['variance_rational']),(Decimal(0),8,'0'))
s['revenue',0]=F(0)
absent('seven_pairs_after_zero_sales_is_null',lambda:run('ocfq_saleq_std',46,s),'SOURCE_NULL','SOURCE_VOLQ_N_LT8')
s['revenue',0]=F(4)
s['ncfo',0]=F(4)
r,notes=run('ocfq_saleq_std',46,s)
equal('vol_ddof1_exact_variance',notes['variance_rational'],'1/8')
equal('irrational_root_within_fixed_comparator',o.comparable('0.3535533905932737622',r),True)
equal('wrong_root_outside_fixed_comparator',o.comparable('0.35355',r),False)
equal('no_quantization_to_decimal80',len(r.as_tuple().digits),100)

s={('revenue',i*3):F(1000-i*i) for i in range(13)}
_,notes=run('saleq_su',37,s)
equal('eight_past_slots_exclude_current_change',notes['paired_lags'],[3,6,9,12,15,18,21,24])
equal('eight_past_quarter_differences_exact_identity',(notes['mean_rational'],notes['variance_rational']),('52','384'))
equal('surprise_centered_numerator',notes['centered_change_rational'],'-36')
s.pop(('revenue',36))
equal('seven_historical_pairs_valid',run('saleq_su',37,s)[1]['effective_n'],7)
s.pop(('revenue',33))
absent('six_historical_pairs_null',lambda:run('saleq_su',37,s),'SOURCE_NULL','SOURCE_SURPRISE_N_NOT_GT6')
s={('revenue',i*3):F(1000-2*i) for i in range(13)}
absent('zero_past_variance_null',lambda:run('saleq_su',37,s),'SOURCE_NULL','SOURCE_SURPRISE_OLD_SD_ZERO')
s.pop(('revenue',12))
absent('current_pair_missing_is_null',lambda:run('saleq_su',37,s),'SOURCE_NULL','SOURCE_CURRENT_D12_SALES_NULL')

days=[date(2014,1,1)+timedelta(days=i) for i in range(2600)]
calendar=T.Reference(dict(calendar=[(d.isoformat(),d.isoformat()+'T21:00:00+00:00') for d in days if d.weekday()<5],notices=[]))
score=T.instant('2021-01-04T21:00:01+00:00')
target=T.month(date(2020,12,1))
sid='SHARADAR:991'

def report(ordinal,dim,period,label,filing,sales,cost,assets,gp=1,code=0):
    rp,day=map(date.fromisoformat,(period,filing))
    amounts=dict(revenue=sales,cor=cost,assets=assets,gp=gp,ncfo=0)
    f=dict(revision_state='AR',history_use_restriction=0,source_row_group=0,source_row_offset=ordinal,fiscalperiod=label)
    f[T.ORD]=ordinal
    f.update({field:str(value) if value is not None else None for field,value in amounts.items()})
    q={k:0 for field in amounts for k in (field,'domain__'+field)}
    q['revenue']=code
    e={'source_key_locator':{'k1':dim,'k3':period},'decoded_native_id':sid}
    return T.Vintage(f,q,e,day,calendar.following(day),'USD',T.BOUND,((dim,rp),),True)

old=[report(i,'ARQ',p,q,f,10,5,80) for i,p,q,f in (
    (1,'2014-09-30','2014-Q3','2014-11-06'),(2,'2014-12-31','2014-Q4','2015-02-05'),
    (3,'2015-03-31','2015-Q1','2015-05-05'),(4,'2015-06-30','2015-Q2','2015-08-05'))]
current=[report(i,'ARQ',p,q,f,rev,co,200) for i,p,q,f,rev,co in (
    (5,'2019-09-30','2019-Q3','2019-11-04',10,4),(6,'2019-12-31','2019-Q4','2020-02-07',20,8),
    (7,'2020-03-31','2020-Q1','2020-05-05',30,12),(8,'2020-06-30','2020-Q2','2020-08-05',40,16))]

def branch(name,records,dim='ARQ'):
    axes,problem=T.catalog(records,score)
    assert problem is None,problem
    return o.branch(name,dim,axes[dim],target,score,calendar,sid,{},{})

full=old+current
actual=branch('gmar_ch5',full)
equal('two_four_quarter_sums_in_60mo_change',actual['raw'],F(1,10))
equal('asset_is_point_stock_in_profitability_change',branch('gpoa_ch5',full)['raw'],F(1,20))
equal('asset_has_one_physical_leaf_per_endpoint', [x['source_ordinals'] for x in branch('gpoa_ch5',full)['used']
     if x['requested_field']=='assets'],[[8],[4]])
equal('record_order_stable',branch('gmar_ch5',list(reversed(full))),actual)
equal('missing_past_quarter_hold',branch('gmar_ch5',full[:2]+full[3:])['state'],'HELD')
wrong=replace(current[2],f=dict(current[2].f,fiscalperiod='2020-Q2'))
equal('wrong_quarter_label_hold',branch('gmar_ch5',old+current[:2]+[wrong,current[3]])['state'],'HELD')
ttm=replace(current[2],plausible=())
equal('TTM_never_fills_quarter',branch('gmar_ch5',old+current[:2]+[ttm,current[3]])['state'],'HELD')
future=report(9,'ARQ','2020-06-30','2020-Q2','2021-01-05',400,999,999)
equal('late_revision_not_in_asof',branch('gmar_ch5',full+[future]),actual)
bad=report(10,'ARQ','2020-06-30','2020-Q2','2020-12-05',900,999,999,code=4)
equal('bad_visible_revision_held',branch('gmar_ch5',full+[bad])['state'],'HELD')
competing=report(11,'ARQ','2020-06-29','2020-Q2','2020-08-05',20,8,20)
equal('same_month_distinct_reports_conflict',T.catalog(full+[competing],score)[1],'CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH')
a=[report(12,'ARY','2015-06-30','2015-FY','2015-08-05',100,77,100,25),
   report(13,'ARY','2020-06-30','2020-FY','2020-08-05',100,70,100,50)]
equal('annual_wins_same_day_at_direct_annual_value',T.merge(branch('gmar_ch5',full+a,'ARY'),actual)[0]['raw'],F(1,4))
example=branch('ocfq_saleq_std',full)
equal('missing_model_slot_never_claims_provider_null',
      all(x['provider_source_null_asserted'] is False and x['physical_ordinal'] is None for x in example['unobserved_slots']),True)
equal('missing_model_slot_actually_recorded',bool(example['unobserved_slots']),True)
from run import source_branches
axes,problem=T.catalog(full+a,score)
assert problem is None
wired=source_branches('gmar_ch5',axes,target,calendar,score,sid,{},{})
equal('runner_source_branch_call_and_merge',T.merge(wired['ARY'],wired['ARQ'])[0]['raw'],F(1,4))
wired=source_branches('ocfq_saleq_std',axes,target,calendar,score,sid,{},{})
equal('runner_source_branch_stat_payload',wired['ARQ']['statistics'],example['statistics'])
print(f'C105_PUBLIC_PASS checks={len(checks)} sample_payload_opens=0',flush=True)
