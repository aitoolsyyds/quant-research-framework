"""Fully artificial literal checks for the formulas and point-in-time quarter wiring."""
from collections import Counter
from dataclasses import replace
from datetime import date,timedelta
from fractions import Fraction as F
from itertools import permutations

from binding import scope
import flow_oracle as o

_,_,_,spec,sample,_=scope()
checks=[]
def equal(name,actual,expected):
    assert actual==expected,(name,actual,expected)
    checks.append((name,str(actual)))

def failure(name,action,state,reason):
    try:
        action()
    except o.Missing as error:
        equal(name,(error.state,error.reason),(state,reason))
    else:
        raise AssertionError(name)

now=dict(assets=200,assetsc=90,cor=40,depamor=3,ebit=24,ebitda=30,ebt=20,gp=60,
         intexp=4,inventory=10,liabilitiesc=50,ncfcommon=6,ncfdebt=8,ncfdiv=-10,ncff=12,
         ncfo=18,opex=15,payables=12,ppnenet=80,receivables=20,revenue=100,rnd=5,sgna=10,taxexp=5)

def amount(field,lag,role):
    return F(now[field]*(10-lag//12),10)

literal={
 'ap_days':F(4161,40), 'ap_turnover':F(205,57), 'cash_conversion':F(4161,80),
 'cfoa_ch5':F(0),'ebit_at':F(3,25),'ebit_int':F(6),'ebitda_at':F(3,20),'ebitda_ppen':F(3,8),
 'ebitda_sale':F(3,10),'eqnpo_at':F(1,50),'fincf_at':F(3,50),'gp_ppen':F(3,4),'gp_sale':F(3,5),
 'inv_days':F(1387,16),'inv_turnover':F(80,19),'ocf_cl':F(9,25),'ocf_sale':F(9,50),
 'pi_sale':F(1,5),'profit_cl':F(3,5),'rd_at':F(1,40),'rec_days':F(1387,20),
 'rec_turnover':F(100,19),'sale_nwc':F(5,2),'tax_pi':F(1,4),'at_turnover':F(10,19),
 'dbnetis_at':F(1,25),'dgp_dsale':F(0),'dsale_dinv':F(0),'dsale_drec':F(0),'dsale_dsga':F(0),
 'ebit_sale':F(6,25),'eqnetis_at':F(3,100),'gp_at':F(3,10),'gp_atl1':F(1,3),
 'netis_at':F(7,100),'ocf_at':F(9,100),'ocf_at_chg1':F(0),
 'op_at':F(7,40),'op_atl1':F(7,36),'opex_at':F(11,40),'rd5_at':F(13,200),
 'rd_sale':F(1,20),'saleq_gr1':F(1,9),
}
change_amount=dict(dbnetis=8,dp=3,ebit=24,ebitda=30,eqnetis=6,eqnpo=4,
                   fincf=12,gp=60,netis=14,ocf=18,ope=26,tax=5)
for c in spec['sources']:
    name=c['source_id'].split(':')[1]
    if name in literal:
        expected=literal[name]
    else:
        base,horizon=name.split('_gr')
        years=int(horizon[0])
        expected=(F(change_amount[base]*years,2000) if horizon.endswith('a') else F(years,10-years))
    equal('literal_'+name,o.arithmetic(name,'ARQ',100,amount),expected)
    equal('count_contract_'+name,o.requirement(name),c['required_count_above_months'] or 0)

def irregular(field,lag,role):
    alternate={('revenue',12):30,('revenue',24):50,('inventory',12):4,('inventory',24):6}
    return F(alternate[field,lag]) if (field,lag) in alternate else amount(field,lag,role)

equal('historical_difference_unbalanced_operand_trends',o.arithmetic('dsale_dinv','ARY',40,irregular),F(1,2))
failure('sale_quarter_annual_explicit_null',lambda:o.arithmetic('saleq_gr1','ARY',100,amount),
        'SOURCE_NULL','SOURCE_ANNUAL_SALE_QTR_EXPLICIT_NULL')
failure('sixty_month_count_boundary',lambda:o.arithmetic('cfoa_ch5','ARY',60,amount),
        'HELD','CACHE_CALENDAR_HISTORY_NOT_ABOVE_60')

T=o.temporal
score=T.instant('2021-01-04T21:00:01+00:00')
days=[date(2017,1,1)+timedelta(days=i) for i in range(1600)]
ref=T.Reference(dict(calendar=[(d.isoformat(),d.isoformat()+'T21:00:00+00:00') for d in days if d.weekday()<5],notices=[]))
target=T.month(date(2020,12,1))
sid='SHARADAR:991'

def report(ordinal,dim,period,label,filing,revenue,assets=100,code=0):
    rp,f=map(date.fromisoformat,(period,filing))
    row={T.ORD:ordinal,'revenue':str(revenue) if revenue is not None else None,
         'ebit':'4','assets':str(assets),'fiscalperiod':label,'source_row_group':0,'source_row_offset':ordinal,
         'revision_state':'AR','history_use_restriction':0}
    q={'revenue':code,'domain__revenue':0,'ebit':0,'domain__ebit':0,'assets':0,'domain__assets':0}
    e={'source_key_locator':{'k1':dim,'k3':period},'decoded_native_id':sid}
    return T.Vintage(row,q,e,f,ref.following(f),'USD',T.BOUND,((dim,rp),),True)

q=[report(1,'ARQ','2019-09-30','2019-Q3','2019-11-04',4),
   report(2,'ARQ','2019-12-31','2019-Q4','2020-02-07',5),
   report(3,'ARQ','2020-03-31','2020-Q1','2020-05-05',6),
   report(4,'ARQ','2020-06-30','2020-Q2','2020-08-05',9)]
cards={x['source_id'].split(':')[1]:x for x in spec['sources']}

def branch(records, name='ebit_sale',dim='ARQ'):
    axes,err=T.catalog(records,score)
    assert err is None,err
    return o.eval_branch(name,cards[name],dim,axes[dim],target,ref,score,sid,{}, {},set())

actual=branch(q)
equal('quarter_four_exact_value',actual['raw'],F(2,3))
equal('chronological_repeated_field_dependencies',[r['source_ordinals'] for r in actual['used']],
      [[4],[1],[2],[3],[4],[1],[2],[3],[4]])
equal('order_of_input_does_not_change_selection',branch(list(reversed(q))),actual)
equal('missing_q1_is_held',branch([q[0],q[1],q[3]])['reason'],'CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT:ebit')
wrong=replace(q[2],f=dict(q[2].f,fiscalperiod='2020-Q2'))
equal('fiscal_label_gap_is_held',branch([q[0],q[1],wrong,q[3]])['state'],'HELD')
ttm=report(5,'ART','2020-03-31','2020-Q1','2020-05-05',600)
assert T.plausible_periods({'dimension':'ART','reportperiod':'2020-03-31'},
        {'source_key_locator':{'k1':'ART','k3':'2020-03-31'},'source_key_context_equal':True})==()
ttm=replace(ttm,plausible=())
equal('ttm_cannot_fill_a_missing_quarter',branch([q[0],q[1],ttm,q[3]])['state'],'HELD')
late=report(6,'ARQ','2020-06-30','2020-Q2','2021-01-05',120)
equal('late_revision_excluded',branch([*q,late]),actual)
bad=report(7,'ARQ','2020-06-30','2020-Q2','2020-10-05',900,code=4)
equal('visible_bad_revision_no_backfill',branch([*q,bad])['state'],'HELD')
null=report(8,'ARQ','2020-06-30','2020-Q2','2020-10-05',None,code=1)
equal('q2_true_null_propagates',branch([*q,null])['state'],'SOURCE_NULL')
q4null=o.annualized([o.Field(None,o.NULL,())]+[o.Field(F(1),o.KNOWN,())]*3,True,4)
equal('q4_no_unproved_ytd_substitution',q4null.state,'HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND')
annual=report(9,'ARY','2020-06-30','2020-FY','2020-08-05',16)
a=branch([*q,annual],dim='ARY')
equal('annual_direct_same_day_wins',T.merge(a,actual)[0]['raw'],F(1,4))
equal('annual_uses_one_flow_source_per_field',[r['source_ordinals'] for r in a['used']],[[9],[9],[9]])
print(f'C104_PUBLIC_PASS checks={len(checks)} literal_sources=75 sample_payload_opens=0',flush=True)
