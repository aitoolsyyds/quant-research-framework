"""Artificial exact arithmetic, calendar vintage and reader checks for C102."""
from dataclasses import replace
from datetime import date,datetime,timezone
from fractions import Fraction as F

import oracle as o
import prepare as p

authority, plan, sample, targets, pins = p.plan_and_pins()
cases = 0

def equal(actual, expected):
    global cases
    assert actual==expected,(actual,expected)
    cases += 1

now = dict(assets=220,assetsc=110,cashneq=30,intangibles=8,inventory=20,investmentsc=4,
           investmentsnc=11,liabilities=95,liabilitiesc=40,payables=13,ppnenet=90,receivables=21)
old = dict(assets=200,assetsc=90,cashneq=24,intangibles=6,inventory=18,investmentsc=2,
           investmentsnc=6,liabilities=75,liabilitiesc=35,payables=9,ppnenet=75,receivables=16)
known = dict(ap_gr1a=F(1,55),at_gr1=F(1,10),ca_cl=F(11,4),ca_gr1=F(2,9),caliq_cl=F(9,4),
             cash_cl=F(3,4),cash_gr1a=F(3,110),cash_lt=F(6,19),cl_gr1=F(1,7),cl_lt=F(8,19),
             coa_gr1a=F(7,110),fna_gr1a=F(7,220),intan_gr1a=F(1,110),inv_act=F(2,11),
             inv_gr1=F(1,9),inv_gr1a=F(1,110),lt_gr1=F(4,15),lt_ppen=F(19,18),
             lti_gr1a=F(1,44),nca_gr1=F(0),ncl_gr1=F(3,8),ncoa_gr1a=F(-1,44),
             nwc_at=F(7,22),nwc_gr1a=F(3,44),oa_gr1a=F(9,220),rec_act=F(21,110),
             rec_gr1a=F(1,44),aliq_at=F(141,200),cash_at=F(3,22),sti_gr1a=F(1,110))

def read(field,role,lag):
    return F((old if lag else now)[field])

for source in sample['sources']:
    name=source.split(':')[1]
    equal(o.arithmetic(name,37,read),known[name.replace('_gr3','_gr1')])

def expect_missing(func, state, cause):
    try:
        func()
    except o.Missing as err:
        equal(err.state,state)
        assert cause in err.reason,err.reason
    else:
        raise AssertionError('EXPECTED_MISSING_BRANCH')

expect_missing(lambda:o.arithmetic('ap_gr3a',36,read),'HELD','36')
expect_missing(lambda:o.divide(F(1),F(-1),True),'SOURCE_NULL','MODE3')
equal(o.divide(F(1),F(-1),False),F(-1))
expect_missing(lambda:o.value_for_role(o.Field(None,o.NULL,()),'assets','at_x'),'HELD','FALLBACK')
expect_missing(lambda:o.value_for_role(o.Field(None,'REJECTED_QUALITY',()),'investmentsc','zero'),'HELD','QUALITY')
equal(o.value_for_role(o.Field(None,o.NULL,()),'investmentsc','zero'),F(0))
expect_missing(lambda:o.value_for_role(o.Field(F(-1),o.KNOWN,()),'cashneq','raw'),'SOURCE_NULL','NEGATIVE_CASH')

def cash_and_receivables(field,role,lag):
    if field=='inventory':
        return o.value_for_role(o.Field(None,o.NULL,()),field,role)
    return read(field,role,lag)

equal(o.arithmetic('caliq_cl',37,cash_and_receivables),F(51,40))

def branch(state,day):
    return dict(state=state,reportperiod=day)

a=branch('FINITE','2019-12-31')
equal(o.merge(a,branch('FINITE','2019-12-31'))[1],('ARY',))
equal(o.merge(a,branch('FINITE','2020-06-30'))[1],('ARQ',))
equal(o.merge(a,branch('HELD','2020-06-30'))[0]['state'],'HELD')
equal(o.merge(a,branch('SOURCE_NULL','2020-06-30'))[1],('ARY','ARQ'))

ref=o.Reference({'calendar': [('2020-08-31','2020-08-31T20:00:00+00:00'),
                              ('2020-09-01','2020-09-01T20:00:00+00:00'),
                              ('2020-09-02','2020-09-02T20:00:00+00:00'),
                              ('2021-01-04','2021-01-04T21:00:00+00:00')],
                 'notices': []})
equal(ref.anchor(o.month(date(2020,8,1))).isoformat(),'2020-09-01T20:00:00+00:00')
day=date(2020,6,30)
score=o.instant(sample['signal_at'])
v=o.Vintage({p.ORD:10,'assets':'8','fiscalperiod':'2020-Q2','source_row_group':0,'source_row_offset':10,
             'revision_state':'AR','history_use_restriction':0},
            {'assets':0,'domain__assets':0},{'source_key_locator':{},'decoded_native_id':'SHARADAR:1'},
            date(2020,8,31),ref.following(date(2020,8,31)),'USD',o.BOUND,(('ARQ',day),),True)
bad=replace(v,f=dict(v.f,**{p.ORD:11}),q=dict(v.q,assets=8),
            filing=date(2020,9,1),clock=ref.following(date(2020,9,1)))
choose=lambda vals,t:o.chosen(vals,'assets','ARQ',day,t,ref,'SHARADAR:1')
equal(choose([v,bad],o.instant('2020-09-01T21:00:00+00:00')).value,F(8))
equal(choose([v,bad],score).state,'REJECTED_QUALITY')
equal(choose([v,replace(bad,clock=None)],score).state,'HELD_UNKNOWN')
equal(choose([v,replace(bad,clock=v.clock,filing=v.filing)],score).state,'HELD_UNKNOWN')
equal(list(o.catalog([v],score)[0]['ARQ']),[o.month(day)])
equal(sum(q['bytes'] for q in pins),350760923)
print(f'PUBLIC_PASS checks={cases} prepared_body_opens=0')
