import sys
sys.dont_write_bytecode=True
from pathlib import Path
from decimal import Decimal as D
from datetime import date,timedelta
import json,math
from components import volume_trend,cs_hl,clean_high_low
from oracles import volume_answer,cs_answer
H=Path(__file__).resolve().parent
checks=[]
def equal(a,b):
    if a is None or b is None:return a is b
    from fractions import Fraction
    b=D(b.numerator)/D(b.denominator) if isinstance(b,Fraction) else D(b)
    return abs(D.from_float(float(a))-b)<=D('1e-12')+D('1e-10')*abs(b)
def key(i):return f'{2000+i//12:04d}-{i%12+1:02d}'
for name,months,target in [
    ('linear_exact',[(key(i),float(100+2*i)) for i in range(60)],key(59)),
    ('minimum29',[(key(i),float(100+i)) for i in range(29)],key(28)),
    ('minimum30',[(key(i),float(100+i)) for i in range(30)],key(29)),
    ('zero_volume_mean',[(key(i),0.) for i in range(60)],key(59)),
    ('row_calendar_windows_differ',[(key(i*2),float(100+i)) for i in range(70)],key(138)),
    ('calendar_mean_too_sparse',[(key(i*3),float(100+i)) for i in range(60)],key(177)),
    ('large_offset',[(key(i),1e15+2*i) for i in range(60)],key(59)),
    ('tiny_units',[(key(i),1e-24*(10+i)) for i in range(60)],key(59)),
]:
    a=volume_trend(months,target);b=volume_answer(months,target);assert equal(a['raw'],b),(name,a,str(b))
    if name=='linear_exact':assert equal(a['slope'],2) and a['raw']==2/159
    if name=='row_calendar_windows_differ':assert a['ols_valid']==60 and a['calendar_mean_valid']==30
    checks.append({'name':name,'pass':True,'producer':a,'independent_fraction':str(b) if b is not None else None})
def fixture(n):return [dict(date=str(date(2020,12,1)+timedelta(days=i)),high=8.,low=6.,close=7.,volume=10.) for i in range(n)]
for name,rows in [('strict_count10_reject',fixture(11)),('strict_count11_accept',fixture(12)),('fixed_range_spread',fixture(20))]:
    a=cs_hl(rows,'2020-12');b=cs_answer(rows,'2020-12')
    assert a['spread_count']==b['count'] and equal(a['spread'],b['spread']) and equal(a['sigma'],b['sigma']),(name,a,b)
    if a['status']=='VALID':assert equal(a['spread'],D(2)/7) and equal(a['sigma'],D(0))
    checks.append({'name':name,'pass':True,'count':a['spread_count'],'spread':a['spread'],'sigma':a['sigma'],'oracle100':{k:str(b[k]) for k in ['spread','sigma']}})
base=fixture(6)
base[1].update(volume=0.,close=7.)
base[2].update(high=6.,low=6.,close=5.)
base[3].update(high=7.,low=7.,close=9.)
base[4].update(high=90.,low=1.,close=5.)
clean=clean_high_low(base)
assert [(r['clean_low'],r['clean_high'],r['hlreset']) for r in clean][1:4]==[(6.,8.,1),(5.,7.,2),(7.,9.,3)]
assert clean[4]['clean_low'] is None and clean[4]['clean_high'] is None
checks.append({'name':'source_helper_within_below_above_and_extreme_branches','pass':True,'cleaned':clean})
for name,scale in [('small',1e-12),('normal',1.),('large',1e12)]:
    rows=fixture(24)
    for i,r in enumerate(rows):
        center=20.+math.sin(i*.3)+i*.05
        r.update(high=(center+1.4)*scale,low=(center-1.1)*scale,close=center*scale)
        if i in [3,5]:r.update(volume=0.)
    a=cs_hl(rows,'2020-12');b=cs_answer(rows,'2020-12')
    assert a['spread_count']==b['count']
    failures=[]
    for i,(x,y) in enumerate(zip(a['daily'],b['daily'])):
        for f in ['spread','sigma']:
            if not equal(x[f],y[f]):failures.append((i,f,x[f],str(y[f])))
    assert not failures,(name,failures)
    assert equal(a['spread'],b['spread']) and equal(a['sigma'],b['sigma'])
    checks.append({'name':'CS_daily_and_monthly_'+name,'pass':True,'rows':len(rows),'daily_components':2*len(rows),'spread':a['spread'],'sigma':a['sigma']})
report={'status':'PASS_ARTIFICIAL_PROJECT_COMPONENTS_ONLY','checks':checks,'count':len(checks),'source_pipeline_equality':'NOT_TESTED_POLARS_NOT_INSTALLED','new_original_source_reads':0,'effects':0,'controller_signoff':None}
(H/'artificial_tests.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
print(json.dumps({'stage':'ARTIFICIAL_TESTS','count':len(checks),'status':'PASS'}),flush=True)
