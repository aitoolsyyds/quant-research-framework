"""Fresh deterministic synthetic input. No previous outputs, REAL rows, or origin relabeling."""
from pathlib import Path
from datetime import date,timedelta
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from copy import deepcopy
import importlib.util,sys,math

def recursive():
    p=Path(__file__).resolve().parent.parent/'B_递归77共享上下文_v28/fixtures.py'
    sp=importlib.util.spec_from_file_location('_D41_PUBLIC_SCHEMA',p);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m)
    d=m.fixture(13);ctx=d['context'];ctx['snapshot']='ARTIFICIAL_D41_NEW_GEOMETRY'
    for r in ctx['rows']:
        j=ctx['ids'].index(r['security_id']);i=r['index'];b=83+23*j+i/16+math.cos(i*.29+j)*2;o=b+((i*7)%11-5)/16;c=b+((i*3+j)%13-6)/16
        values=dict(open=o,close=c,high=max(o,c)+1.25+(i%3)/8,low=min(o,c)-1.5,volume=1800+i*11+j*95+(i%17)*43)
        for f,v in values.items():r['fields'][f].update(value=float(v),locator='ARTIFICIAL:D41:REC:'+r['security_id']+':'+str(i)+':'+f)
    d['seed']['indices'][ctx['ids'][1]]=5
    return d

def label(i):y,m=divmod(2010*12+i,12);return '%04d-%02d'%(y,m+1)
def clock(m):
    y,n=map(int,m.split('-'));n+=1
    if n==13:y+=1;n=1
    return '%04d-%02d-04T21:00:00+00:00'%(y,n)

def native():
    ids=['ARTIFICIAL:'+str(i)for i in range(1,6)];monthly=[];daily=[];refs=[]
    units=dict(age='OBSERVED_MONTH_COUNT',nominal='USD_PER_UNADJUSTED_CLASS_SHARE',monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN')
    with localcontext()as dc:
        dc.prec=100;dc.rounding=ROUND_HALF_EVEN;ln2=Decimal(2).ln()
        for i in range(122):
            m=label(i);power=i%4+2;x=float(ln2*power/2);at=clock(m);days=[];day=date.fromisoformat(m+'-01')
            while len(days)<5:
                if day.weekday()<5:days.append(day.isoformat())
                day+=timedelta(days=1)
            keys=[]
            for j,sid in enumerate(ids,1):
                slope=.5 if j==1 else -.25 if j==2 else j/8
                monthly.append(dict(security_id=sid,month=m,assumed_available_at=at,vendor_observed_month_count=10*(j+1)+i+1,vendor_history_origin='1997-12-31'if j==5 else'2001-01-31',vendor_left_censored=j==5,last_observed_closeunadj=7.+j/2,nominal_price_quality_ready=True,monthly_price_index_return_last_observed=slope*x,monthly_return_status=0,endpoint_field_issue_mask=0,units=deepcopy(units),locator='ARTIFICIAL:D41:MONTH:'+sid+':'+m))
                for q,day in enumerate(days):
                    v=-.75 if j==1 and q==0 else-.75/(2**power)if j==1 and q==1 else .02+(j+q)/2048
                    daily.append(dict(security_id=sid,date=day,price_index_return=v,return_status=0,field_issue_mask=0,assumed_available_at=at,unit='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN',locator='ARTIFICIAL:D41:DAY:'+sid+':'+day));keys.append([sid,day])
            refs.append(dict(month=m,complete=True,namespace=ids[:],candidate_keys=keys,reference_at=at,known_at=at,rule_profile='SYNTHETIC_ACCEPTED_V16_ENUM_SEMANTICS'))
    return dict(origin='ARTIFICIAL',synthetic=True,version='NATIVE3_SUPPLIED_ARTIFICIAL_CONTEXT_1',namespace=ids,monthly=monthly,daily=daily,references=refs,synthetic_observed_prefix_before_201001={sid:10*(j+1)for j,sid in enumerate(ids,1)},monthly_history_complete={sid:True for sid in ids},schedules=[dict(month=label(i),signal_available_at=clock(label(i)),pool=dict(members=ids[:],complete=True,known_at=clock(label(i))),output_members=ids[:])for i in [120,121]])
