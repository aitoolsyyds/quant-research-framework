"""Ten-class complete SYNTHETIC namespace, 140 observed months, 40 daily candidates per month."""
from datetime import date, timedelta
from decimal import Decimal, localcontext, ROUND_HALF_EVEN
from copy import deepcopy

UNITS=dict(age='OBSERVED_MONTH_COUNT',nominal='USD_PER_UNADJUSTED_CLASS_SHARE',
    monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN')

def label(i):
    y,n=divmod(2010*12+i,12)
    return '%04d-%02d'%(y,n+1)

def refclock(m):
    y,n=map(int,m.split('-'));n+=1
    if n==13:y+=1;n=1
    return '%04d-%02d-03T21:00:00+00:00'%(y,n)

def fixture():
    ids=['ARTIFICIAL:'+str(j)for j in range(1,11)];monthly=[];daily=[];references=[]
    with localcontext()as dc:
        dc.prec=100;dc.rounding=ROUND_HALF_EVEN
        log2=Decimal(2).ln()
        for i in range(140):
            m=label(i);t=i%5+1;x=float(log2*Decimal(t)/2);at=refclock(m)
            for j,sid in enumerate(ids,1):
                b=.25 if j==1 else .5 if j==2 else j/4
                monthly.append(dict(security_id=sid,month=m,assumed_available_at=at,
                    vendor_observed_month_count=10*j+i+1,vendor_history_origin='1997-12-31'if j==10 else'2000-01-31',
                    vendor_left_censored=j==10,last_observed_closeunadj=10.+j,
                    nominal_price_quality_ready=True,monthly_price_index_return_last_observed=b*x,
                    monthly_return_status=0,endpoint_field_issue_mask=0,units=deepcopy(UNITS),
                    locator='ARTIFICIAL:monthly:'+str(j)+':'+m))
            days=[];d=date.fromisoformat(m+'-01')
            while len(days)<4:
                if d.weekday()<5:days.append(d.isoformat())
                d+=timedelta(days=1)
            candidates=[]
            for j,sid in enumerate(ids,1):
                for q,day in enumerate(days):
                    v=-.5 if j==1 and q==0 else -.5/(2**t)if j==1 and q==1 else .01+(j+q)/1024
                    daily.append(dict(security_id=sid,date=day,price_index_return=v,return_status=0,
                        field_issue_mask=0,assumed_available_at=at,unit='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN',
                        locator='ARTIFICIAL:daily:'+str(j)+':'+day))
                    candidates.append([sid,day])
            references.append(dict(month=m,complete=True,namespace=ids[:],candidate_keys=candidates,
                reference_at=at,known_at=at,rule_profile='SYNTHETIC_ACCEPTED_V16_ENUM_SEMANTICS'))
    return dict(origin='ARTIFICIAL',synthetic=True,version='NATIVE3_SUPPLIED_ARTIFICIAL_CONTEXT_1',
        namespace=ids,monthly=monthly,daily=daily,references=references,
        synthetic_observed_prefix_before_201001={sid:10*j for j,sid in enumerate(ids,1)},
        monthly_history_complete={sid:True for sid in ids},
        schedules=[dict(month=label(i),signal_available_at=refclock(label(i)),
            pool=dict(members=ids[:],complete=True,known_at=refclock(label(i))),
            output_members=ids[:])for i in [138,139]])
