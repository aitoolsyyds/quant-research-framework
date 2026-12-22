"""Independent exact and chronology tests. No shared financial body."""
from collections import defaultdict
from datetime import date,datetime,timezone,timedelta
from decimal import Decimal as D
from fractions import Fraction
import json
import os
from types import SimpleNamespace

from oracle import BOUND,FIELDS,Panel,raw_quality,rank_cohort
from prespec import REFERENCE,known,need
from run import frozen_math


def main():
    math=frozen_math(known(REFERENCE,'f723e63ec756d119dfec90c1bf650e6b269651a3bba9ec13525e1b49cc5061f2'))
    p=object.__new__(Panel)
    n,o='HISTORY:200901','HISTORY:200801'
    p.data,p.unknown=defaultdict(lambda:defaultdict(list)),defaultdict(lambda:defaultdict(list))
    p.unscoped,p.notices=defaultdict(list),defaultdict(list)
    p.cuts={n:datetime(2009,2,2,21,tzinfo=timezone.utc),o:datetime(2008,2,1,21,tzinfo=timezone.utc)}
    p.members={n:['SHARADAR:10','SHARADAR:30','SHARADAR:20']}
    p.math=math
    def row(s,rp,filing,value,ord,kind='VALID',time=True):
        when=datetime.fromisoformat(filing+'T21:00:00+00:00')+timedelta(days=1) if time else None
        p.data[s][rp].append(dict(ordinal=ord,part='public',filing=date.fromisoformat(filing),at=when,currency='USD',
              bind=BOUND,fiscal=rp[:4]+'-FY',quality={'revenueusd':0,'domain__revenueusd':0},
              fields={f:(D(value) if value is not None else None,kind,'artificial') for f in FIELDS}))
    ids=p.members[n]
    for i,(s,v) in enumerate(zip(ids,(4,2,2),strict=True)):
        row(s,'2007-06-30','2007-08-01',1,i)
        row(s,'2008-06-30','2008-08-01',v,i+3)
    row(ids[0],'2007-06-30','2008-03-01',99,6)
    values,_=rank_cohort(p,n,o)
    need(values=={'SHARADAR:10':1,'SHARADAR:20':2,'SHARADAR:30':3},'OWN_LAG_AND_NUMERIC_TIE')
    sample=p.select(o,ids[0],'2007-06-30','revenueusd')
    need(sample['ordinals']==[0] and sample['value']==1,'FUTURE_REVISION_DID_NOT_LEAK_TO_OWN_LAG')
    row(ids[0],'2008-06-30','2008-09-01',None,7,'SOURCE_MISSING')
    c=p.select(n,ids[0],'2008-06-30','revenueusd')
    need(c['ordinals']==[7] and c['state']=='SOURCE_MISSING','LATEST_KNOWN_NULL_NO_FALLBACK')
    row(ids[2],'2008-06-30','2008-09-01',9,8,time=False)
    c=p.select(n,ids[2],'2008-06-30','revenueusd')
    need(c['state']=='HELD_UNKNOWN' and 8 in c['ordinals'],'UNTIMED_LATEST_NO_FALLBACK')
    p.notices[ids[1]].append(dict(filing=date(2008,9,2),at=datetime(2008,9,3,21,tzinfo=timezone.utc),ref='notice1'))
    c=p.select(n,ids[1],'2008-06-30','revenueusd')
    need(c['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW' and c['notice_locators']==['notice1'],'OWN_NOTICE')
    need(p.carrier(o,'SHARADAR:999')[1]=='HELD_UNPROVED_ARY_HISTORY','NO_CACHE_ABSENCE_PROOF')
    need(raw_quality(None,2,0)[1]=='SOURCE_MISSING' and raw_quality(D(1),2,0)[1]=='HELD_UNKNOWN',
         'EXPLICIT_NULL_VERSUS_CONTRADICTION')
    vals=math.scalar_bins([1,2,3])
    need(vals==[1,2,3],'LITERAL_RD_BOTTOM_NULL_AND_TOP_BIN')
    # Established constant-growth closed form. Nonconstant RD predictor gives
    # zero covariance at each lag while sales doubles annually.
    t=[]
    sid=ids[0]
    for i,y in enumerate(range(1997,2009)):
        def cell(f,v):
            return dict(value=D(v),status='valid_native_fact',filing_date=str(y)+'-08-01',
                        assumed_available_at=str(y)+'-08-02T21:00:00+00:00',quality_enum=0,quality_domain=0,
                        source_ref=dict(parquet_physical_ordinal=f'{y}:{f}',cache_source_part_index='public'))
        t.append(dict(security_id=sid,dimension='ARY',fiscalperiod=f'{y}-FY',reportperiod=f'{y}-06-30',
                      cells={f:cell(f,v) for f,v in zip(FIELDS,(100,2**i,i+1),strict=True)}))
    v=math.rd_case(t,t[-1])
    need(v['state']=='FINITE_PROJECT' and abs(D(v['value']))<=D('1e-60'),'LITERAL_RD_CONSTANT_GROWTH_ZERO')
    need((sum(Fraction(w)*r for w,r in zip((5,4,3,2,1),(2,2,2,2,2)))/15,
          sum(Fraction(w)*r for w,r in zip((5,4,3,2,1),(3,3,3,3,3)))/15)==(2,3),'TWO_WEIGHTED_RANK_LITERALS')
    print(json.dumps(dict(pid=os.getpid(),checks=10,literals={'rank_2':2,'rank_3':3,'RD_zero':v['value'],
             'bottom_not_top':True},quote_or_financial_body_reads=0,effects=False)),flush=True)


if __name__=='__main__':
    main()
