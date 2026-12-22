"""Independent edge table for the selection reference."""
from datetime import date
from selection import disposition,STRUCT,ORD
d=date(2026,1,3)
f={ORD:3,'ticker':'ART','dimension':'ARY','date':d,'reportperiod':date(2025,12,31),
   'public_date':d,'revision_state':'AR'}
q={ORD:3}
for k in STRUCT:q[k]=q['domain__'+k]=0
k={ORD:3,'k0':'ART','k1':'ARY','k2':d.isoformat(),'k3':'2025-12-31'}
tests=[
    (f,q,k,('KNOWN_FUTURE_FILING',True)),
    (f,dict(q,dimension=2),k,('PRESERVED_ARY_INPUT',True)),
    (dict(f,public_date=None),q,k,('PRESERVED_ARY_INPUT',True)),
    (dict(f,revision_state='UNKNOWN'),q,k,('PRESERVED_ARY_INPUT',True)),
    (dict(f,date=None,public_date=None),q,k,('PRESERVED_KEY_CONFLICT',False)),
    (dict(f,dimension='ARQ'),q,k,('PRESERVED_KEY_CONFLICT',False)),
    (dict(f,dimension='ARQ'),q,dict(k,k1='MRQ'),('UNRELATED_DIMENSION',False)),
    (dict(f,dimension='UNKNOWN'),q,dict(k,k1='ARQ'),('PRESERVED_UNKNOWN_DIMENSION',False)),
]
for facts,quality,keys,wanted in tests:
    assert disposition(facts,quality,keys)==wanted
try:
    disposition(f,q,dict(k,**{ORD:4}))
except ValueError:
    pass
else:
    raise AssertionError('ordinal mismatch accepted')
print('C88 independent public selection fixtures 9 PASS')
