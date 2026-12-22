"""Independent answers from disclosed public generators; reads C-owned outputs only."""
from pathlib import Path
from fractions import Fraction as F
from datetime import date,timedelta
import json,os
H=Path(__file__).resolve().parent;checks=[];diff=[];readbytes=0

def decoded(x):
 if isinstance(x,list):return [decoded(v)for v in x]
 if isinstance(x,dict):
  if set(x)=={'__Fraction__'}:return F(x['__Fraction__'])
  return {k:decoded(v)for k,v in x.items()}
 return x

def rows(name):
 global readbytes
 p=H/'families_run1'/name;b=p.read_bytes();readbytes+=len(b);return decoded(json.loads(b))['result']['rows']
def ck(name,actual,expected,tolerance=0):
 okay=actual is not None and abs(actual-expected)<=tolerance;checks.append(dict(case=name,actual=str(actual),expected=str(expected),tolerance=tolerance))
 if not okay:diff.append(checks[-1])
price=rows('PRICE265.json');ids=sorted({r['security_id']for r in price});days=[];d=date(2018,1,2)
while d<=date(2021,1,1):
 if d.weekday()<5:days.append(d)
 d+=timedelta(days=1)
for j,sid in enumerate(ids):
 xs=[F.from_float(float(100+i*.07+j*3+(i%17)**2/100))for i in range(len(days))]
 for source in ['TALIB::SMA','TALIB::EMA']:
  r=next(r for r in price if r['source_id']==source and r['security_id']==sid);n=r['parameters']['optInTimePeriod'];x=sum(xs[-n:])/n
  if source.endswith('EMA'):
   x=sum(xs[:n])/n;alpha=F(2,n+1)
   for v in xs[n:]:x=alpha*v+(1-alpha)*x
  ck(source+':'+sid,r['raw_value'],float(x),1e-10)
age=rows('AGEFAM2.json')
for r in age:
 j=int(r['security_id'].split(':')[1])-990100
 if r['source_id'].endswith(':FirmAge'):ck('Age:'+str(j),r['raw_value'],24+j*12)
 elif j<=1:ck('FAM:'+str(j),r['raw_value'],float((1+F.from_float(.01+j*.002))**5-1),1e-12)
 else:
  checks.append(dict(case='FAM_non_young:'+str(j),actual=r['state'],expected='SOURCE_NULL'))
  if r['state']!='SOURCE_NULL'or r['raw_value']is not None:diff.append(checks[-1])
finance=rows('FISCAL162.json')
for r in finance:ck(r['source_id'],r['raw_value'],F(1,10)if r['source_id']=='JKP153:cash_at'else F(4,5))
cs=rows('DYNAMIC34.json');ranking=[.3,.3,.6,.8,1.]
for r in cs:
 if r['source_id']=='FORMULAIC101:033':ck('CS033:'+r['security_id'],r['raw_value'],ranking[int(r['security_id'].split(':')[1])-990200])
beta=rows('BETA1.json')
for r in beta:ck('AffineBeta:'+r['security_id'],r['raw_value'],2+int(r['security_id'].split(':')[1])-990401,1e-10)
result=dict(status='PASS_INDEPENDENT_PUBLIC_LITERALS'if not diff else'ISSUES',PID=os.getpid(),checks=checks,differences=diff,own_output_read_bytes=readbytes,original_code_or_payload_reads=0,scope='Selected public literal/analytic answers only, notall8family/all527mathoracle; EMAseedSMA+alpha2/(n+1), Betaaffine synthetic relation.')
(H/'public_literal_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PUBLIC_LITERAL',len(checks),len(diff),os.getpid())
if diff:raise SystemExit(2)
