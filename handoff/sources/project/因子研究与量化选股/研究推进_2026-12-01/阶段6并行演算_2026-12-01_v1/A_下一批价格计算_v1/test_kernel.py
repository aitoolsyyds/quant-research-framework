from pathlib import Path
from datetime import datetime,timezone,timedelta
from decimal import Decimal
import json,copy,math
from price_kernel import raw,project_endpoint,IDS
from oracle import reference
from native_reference import native
H=Path(__file__).resolve().parent;checks=[]
def ck(n,c):checks.append({'test':n,'pass':bool(c)});assert c,n
for sid in IDS:
 for n in [1,2,10]:
  values=[10.0+i*.25 for i in range(40)];b,out=native(sid,values,n);ck(sid+f' lookback{n}',b==n and len(out)==len(values)-n)
  for i,y in enumerate(out,n):
   z=raw(sid,values[i],values[i-n],n);_,d=reference(sid,values[i],values[i-n]);ck(sid+f' native&Fraction_Decimal {n}/{i}',z==y and abs(Decimal.from_float(z)-d)<=Decimal('1e-12')+Decimal('1e-10')*abs(d))
 ck(sid+' insufficient native11 input',native(sid,[1.0]*10,10)==(0,[]))
 ck(sid+' exactly11 ->oneoutput',len(native(sid,[1.0]*11,10)[1])==1)
 for bad in [0,100001,True]:
  try:raw(sid,1.0,2.0,bad)
  except ValueError:checks.append({'test':sid+f' invalidperiod {bad}','pass':True})
  else:raise AssertionError('invalid period')
ck('ROC percent points vs ratio',raw('TALIB::ROC',110.0,100.0)==10.000000000000009 and reference('TALIB::ROC',110.0,100.0)[1]==Decimal(10))
ck('MOM priceunits notnormalized',raw('TALIB::MOM',110.0,100.0)==10.0)
ck('source ROC zero denominator ->0',native('TALIB::ROC',[0.0,2.0],1)[1]==[0.0] and raw('TALIB::ROC',2.0,0.0,1)==0)
score=datetime(2021,1,4,21,tzinfo=timezone.utc);window=[{'source_observation_present':True,'close':100.0+i,'field_issue_mask':0,'assumed_available_at':score}for i in range(11)]
for sid in IDS:
 ck(sid+' clean endpoint',project_endpoint(sid,window,score_at=score)['status']=='VALID')
 for label,update,status in [('missing',{'source_observation_present':False},'MISSING_REQUIRED_ENDPOINT'),('null',{'close':None},'NONFINITE_REQUIRED_ENDPOINT'),('nan',{'close':float('nan')},'NONFINITE_REQUIRED_ENDPOINT'),('zero',{'close':0.0},'NONPOSITIVE_PRICE_ENDPOINT'),('quality',{'field_issue_mask':776},'PURPOSE_CLOSE_MASK_REJECT'),('future',{'assumed_available_at':score+timedelta(seconds=1)},'DEPENDENCY_UNAVAILABLE')]:
  bad=copy.deepcopy(window);bad[0].update(update);ck(sid+' '+label,project_endpoint(sid,bad,score_at=score)['status']==status)
 interior=copy.deepcopy(window);interior[5].update(source_observation_present=False,close=None);ck(sid+' unrelated interior missing notfilled/notdependency',project_endpoint(sid,interior,score_at=score)==project_endpoint(sid,window,score_at=score))
 ck(sid+' short actualgrid',project_endpoint(sid,window[:-1],score_at=score)['status']=='INSUFFICIENT_FIXED_GRID_WINDOW')
try:raw('TALIB::SMA',1.,2.)
except ValueError:checks.append({'test':'unsupported SMA notsilentlyrun','pass':True})
else:raise AssertionError('unsupported source')
report={'status':'PASS_ARTIFICIAL_CORE_AND_PINNED_C_REFERENCE','checks':checks,'count':len(checks),'real_packet_reads':0,'real_factor_values':0,'source_zero_branch_separate_from_price_domain_rejection':True};(H/'test_results.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':report['status'],'count':len(checks)},ensure_ascii=False))
