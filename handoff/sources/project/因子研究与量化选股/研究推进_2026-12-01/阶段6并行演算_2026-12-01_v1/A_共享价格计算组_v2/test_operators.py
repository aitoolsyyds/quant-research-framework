from pathlib import Path
from decimal import Decimal
import json,math,copy,random
from datetime import datetime,timezone,timedelta
from kernel import compute,usable_window
from oracle import answer
from native import call
H=Path(__file__).resolve().parent;contract=json.loads((H/'contract.json').read_text());checks=[];diagnostics=[]
def tolerance(name,d):return(Decimal('1e-10')+Decimal('1e-9')*abs(d))if name.startswith('LINEARREG')or name=='TSF'else(Decimal('1e-12')+Decimal('1e-10')*abs(d))
for sid,c in contract['source_contracts'].items():
 name=sid.split('::')[1];p=c['parameters'];size=c['window_container_bars'];rng=random.Random(7)
 cases={'constant':[10.0]*size,'ascending':[1.0+i*.25 for i in range(size)],'ties':[3.0+(i%4)for i in range(size)],'random':[20.+rng.random()*5 for i in range(size)]}
 for label,x in cases.items():
  start,out=call(name,x,p);assert start==size-1 and len(out)==1,(name,start,len(out),size);d=answer(name,x,p);stable=compute(name,x,p);native=out[0];nd=abs(Decimal.from_float(native)-d);sd=abs(Decimal.from_float(stable)-d);ok=nd<=tolerance(name,d)and sd<=tolerance(name,d);checks.append({'source_id':sid,'case':label,'native':native,'stable_candidate':stable,'Decimal80':str(d),'native_error':str(nd),'stable_error':str(sd),'pass':ok});assert ok,(name,label,native,stable,str(d))
 # Test sliding mechanics beyond seed, without shared window implementation.
 seq=[10.+((i*13)%31)/10 for i in range(size+7)];start,out=call(name,seq,p)
 for i,y in enumerate(out,start):
  x=seq[i-size+1:i+1];d=answer(name,x,p);err=abs(Decimal.from_float(y)-d);assert err<=tolerance(name,d),(name,i,y,str(d));checks.append({'source_id':sid,'case':'sliding_'+str(i),'pass':True})
 # Stress is separately reported, NEVER silently treated as mathematical PASS.
 stress=[1e16+(i%7)*2 for i in range(size+3)];start,out=call(name,stress,p);x=stress[-size:];d=answer(name,x,p);err=abs(Decimal.from_float(out[-1])-d);diagnostics.append({'source_id':sid,'case':'high_offset_small_changes','native_raw':out[-1],'Decimal80':str(d),'native_abs_error':str(err),'within_same_preregistered_tol':err<=tolerance(name,d),'adoption':'diagnostic only, not hidden by widening; sourceC remainsdistinctfromstablecandidate'})
 # Project required-leaf masks and endpoint-only behavior are independent ofnative NaN behavior.
 rows=[{'source_observation_present':True,'close':2.0+i*.1,'field_issue_mask':0,'assumed_available_at':datetime(2021,1,4,21,tzinfo=timezone.utc)}for i in range(size)];score=rows[0]['assumed_available_at']
 for key,value,status in [('source_observation_present',False,'MISSING_REQUIRED_WINDOW'),('close',None,'NONFINITE_REQUIRED_WINDOW'),('field_issue_mask',776,'PURPOSE_FIELD_MASK_REJECT'),('assumed_available_at',score+timedelta(seconds=1),'UNAVAILABLE_DEPENDENCY')]:
  bad=copy.deepcopy(rows);bad[0][key]=value;assert usable_window(name,bad,score)==status;checks.append({'source_id':sid,'case':'reject_'+key,'pass':True})
 if name in ['ROCP','ROCR','ROCR100']:
  bad=copy.deepcopy(rows);bad[4].update(source_observation_present=False,close=None);assert usable_window(name,bad,score)=='VALID';checks.append({'source_id':sid,'case':'interior_gap_notvalue_dependency','pass':True})
# ABI/scale intention: test all relevant values. This proves explicitbridge math, not officialgeneratedABI.
x=[1.,2.,3.,4.,5.]
for scale in [-2.,0.,1.,2.]:
 _,a=call('VAR',x,{'optInTimePeriod':3,'optInNbDev':scale});_,b=call('STDDEV',x,{'optInTimePeriod':3,'optInNbDev':scale});assert all(abs(v-2/3)<1e-13 for v in a);assert all(abs(v-math.sqrt(2/3)*scale)<1e-13 for v in b);checks.append({'case':'explicitVAR_STDDEV_bridge_scale_'+str(scale),'pass':True})
report={'status':'PASS_STANDARD_ARTIFICIAL_OPERATOR_AND_PRIVATE_C_HARNESS_CASES_WITH_STRESS_LIMITS_RETAINED','checks':checks,'count':len(checks),'stress_diagnostics':diagnostics,'stress_failures':[d['source_id']for d in diagnostics if not d['within_same_preregistered_tol']],'production_packet_reads':0,'native_harness_not_officialreleaseABI':True};(H/'operator_tests.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':report['status'],'checks':len(checks),'stress_failures':report['stress_failures']},ensure_ascii=False))
