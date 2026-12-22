"""Artificialcomponentinjection tests C trendcounter/crossing/override control independently."""
import sys,json
from pathlib import Path
from fractions import Fraction as F
from unittest.mock import patch
P=Path(__file__).resolve().parent;B=json.loads((P/'input_bindings.json').read_text());sys.path.insert(0,str(Path(B['PUBLIC_CODE_READY']['path']).parent/'public_review'))
import full_state as t
from arithmetic import I,S

def source_control(sine,lead,ps,pl,days,period,delta,sm,tl):
 mode=1
 if (sine>lead and ps<=pl)or(sine<lead and ps>=pl):days=0;mode=0
 days+=1
 if days<F(.5)*period:mode=0
 if F(.67)*360/period<delta<F(1.5)*360/period:mode=0
 if tl!=0 and abs((sm-tl)/tl)>=F(.015):mode=1
 return days,mode
checks=[]
for label,jump in [('zeroPrices',False),('overrideAfterCross',True)]:
 def supplied(history,i,n,sp,prev):
  sine=0 if i<=70 else 1 if i<=72 else -1
  return I.point(0),I.point(sine),I.point(0),{'status':'EXPLICIT_ARTIFICIAL_PHASE_COMPONENT_INJECTION'}
 x=[0.0]*84 if not jump else[10.0]*84
 if jump:x[71]=1000.0
 with patch.object(t,'period_update',lambda old,re,im:(I.point(10),'ARTIFICIAL_FIXED_PERIOD')),patch.object(t,'phase_step',supplied):actual=t.compute(x,'HT')
 days=0;ps=pl=F(0);prevphase=F(0);counts=0
 for trace in actual['states']:
  i=trace['ordinal'];phase=F(0);si=F(0)if i<=70 else F(1)if i<=72 else F(-1);le=F(0);sp=F(int(trace['smoothPeriod']['lo']),S);sm=F(int(trace['smoothed']['lo']),S);tl=F(int(trace['trendline']['lo']),S)
  # Interval endpoints differonlyfarbelowstrictcontrolmargins here; no boundarysampling claim.
  days,mode=source_control(si,le,ps,pl,days,sp,phase-prevphase,sm,tl);ps,pl=si,le;prevphase=phase
  assert days in trace['days_possible']and mode in trace['mode_possible']
  if i>=63:
   assert trace['mode_possible']==[mode];counts+=1
  if i==70:assert trace['cross_possible']==[False]
  if i==71:assert trace['cross_possible']==[True]and trace['days_possible']==[1];assert mode==(1 if jump else 0)
 checks.append({'case':label,'source_literal_vs_interval_control_output_rows':counts,'inclusive_previous_equal_and_strict_current_equal':True,'reset_then_increment_to1':True,'override_after_all_other_rules':jump,'pass':True})
(P/'control_results.json').write_text(json.dumps({'status':'PASS_PUBLIC_CONTROL_COMPONENTS_ONLY','checks':checks,'phase_is_artificial_component_injection_not_full_algorithm_or_realdata':True},ensure_ascii=False,indent=2)+'\n');print('PASS_CONTROL',len(checks))
