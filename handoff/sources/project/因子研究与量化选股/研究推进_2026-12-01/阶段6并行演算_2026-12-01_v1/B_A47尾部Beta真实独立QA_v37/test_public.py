from pathlib import Path
from datetime import datetime,timedelta,timezone
from fractions import Fraction as F
import json,os
from oracle import classify,centered_ols,tail
H=Path(__file__).resolve().parent;checks=[]
def ck(name,ok):assert ok,name;checks.append(name)
a=[dict(x=float(i),y=float(3+2*i),xs='VALID',ys='VALID')for i in range(140)]
for i in range(20,69):a[i].update(ys='KNOWN_EXCLUDED',y=None)
r=centered_ols(a);ck('120observed_then_drop_71pairs',r['window']==120 and r['pairs']==71 and r['status']=='NATIVE_LT72_VALID_PAIRS')
a[68].update(ys='VALID',y=float(3+2*68));r=centered_ols(a);ck('72pairs_intercept',r['pairs']==72 and r['value']==2 and r['intercept']==3)
a[0]['xs']='HELD';ck('past120_outside_held_not_included',centered_ols(a)['value']==2);a[-1]['xs']='HELD';ck('held_inside_not_pair_drop',centered_ols(a)['status']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT')
r=tail([-3.,-3.]+[float(i)for i in range(1,19)]);ck('lower_quantile_ties_all_included',r['order']==0 and r['cutoff']==-3 and r['n']==2)
r=tail([float(i)for i in range(-40,0)]);ck('lower_rank_not_interpolated',r['cutoff']==-39 and r['order']==1 and r['n']==2)
ck('zero_cutoff_not0',tail([0.]*100)['status']=='HELD_SOURCE_LOG_ZERO_CUTOFF')
t=datetime(2010,2,1,21,tzinfo=timezone.utc);late=datetime(2011,1,1,tzinfo=timezone.utc)
for v,code,mask,at,state in[(.1,0,0,t,'VALID'),(None,1,None,None,'KNOWN_EXCLUDED'),(.1,2,0,t,'HELD'),(None,0,0,t,'HELD'),(.1,0,800,t,'HELD'),(.1,0,1,t,'VALID'),(.1,0,0,late,'KNOWN_EXCLUDED'),(.1,99,0,t,'HELD'),(.1,True,0,t,'HELD')]:ck('quality_'+str((code,mask,state)),classify(v,code,mask,at,t)[0]==state)
ck('ownmonth_ref_not2021_signal',classify(.1,0,0,late,t)[0]=='KNOWN_EXCLUDED'and late<datetime(2021,1,4,tzinfo=timezone.utc))
(H/'public_checks.json').write_text(json.dumps(dict(status='PASS_ARTIFICIAL_BEFORE_REAL',PID=os.getpid(),actual_exit=0,checks=checks,count=len(checks),real_input_reads=0,producer_kernel_imports=0),ensure_ascii=False,indent=2));print('PASS_PUBLIC',len(checks),os.getpid())
