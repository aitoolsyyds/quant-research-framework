"""PROJECT stable RSQR, centered OLS with original calendar-slot coordinates.
Intended OLS mathematics, not bitwise reproduction of unstable Qlib second moments.
"""
import math
VERSION='PROJECT_QLIB_RSQR_CENTERED_SCALED_OLS_v1'
WINDOWS=(5,10,20,30,60)
def point(values,window,index=None):
 if type(window)is not int or window not in WINDOWS:raise ValueError('EXACT_SOURCE_WINDOWS_ONLY')
 if index is None:index=len(values)-1
 if type(index)is not int or not 0<=index<len(values):raise ValueError('VALID_ENDPOINT_REQUIRED')
 start=max(0,index-window+1);segment=values[start:index+1];pairs=[]
 for slot,y in enumerate(segment):
  if y is None:continue
  if type(y)not in(int,float)or not math.isfinite(y):continue
  pairs.append((float(slot),float(y)))
 n=len(pairs)
 out={'raw':None,'project_version':VERSION,'window':window,'window_slots':len(segment),'n_finite':n,'std_ddof':1,'std_nearzero_atol':2e-5,'reason':None}
 if n<2:out['reason']='LESS_THAN_TWO_FINITE_PAIRS';return out
 # Translation before scaled second moments prevents loss of variance at high offsets.
 y0=pairs[0][1];delta=[y-y0 for x,y in pairs];scale=max(abs(y)for y in delta)
 if not math.isfinite(scale):out['reason']='NONFINITE_CENTERED_SCALE';return out
 if scale==0:out['reason']='SOURCE_NEAR_ZERO_STD_MASK';return out
 q=[y/scale for y in delta];mx=math.fsum(x for x,y in pairs)/n;my=math.fsum(q)/n
 xx=math.fsum((x-mx)**2 for x,y in pairs);yy=math.fsum((y-my)**2 for y in q);xy=math.fsum((x-mx)*(y-my)for (x,_),y in zip(pairs,q));std=scale*math.sqrt(yy/(n-1));out['stable_std_ddof1']=std
 # Exact source isclose(std, 0, atol=2e-5): rtol contributes zero.
 if std<=2e-5:out['reason']='SOURCE_NEAR_ZERO_STD_MASK';return out
 if xx<=0 or yy<=0:out['reason']='DEGENERATE_OLS';return out
 result=(xy/math.sqrt(xx)/math.sqrt(yy))**2
 if not math.isfinite(result):out['reason']='NONFINITE_OLS';return out
 out['raw']=result;return out
