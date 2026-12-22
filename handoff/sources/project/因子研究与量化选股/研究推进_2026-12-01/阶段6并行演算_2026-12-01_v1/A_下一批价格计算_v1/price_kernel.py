"""Direct endpoint-only MOM/ROC, no full-prefix imputation or returns labels."""
import math
IDS=('TALIB::MOM','TALIB::ROC')
def raw(source_id,current,lag,period=10):
 if source_id not in IDS:raise ValueError('unsupported source ID')
 if type(period)is not int or not 1<=period<=100000:raise ValueError('source period range')
 if not all(type(x)in (int,float) and math.isfinite(x) for x in [current,lag]):raise ValueError('finite numeric inputs required')
 return current-lag if source_id=='TALIB::MOM' else ((current/lag)-1.0)*100.0 if lag!=0 else 0.0

def project_endpoint(source_id,window,period=10,score_at=None):
 if source_id not in IDS or type(period)is not int or not 1<=period<=100000:raise ValueError('source/parameter rejected')
 if len(window)!=period+1:return {'raw':None,'status':'INSUFFICIENT_FIXED_GRID_WINDOW'}
 for row in [window[0],window[-1]]:
  if not row['source_observation_present']:return {'raw':None,'status':'MISSING_REQUIRED_ENDPOINT'}
  x=row['close']
  if x is None or isinstance(x,bool) or not math.isfinite(float(x)):return {'raw':None,'status':'NONFINITE_REQUIRED_ENDPOINT'}
  if float(x)<=0:return {'raw':None,'status':'NONPOSITIVE_PRICE_ENDPOINT'}
  if row['field_issue_mask']is None or int(row['field_issue_mask'])&776:return {'raw':None,'status':'PURPOSE_CLOSE_MASK_REJECT'}
  if row['assumed_available_at']is None or row['assumed_available_at']>score_at:return {'raw':None,'status':'DEPENDENCY_UNAVAILABLE'}
 value=raw(source_id,float(window[-1]['close']),float(window[0]['close']),period)
 if not math.isfinite(value):return {'raw':None,'status':'NONFINITE_OUTPUT'}
 return {'raw':value,'status':'VALID'}
