"""Required value leaves separated from source ABI array containers."""
import math

def positions(c,size):
 name=c['name'];n=int(c['parameters'].get('optInTimePeriod',1));allpos=list(range(size));last=[size-1]
 result={f:allpos for f in c['fields']}
 if name=='trange':return{'high':last,'low':last,'close':[size-2]}
 if name in ['chop','choptr']:return{'high':list(range(size-n,size)),'low':list(range(size-n,size)),'close':list(range(size-n-1,size-1))}
 if name=='willr':result['close']=last
 if name=='cdlengulfing':return{'open':[size-2,size-1],'close':[size-2,size-1]}
 if name=='cdldoji':return{'open':last,'close':last,'high':allpos[:-1],'low':allpos[:-1]}
 if name in ['cdllongleggeddoji','cdldragonflydoji','cdlgravestonedoji']:
  return{'open':last,'close':last,'high':allpos,'low':allpos}
 if name in ['cdlspinningtop','cdlhighwave']:return{'open':allpos,'close':allpos,'high':last,'low':last}
 return result
MASKS={'open':897,'high':898,'low':900,'close':776,'volume':784,'closeadj':800,'closeunadj':832}
def status(c,rows,score):
 for field,idxs in positions(c,len(rows)).items():
  for i in idxs:
   r=rows[i]
   if not r['source_observation_present']:return'MISSING_REQUIRED_PREFIX'if c['category']=='STRICT_PREFIX_STATE'else'MISSING_REQUIRED_WINDOW'
   v=r[field]
   if v is None or not math.isfinite(v):return'NONFINITE_REQUIRED_FIELD'
   if (field=='volume'and v<0)or(field!='volume'and v<=0):return'INVALID_REQUIRED_FIELD_DOMAIN'
   if r['field_issue_mask']is None or int(r['field_issue_mask'])&MASKS[field]:return'FIELD_PURPOSE_MASK_REJECT'
   if r['assumed_available_at']is None or r['assumed_available_at']>score:return'ASSUMED_DEPENDENCY_NOT_AVAILABLE'
 return'VALID'
