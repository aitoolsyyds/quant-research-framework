import math

def status(cfg,rows,score):
 if len(rows)<cfg['container_bars']:return'INSUFFICIENT_MINIMUM_HISTORY'
 if cfg['kind']=='FINITE_WINDOW'and len(rows)!=cfg['container_bars']:return'WRONG_FINITE_CONTAINER'
 for r in rows:
  if not r['source_observation_present']:return'MISSING_REQUIRED_PREFIX'if cfg['kind']=='STRICT_PREFIX_STATE'else'MISSING_REQUIRED_WINDOW'
  if r['close']is None or not math.isfinite(r['close']):return'NONFINITE_REQUIRED_CLOSE'
  if r['close']<=0:return'NONPOSITIVE_REQUIRED_CLOSE'
  if r['field_issue_mask']is None or int(r['field_issue_mask'])&776:return'CLOSE_PURPOSE_MASK_REJECT'
  if r['assumed_available_at']is None or r['assumed_available_at'].tzinfo is None or r['assumed_available_at']>score:return'ASSUMED_TIME_UNAVAILABLE'
 return'VALID'
