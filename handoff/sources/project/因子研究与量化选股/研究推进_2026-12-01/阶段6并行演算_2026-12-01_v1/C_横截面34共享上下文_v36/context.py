"""In-memory ARTIFICIAL context. No I/O reader or REAL qualification claims."""
from datetime import datetime,date
from fractions import Fraction as F
import math,re
UNITS={'open':'USD_PER_SNAPSHOT_SPLIT_SHARE','high':'USD_PER_SNAPSHOT_SPLIT_SHARE','low':'USD_PER_SNAPSHOT_SPLIT_SHARE','close':'USD_PER_SNAPSHOT_SPLIT_SHARE','price_index':'VENDOR_ADJUSTED_PRICE_INDEX','volume':'SNAPSHOT_SPLIT_SHARES','monthly_volume':'SNAPSHOT_SPLIT_SHARES_MONTHSUM'}
CELL_KEYS={'value','state','unit','currency_basis','available_at','locator'}
STATES={'VALID','SOURCE_NULL','KNOWN_DOMAIN_INVALID','CACHE_GAP','UNKNOWN_QUALITY','UNKNOWN_UNIT','UNKNOWN_CLOCK','UNRESOLVED_IDENTITY'}
def clock(s):
 if type(s)is not str or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:Z|[+-][0-9]{2}:[0-9]{2})',s):raise ValueError('EXPLICIT_ISO_TIMEZONE_REQUIRED')
 return datetime.fromisoformat(s.replace('Z','+00:00'))
def identities(xs):
 if type(xs)is not list or not xs or len(xs)!=len(set(xs))or any(type(p)is not str or not re.fullmatch(r'ARTIFICIAL:[A-Za-z0-9_]+',p)for p in xs):raise ValueError('UNIQUE_ARTIFICIAL_ASCII_IDS')
 return xs
class Context:
 def __init__(self,dto):
  if set(dto)!={'origin','frequency','calendar_id','snapshot_id','ids','calendar','pools','rows','schedules'}:raise ValueError('EXACT_CONTEXT_SCHEMA_NO_FUTURE_LABELS')
  if dto['origin']!='ARTIFICIAL':raise ValueError('ARTIFICIAL_ONLY_NO_REAL_ROUTE')
  if dto['frequency']not in ('daily','monthly'):raise ValueError('EXPLICIT_INPUT_FREQUENCY')
  if not dto['calendar_id'].startswith('ARTIFICIAL_')or not dto['snapshot_id'].startswith('ARTIFICIAL_'):raise ValueError('ARTIFICIAL_CALENDAR_SNAPSHOT')
  self.dto=dto;self.ids=identities(dto['ids']);self.cal=dto['calendar'];self.freq=dto['frequency'];self.rows={};self.ref_limit=None
  if not self.cal or len(self.ids)*len(self.cal)>4096:raise ValueError('ARTIFICIAL_GRID_BUDGET_4096')
  last=None;lastperiod=None
  for c in self.cal:
   if set(c)!={'period_id','close_at','input_ready_at'}:raise ValueError('CALENDAR_SCHEMA')
   per=c['period_id']
   if self.freq=='monthly':
    if type(per)is not str or not re.fullmatch(r'[0-9]{6}',per):raise ValueError('CANONICAL_MONTH')
    yy,mm=int(per[:4]),int(per[4:]);date(yy,mm,1);n=yy*12+mm
    if lastperiod is not None and n!=lastperiod+1:raise ValueError('UNCOMPRESSED_CALENDAR_MONTHS_REQUIRED')
    lastperiod=n
   else:
    if type(per)is not str or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}',per):raise ValueError('CANONICAL_SESSION_DATE')
    if date.fromisoformat(per).isoformat()!=per:raise ValueError('CANONICAL_SESSION_DATE')
   a,b=clock(c['close_at']),clock(c['input_ready_at'])
   if a>=b or last is not None and a<=last:raise ValueError('ORDERED_CLOSE_AND_STRICT_READY_CLOCK')
   last=a
  if len(dto['pools'])!=len(self.cal):raise ValueError('ONE_EXPLICIT_POOL_PER_LOGICAL_PERIOD')
  for pool in dto['pools']:
   if set(pool)!={'expected_members','members','unknown_candidates','known_at','qualification_version'}:raise ValueError('POOL_SCHEMA')
   identities(pool['expected_members']);identities(pool['members'])
   if not set(pool['members'])<=set(self.ids)or not set(pool['expected_members'])<=set(self.ids):raise ValueError('POOL_NAMESPACE')
   if type(pool['unknown_candidates'])is not list or not set(pool['unknown_candidates'])<=set(self.ids):raise ValueError('UNKNOWN_CANDIDATE_NAMESPACE')
   clock(pool['known_at'])
   if not pool['qualification_version'].startswith('ARTIFICIAL_'):raise ValueError('NO_REAL_QUALIFICATION')
  allowed=set(UNITS)if self.freq=='monthly'else{'open','high','low','close','volume'}
  if self.freq=='monthly':allowed={'price_index','monthly_volume'}
  for r in dto['rows']:
   if set(r)!=({'security_id','index','fields','observation_count'}if self.freq=='monthly'else{'security_id','index','fields'}):raise ValueError('ROW_SCHEMA_NO_FORWARD_FIELDS')
   p,t=r['security_id'],r['index'];key=p,t
   if p not in self.ids or type(t)is not int or not 0<=t<len(self.cal)or key in self.rows:raise ValueError('DUPLICATE_OR_INVALID_GRID_KEY')
   if not set(r['fields'])<=allowed:raise ValueError('FIELD_ROLE_WHITELIST')
   for field,c in r['fields'].items():
    if set(c)!=CELL_KEYS or c['state']not in STATES:raise ValueError('EXACT_CELL_SCHEMA_ENUM')
    if not isinstance(c['locator'],str)or not c['locator'].startswith('ARTIFICIAL:'):raise ValueError('ARTIFICIAL_LOCATOR')
    if c['available_at']is not None:clock(c['available_at'])
    if c['state']=='VALID'and(type(c['value'])is not float or not math.isfinite(c['value'])):raise ValueError('VALID_FINITE_FLOAT64_REQUIRED')
    if c['state']=='SOURCE_NULL'and c['value']is not None:raise ValueError('SOURCE_NULL_REQUIRES_EXPLICIT_NULL')
   if self.freq=='monthly':
    z=r['observation_count']
    if set(z)!={'lower','upper','available_at','locator'}or any(v is not None and(type(v)is not int or v<0)for v in[z['lower'],z['upper']])or z['lower']is not None and z['upper']is not None and z['lower']>z['upper']:raise ValueError('COUNT_BOUNDS_NOT_IPO_INFERENCE')
    clock(z['available_at'])
    if not str(z['locator']).startswith('ARTIFICIAL:'):raise ValueError('COUNT_LOCATOR')
   self.rows[key]=r
  self.schedules={}
  for q in dto['schedules']:
   if set(q)!={'period_id','asof_index','signal_available_at','output_ids','eligibility_known_at'}:raise ValueError('SCHEDULE_SCHEMA')
   t=q['asof_index'];identities(q['output_ids'])
   if type(t)is not int or not 0<=t<len(self.cal)or q['period_id']!=self.cal[t]['period_id']or q['period_id']in self.schedules or not set(q['output_ids'])<=set(self.ids):raise ValueError('EXACT_SCORE_PERIOD_AND_OUTPUT_NAMESPACE')
   sig=clock(q['signal_available_at'])
   if sig<clock(self.cal[t]['input_ready_at'])or clock(q['eligibility_known_at'])>sig:raise ValueError('SCORE_OR_ELIGIBILITY_CLOCK')
   self.schedules[q['period_id']]=q
  self.reset(next(iter(self.schedules)))
 def reset(self,period):
  self.schedule=self.schedules[period];self.signal=clock(self.schedule['signal_available_at']);self.unknown=[];self.known_nulls=set();self.refs={};self.max_clock=None;self.ref_limit=None
 def mark(self,reason):self.unknown.append(reason)
 def pool(self,t):
  if t<0 or t>=len(self.cal):return []
  z=self.dto['pools'][t];members=z['members']
  if set(members)!=set(z['expected_members'])or z['unknown_candidates']:self.mark('INCOMPLETE_OR_UNKNOWN_REFERENCE_POOL:'+str(t))
  if clock(z['known_at'])>clock(self.cal[t]['input_ready_at']):self.mark('FUTURE_POOL_KNOWLEDGE:'+str(t))
  return members
 def leaf(self,p,t,field):
  if t<0 or t>=len(self.cal):self.known_nulls.add('STRUCTURAL_PREHISTORY');return None
  r=self.rows.get((p,t));c=None if r is None else r['fields'].get(field)
  if c is None:self.mark('CACHE_GAP:'+p+':'+str(t)+':'+field);return None
  state=c['state'];key=(p,t,field);self.refs[key]=dict(c,security_id=p,index=t,field=field)
  if state not in {'VALID','SOURCE_NULL','KNOWN_DOMAIN_INVALID'}:self.mark(state+':'+p+':'+str(t)+':'+field);return None
  if c['unit']!=UNITS[field]or c['currency_basis']!='USD_FIXED_SNAPSHOT':self.mark('UNKNOWN_OR_WRONG_UNIT:'+p+':'+str(t)+':'+field);return None
  a=c['available_at']
  if a is None:self.mark('UNKNOWN_CLOCK:'+p+':'+str(t)+':'+field);return None
  a=clock(a);limit=self.signal if self.ref_limit is None else min(self.signal,self.ref_limit)
  if a<clock(self.cal[t]['input_ready_at'])or a>limit:self.mark('INPUT_CLOCK_NOT_READY:'+p+':'+str(t)+':'+field);return None
  if self.max_clock is None or a>self.max_clock:self.max_clock=a
  if state!='VALID':self.known_nulls.add(state);return None
  v=c['value']
  if v<0 or (field not in {'volume','monthly_volume'}and v==0):self.known_nulls.add('KNOWN_DOMAIN_INVALID');return None
  return F.from_float(v)
 def count_gate(self,p,t):
  r=self.rows.get((p,t))
  if r is None:self.mark('COUNT_EVIDENCE_GAP');return None
  c=r['observation_count'];a=clock(c['available_at'])
  self.refs[p,t,'observation_count']=dict(c,security_id=p,index=t,field='observation_count')
  if a>self.signal:self.mark('COUNT_NOT_YET_AVAILABLE');return None
  if self.max_clock is None or a>self.max_clock:self.max_clock=a
  if c['lower']is not None and c['lower']>=24:return True
  if c['upper']is not None and c['upper']<24:return False
  self.mark('UNKNOWN_OBSERVATION_AGE_NOT_IPO');return None
