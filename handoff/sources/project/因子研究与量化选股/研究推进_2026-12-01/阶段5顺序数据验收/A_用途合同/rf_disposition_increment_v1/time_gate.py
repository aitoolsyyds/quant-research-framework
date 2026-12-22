"""RF economic-dependency model only; no RF values, returns or factors."""
from pathlib import Path
from datetime import datetime,date,time,timedelta,timezone
from zoneinfo import ZoneInfo
import csv,gzip,hashlib,re,calendar
ROUTE='JKP_FF_MONTHLY_DIV21_FIXED202609_COMPLETED_PERIOD_RESEARCH_ONLY'
PURPOSE='fixed_vintage_completed_period_offline_validation'
CALENDAR=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz')
CALENDAR_SHA='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
NY=ZoneInfo('America/New_York');UTC=timezone.utc
class RFTimeInputError(ValueError):pass
def aware(v):
 if not isinstance(v,str):raise RFTimeInputError('decision_at must be an explicit aware ISO string')
 try:t=datetime.fromisoformat(v)
 except ValueError as e:raise RFTimeInputError('invalid decision timestamp') from e
 if t.tzinfo is None or t.utcoffset() is None:raise RFTimeInputError('timezone is required')
 return t.astimezone(UTC)
def raw_date(v):
 if not isinstance(v,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',v):raise RFTimeInputError('dependency observation must be exact US-market ISO date, not shifted month')
 try:return date.fromisoformat(v)
 except ValueError as e:raise RFTimeInputError('invalid dependency date') from e
def load_sessions(path=CALENDAR):
 path=Path(path)
 if not path.is_file():return None,'MISSING_CALENDAR'
 if hashlib.sha256(path.read_bytes()).hexdigest()!=CALENDAR_SHA:return None,'UNBOUND_CALENDAR'
 with gzip.open(path,'rt') as f:rows=list(csv.DictReader(f))
 sessions=[]
 for r in rows:
  d=raw_date(r['session_date'])
  if not date(1997,12,31)<=d<=date(2026,12,31):continue
  c=aware(r['close']);sessions.append((d,c))
 if not sessions or [d for d,c in sessions]!=sorted(set(d for d,c in sessions)):return None,'INVALID_CALENDAR'
 return sessions,None
def evaluate_time(dependency_observation_dates,decision_at,*,purpose,route_id=ROUTE,calendar_path=CALENDAR):
 decision=aware(decision_at)
 if not isinstance(dependency_observation_dates,(list,tuple)) or not dependency_observation_dates:raise RFTimeInputError('nonempty complete dependency observation-date list required')
 dates=[raw_date(v) for v in dependency_observation_dates];months=sorted({(d.year,d.month) for d in dates})
 result={'route_id':route_id,'purpose':purpose,'dependency_observation_dates':list(dependency_observation_dates),'dependency_months':[f'{y}{m:02d}' for y,m in months],'decision_at':decision.isoformat(),'historical_vendor_available_at':None,'historical_published_available_at':None,'strict_as_published_available_at':None,'modeled_time_is_not_publication_evidence':True,'no_factor_execution_permission':True,'periods':[],'economic_dependency_end':None,'research_use_not_before':None}
 if route_id!=ROUTE:return {**result,'status':'BLOCKED_UNAPPROVED_ROUTE'}
 if purpose!=PURPOSE:return {**result,'status':'BLOCKED_PURPOSE_STRICT_AS_PUBLISHED_OR_LIVE_NOT_APPROVED'}
 sessions,error=load_sessions(calendar_path)
 if error:return {**result,'status':'WAIT_'+error}
 for y,m in months:
  # Source RF vintage ends202609. Do not extrapolate missing months or RF values.
  end=date(y,m,calendar.monthrange(y,m)[1]);complete=datetime.combine(end+timedelta(days=1),time(),NY)
  economic_end=complete-timedelta(microseconds=1)
  if not date(1997,12,31)<=end<=date(2026,12,31):return {**result,'status':'WAIT_CALENDAR_SCOPE'}
  later=next(((d,c) for d,c in sessions if d>end),None)
  if later is None:return {**result,'status':'WAIT_NEXT_MONTH_SESSION'}
  session,not_before=later
  result['periods'].append({'original_RF_month':f'{y}{m:02d}','economic_dependency_end':economic_end.astimezone(UTC).isoformat(),'period_complete_boundary':complete.astimezone(UTC).isoformat(),'first_strictly_later_session':session.isoformat(),'research_use_not_before':not_before.isoformat(),'historical_vendor_available_at':None,'historical_published_available_at':None})
 result['economic_dependency_end']=max(p['economic_dependency_end'] for p in result['periods']);result['research_use_not_before']=max(p['research_use_not_before'] for p in result['periods'])
 if any(decision<datetime.fromisoformat(p['period_complete_boundary']) for p in result['periods']):return {**result,'status':'BLOCKED_UNCOMPLETED_DEPENDENCY_MONTH'}
 if any(not '192607'<=p['original_RF_month']<='202609' for p in result['periods']):return {**result,'status':'WAIT_RF_MONTH_OUTSIDE_FIXED_VINTAGE'}
 if decision<datetime.fromisoformat(result['research_use_not_before']):return {**result,'status':'BLOCKED_BEFORE_RESEARCH_USE_NOT_BEFORE'}
 return {**result,'status':'ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY'}
