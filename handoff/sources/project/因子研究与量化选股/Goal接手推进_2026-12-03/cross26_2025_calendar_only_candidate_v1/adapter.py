"""Calendar-only terminal role. Never certify covered absence for an un-read slot."""
from pathlib import Path
import ast,importlib.util
import numpy as np
H=Path(__file__).resolve().parent;G=H.parent;SOURCE=G.parent/'本地自动流水线_2026-12-03/other39_cross26'
CALENDAR_ONLY=255;CALENDAR_ONLY_ORDINAL=-2

def boundary(request,calendar):
 dates=[x['period_id']for x in calendar];assert request['scope']['year']=='2025'and request['scope']['last']=='2025-12-31';last=dates.index(request['scope']['last']);assert last==len(dates)-2 and dates[-1]=='2026-01-02'and calendar[last]['input_ready_at']==calendar[-1]['close_at'];return last

def stamp_calendar_only(values,states,ordinals,last):
 assert values.shape==states.shape and values.shape[:2]==ordinals.shape and values.shape[1]==last+2
 assert (states[:,last+1:,:]==0).all()and (ordinals[:,last+1:]==-1).all()and np.isnan(values[:,last+1:,:]).all(),'NEVER_OVERWRITE_REAL_OBSERVATIONS_WITH_CALENDAR_ROLE'
 values[:,last+1:,:]=np.nan;states[:,last+1:,:]=CALENDAR_ONLY;ordinals[:,last+1:]=CALENDAR_ONLY_ORDINAL

def verify_calendar_only(values,states,ordinals,last):
 assert values.shape==states.shape and values.shape[:2]==ordinals.shape and values.shape[1]==last+2
 assert values.dtype==np.dtype('<f8')and states.dtype==np.dtype('u1')and ordinals.dtype==np.dtype('<i8')
 assert np.isnan(values[:,last+1:,:]).all()and (states[:,last+1:,:]==CALENDAR_ONLY).all()and (ordinals[:,last+1:]==CALENDAR_ONLY_ORDINAL).all()
 s=states[:,:last+1,:];v=values[:,:last+1,:];o=ordinals[:,:last+1];assert np.isin(s,range(8)).all()and (o>=-1).all();assert np.array_equal((s!=0).all(axis=2),o>=0)and np.array_equal((s!=0).any(axis=2),o>=0);assert np.isfinite(v[s==1]).all()and np.isnan(v[s!=1]).all()

def guarded_provider(provider,last,events=None):
 def leaf(p,t,f):
  if t>last:raise ValueError('CALENDAR_ONLY_SLOT_IS_NOT_A_MARKET_OBSERVATION')
  if events is not None:events.append(t)
  return provider(p,t,f)
 return leaf

def production_market(original,request,calendar):
 last=boundary(request,calendar)
 class CalendarRoleMarket(original):
  def for_dates(self,cal):
   assert cal==calendar
   verify_calendar_only(self.values,self.states,self.ordinals,last)
   return guarded_provider(super().for_dates(cal),last)
 return CalendarRoleMarket

def preparation_sources():
 """Return isolated original functions, no imports/execution/quote reads. NS2 remains unadapted."""
 raw=(SOURCE/'prepare.py').read_text();result={};sites=[]
 for name in ['geometry','prepare']:
  n=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name==name);code=ast.get_source_segment(raw,n)
  changes=[('wanted=(refstate==1).any(axis=0)|((outstate==1)&(axis%64==scope["bucket"])).any(axis=0)','wanted=(refstate==1).any(axis=0)|(outstate==1).any(axis=0)')]if name=='geometry'else [('values=array("values","<f8",shape,0)','values=array("values","<f8",shape,np.nan)'),('for a in (values,states,ordinals):a.flush()','last=CALENDAR_BOUNDARY(r,calendar)\n    STAMP_CALENDAR_ONLY(values,states,ordinals,last)\n    for a in (values,states,ordinals):a.flush()')]
  for old,new in changes:assert code.count(old)==1;code=code.replace(old,new);sites.append(dict(function=name,old=old,new=new))
  compile(code,str(SOURCE/'prepare.py')+':calendar_role_only','exec');result[name]=code
 # Crucially retain original upper=scope.last, never calendar[-1].
 assert 'upper=r["scope"]["last"]; lower=calendar[0]["period_id"]'in result['prepare']
 return result,sites

def oracle_guard_source(bound_builder_text):
 """Original independent builder gets a boundary rejection before any state conversion."""
 text=bound_builder_text;old=' def get(self,p,t,f):\n';assert text.count(old)==1;text=text.replace(old,old+'  assert t<=dateindex[request["scope"]["last"]],"CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN"\n');old=' def pool_ready(self,t):\n';assert text.count(old)==1;text=text.replace(old,old+'  assert t<=dateindex[request["scope"]["last"]],"CALENDAR_ONLY_ORACLE_REFERENCE_FORBIDDEN"\n');compile(text,'independent_calendar_only_builder','exec');return text
