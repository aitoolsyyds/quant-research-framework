"""D-owned nonconstant artificial fixtures and literal representative oracles."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime,timedelta,timezone
from copy import deepcopy
import json,sys,importlib.machinery,resource,time,os
sys.dont_write_bytecode=True
R=Path(__file__).resolve().parent;C=R.parent/'C_横截面34共享上下文_v36';PROJECT=R.parents[3]
links=json.loads((C/'input_bindings.json').read_text());allowed={Path(x['path']).resolve()for x in links['pure_kernels']};reads=set();writes=set()
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(os.fsdecode(args[0])).resolve();write=bool(args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT))
 if not p.is_relative_to(PROJECT)or p.is_relative_to(PROJECT/'.venv-qlib'):return
 if write:
  if not p.is_relative_to(R):raise RuntimeError('WRITE_OUTSIDE_D33:'+str(p))
  writes.add(str(p));return
 if not(p.is_relative_to(R)or p.is_relative_to(C)or p in allowed):raise RuntimeError('UNAUTHORIZED_PROJECT_READ:'+str(p))
 reads.add(str(p))
original=importlib.machinery.SourceFileLoader.get_code
def source_only(loader,name):
 p=Path(loader.path).resolve()
 if p.is_relative_to(C)or p.is_relative_to(R)or p in allowed:return loader.source_to_code(loader.get_data(loader.path),loader.path)
 return original(loader,name)
importlib.machinery.SourceFileLoader.get_code=source_only;sys.addaudithook(audit);sys.path.insert(0,str(C))
import component as producer
UNITS={'open':'USD_PER_SNAPSHOT_SPLIT_SHARE','high':'USD_PER_SNAPSHOT_SPLIT_SHARE','low':'USD_PER_SNAPSHOT_SPLIT_SHARE','close':'USD_PER_SNAPSHOT_SPLIT_SHARE','volume':'SNAPSHOT_SPLIT_SHARES','price_index':'VENDOR_ADJUSTED_PRICE_INDEX','monthly_volume':'SNAPSHOT_SPLIT_SHARES_MONTHSUM'}

def make(freq='daily'):
 ids=[f'ARTIFICIAL:Q{i:02d}'for i in range(12 if freq=='daily'else 20)];n=260 if freq=='daily'else 40;cal=[];pools=[];rows=[]
 for t in range(n):
  day=datetime(2010,1,1,21,tzinfo=timezone.utc)+timedelta(days=t)if freq=='daily'else datetime(2010+t//12,t%12+1,1,21,tzinfo=timezone.utc)
  period=day.date().isoformat()if freq=='daily'else f'{day.year:04d}{day.month:02d}';close=day.isoformat();ready=(day+timedelta(hours=1)).isoformat();cal.append(dict(period_id=period,close_at=close,input_ready_at=ready));members=ids[:-1]if freq=='daily'and t%5==4 else ids[:];pools.append(dict(expected_members=members[:],members=members[:],unknown_candidates=[],known_at=close,qualification_version='ARTIFICIAL_D33_EXPLICIT_POOL'))
  for i,p in enumerate(ids):
   if freq=='daily':
    b=200+5*i+t/8+((t+2*i)%11)/16;o=b+((t*3+i)%7-3)/32;c=b+((t+i*2)%5-2)/16
    vals=dict(open=o,close=c,high=max(o,c)+.5,low=min(o,c)-.75,volume=1024+64*i+((t*(i+1))%17)*16)
   else:
    a=1+(20-i)/1024;z=1+(i+1)/64;price=2048*a**min(t,31)*z**max(0,t-31);vals=dict(price_index=price,monthly_volume=2048+128*i+8*(t%4))
   fields={f:dict(value=float(v),state='VALID',unit=UNITS[f],currency_basis='USD_FIXED_SNAPSHOT',available_at=ready,locator=f'ARTIFICIAL:D33:{p}:{t}:{f}')for f,v in vals.items()};r=dict(security_id=p,index=t,fields=fields)
   if freq=='monthly':r['observation_count']=dict(lower=40+t,upper=40+t,available_at=ready,locator=f'ARTIFICIAL:D33:COUNT:{p}:{t}')
   rows.append(r)
 schedules=[dict(period_id=cal[t]['period_id'],asof_index=t,signal_available_at=(datetime.fromisoformat(cal[t]['input_ready_at'])+timedelta(seconds=2)).isoformat(),output_ids=ids[:],eligibility_known_at=cal[t]['close_at'])for t in (n-2,n-1)]
 return dict(origin='ARTIFICIAL',frequency=freq,calendar_id='ARTIFICIAL_D33_LOGICAL',snapshot_id='ARTIFICIAL_D33_NEW',ids=ids,calendar=cal,pools=pools,rows=rows,schedules=schedules)

def rank(vs):
 values=[v for v in vs.values()if v is not None];n=len(values)
 return {p:None if v is None else F(sum(2*(x<v)+(x==v)for x in values)+1,2*n)for p,v in vs.items()}

def corr(x,y):
 if any(v is None for v in x+y):return None
 n=len(x);sx=sum(x);sy=sum(y);xy=n*sum(a*b for a,b in zip(x,y))-sx*sy;xx=n*sum(a*a for a in x)-sx*sx;yy=n*sum(b*b for b in y)-sy*sy
 if not xx or not yy:return None
 with localcontext()as c:
  c.prec=80;d=lambda v:Decimal(v.numerator)/Decimal(v.denominator);return float(d(xy)/(d(xx)*d(yy)).sqrt())

def run():
 started=time.monotonic();d=make();mo=make('monthly');checks=[];literal=[];index={(r['security_id'],r['index']):r for r in d['rows']}
 def leaf(p,t,f):return F.from_float(index[p,t]['fields'][f]['value'])
 def row(dto,p,t):return next(r for r in dto['rows']if r['security_id']==p and r['index']==t)
 def check(name,ok):assert ok,name;checks.append(name)
 def call(sid,dto):return producer.calculate(producer.request(sid),dto)
 outputs={sid:call(sid,d if sid.startswith('FORMULAIC')else mo)for sid in producer.SPECS};check('exact34 callable',len(outputs)==34 and sum(len(x['rows'])for x in outputs.values())==848)
 # Independent pair-count ranks, centered exact moments and Decimal80 sqrt.
 for q in d['schedules']:
  t=q['asof_index'];pool=d['pools'][t]['members'];raw33={p:leaf(p,t,'open')/leaf(p,t,'close')-1 for p in pool};r33=rank(raw33)
  ten={}
  for p in pool:
   x=[leaf(p,k,'close')for k in range(t-4,t+1)];ds=[b-a for a,b in zip(x,x[1:])];ten[p]=ds[-1]if min(ds)>0 or max(ds)<0 else-ds[-1]
  r10=rank(ten);h37={};c37={}
  for p in pool:
   x=[leaf(p,k,'open')-leaf(p,k,'close')for k in range(t-200,t)];y=[leaf(p,k+1,'close')for k in range(t-200,t)];n=200;xy=n*sum(a*b for a,b in zip(x,y))-sum(x)*sum(y);xx=n*sum(a*a for a in x)-sum(x)**2;yy=n*sum(a*a for a in y)-sum(y)**2
   h37[p]=None if xx*yy==0 else (1 if xy>0 else -1 if xy<0 else 0)*xy*xy/(xx*yy);c37[p]=leaf(p,t,'open')-leaf(p,t,'close')
  rh,rc=rank(h37),rank(c37)
  for sid,expected in [('033',r33),('010',r10),('037',{p:None if rh[p]is None or rc[p]is None else rh[p]+rc[p]for p in pool})]:
   for r in outputs['FORMULAIC101:'+sid]['rows']:
    if r['period_id']!=q['period_id']:continue
    e=expected.get(r['security_id']);check('literal '+sid+r['security_id']+str(t),r['raw']==(float(e)if e is not None else None));literal.append(dict(source=sid,security_id=r['security_id'],period=r['period_id'],expected=str(e),actual=r['raw']))
  historical_open={k:rank({p:leaf(p,k,'open')for p in d['pools'][k]['members']})for k in range(t-9,t+1)};historical_vol={k:rank({p:leaf(p,k,'volume')for p in d['pools'][k]['members']})for k in range(t-9,t+1)}
  for sid in ['006','003']:
   for r in outputs['FORMULAIC101:'+sid]['rows']:
    if r['period_id']!=q['period_id']:continue
    p=r['security_id']
    if sid=='006':a=[leaf(p,k,'open')for k in range(t-9,t+1)];b=[leaf(p,k,'volume')for k in range(t-9,t+1)]
    else:a=[historical_open[k].get(p)for k in range(t-9,t+1)];b=[historical_vol[k].get(p)for k in range(t-9,t+1)]
    cr=corr(a,b);e=None if cr is None else-cr;check('literal '+sid+p+str(t),r['raw']is None if e is None else r['raw']is not None and abs(r['raw']-e)<3e-14);literal.append(dict(source=sid,security_id=p,period=r['period_id'],expected=e,actual=r['raw']))
 for sid in ['MomRev','MomVol']:
  for r in outputs['OSAP:2026.10:'+sid]['rows']:
   i=mo['ids'].index(r['security_id']);e=(0. if i<4 else 1. if i>=16 else None)if sid=='MomRev'else(float(i//2+1)if i>=13 else None)
   check('literal '+sid+r['security_id']+r['period_id'],r['raw']==e);literal.append(dict(source=sid,security_id=r['security_id'],period=r['period_id'],expected=e,actual=r['raw']))
 # Separate full reference vs output universe, current and historical closure.
 subset=deepcopy(d)
 for q in subset['schedules']:q['output_ids']=d['ids'][:3]
 z=call('FORMULAIC101:033',subset);expected={(r['security_id'],r['period_id']):r['raw']for r in outputs['FORMULAIC101:033']['rows']};check('output subset preserves whole-pool rank',all(r['raw']==expected[r['security_id'],r['period_id']]for r in z['rows']))
 missing=deepcopy(d);missing['pools'][257]['members'].pop();z=call('FORMULAIC101:003',missing);check('incomplete historical required rank holds',all(r['status']=='HELD'for r in z['rows']));check('time-only006 independent of CSpool',call('FORMULAIC101:006',missing)['rows']==outputs['FORMULAIC101:006']['rows'])
 # Original producer fixture259 has11 by declaration (259=7*37), not12.
 from artificial_fixtures import fixture as original_fixture,row as original_row
 original=original_fixture();n=len(original['pools'][259]['members']);check('original259 is11 explicit members',259%7==0 and n==11)
 p=original['ids'][0];null=deepcopy(original);ce=original_row(null,p,259)['fields']['open'];ce['value']=None;ce['state']='SOURCE_NULL';z=call('FORMULAIC101:033',null);stats=z['diagnostics'][-1]['nodes'][0];check('original null full11 valid10',stats['full_denominator']==11 and stats['valid_denominator']==10)
 ce['state']='CACHE_GAP';z=call('FORMULAIC101:033',null);check('unknown never silently dropped from rank',all(r['status']=='HELD'for r in z['rows']if r['period_id']==null['calendar'][259]['period_id']))
 # Current O NULL affects037 second component only, not history component.
 special=deepcopy(original);ce=original_row(special,p,259)['fields']['open'];ce.update(value=None,state='SOURCE_NULL');z=call('FORMULAIC101:037',special);nodes=z['diagnostics'][-1]['nodes'];check('037 first currentO independent',next(n for n in nodes if n['node']=='037_first_history_only')['valid_denominator']==11);check('037 second explicit currentO NULL',next(n for n in nodes if n['node']=='037_second_current_only')['valid_denominator']==10)
 # Unit/clock dependencies are scoped; unknown rank input remains a whole-node hold.
 wrong=deepcopy(d);ce=row(wrong,d['ids'][0],259)['fields']['volume'];ce['unit']='USD';check('irrelevant volume unit not global033',call('FORMULAIC101:033',wrong)['rows']==outputs['FORMULAIC101:033']['rows']);check('required volume unit holds016',all(r['status']=='HELD'for r in call('FORMULAIC101:016',wrong)['rows']if r['period_id']==d['calendar'][259]['period_id']))
 wrong=deepcopy(d);row(wrong,d['ids'][0],259)['fields']['open']['available_at']='2099-01-01T00:00:00Z';check('future required cell holds current node',all(r['status']=='HELD'for r in call('FORMULAIC101:033',wrong)['rows']if r['period_id']==d['calendar'][259]['period_id']))
 # Exact tie literal with five members [0.5,0.5,1,2,2] gives [3/10,3/10,3/5,9/10,9/10].
 tied=deepcopy(d);t=259;ps=tied['ids'][:5];tied['pools'][t].update(members=ps[:],expected_members=ps[:]);tied['schedules']=tied['schedules'][-1:];tied['schedules'][0]['output_ids']=ps
 for p,o in zip(ps,[1.,1.,2.,4.,4.]):row(tied,p,t)['fields']['open']['value']=o;row(tied,p,t)['fields']['close']['value']=2.
 check('tie literal average ordinal over Nvalid',[r['raw']for r in call('FORMULAIC101:033',tied)['rows']]==[.3,.3,.6,.9,.9])
 summary=dict(status='PASS_BOUNDED_INDEPENDENT_MATH_AND_SCOPE_WITH_SEPARATE_CLOCK_ISSUE',checks=len(checks),check_names=checks,literal_answers=len(literal),sources_called=34,output_rows=sum(len(x['rows'])for x in outputs.values()),seconds=time.monotonic()-started,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_paid_Beta_reads=0)
 (R/'independent_result.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');(R/'literal_answers.json').write_text(json.dumps(literal,ensure_ascii=False,indent=2)+'\n');(R/'own_artificial_outputs.json').write_text(json.dumps(outputs,ensure_ascii=False,indent=2)+'\n');(R/'own_audit.json').write_text(json.dumps(dict(project_reads=sorted(reads),writes=sorted(writes),scope='Python audit plus reviewed sources, not OS sandbox'),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in summary.items()if k!='check_names'}))
if __name__=='__main__':run()
