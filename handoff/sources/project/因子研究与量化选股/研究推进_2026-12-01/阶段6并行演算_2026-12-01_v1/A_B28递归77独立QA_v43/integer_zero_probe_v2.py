"""B28 selected77 public/artificial integration, independent EMA/RSI Fraction recurrences."""
from pathlib import Path
from fractions import Fraction as F
from datetime import datetime,timedelta,date,timezone
from collections import Counter
from unittest.mock import patch
import json,hashlib,copy,importlib.util,sys,os,math,calendar,resource,time,traceback
sys.dont_write_bytecode=True
Q=Path(__file__).resolve().parent;P=Q.parent;B=P/'B_递归77共享上下文_v28';checks=[];issues=[];pins={};opens=[];forbidden=[];evidence=[];literals=[];start=time.monotonic()
def save(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def check(n,v,extra=None):
 checks.append(dict(name=n,passed=bool(v)))
 if not v:issues.append(dict(check=n,detail=extra))
def audit(e,a):
 if e!='open'or not isinstance(a[0],(str,bytes,os.PathLike)):return
 p=Path(a[0]).resolve();mode=str(a[1]);flags=a[2]or 0;writing=any(z in mode for z in 'wax+')or flags&(os.O_WRONLY|os.O_RDWR)
 if writing:
  if p.is_relative_to(P.parent.parent.parent)and not p.is_relative_to(Q):raise PermissionError('OUTSIDE_A43_WRITE')
 else:
  opens.append(str(p))
  if p.name in ['dependency_windows.json','raw_results.json','real_history.json','feature_rows.json','full_state_trace.json']or p.suffix in ['.parquet','.csv','.npz','.zip','.gz','.duckdb']:
   forbidden.append(str(p));raise PermissionError('PRIVATE_OR_OLD_TRACE_FORBIDDEN')
sys.addaudithook(audit)
def pin(p):
 p=Path(p).resolve();z=p.read_bytes();s=p.stat();v=dict(path=str(p),bytes=len(z),sha256=hashlib.sha256(z).hexdigest(),mtime_ns=s.st_mtime_ns);pins[str(p)]=v;return v
def verify(r):
 v=pin(r['path']);assert(v['bytes'],v['sha256'])==(r['bytes'],r['sha256']),r['path']
def load(p):
 sp=importlib.util.spec_from_file_location('A43_actual_B28',p);c=importlib.util.module_from_spec(sp);sys.modules[sp.name]=c;sp.loader.exec_module(c);return c
IDS=['ARTIFICIAL:A43_NEW_A','ARTIFICIAL:A43_NEW_B']
def fixture():
 cal=[];rows=[]
 for m in range(1,13):
  for day in range(2,14):cal.append(dict(date=f'2009-{m:02d}-{day:02d}',close_at=f'2009-{m:02d}-{day:02d}T20:00:00+00:00'))
 for i,d in enumerate(cal):d['ready_at']=cal[i+1]['close_at']if i+1<len(cal)else'2009-12-14T20:00:00+00:00'
 for j,s in enumerate(IDS):
  for i,d in enumerate(cal):
   centre=95+17*j+i*.09375+((i*(j+7))%19)*.125;o=centre+(i%5-2)*.1875;cl=centre+((i*3+j)%11-5)*.15625;vals=dict(open=o,high=max(o,cl)+1.75,low=min(o,cl)-1.625,close=cl,volume=float(900+j*37+11*i+23*(i%9)))
   rows.append(dict(security_id=s,index=i,observed=True,fields={f:dict(value=float(v),state='VALID',source_field='stocks.'+f,unit='SNAPSHOT_SPLIT_SHARES'if f=='volume'else'USD_PER_SNAPSHOT_SPLIT_SHARE',available_at=d['ready_at'],locator=f'ARTIFICIAL:A43:{j}:{i}:{f}')for f,v in vals.items()}))
 schedules=[dict(period_id=cal[i]['date'][:7].replace('-',''),index=i,signal_at=cal[i]['ready_at'],output_ids=IDS[:])for i in [131,143]]
 return dict(origin='ARTIFICIAL',seed=dict(policy='DECLARED_CONTEXT_SEED_NO_RESET',indices={s:0 for s in IDS}),context=dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_A43_NEW_SNAPSHOT',calendar_id='ARTIFICIAL_12LOGICAL_SESSIONS_PER_MONTH',ids=IDS,calendar=cal,rows=rows,schedules=schedules))
def cell(x,s,i,f):return next(r for r in x['context']['rows']if r['security_id']==s and r['index']==i)['fields'][f]
def keyrow(z):return {(r['source_id'],r['security_id'],r['period_id'],r['component_id']):r for r in z['rows']}
def main():
 assert pin(B/'delivery_manifest.json')['sha256']=='03badf9d08e4b9e4f657989000bfdc8b88435dbce6996e00fcbec8d80cc57557'
 assert pin(B/'component.py')['sha256']=='41555b0508bac37b1dca5a51ac5a1d2da7becbaa8f53cec8d020f3552b746fb6'
 manifest=json.loads((B/'delivery_manifest.json').read_text())
 for ref in manifest['files']:verify(ref)
 c=load(B/'component.py');b=c.data()
 for ref in b['public_code_pins']:verify(ref)
 check('77_exact_source_batch',set(b['records'])==set(b['source_batch']['source_ids'])and len(b['records'])==77)
 prior=(B/'development/component_read_order_before_fix.py').read_text();active=(B/'component.py').read_text();pa=prior.index('def checked(r):');pb=prior.index('@contextmanager',pa);aa=active.index('def checked(r):');ab=active.index('@contextmanager',aa);check('final_only_checked_changed',prior[:pa]==active[:aa]and prior[pb:]==active[ab:])
 for filename,expected in [('dependency_windows.json','FORBIDDEN_OLD_WINDOWS'),('unknown_public_contract.json','NOT_AN_EXPLICIT_PUBLIC_CODE_OR_CONTRACT')]:
  path=Q/'ARTIFICIAL_NEVER_CREATED'/filename;before=len(opens)
  try:c.checked(dict(path=str(path),bytes=0,sha256='0'*64))
  except ValueError as e:check('checked_refusal:'+filename,expected in str(e))
  else:check('checked_refusal:'+filename,False)
  check('target_zero_open:'+filename,str(path)not in opens[before:])
 x=fixture();sources=list(reversed(b['records']));path_before=sys.path[:];aliases={a:sys.modules.get(a)for a in c.ALIASES}
 print(json.dumps(dict(stage='A43_START_NEW77',PID=os.getpid(),sources=len(sources),rows=len(x['context']['rows']))),flush=True)
 full=c.calculate_batch([c.request(s)for s in sources],x);save('new77_ARTIFICIAL.json',full);print(json.dumps(dict(stage='A43_MAIN77_SAVED',rows=len(full['rows']),states=dict(Counter(r['status']for r in full['rows'])))),flush=True)
 check('module_path_restore',sys.path==path_before and all(sys.modules.get(a)is v for a,v in aliases.items()))
 expected={(s,p,q['period_id'],out)for s,rec in b['records'].items()for p in IDS for q in x['context']['schedules']for out in rec['outputs']};by=keyrow(full);check('all_complete_component_keys',len(by)==len(full['rows'])and set(by)==expected)
 coverage={s:dict(states=dict(Counter(r['status']for r in full['rows']if r['source_id']==s)),components=b['records'][s]['outputs'],selected_route=b['records'][s]['accepted_route']['route_id'])for s in b['records']};check('77_have_genuine_finite_case',all(any(r['source_id']==s and r['status']=='VALID'for r in full['rows'])for s in b['records']),coverage)
 for r in full['rows']:
  rec=b['records'][r['source_id']];ident=r['seed_identity'];s=r['security_id'];q=next(q for q in x['context']['schedules']if q['period_id']==r['period_id']);seed=x['seed']['indices'][s]
  locs={cell(x,s,i,f)['locator']for f in rec['fields']for i in range(seed,q['index']+1)};check('prefix_contract:'+str((r['source_id'],s,r['period_id'],r['component_id'])),set(r['dependency_locators'])==locs and r['prefix_bars']==q['index']-seed+1 and r['scalar_kind']==rec['declared_types'][r['component_id']]and ident['seed_index']==seed and ident['seed_date']==x['context']['calendar'][seed]['date']and ident['security_id']==s and ident['snapshot']==x['context']['snapshot']and r['actual_available_at']is None and r['actual_published_at']is None and r['score']is None)
  times=[datetime.fromisoformat(cell(x,s,i,f)['available_at'])for f in rec['fields']for i in range(seed,q['index']+1)];check('maxclock:'+r['source_id']+s+r['period_id']+r['component_id'],datetime.fromisoformat(r['latest_input_available_at'])==max(times)<=datetime.fromisoformat(r['signal_available_at']))
  cert=r['certificate']
  if cert is not None and r['status']=='VALID':
   box=cert.get('interval',cert.get('enclosure'))
   if box:
    lo=F(int(box['lo']),2**box['scale_power2']);hi=F(int(box['hi']),2**box['scale_power2']);v=F.from_float(r['raw']);check('reference_relative_endpoints:'+r['source_id']+s+r['period_id']+r['component_id'],all(abs(v-z)<=F(1,10**12)+F(1,10**10)*abs(z)for z in [lo,hi]))
   else:check('integer_certificate:'+s+r['period_id'],type(r['raw'])is int and cert['status']=='CERTIFIED_INTEGER')
 # Pure Fraction recurrence independent of C/wrappers, fixed seed and exact binary64 inputs.
 for s in IDS:
  values=[F.from_float(cell(x,s,i,'close')['value'])for i in range(len(x['context']['calendar']))];ema=sum(values[:30],F(0))/30;es={29:ema};gain=sum((max(values[i]-values[i-1],F(0))for i in range(1,15)),F(0))/14;loss=sum((max(values[i-1]-values[i],F(0))for i in range(1,15)),F(0))/14;rs={14:F(50)if gain+loss==0 else 100*gain/(gain+loss)}
  for i in range(30,len(values)):ema+=(values[i]-ema)*F(2,31);es[i]=ema
  for i in range(15,len(values)):
   d=values[i]-values[i-1];gain=(13*gain+max(d,F(0)))/14;loss=(13*loss+max(-d,F(0)))/14;rs[i]=F(50)if gain+loss==0 else 100*gain/(gain+loss)
  for q in x['context']['schedules']:
   for sid,answer in [('TALIB::EMA',es[q['index']]),('TALIB::RSI',rs[q['index']])]:
    r=by[sid,s,q['period_id'],'outReal'];check('Fraction_recurrence:'+sid+s+q['period_id'],r['status']=='VALID'and abs(r['raw']-float(answer))<=1e-12+1e-10*abs(float(answer)));literals.append(dict(source_id=sid,security_id=s,period_id=q['period_id'],exact=str(answer),actual=r['raw']))
 selected=['TALIB::EMA','TALIB::RSI','TALIB::MAMA'];cut=x['context']['schedules'][0]['index'];short=copy.deepcopy(x);short['context']['calendar']=short['context']['calendar'][:cut+1];short['context']['rows']=[r for r in short['context']['rows']if r['index']<=cut];short['context']['schedules']=[x['context']['schedules'][0]]
 print('A43_SMALL_BOUNDARIES_START',flush=True)
 priorout=c.calculate_batch([c.request(s)for s in selected],short);want={k:r for k,r in by.items()if k[0]in selected and k[2]==short['context']['schedules'][0]['period_id']};check('future_append_preserves_full_old_rows',keyrow(priorout)==want)
 # Reverse the cheap scalar batch; entire77 was itself run reversed, not only normal order.
 cheap=['TALIB::EMA','TALIB::RSI'];a=c.calculate_batch([c.request(s)for s in cheap],x);z=c.calculate_batch([c.request(s)for s in reversed(cheap)],x);check('opposite_order_rows_equal',keyrow(a)==keyrow(z))
 for state in ['UNKNOWN','SOURCE_NULL']:
  d=copy.deepcopy(x);cc=cell(d,IDS[0],2,'close');cc['state']=state;cc['value']=None;ans=c.calculate_batch([c.request(s)for s in ['TALIB::EMA','TALIB::RSI','TALIB::HT_TRENDMODE','TALIB::STC']],d);check(state+':prefix_not_reset',all(r['raw']is None and r['status']==('HELD'if state=='UNKNOWN'else'NULL')for r in ans['rows']if r['security_id']==IDS[0]));check(state+':integer_kind',all(r['scalar_kind']=='integer'for r in ans['rows']if r['source_id']=='TALIB::HT_TRENDMODE'))
 for mode in ['unit','future','role']:
  d=copy.deepcopy(x);cc=cell(d,IDS[0],143,'close');cc['unit']='USD_millions'if mode=='unit'else cc['unit'];cc['available_at']='2099-01-01T00:00:00+00:00'if mode=='future'else cc['available_at'];cc['source_field']='stocks.closeadj'if mode=='role'else cc['source_field'];ans=c.calculate(c.request('TALIB::EMA'),d);check(mode+':last_prefix_HELD',keyrow(ans)['TALIB::EMA',IDS[0],'200912','outReal']['status']=='HELD')
 d=copy.deepcopy(x);d['seed']['indices']={s:10 for s in IDS};seeded=c.calculate(c.request('TALIB::EMA'),d);cell(d,IDS[0],2,'close')['state']='UNKNOWN';seeded2=c.calculate(c.request('TALIB::EMA'),d);check('preseed_irrelevant_and_identity10',keyrow(seeded)==keyrow(seeded2)and all(r['seed_identity']['seed_index']==10 for r in seeded['rows']))
 # flat RSI and short integer warmup exercise real0/NULL/HELD distinctions without new HT math.
 d=copy.deepcopy(x)
 for row in d['context']['rows']:row['fields']['close']['value']=77.
 flat=c.calculate(c.request('TALIB::RSI'),d);check('flat_RSI50_source_version',all(r['raw']==50. and r['status']=='VALID'for r in flat['rows']))
 d=copy.deepcopy(x);d['context']['schedules']=[dict(d['context']['schedules'][0],index=2,period_id='200901',signal_at=d['context']['calendar'][2]['ready_at'])];warm=c.calculate(c.request('TALIB::HT_TRENDMODE'),d);check('integer_warmup_NULL',all(r['raw']is None and r['status']=='NULL'and r['scalar_kind']=='integer'for r in warm['rows']))
 before=len(forbidden);check('no_real_or_old_trace_reads',not forbidden)
 for path,r in pins.items():st=Path(path).stat();check('unchanged:'+path,(st.st_size,st.st_mtime_ns)==(r['bytes'],r['mtime_ns']))
 save('source_component_coverage.json',coverage);save('Fraction_answers.json',literals);save('selected_boundaries.json',dict(short_prior_rows=priorout['rows'],integer_warmup=warm['rows'],seed10=seeded['rows'],flatRSI=flat['rows']))
c=load(B/'component.py');x=fixture()
for r in x['context']['rows']:
 for f,v in [('open',100.),('high',101.),('low',99.),('close',100.)]:r['fields'][f]['value']=v
for row in x['context']['rows']:
 if row['index']>0:
  for f,v in [('open',99.1875),('high',99.25),('low',99.125),('close',99.1875)]:row['fields'][f]['value']=v
x['context']['schedules']=[dict(period_id='200902',index=19,signal_at=x['context']['calendar'][19]['ready_at'],output_ids=IDS[:])]
z=c.calculate(c.request('TALIB::ZIGZAG'),x);integer=[r for r in z['rows']if r['component_id']=='outPivotIdx'];check('integer0_valid_not_NULL',bool(integer)and all(type(r['raw'])is int and r['raw']==0 and r['status']=='VALID'for r in integer))
save('integer_zero_probe_v2.json',dict(status='PASS_INTEGER_ZERO_ARTIFICIAL'if not issues else'ISSUES',PID=os.getpid(),checks=checks,rows=z['rows'],issues=issues,REAL_reads=0))
print('A43 integer zero',len(integer),'rows; issues',len(issues),flush=True)
sys.exit(bool(issues))
