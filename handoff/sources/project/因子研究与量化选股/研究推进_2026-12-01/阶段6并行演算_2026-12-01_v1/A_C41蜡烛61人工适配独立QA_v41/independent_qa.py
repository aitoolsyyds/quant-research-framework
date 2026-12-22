"""Public C41 adapter integration only. Forbidden incident/real bodies never opened."""
from pathlib import Path
from datetime import datetime,timedelta,timezone
import importlib.util,sys,os,json,math,hashlib,resource,time,copy,traceback
Q=Path(__file__).resolve().parent;P=Q.parent;C=P/'C_蜡烛61共享上下文_v41';sys.dont_write_bytecode=True
checks=[];issues=[];pins=[];skipped=[];attempts=[];outputs={};literal=[];start=time.monotonic()
def write(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
def check(n,v,extra=None):
 checks.append(dict(name=n,passed=bool(v)))
 if not v:issues.append(dict(check=n,detail=extra))
def audit(ev,args):
 if ev!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(args[0]).resolve();mode=str(args[1]);flags=args[2]or 0
 if any(x in mode for x in 'wax+')or flags&(os.O_WRONLY|os.O_RDWR):
  if p.is_relative_to(P.parent.parent.parent)and not p.is_relative_to(Q):raise PermissionError('QA_OUTSIDE_WRITE')
 elif p.name in ['dependency_windows.json','incident_command_excerpt.txt','feature_rows.json','real_history.json','raw_results.json','full_state.json']or p.suffix in ['.parquet','.csv','.npz','.gz','.zip']:
  attempts.append(str(p));raise PermissionError('UNAUTHORIZED_REAL_OR_INCIDENT_BODY')
sys.addaudithook(audit)
def pin(p):
 p=Path(p);b=p.read_bytes();s=p.stat();v=dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest(),mtime_ns=s.st_mtime_ns);pins.append(v);return v
def verify(r):
 v=pin(r['path']);assert(v['bytes'],v['sha256'])==(r['bytes'],r['sha256']),r['path']
def load(n,p):
 sp=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(sp);sys.modules[n]=m;sp.loader.exec_module(m);return m
# Own artificial DTO builder; no external securities, prices or ordinals.
def packet(a):
 n=len(a['open']);rows=[];cal=[];sid='ARTIFICIAL:A41_GEOMETRY'
 for i in range(n):
  d=datetime(2007,3,1,21,tzinfo=timezone.utc)+timedelta(days=i);cal.append(dict(date=d.date().isoformat(),close_at=d.isoformat(),ready_at=(d+timedelta(days=1)).isoformat()))
  rows.append(dict(security_id=sid,index=i,observed=True,fields={f:dict(value=float(v[i]),state='VALID',source_field='stocks.'+f,unit='USD_PER_SNAPSHOT_SPLIT_SHARE',available_at=cal[-1]['ready_at'],locator=f'ARTIFICIAL:A41:{f}:{i}')for f,v in a.items()}))
 return dict(origin='ARTIFICIAL',snapshot='ARTIFICIAL_A41_ANALYTIC',calendar_id='ARTIFICIAL_LOGICAL_DAILY',ids=[sid],calendar=cal,rows=rows,schedules=[dict(period_id=cal[-1]['date'][:7].replace('-',''),index=n-1,signal_at=cal[-1]['ready_at'],output_ids=[sid])])
def main():
 assert pin(C/'delivery_manifest.json')['sha256']=='c924216b18d84f3384ae9572872cb253d5c67da54bc3000c02c136b5697cbbb6'
 manifest=json.loads((C/'delivery_manifest.json').read_text());assert len(manifest['files'])==21
 for ref in manifest['files']:
  if Path(ref['path']).name=='incident_command_excerpt.txt':
   # Scope permits incident metadata only. No need to inspect the command/stdout excerpt.
   st=Path(ref['path']).stat();assert st.st_size==ref['bytes'];skipped.append(dict(**ref,actual_stat_bytes=st.st_size,classification='INCIDENT_EXCERPT_NOT_OPENED_NO_HASH_RECHECK'))
  else:verify(ref)
 for ref in json.loads((C/'input_bindings.json').read_text())['public_metadata']:verify(ref)
 for ref in json.loads((P/'C_有限窗口135共享上下文_v39/runtime_bindings.json').read_text())['closure']:verify(ref)
 for ref in json.loads((C/'runtime_additions.json').read_text()):verify(ref)
 comp=load('A41_actual_C41',C/'component.py');route=comp.frozen.ROUTES;batch=json.loads((P/'A_统一引擎全范围接口审查_v21/batch_source_ids.json').read_text());expected=next(b['source_ids']for b in batch['batches']if b['batch'].startswith('S02'))
 check('exact61_default_route_IDs',len(route)==61 and set(route)==set(expected));check('61_unique_routeids',len({r['route_id']for r in route.values()})==61)
 a={f:[]for f in ['open','high','low','close']}
 for i in range(56):
  center=100+i*.25+2*math.cos(i*.37);o=center+(i%4-1)*.375;c=center+(i%5-2)*.25
  for f,v in dict(open=o,close=c,high=max(o,c)+1.75,low=min(o,c)-2.25).items():a[f].append(float(v))
 dto=packet(a)
 def run(s,d):
  ans=comp.calculate(comp.request(s),d);check('single_output:'+s,len(ans['rows'])==1);return ans['rows'][0]
 for s in reversed(list(route)):
  r=run(s,dto);outputs[s]=r;check('all61_VALID_integer:'+s,r['status']=='VALID'and type(r['raw'])is int and r['scalar_kind']=='integer'and r['source_id']==s and r['route_id']==route[s]['route_id']and r['score']is None)
 # Independent engulfing body inequalities: red[98,104] vs green[96,106]; touch98.
 for equal,bear,want in [(False,False,100),(True,False,80),(False,True,-100)]:
  z=dict(open=[100.,104.,98. if equal else 96.],close=[101.,98.,106.],high=[108.,108.,110.],low=[94.,94.,92.])
  if bear:z=dict(open=[204-x for x in z['open']],close=[204-x for x in z['close']],high=[204-x for x in z['low']],low=[204-x for x in z['high']])
  rr=run('TALIB::CDLENGULFING',packet(z));check('literal_engulf_'+str(want),rr['raw']==want);literal.append(dict(case='ENGULF_BODY_INEQUALITIES',expected=want,row=rr))
 # Default Doji prior10 range20 -> body threshold2. Current H/L unused.
 z=dict(open=[100.]*11,close=[108.]*10+[102.],high=[112.]*11,low=[92.]*11);d=packet(z)
 for f in ['high','low']:d['rows'][-1]['fields'][f]['state']='UNKNOWN'
 rr=run('TALIB::CDLDOJI',d);check('Doji_exact_boundary2_currentHL_unused',rr['raw']==100 and rr['status']=='VALID');literal.append(dict(case='DOJI_BODY2_PRIOR_RANGE20',expected=100,row=rr))
 z['close'][-1]=math.nextafter(102.,math.inf);rr=run('TALIB::CDLDOJI',packet(z));check('Doji_nextafter_strict_exclusion',rr['raw']==0 and rr['scalar_kind']=='integer')
 # Public fresh confirmation geometry, affine transformed; not old data or oracle arrays.
 fresh=load('A41_public_fresh_geometry',C/'fixtures.py')
 for mod,s in [(False,'TALIB::CDLHIKKAKE'),(True,'TALIB::CDLHIKKAKEMOD')]:
  for confirm,want in [(True,200),(False,0)]:
   z={f:[v*2+11 for v in vs]for f,vs in fresh.confirmation(mod,confirm).items()};d=packet(z);rr=run(s,d);check(s+':confirmation_'+str(want),rr['raw']==want and rr['scalar_kind']=='integer');literal.append(dict(case=s+':cross_or_touch',expected=want,row=rr))
   for row in d['rows']:row['fields']['open']['state']='UNKNOWN';row['fields']['open']['value']=None
   unknownO=run(s,d);check(s+':Open_not_actual_NearRange_dependency',unknownO['raw']==rr['raw']and unknownO['status']==rr['status']and unknownO['latest_input_available_at']==rr['latest_input_available_at'])
  check(s+':declared_actualHLC',set(comp.DEPS[s]['actual_fields'])=={'high','low','close'})
  for f in ['high','low','close']:
   d=packet({f:[v*2+11 for v in vs]for f,vs in fresh.confirmation(mod,True).items()});d['rows'][-1]['fields'][f]['state']='UNKNOWN';rr=run(s,d);check(s+':required_'+f,rr['status']=='HELD'and rr['raw']is None and rr['scalar_kind']=='integer')
 # Representative v3/v4 and project route: NULL/HELD always integer, no float drift.
 for s in ['TALIB::CDLDOJI','TALIB::CDLENGULFING','TALIB::CDLHAMMER','TALIB::CDLRICKSHAWMAN']:
  for mode in ['null','unknown','future','unit','role','short']:
   d=copy.deepcopy(dto)
   if mode=='short':d['schedules'][0].update(index=0,period_id=d['calendar'][0]['date'][:7].replace('-',''),signal_at=d['calendar'][0]['ready_at'])
   else:
    for row in d['rows']:
     for f,cell in row['fields'].items():
      if mode=='null':cell.update(state='SOURCE_NULL',value=None)
      elif mode=='unknown':cell.update(state='UNKNOWN',value=None)
      elif mode=='future':cell['available_at']='2099-01-01T00:00:00Z'
      elif mode=='unit':cell['unit']='USD_millions'
      else:cell['source_field']='stocks.closeadj'
   rr=run(s,d);check(s+':'+mode+'_integer_null',rr['raw']is None and rr['scalar_kind']=='integer'and rr['status']==('NULL'if mode in ['null','short']else'HELD'))
 # Doji needs historical H/L even though current H/L unneeded.
 d=copy.deepcopy(dto);d['rows'][-2]['fields']['high']['state']='UNKNOWN';rr=run('TALIB::CDLDOJI',d);check('Doji_prior_HL_threshold_dependency_held',rr['status']=='HELD'and rr['scalar_kind']=='integer')
 req=comp.request('TALIB::CDLDOJI');req['parameters']={'unregistered':1}
 try:comp.calculate(req,dto)
 except ValueError:check('unregistered_parameters_refused',True)
 else:check('unregistered_parameters_refused',False)
 incident=json.loads((C/'read_scope_incident.json').read_text());check('incident_retained_separate',incident['old_derived_real_value_files_read']==1 and incident['bytes_from_observed_stat']==1324114 and incident['not_closed']is True)
 for ref in pins:
  st=Path(ref['path']).stat();check('unchanged:'+ref['path'],(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns']))
 check('own0_real_attempts',not attempts)
 write('artificial_evidence.json',dict(all61=outputs,literal=literal));write('scope_and_binding.json',dict(source_ids=sorted(route),pins=pins,not_opened=skipped,producer_scope_incident=dict(files=1,bytes=1324114,status='RETAINED_CONTROLLER_REVIEW_NOT_CLOSED'),own_REAL_reads=0,base_math_reproof=False))
try:main()
except BaseException as exc:issues.append(dict(kind='QA_EXCEPTION',error=repr(exc),traceback=traceback.format_exc()));traceback.print_exc()
finally:
 write('checks.json',checks);write('result.json',dict(functional_status='PASS_61_DEFAULT_ARTIFICIAL_ADAPTER'if not issues else'ISSUES',producer_scope_status='ISSUES_OLD_REAL_READ_EVENT_RETAINED',PID=os.getpid(),checks=len(checks),issues=issues,own_REAL_reads=0,own_forbidden_open_attempts=attempts,producer_old_derived_real_reads=dict(files=1,bytes=1324114),effects=0,seconds=time.monotonic()-start,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('A41',len(checks),'checks',len(issues),'issues',flush=True)
sys.exit(bool(issues))
