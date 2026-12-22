"""D38 two-source ARTIFICIAL integration; independent pair-count ranks/direct-sum Decimal80 OLS."""
from pathlib import Path
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from fractions import Fraction as F
from datetime import date
import json,hashlib,copy,importlib.util,sys,os,resource,time,traceback
sys.dont_write_bytecode=True
Q=Path(__file__).resolve().parent;P=Q.parent;D=P/'D_历史截面均秩与RD两项共享上下文_v38'
checks=[];issues=[];bindings={};forbidden=[];cases=[];literals=[];started=time.monotonic()
def save(n,x):(Q/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n')
def check(n,ok,extra=None):
 checks.append(dict(name=n,passed=bool(ok)))
 if not ok:issues.append(dict(check=n,detail=extra))
def audit(ev,args):
 if ev!='open'or not isinstance(args[0],(str,bytes,os.PathLike)):return
 p=Path(args[0]).resolve();mode=str(args[1]);flags=args[2]or 0
 if any(x in mode for x in 'wax+')or flags&(os.O_WRONLY|os.O_RDWR):
  if p.is_relative_to(P.parent.parent.parent)and not p.is_relative_to(Q):raise PermissionError('WRITE_OUTSIDE_QA')
 elif p.suffix in ['.parquet','.csv','.gz','.zip','.npz','.tar']or p.name in ['dependency_windows.json','feature_rows.json','raw_results.json','real_history.json','full_state.json']or 'runs' in p.parts:
  forbidden.append(str(p));raise PermissionError('REAL_OR_OLD_TRACE_NOT_AUTHORIZED')
sys.addaudithook(audit)
def pin(p):
 p=Path(p).resolve();z=p.read_bytes();s=p.stat();r=dict(path=str(p),bytes=len(z),sha256=hashlib.sha256(z).hexdigest(),mtime_ns=s.st_mtime_ns);bindings[str(p)]=r;return r

def verify(r):
 v=pin(r['path']);assert(v['bytes'],v['sha256'])==(r['bytes'],r['sha256']),r['path']
def load(p):
 sp=importlib.util.spec_from_file_location('A42_frozen_D38',p);m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);return m
IDS=['ARTIFICIAL:'+str(j)for j in range(101,109)]
def at(y,m,d=4):return f'{y:04d}-{m:02d}-{d:02d}T21:00:00+00:00'
def fixture(kind):
 hist={s:[]for s in IDS}
 for j,s in enumerate(IDS,1):
  amount=1
  for y in range(2008,2022):
   i=y-2008;b=1 if j%2 else 3
   if kind=='MR':amount*=j+2 if y%2==0 else 11-j
   else:amount=2**(b*i*(i+1)//2)
   values=dict(revenue=200,rnd=200*(2**(2*i+j)-1),revenueusd=amount)
   cells={f:dict(value=str(v),state='VALID',role={'revenue':'NATIVE_REVENUE','rnd':'NATIVE_RD_EXPENSE','revenueusd':'VENDOR_USD_REVENUE'}[f],unit='CURRENCY_AMOUNT',currency='USD',scale_power10=0)for f,v in values.items()}
   hist[s].append(dict(security_id=s,entity_id='ARTIFICIAL_ENTITY:'+str(j+100),dimension='ARY',reportperiod=f'{y}-03-31',fiscalperiod=f'{y}-FY',currency='USD',revision=0,known_at=at(y,5),assumed_available_at=at(y,5),filing_day=f'{y}-05-02',actual_published_at=None,locator=f'ARTIFICIAL:A42:{j}:{y}:v0',cells=cells))
 snaps=[]
 for y in range(2014,2022):
  for m in [9,12]:
   pool=IDS[:]
   if m==12:
    if kind=='MR':pool=[s for s in IDS if s!=IDS[(y-2014)%6]]
    else:pool=IDS[-2:]
   ready=at(y,m+1)if m<12 else at(y+1,1)
   snaps.append(dict(period_id=f'{y}{m:02d}',model_at=ready,asof_at=ready,pool=dict(members=pool,complete=True,known_at=ready),histories={s:dict(entity_id='ARTIFICIAL_ENTITY:'+str(j+100),complete=True,facts=copy.deepcopy(hist[s]))for j,s in enumerate(IDS,1)}))
 return dict(origin='ARTIFICIAL',synthetic=True,version='S08_SUPPLIED_ARTIFICIAL_HISTORICAL_COHORT_1',snapshots=snaps,schedules=[dict(period_id=str(y)+'12',signal_available_at=at(y+1,1),output_members=IDS[-2:])for y in [2020,2021]])
def snap(d,p):return next(x for x in d['snapshots']if x['period_id']==p)
def fact(d,p,s,y):return next(x for x in snap(d,p)['histories'][s]['facts']if x['fiscalperiod']==str(y)+'-FY')
def row(z,s,p='202012'):return next(x for x in z['rows']if x['security_id']==s and x['period_id']==p)
def semantics(z):return [(r['security_id'],r['period_id'],r['raw_value'],r['value_status'],r['latest_input_available_at'])for r in z['rows']]
def main():
 assert pin(D/'delivery_manifest.json')['sha256']=='7285863fd6ba3e89a8ec50c011f67a213fc41a65471ea552357377ab78844a39'
 assert pin(D/'component.py')['sha256']=='930039e4c205ff52387de39a6d3e57b7640c43075d8348b7bc26a72b96c19eca'
 for ref in json.loads((D/'delivery_manifest.json').read_text())['files']:verify(ref)
 for ref in json.loads((D/'input_bindings.json').read_text()):verify(ref)
 c=load(D/'component.py');check('exact_two_sources',set(c.SPECS)=={'OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'})
 def run(kind,d,label):
  z=c.calculate(c.request('OSAP:2026.10:'+kind),d);cases.append(dict(case=label,rows=z['rows']));return z
 mr=fixture('MR');rd=fixture('RD');z=run('MeanRankRevGrowth',mr,'new_MR_baseline');v=run('RDAbility',rd,'new_RD_baseline')
 # Exact fractions from new raw facts, pair-count descending ordinals, not k.rank_cohort.
 with localcontext()as dc:
  dc.prec=80;dc.rounding=ROUND_HALF_EVEN
  for year in [2020,2021]:
   ranks=[]
   for lag in range(1,6):
    y=year-lag;pool=snap(mr,str(y)+'12')['pool']['members'];ratios={s:F(fact(mr,str(y)+'12',s,y)['cells']['revenueusd']['value'])/F(fact(mr,str(y-1)+'12',s,y-1)['cells']['revenueusd']['value'])for s in pool}
    ranks.append({s:1+sum(value>ratios[s]or(value==ratios[s]and int(t.split(':')[1])<int(s.split(':')[1]))for t,value in ratios.items())for s in ratios})
   for s in IDS[-2:]:
    expected=sum((F(w)*rr[s]for w,rr in zip([5,4,3,2,1],ranks)),F(0))/15;r=row(z,s,str(year)+'12');ans=Decimal(expected.numerator)/Decimal(expected.denominator)
    check('MR_Fraction:'+s+str(year),r['value_status']=='FINITE'and abs(Decimal(r['raw_value'])-ans)<=Decimal('1e-74'));literals.append(dict(source='MeanRankRevGrowth',sid=s,period=str(year)+'12',expected=str(expected),actual=r['raw_value']))
   # Annual model cohort has8, target/output only2. Top tercile independent quantile position.
   cohort=snap(rd,str(year)+'09');vals=sorted((F(fact(rd,str(year)+'09',s,year)['cells']['rnd']['value'])/F(200),s)for s in IDS);position=F(2*(len(vals)-1),3);lo=position.numerator//position.denominator;weight=position-lo;threshold=vals[lo][0]*(1-weight)+vals[lo+1][0]*weight;top={s for ratio,s in vals if ratio>threshold};check('annual_qcut_pool8_target2:'+str(year),top==set(IDS[-3:]))
   for s in IDS[-2:]:
    rows=sorted([x for x in cohort['histories'][s]['facts']if int(x['fiscalperiod'][:4])<=year],key=lambda x:x['reportperiod']);X=[];Y=[]
    for i,x in enumerate(rows):
     ce=x['cells'];X.append((1+Decimal(ce['rnd']['value'])/Decimal(ce['revenue']['value'])).ln());Y.append(None if i==0 else Decimal(ce['revenueusd']['value']).ln()-Decimal(rows[i-1]['cells']['revenueusd']['value']).ln())
    slopes=[]
    for lag in range(1,6):
     pairs=[(X[i-lag],Y[i])for i in range(len(rows)-8,len(rows))if i>=lag and Y[i]is not None];n=Decimal(len(pairs));sx=sum((a for a,b in pairs),Decimal(0));sy=sum((b for a,b in pairs),Decimal(0));sxy=sum((a*b for a,b in pairs),Decimal(0));sxx=sum((a*a for a,b in pairs),Decimal(0));slopes.append((n*sxy-sx*sy)/(n*sxx-sx*sx))
    expected=sum(slopes,Decimal(0))/5;r=row(v,s,str(year)+'12');j=IDS.index(s)+1;analytic=Decimal(1 if j%2 else 3)/2
    check('RD_Decimal80_directsum:'+s+str(year),r['value_status']=='FINITE'and abs(Decimal(r['raw_value'])-expected)<=Decimal('1e-60')and abs(expected-analytic)<=Decimal('1e-60'));literals.append(dict(source='RDAbility',sid=s,period=str(year)+'12',expected=str(expected),analytic=str(analytic),actual=r['raw_value']))
 # Both contexts, memo and output copying are integration behavior, not new math.
 shared=c.Context(rd);a=c.calculate(c.request('OSAP:2026.10:RDAbility'),shared);memo=(len(shared.memo),len(shared.rd_memo));b=c.calculate(c.request('OSAP:2026.10:MeanRankRevGrowth'),shared);a2=c.calculate(c.request('OSAP:2026.10:RDAbility'),shared);check('shared_memo_reused',semantics(a)==semantics(v)==semantics(a2)and len(shared.rd_memo)==memo[1])
 d=copy.deepcopy(rd);d['schedules'][0]['output_members']=IDS[-1:];a=run('RDAbility',d,'RD_output_subset');check('output_subset_not_quantile_pool',row(a,IDS[-1])==row(v,IDS[-1]))
 d=copy.deepcopy(mr);fact(d,'202012',IDS[-1],2020)['cells']['revenueusd'].update(state='SOURCE_NULL',value=None);a=run('MeanRankRevGrowth',d,'current_revenue_NULL');check('current_MR_NULL_not_rank',row(a,IDS[-1])['raw_value']==row(z,IDS[-1])['raw_value'])
 # Unknown historical member affects distribution, trueNULL exclusion does not become unknown.
 for state,want in [('UNKNOWN','HELD'),('SOURCE_NULL','FINITE')]:
  d=copy.deepcopy(mr);ff=fact(d,'201912',IDS[2],2019);ff['cells']['revenueusd'].update(state=state,value=None if state=='SOURCE_NULL'else ff['cells']['revenueusd']['value']);a=run('MeanRankRevGrowth',d,'MR_member_'+state);check('MR_member_'+state,row(a,IDS[-1])['value_status']==want)
 for mode in ['future_revision','latest_bad','ARQ','ART','bad_unit','unknown_history','future_pool','missing_snapshot']:
  d=copy.deepcopy(mr);ff=fact(d,'201912',IDS[-1],2019)
  if mode in ['future_revision','latest_bad']:
   rev=copy.deepcopy(ff);rev.update(revision=1,known_at=at(2020,2)if mode=='future_revision'else at(2019,12,28),assumed_available_at=at(2020,2)if mode=='future_revision'else at(2019,12,28),filing_day='2019-12-20',locator=ff['locator']+':BADREV');rev['cells']['revenueusd']['state']='UNKNOWN';snap(d,'201912')['histories'][IDS[-1]]['facts'].append(rev)
  elif mode in ['ARQ','ART']:ff['dimension']=mode
  elif mode=='bad_unit':ff['cells']['revenueusd']['scale_power10']=6
  elif mode=='unknown_history':snap(d,'201912')['histories'][IDS[2]]['complete']=False
  elif mode=='future_pool':snap(d,'201912')['pool']['known_at']=at(2022,1)
  else:d['snapshots'].remove(snap(d,'201912'))
  a=run('MeanRankRevGrowth',d,mode);check('MR_'+mode,semantics(a)==semantics(z)if mode=='future_revision'else row(a,IDS[-1])['value_status']=='HELD')
 # FY gaps affect frequency segment, rowlag window remains8 annualrows.
 d=copy.deepcopy(rd);h=snap(d,'202009')['histories'][IDS[-1]];h['facts']=[x for x in h['facts']if x['fiscalperiod']!='2017-FY'];a=run('RDAbility',d,'FYgap');detail=next(x['detail']for x in a['diagnostics']if x['security_id']==IDS[-1]and x['period_id']=='202012');check('FYgap_not_compressed_frequency',detail['gammas']and all(len(g['frequency_row_positions'])==3 and len(g['window_row_positions'])==8 and g.get('frequency')is None for g in detail['gammas']))
 for mode in ['unknown_current','NULL_current','singular','shortOLS','bad_required_history','future_score']:
  d=copy.deepcopy(rd);h=snap(d,'202009')['histories'][IDS[-1]];ff=fact(d,'202009',IDS[-1],2020)
  if mode=='unknown_current':fact(d,'202009',IDS[0],2020)['cells']['rnd']['state']='UNKNOWN'
  elif mode=='NULL_current':fact(d,'202009',IDS[0],2020)['cells']['rnd'].update(state='SOURCE_NULL',value=None)
  elif mode=='singular':
   for x in h['facts']:x['cells']['rnd']['value']='600'
  elif mode=='shortOLS':h['facts']=[x for x in h['facts']if x['fiscalperiod']>='2018-FY']
  elif mode=='bad_required_history':fact(d,'202009',IDS[-1],2016)['cells']['rnd']['state']='NONRELIANCE'
  else:d['schedules'][0]['signal_available_at']='2020-09-01T21:00:00+00:00'
  a=run('RDAbility',d,mode);expected='FINITE'if mode=='NULL_current'else'SOURCE_NULL'if mode=='shortOLS'else'HELD';check('RD_'+mode,row(a,IDS[-1])['value_status']==expected,dict(got=row(a,IDS[-1])['value_status'],reason=row(a,IDS[-1])['reason']))
 for out in [z,v]:
  for rr in out['rows']:check('typed_declared:'+rr['security_id']+rr['source_id']+rr['period_id'],rr['value_kind']=='decimal'and rr['direction']is None and c.clock(rr['latest_input_available_at'])<=c.clock(rr['signal_available_at']))
 check('no_real_IO',not forbidden)
 for path,ref in bindings.items():
  st=Path(path).stat();check('unchanged:'+path,(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns']))
 save('artificial_cases.json',cases);save('independent_answers.json',literals)
try:main()
except BaseException as e:issues.append(dict(kind='QA_EXCEPTION',error=repr(e),traceback=traceback.format_exc()));traceback.print_exc()
finally:
 save('checks.json',checks);save('input_bindings.json',list(bindings.values()));save('result.json',dict(status='PASS_TWO_ARTIFICIAL_COMPONENTS'if not issues else'ISSUES',PID=os.getpid(),checks=len(checks),issues=issues,new_artificial_calls=len(cases),literal_answers=len(literals),REAL_reads=0,forbidden_attempts=forbidden,effects=0,seconds=time.monotonic()-started,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss));print('A42',len(checks),'checks',len(issues),'issues',flush=True)
sys.exit(bool(issues))
