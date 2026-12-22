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
 d=fixture('RD');answers=[]
 for label,value,want in [('low_constant_RDI_exits_qcut','600','SOURCE_NULL'),('top_constant_RDI_singular','2000000000000000000','HELD')]:
  x=copy.deepcopy(d)
  for rr in snap(x,'202009')['histories'][IDS[-1]]['facts']:rr['cells']['rnd']['value']=value
  z=run('RDAbility',x,label);actual=row(z,IDS[-1]);diag=next(t['detail']for t in z['diagnostics']if t['security_id']==IDS[-1]and t['period_id']=='202012')
  check(label,actual['value_status']==want,actual)
  if want=='HELD':check('singular_really_in_top_tercile',diag.get('bin')==3 and bool(diag.get('gammas')))
  answers.append(dict(case=label,row=actual,bin=diag.get('bin'),gamma_states=[g['state']for g in diag.get('gammas',[])]))
 save('singular_probe_result.json',dict(status='PASS_TARGETED_DEGENERATE_OLS_BRANCH'if not issues else'ISSUES',PID=os.getpid(),checks=checks,issues=issues,cases=answers,REAL_reads=0,own_original_fixture_expectation='A42 RD_singular600 was outside qcut; component SOURCE_NULL correct. This probe corrects only the QA test input, not source code or tolerance.'))
main()
print('A42 singular targeted checks',len(checks),'issues',len(issues),flush=True)
sys.exit(bool(issues))
