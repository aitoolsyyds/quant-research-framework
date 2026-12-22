"""B32 independent selected numeric oracles. No C44/TA producer function imports."""
from pathlib import Path
from fractions import Fraction as F
from collections import Counter,defaultdict
from datetime import datetime
import hashlib,json,math,os,sys,time,resource,platform
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_REAL价格265共享接入_v44';B31=N/'B_C44真实265独立QA_v31'
SHA='18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae'
M={'open':897,'high':898,'low':900,'close':776};checks=[];findings=[];ledger=[];cache={};started=time.monotonic()
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def check(ok,name,detail=None):
 checks.append({'check':name,'pass':bool(ok),'detail':detail})
 if not ok:findings.append(checks[-1])
def put(name,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file());assert used+len(b)<=32*2**20,'OUTPUT_BUDGET';(H/name).write_bytes(b)
def load(p):
 p=Path(p)
 if p not in cache:
  assert p.is_relative_to(C) or p.is_relative_to(B31),str(p)
  b=p.read_bytes();cache[p]=b;ledger.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'class':'current_output_or_frozen_QA_metadata'})
  assert sum(x['bytes'] for x in ledger)<64*2**20
 return json.loads(cache[p])
def window(p):
 v=p.get('optInTimePeriod',p.get('timeperiod'))
 if type(v)is int and v>0:return v
 if type(v)is str and v.isascii() and v.isdigit() and str(int(v))==v and int(v)>0:return int(v)
 raise ValueError('BAD_ORACLE_WINDOW')
def oracle(name,x,pars):
 n=window(pars);x=[F(v) if v is not None else None for v in x]
 if name in ['SMA','WMA']:
  a=x[-n:]
  if len(a)<n or any(v is None for v in a):return None
  return sum(a,F())/n if name=='SMA' else sum((i+1)*v for i,v in enumerate(a))/F(n*(n+1),2)
 if name in ['MOM','ROC']:
  if len(x)<n+1 or x[-1] is None or x[-1-n] is None:return None
  return x[-1]-x[-1-n] if name=='MOM' else (x[-1]/x[-1-n]-1)*100 if x[-1-n] else None
 if name=='EMA':
  if len(x)<n or any(v is None for v in x):return None
  out=sum(x[:n],F())/n
  for v in x[n:]:out=F(2,n+1)*v+F(n-1,n+1)*out
  return out
 if name=='RSI':
  if len(x)<n+1 or any(v is None for v in x):return None
  ds=[b-a for a,b in zip(x,x[1:])];g=sum((max(d,F()) for d in ds[:n]),F())/n;l=sum((max(-d,F()) for d in ds[:n]),F())/n
  for d in ds[n:]:g=(g*(n-1)+max(d,F()))/n;l=(l*(n-1)+max(-d,F()))/n
  return 100*g/(g+l) if g+l else F(50)
 raise ValueError(name)
def doji(a):
 if len(a)<11 or a[-1][0] is None or a[-1][3] is None or any(row[1] is None or row[2] is None for row in a[-11:-1]):return None
 o,c=F(a[-1][0]),F(a[-1][3]);return 100 if abs(c-o)<=sum((F(row[1])-F(row[2]) for row in a[-11:-1]),F())/100 else 0
# Explicit lookback3 even though recognition consumes last two bodies.
def engulf(a):
 if len(a)<3 or any(v is None for row in a[-2:] for v in row):return None
 op,cp=map(F,a[-2]);o,c=map(F,a[-1]);s=1 if c>=o else -1;sp=1 if cp>=op else -1
 yes=(s==1 and sp==-1 and ((c>=op and o<cp)or(c>op and o<=cp)))or(s==-1 and sp==1 and ((o>=cp and c<op)or(o>cp and c<=op)))
 return s*(100 if o!=cp and c!=op else 80) if yes else 0

def public_precheck(plan):
 out=[]
 # All actual selected parameter dictionaries plus int/string equivalents use the SAME oracle.
 for name,expected in [('SMA',F(3)),('WMA',F(10,3)),('MOM',F(1)),('ROC',F(100,3)),('EMA',F(3)),('RSI',F(100))]:
  for v in [3,'3'] if name in ['SMA','WMA','EMA'] else [1,'1']:
   p={'optInTimePeriod':v} if name in ['SMA','WMA','EMA'] else {'timeperiod':v}
   ans=oracle(name,[1,2,3,4],p);ok=ans==expected;out.append({'function':name,'parameters':p,'pass':ok,'answer':str(ans)});assert ok
  p=plan['records']['TALIB::'+name]['parameters'];n=window(p);assert oracle(name,[F(i+1) for i in range(n+3)],p) is not None
  out.append({'function':name,'actual_selected_parameter_metadata':p,'pass':True})
 assert oracle('RSI',[5]*16,{'timeperiod':14})==50
 assert oracle('EMA',[1,None,3],{'timeperiod':2}) is None
 assert oracle('MOM',[1,None,3],{'timeperiod':2})==2 # no irrelevant middle-bar veto
 assert doji([[2,4,1,3]]*10+[[2,4,1,2]])==100
 assert doji([[2,4,1,3]]*11)==0
 assert engulf([[2,2],[3,2],[1,4]])==100
 assert engulf([[2,2],[3,2],[2,4]])==80
 assert engulf([[2,2],[3,2],[2,3]])==0
 assert engulf([[2,2],[3,2]]) is None
 assert engulf([[None,None],[3,2],[1,4]])==100
 assert doji([[None,4,1,None]]*10+[[2,None,None,2]])==100
 for v in [True,0,1.5,'3.0','03',None]:
  try:window({'timeperiod':v})
  except ValueError:continue
  raise AssertionError(('invalid parameter accepted',v))
 put('public_precheck.json',{'status':'PASS_BEFORE_REAL_OPEN','cases':out,'other_boundary_assertions':17,'private_opens':0,'PID':os.getpid()})
 return len(out)+17

def run():
 plan=load(C/'plan.json');manifest=load(C/'delivery_manifest.json');check(hashlib.sha256(cache[C/'delivery_manifest.json']).hexdigest()=='43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589','C44_manifest_binding')
 prev=load(B31/'result.json');check(prev['PID']==20446 and len([r for r in prev['read_ledger'] if r['class']=='QA_private_packet_single_buffer'])==1,'B31_failure_read_account')
 pre=public_precheck(plan)
 # Exact authorized extra packet open; persist identical bytes BEFORE any Arrow or numeric step.
 original=Path(plan['packet']['path']);assert original.name=='OHLCV_grid_REAL.parquet' and plan['packet']['sha256']==SHA
 cp=H/'OHLCV_grid_REAL_QA_checkpoint.parquet'
 assert not cp.exists(),'DO_NOT_AUTOMATICALLY_REOPEN_SOURCE'
 with original.open('rb') as f:raw=f.read(286373)
 pin={'path':str(original),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'class':'B32_extra_private_source_single_buffer','open_count':1};ledger.append(pin)
 assert pin['bytes']==286372 and pin['sha256']==SHA
 cp.write_bytes(raw);put('checkpoint_provenance.json',{'source':pin,'local_checkpoint':str(cp),'identical_bytes':True,'original_source_reads_this_run':1,'QA_reads_cumulative':2,'producer_reads_separate':1,'allowed_recovery':'local checkpoint only; never silently reopen original'})
 table=pq.read_table(pa.BufferReader(raw),use_threads=True);rows=table.to_pylist();arrow=table.nbytes;del table,raw
 assert len(rows)==17367;by=defaultdict(list)
 for i,a in enumerate(rows):by[a['security_id']].append((i,a))
 sig=datetime.fromisoformat(plan['score']);ans=[];rowmap={};certs=[]
 for sid in ['TALIB::SMA','TALIB::WMA','TALIB::MOM','TALIB::ROC','TALIB::EMA','TALIB::RSI','TALIB::CDLDOJI','TALIB::CDLENGULFING','TALIB::STC','TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE','TALIB::MAMA']:
  i=plan['source_ids'].index(sid);rr=load(C/f'run_real1/source_{i:03d}.json')
  for r in rr:rowmap[r['source_id'],r['security_id'],r['component_id']]=r
 def valid(a,f):
  return a['source_observation_present'] and a['native_key_state'] in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'] and a[f+'_purpose_quality_ready'] is True and a['field_issue_mask']&M[f]==0 and type(a[f])is float and math.isfinite(a[f]) and a[f]>0 and a['assumed_available_at'] is not None and a['calendar_assumed_available_at']<=a['assumed_available_at']<=sig
 def compare(sid,p,v,refs,note):
  hits=[r for (s,q,k),r in rowmap.items() if s==sid and q==p];assert len(hits)==1
  r=hits[0];target=float(v) if isinstance(v,F) else v;actual=r['raw'];err=abs(actual-target) if actual is not None and target is not None else None
  ok=actual is None if target is None else actual==target if type(target)is int else actual is not None and err<=1e-12+1e-10*max(1,abs(target))
  key=(sid,p,r['component_id']);check(ok,'independent_representative',{'key':key,'error':err})
  check(r['status']=='SOURCE_NULL' if target is None else r['status']=='FINITE','representative_status',key)
  # Endpoints-only MOM/ROC match their true declared dependencies, not potential windows.
  refs=set(refs);actualrefs={tuple(t) for t in r['dependency_locators']}
  if sid not in ['TALIB::CDLDOJI','TALIB::CDLENGULFING']:
   check(actualrefs==refs,'representative_exact_dependencies',{'key':key,'expected':len(refs),'actual':len(actualrefs),'extra':len(actualrefs-refs),'omitted':len(refs-actualrefs)})
  ans.append({'key':key,'expected':target,'actual':actual,'absolute_error':err,'pass':ok,'declared_status':r['status'],'note':note,'oracle_reference_count':len(refs)})
  put('representative_checks_checkpoint.json',ans)
 for p,arr in by.items():
  a=[r for _,r in arr];indices=[i for i,_ in arr];cl=[r['close'] if valid(r,'close') else None for r in a]
  for name in ['SMA','WMA','MOM','ROC']:
   pars=plan['records']['TALIB::'+name]['parameters'];n=window(pars);v=oracle(name,cl,pars)
   refs=[(i,'close') for i in (indices[-n:] if name in ['SMA','WMA'] else [indices[-1-n],indices[-1]])]
   compare('TALIB::'+name,p,v,refs,{'formula':'independent exact binary-Fraction '+name,'selected_parameters_unchanged':pars})
  j=next(j for j,r in enumerate(a) if str(r['session_date'])[:10]=='2018-01-02')
  for name in ['EMA','RSI']:
   pars=plan['records']['TALIB::'+name]['parameters'];v=oracle(name,cl[j:],pars)
   compare('TALIB::'+name,p,v,[(i,'close')for i in indices[j:]],{'seed':'2018-01-02','prefix_bars':len(cl[j:]),'reset':False,'formula':'SMA seed plus alpha2/(n+1)' if name=='EMA' else 'n-difference gains/loss seed plus Wilder1/n; flat50'})
  v=doji([[r[f] if valid(r,f) else None for f in ['open','high','low','close']]for r in a[-11:]])
  compare('TALIB::CDLDOJI',p,v,[(i,f)for i in indices[-11:]for f in ['open','high','low','close']],{'literal':'abs(C-O)<=mean(previous10 H-L)*0.1; default BodyDoji'})
  v=engulf([[r[f] if valid(r,f)else None for f in ['open','close']]for r in a[-3:]])
  compare('TALIB::CDLENGULFING',p,v,[(i,f)for i in indices[-3:]for f in ['open','close']],{'literal':'source lookback3; opposite-color strict/inclusive body engulf; 100/80/0'})
 for (sid,p,comp),r in rowmap.items():
  if sid not in ['TALIB::STC','TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE','TALIB::MAMA']:continue
  c=r.get('certificate');key=(sid,p,comp)
  if r['status']!='FINITE':check(c is None,'missing_prefix_no_certificate',key);certs.append({'key':key,'status':r['status'],'certificate':None,'reason_codes':r['reason_codes']});continue
  if r['scalar_kind']=='integer':
   ok=c['status']=='CERTIFIED_INTEGER' and c['possible']==[r['raw']] and type(r['raw'])is int and r['raw'] in [0,1];check(ok,'integer_certificate_unique',key);certs.append({'key':key,'pass':ok,'certificate':c});continue
  z=c['interval'];scale=int(z['scale_power2']);lo=F(int(z['lo']),2**scale);hi=F(int(z['hi']),2**scale);v=F(r['raw']);err=max(abs(v-lo),abs(v-hi));export=F(int(c['max_float_error_hex'][0],16),int(c['max_float_error_hex'][1],16));tol=F('1e-12')+F('1e-10')*max(abs(lo),abs(hi))
  ok=c['status']=='CERTIFIED' and c['raw']==r['raw'] and lo<=hi and err==export and err<=tol;check(ok,'float_certificate_export_bound',key)
  certs.append({'key':key,'pass':ok,'max_endpoint_error':float(err),'allowed_export_error':float(tol),'scale_power2':scale,'scope':'verifies exported interval ordering/raw/endpoint error promise only, not mathematical containment proof'})
 put('certificate_export_checks.json',certs)
 # Final rebinding uses current C44 members only. No dependency recursion, packet/old paid path rehash.
 bound=[]
 for e in manifest['files']:
  p=Path(e['path']);assert p.is_relative_to(C)
  b=p.read_bytes();h=hashlib.sha256(b).hexdigest();ledger.append({'path':str(p),'bytes':len(b),'sha256':h,'class':'C44_final_byte_binding'})
  check(len(b)==e['bytes'] and h==e['sha256'],'final_C44_member',str(p));bound.append({'path':str(p),'bytes':len(b),'sha256':h})
  assert sum(x['bytes'] for x in ledger if x['class']!='B32_extra_private_source_single_buffer')<=64*2**20
 put('final_C44_bindings.json',{'manifest_sha256':'43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589','members':bound})
 return {'public_prechecks':pre,'representative_rows':len(ans),'finite_representatives':sum(r['expected'] is not None for r in ans),'NULL_representatives':sum(r['expected'] is None for r in ans),'certificate_rows':len(certs),'certificate_finite':sum(x.get('pass',False)for x in certs),'Arrow_bytes':arrow,'B31_reused_scope':'295 initial pins/948 exact keys/277872 locator scalars/532602 dependency references; not rerun','QA_packet_reads_cumulative':2,'producer_packet_reads_separate':1,'new_math_count':0}
if __name__=='__main__':
 detail={};exc=None
 try:detail=run()
 except Exception as e:
  import traceback
  exc=traceback.format_exc();findings.append({'exception':str(e),'traceback':exc})
 out={'status':'PASS_REMAINDER_SCOPED_WAIT_CONTROLLER' if not findings else 'ISSUES_NO_AUTO_SOURCE_REOPEN','PID':os.getpid(),'checks':checks,'findings':findings,'detail':detail,'read_ledger':ledger,'actual_exit':0 if not findings else 1,'seconds':time.monotonic()-started,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'python':sys.version,'Arrow':pa.__version__,'threads':{'CPU':pa.cpu_count(),'IO':pa.io_thread_count()},'zero_activities':['no producer rerun','no raw bucket/old window/event/Beta reads','no external send','no IC/labels/effects/backtest']}
 put('result.json',out);print(json.dumps({k:out[k] for k in ['status','PID','actual_exit','seconds','peak_RSS_bytes','detail']},ensure_ascii=False));print('findings',len(findings));sys.exit(out['actual_exit'])
