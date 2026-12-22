from pathlib import Path
import json,hashlib,os,sys,math,time,resource,platform,traceback
from datetime import datetime
from fractions import Fraction as F
from collections import Counter,defaultdict
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent; N=H.parent; C=N/'C_REAL价格265共享接入_v44'
pa.set_cpu_count(2);pa.set_io_thread_count(2)
checks=Counter();findings=[];reads=[];cache={};stats={};start=time.monotonic()
def ck(ok,kind,context=None):
 checks[kind]+=1
 if not ok:findings.append({'kind':kind,'context':context})
def read(p):
 p=Path(p)
 if p in cache:return cache[p]
 assert p.is_relative_to(C) or p.name in {'routes135.json','routes61.json','bindings.json'},str(p)
 b=p.read_bytes();reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'class':'C44_frozen_or_public_metadata'});cache[p]=b;stats[p]=(p.stat().st_size,p.stat().st_mtime_ns)
 assert sum(x['bytes'] for x in reads if x['class'].startswith('C44'))<=64*2**20
 return b
def js(p):return json.loads(read(p))
def aware(x):return datetime.fromisoformat(x) if isinstance(x,str) else x
U={f:'USD_PER_SNAPSHOT_SPLIT_SHARE' for f in ['open','high','low','close']};U.update(volume='SNAPSHOT_SPLIT_SHARES',closeadj='VENDOR_DISTRIBUTION_ADJUSTED_USD_INDEX',closeunadj='USD_PER_EVENT_DATE_SHARE')
M={'open':897,'high':898,'low':900,'close':776,'volume':784,'closeadj':800,'closeunadj':832}
def main():
 manifest=js(C/'delivery_manifest.json');ck(hashlib.sha256(cache[C/'delivery_manifest.json']).hexdigest()=='43970e7d71ff19d78fca07e35c2389d339c10585ed64c3021361bb8350de1589','controller_manifest')
 # Read each frozen C44 member once, verify the very same buffer later decoded.
 for e in manifest['files']:
  p=Path(e['path']);ck(p.is_relative_to(C),'manifest_scope',str(p));b=read(p);ck(len(b)==e['bytes'] and hashlib.sha256(b).hexdigest()==e['sha256'],'frozen_member',str(p))
 plan=js(C/'plan.json'); recs=plan['records']; result=js(C/'run_real1/result.json'); exe=js(C/'execution_receipt.json');ready=js(C/'DELIVERY_READY.json')
 finite=js(N/'C_有限窗口135共享上下文_v39/routes135.json');candle=js(N/'C_蜡烛61共享上下文_v41/routes61.json');recursive=js(N/'B_递归77共享上下文_v28/bindings.json')['records']; b27=js(N/'B_有限窗口135统一接入_v27/bindings.json')['records']
 fr={x['_sid']:x for x in finite['routes']}; cr={x['_sid']:x for x in candle['routes']}
 expected_sources=(set(finite['source_ids'])-set(plan['deferred8']))|set(candle['source_ids'])|set(recursive)
 ck(set(plan['source_ids'])==set(recs)==expected_sources and len(expected_sources)==265,'exact_265_sources')
 outputs={};expected=set()
 for sid,r in recs.items():
  if r['group']=='S03': comps=recursive[sid]['outputs'];route=recursive[sid]['accepted_route']
  elif r['group']=='S02':comps=cr[sid]['outputs'];route=cr[sid]
  else:comps=b27[sid]['components'];route=fr[sid]
  ck(route['route_id']==r['selected_route_id'] and route['parameters']==r['parameters'],'selected_route',sid)
  expected.update((sid,p,plan['period'],k) for p in ['SHARADAR:'+str(i) for i in plan['ids']] for k in comps)
 for e in js(C/'run_real1/source_outputs_manifest.json')['files']:
  arr=js(e['path'])
  for r in arr:
   k=(r['source_id'],r['security_id'],r['period_id'],r['component_id']);ck(k not in outputs,'unique_key',k);outputs[k]=r
 ck(set(outputs)==expected and len(expected)==948,'complete_948_keys',{'actual':len(outputs),'expected':len(expected)})
 ck(Counter(r['status'] for r in outputs.values())=={'FINITE':691,'SOURCE_NULL':257},'state_counts')
 ck(exe['actual_exit']==0 and exe['PID']==18316 and exe['native_session']==68033 and ready['actual_exit']==0 and not result['errors'],'native_exit')
 # The only QA private packet open: SHA and Arrow decode use this same byte buffer.
 packet=Path(plan['packet']['path']);assert packet.name=='OHLCV_grid_REAL.parquet'
 assert plan['packet']['sha256']=='18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae'
 with packet.open('rb') as f:raw=f.read(286373)
 reads.append({'path':str(packet),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest(),'class':'QA_private_packet_single_buffer','open_count':1})
 assert len(raw)==286372 and hashlib.sha256(raw).hexdigest()==plan['packet']['sha256']
 table=pq.read_table(pa.BufferReader(raw),use_threads=True); rows=table.to_pylist();del raw
 ck(len(rows)==17367,'packet_rows');schema=str(table.schema);arrow=table.nbytes;del table
 loc=js(C/'run_real1/input_locator_index.json');ck(len(loc)==len(rows),'locator_count')
 bypid=defaultdict(list)
 fields=['session_date','origin','security_id','native_security_id','source_snapshot_id','source_file_id','parquet_physical_ordinal','source_row_group','source_row_offset','source_observation_present','native_key_state','field_issue_mask','assumed_available_at','published_at','available_at','availability_model_id']
 def canon(x):return str(x) if hasattr(x,'isoformat') else x
 for i,(a,b) in enumerate(zip(rows,loc)):
  ck(b['grid_ordinal']==i,'grid_ordinal',i)
  for f in fields:ck(canon(a[f])==b[f],'locator_field',{'i':i,'field':f})
  ck(a['origin']=='REAL' and a['published_at'] is None and a['available_at'] is None,'REAL_actual_NULL',i)
  bypid[a['security_id']].append((i,a))
 ck({int(p.split(':')[1]) for p in bypid}==set(plan['ids']),'native_exact_set')
 for p,arr in bypid.items():
  ck(len(arr)==5789 and all(arr[j][1]['session_date']<arr[j+1][1]['session_date'] for j in range(5788)),'grid_axis',p)
  ck(str(arr[0][1]['session_date'])[:10]=='1997-12-31' and str(arr[-1][1]['session_date'])[:10]=='2020-12-31','grid_endpoints',p)
 signal=aware(plan['score']); quality_counts=Counter();nulls=[];certificates=[]
 for k,r in outputs.items():
  sid,p,period,comp=k;decl=recs[sid];group=decl['group'];expectedproject=decl['source_fixed_reference'] if group=='S03' else decl['project_version']
  ck(r['source_version']==decl['source_version'] and r['project_version']==expectedproject and r['registration_scope_project_version']==decl['project_version'],'source_project_versions',k)
  ck(r['origin']=='REAL' and r['test_only'] is False and r['score'] is None and r['native_security_id']==int(p.split(':')[1]) and r['period_id']=='202012','row_identity',k)
  ck(r['parameters']==decl['parameters'] and r['route_id']==decl['selected_route_id'],'row_route',k)
  ck(aware(r['signal_available_at'])==signal and r['actual_published_at'] is None and r['actual_available_at'] is None,'row_clock_metadata',k)
  ck(r['input_packet_sha256']==plan['packet']['sha256'] and r['input_frequency']=='daily' and r['scoring_frequency']=='monthly_sampling_not_monthly_recompute','input_basis_frequency',k)
  typ=recursive[sid]['declared_types'][comp] if group=='S03' else 'integer' if group=='S02' else {'float':'float64','integer':'integer'}[b27[sid]['component_kinds'][comp]]
  ck(r['scalar_kind']==typ and (r['raw'] is None or (type(r['raw']) is int if typ=='integer' else type(r['raw']) is float)),'declared_scalar_type',k)
  ck((r['raw'] is not None and math.isfinite(r['raw']))==(r['status']=='FINITE'),'finite_state',k)
  if r['raw'] is None:nulls.append({'key':k,'reason_codes':r['reason_codes'],'known_missing':r['known_missing_diagnostics']});ck(bool(r['reason_codes']),'NULL_reason',k)
  at=[];bad=[];observed_snaps=set();seen=set();units={}
  for ordinal,f in r['dependency_locators']:
   ck((ordinal,f) not in seen,'unique_dependency',k);seen.add((ordinal,f))
   if not (type(ordinal)is int and 0<=ordinal<len(rows) and f in U):ck(False,'locator_bounds',k);continue
   a=rows[ordinal];ck(a['security_id']==p,'dependency_native',{'key':k,'ordinal':ordinal});units[f]=U[f]
   obs=a['source_observation_present'];q=a[f+'_purpose_quality_ready'];mask=a['field_issue_mask'];v=a[f]
   state='SOURCE_NULL' if not obs else 'UNKNOWN' if a['native_key_state'] not in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'] or type(q)is not bool or type(mask)is not int else 'KNOWN_INVALID' if not q or mask&M[f] else 'SOURCE_NULL' if v is None else 'VALID' if type(v)is float and math.isfinite(v) else 'UNKNOWN'
   t=a['assumed_available_at'] if a['assumed_available_at'] is not None else a['calendar_assumed_available_at'] if not obs else None
   quality_counts[state]+=1
   if t is not None and aware(a['calendar_assumed_available_at'])<=aware(t)<=signal:at.append(aware(t))
   else:bad.append('CLOCK')
   if state!='VALID' or (v is not None and (v<0 or f!='volume' and v==0)):bad.append(state)
  ck(r['input_unit_basis']==units,'field_units',k)
  ck((aware(r['latest_input_available_at']) if r['latest_input_available_at'] else None)==(max(at) if at else None),'max_dependency_clock',k)
  if r['status']=='FINITE':ck(not bad,'finite_dependency_quality',{'key':k,'bad':Counter(bad)})
  ck(set(r['source_snapshot_ids'])=={a['source_snapshot_id'] for a in rows if a['source_observation_present']},'snapshot_identity',k)
  if group=='S03':
   seed=r['seed_identity'];date='1997-12-31' if sid=='TALIB::STC' else '2018-01-02'
   ck(seed['seed_date']==date and seed['no_reset'] is True,'fixed_seed',k)
   if 'certificate' in r and r['certificate'] is not None:certificates.append({'key':k,'certificate':r['certificate']})
 # Independent scalar/recursive formulas on original packet, never import producer/kernel.
 literals=[]
 def compare(sid,p,val,formula,details=None):
  matches=[r for k,r in outputs.items() if k[0]==sid and k[1]==p];assert len(matches)==1
  r=matches[0];actual=r['raw']; target=float(val) if val is not None else None
  ok=actual==target if type(target)is int or target is None else actual is not None and abs(actual-target)<=1e-10*max(1,abs(target))+1e-12
  ck(ok,'independent_literal',{'sid':sid,'p':p,'actual':actual,'expected':target});literals.append({'source_id':sid,'security_id':p,'formula':formula,'expected':target,'actual':actual,'pass':ok,'details':details})
 def valid(a,f):return a['source_observation_present'] and a['native_key_state'] in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS'] and a[f+'_purpose_quality_ready'] is True and a['field_issue_mask']&M[f]==0 and type(a[f])is float and math.isfinite(a[f]) and a[f]>0 and a['assumed_available_at'] is not None and aware(a['assumed_available_at'])<=signal
 for p,arr in bypid.items():
  seq=[a for _,a in arr];cl=[F(a['close']) if valid(a,'close') else None for a in seq]
  for sid in ['SMA','WMA','MOM','ROC']:
   pars=recs['TALIB::'+sid]['parameters'];n=int(pars.get('optInTimePeriod',pars.get('timeperiod')));w=cl[-n:] if sid in ['SMA','WMA'] else [cl[-1],cl[-1-n]]
   val=None
   if all(v is not None for v in w):
    val=sum(w,F())/n if sid=='SMA' else sum((i+1)*v for i,v in enumerate(w))/F(n*(n+1),2) if sid=='WMA' else w[0]-w[1] if sid=='MOM' else (w[0]/w[1]-1)*100
   compare('TALIB::'+sid,p,val,'independent exact binary-Fraction '+sid,{'window':n})
  prefix=[a for a in seq if str(a['session_date'])[:10]>='2018-01-02'];x=[F(a['close']) if valid(a,'close') else None for a in prefix]
  for sid in ['EMA','RSI']:
   val=None
   if all(v is not None for v in x):
    if sid=='EMA':
     n=30;val=sum(x[:n],F())/n
     for v in x[n:]:val=F(2,n+1)*v+F(n-1,n+1)*val
    else:
     n=14;ds=[b-a for a,b in zip(x,x[1:])];g=sum((max(d,F()) for d in ds[:n]),F())/n;l=sum((max(-d,F()) for d in ds[:n]),F())/n
     for d in ds[n:]:g=(g*13+max(d,F()))/14;l=(l*13+max(-d,F()))/14
     val=100*g/(g+l) if g+l else F(50)
   compare('TALIB::'+sid,p,val,'independent exact Fraction '+('SMA30 seed then alpha2/31' if sid=='EMA' else '14diff seed then Wilder1/14'),{'seed':'2018-01-02','prefix_bars':len(x)})
  # Candle thresholds use exact preceding ranges. Source lookback preserved separately.
  if all(valid(a,f) for a in seq[-11:] for f in ['open','high','low','close']):
   a=seq[-1];v=100 if abs(F(a['close'])-F(a['open']))<=sum((F(b['high'])-F(b['low']) for b in seq[-11:-1]),F())/100 else 0
   compare('TALIB::CDLDOJI',p,v,'abs(C-O)<=0.1*mean(previous10 H-L)')
  if all(valid(a,f) for a in seq[-3:] for f in ['open','close']):
   a,b=seq[-2:];o,c,op,cp=map(F,[b['open'],b['close'],a['open'],a['close']]);s=1 if c>=o else -1;sp=1 if cp>=op else -1
   hit=(s==1 and sp==-1 and ((c>=op and o<cp)or(c>op and o<=cp)))or(s==-1 and sp==1 and ((o>=cp and c<op)or(o>cp and c<=op)))
   v=s*(100 if o!=cp and c!=op else 80) if hit else 0
   compare('TALIB::CDLENGULFING',p,v,'independent literal two-body strict/inclusive predicate; source lookback3')
 for p,s in stats.items():ck((p.stat().st_size,p.stat().st_mtime_ns)==s,'post_binding_stat',str(p))
 (H/'literal_checks.json').write_text(json.dumps(literals,ensure_ascii=False,indent=2))
 (H/'NULL_and_certificate_review.json').write_text(json.dumps({'NULL_rows':nulls,'certificates_export_only':certificates},ensure_ascii=False,indent=2))
 return {'rows':len(outputs),'sources':len(recs),'states':Counter(r['status'] for r in outputs.values()),'literal_comparisons':len(literals),'dependency_quality_states':quality_counts,'Arrow_decoded_bytes':arrow,'schema':schema,'producer_IO_separate':js(C/'run_real1/paid_IO.json'),'producer_execution':exe,'limitations':['fixed3/202012 only','other pure-kernel mathematics reused from prior acceptance; not 265 mathematical reproof','certificate export only, not all interval math reproof','snapshot assumed clock, actual publication NULL; not strict vintage PIT','REAL inputs and outputs stay local; no efficacy/labels/backtest'],'API_math_count_increment':0}
if __name__=='__main__':
 status='PASS_SCOPED_INDEPENDENT_QA_WAIT_CONTROLLER';detail={}
 try:detail=main()
 except Exception as e:
  status='ISSUES_EXCEPTION_NO_AUTOMATIC_REREAD';findings.append({'exception':str(e),'traceback':traceback.format_exc()})
 if findings:status='ISSUES_WAIT_CONTROLLER'
 out={'status':status,'PID':os.getpid(),'checks':checks,'findings':findings,'read_ledger':reads,'detail':detail,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'environment':{'python':sys.version,'pyarrow':pa.__version__,'platform':platform.platform(),'cpu_threads':pa.cpu_count(),'io_threads':pa.io_thread_count()},'actual_exit':0 if not findings else 1}
 (H/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2,default=str));print(json.dumps({k:out[k] for k in ['status','PID','checks','seconds','peak_RSS_bytes','actual_exit']},default=str));print('findings',len(findings));sys.exit(out['actual_exit'])
