from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
from datetime import datetime,date
from collections import Counter
import json,hashlib,math,io,csv,zipfile,gzip,os,sys,time,resource,traceback
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_REAL参考日期RF五项接入_v46';cache={};reads=[];checks=Counter();fail=[];start=time.monotonic();pa.set_cpu_count(2);pa.set_io_thread_count(2)
def ck(ok,k,d=None):
 checks[k]+=1
 if not ok:fail.append({'check':k,'detail':d})
def put(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();assert sum(p.stat().st_size for p in H.rglob('*')if p.is_file())+len(b)<16*2**20;(H/n).write_bytes(b)
def js(p):
 p=Path(p);assert p.is_relative_to(C)
 if p not in cache:
  b=p.read_bytes();cache[p]=b;reads.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'kind':'current_C46'});assert sum(x['bytes']for x in reads if x['kind']=='current_C46')<32*2**20
 return json.loads(cache[p])
def tm(x):return datetime.fromisoformat(x)if isinstance(x,str)else x
def mo(d):return int(d[:4])*12+int(d[5:7])-1

def reference(b,freq):
 z=zipfile.ZipFile(io.BytesIO(b));names=z.namelist();name=next(n for n in names if n.lower().endswith('.csv'));text=z.read(name).decode('utf-8-sig');lines=list(csv.reader(io.StringIO(text)));out={}
 for lineno,r in enumerate(lines,1):
  if len(r)!=5:continue
  k=r[0].strip()
  if not(k.isdigit()and len(k)==(8 if freq=='daily'else 6)):continue
  v=[None if a.strip()in['-99.99','-999','-999.00']else F(a.strip())for a in r[1:]];out[k]={'values':v,'line':lineno,'member':name}
 if not out:raise ValueError('FREQUENCY_OR_FAMILY')
 # An FF3 table has exactly Mkt-RF/SMB/HML/RF; never ingest market values as returns.
 assert any([x.strip()for x in r[1:]]==['Mkt-RF','SMB','HML','RF']for r in lines),'FF3_FAMILY'
 return out

def var(x):
 if len(x)<2:return None
 return (sum(v*v for v in x)-sum(x,F())**2/len(x))/(len(x)-1)
def nonconstant(x):v=var(x);return v is not None and v>F('0.000001')**2 and sum(a==0 for a in x)*10<len(x)*9

def public():
 assert F('1.05')/100/21==F('0.0005');assert F('1.05')/100/21!=F('1.05')/100
 assert nonconstant([F(i,100)for i in range(15)]);assert not nonconstant([F(0)]*15)
 for f in ['daily','monthly']:
  mem='x.csv';rows=' ,Mkt-RF,SMB,HML,RF\n'+('20200101'if f=='daily'else'202001')+',1,2,3,1.05\n';s=io.BytesIO()
  with zipfile.ZipFile(s,'w')as z:z.writestr(mem,rows)
  assert len(reference(s.getvalue(),f))==1
  try:reference(s.getvalue(),'monthly'if f=='daily'else'daily')
  except ValueError:pass
  else:raise AssertionError('frequency')
 assert date.fromisoformat('2021-01-04')>date.fromisoformat('2020-12-31')
 # Missing RF is not a zero: a representative unknown month must have no number.
 assert {'202001':None}.get('202002')is None
 put('public_precheck.json',{'status':'PASS_BEFORE_PRIVATE_OPEN','assertions':10,'origin':'ARTIFICIAL_ONLY','PID':os.getpid()})

def main():
 public();p=js(C/'readset_plan.json');m=js(C/'delivery_manifest.json');ck(hashlib.sha256(cache[C/'delivery_manifest.json']).hexdigest()=='6b9263e2407accc2ae56cb465486501ff4d8d04882302d20ffb8b285ddbde605','manifest')
 states={}
 for e in m['files']:
  b=cache.get(Path(e['path']))
  if b is None:
   q=Path(e['path']);assert q.is_relative_to(C);b=q.read_bytes();cache[q]=b;reads.append({'path':str(q),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'kind':'current_C46'})
  ck(len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'],'frozen_member',e['path']);states[Path(e['path'])]=(Path(e['path']).stat().st_size,Path(e['path']).stat().st_mtime_ns)
 # All C46 frozen files are JSON/code/log; non-JSON members are bound without interpreting.
 out=js(C/'effective_outputs.json');ck(len(out)==15 and len({(r['source_id'],r['security_id'],r['period_id'])for r in out})==15,'15_unique');ck(Counter(r['status']for r in out)=={'FINITE':9,'SOURCE_NULL':6},'states');spec={s['source_id']:s for s in p['specs']};ck({r['source_id']for r in out}==set(spec)==set(p['source_ids']),'five_sources')
 buffers=[]
 for i,e in enumerate(p['payload']):
  q=N/'B_C44真实265独立续验_v32/OHLCV_grid_REAL_QA_checkpoint.parquet'if i==3 else Path(e['path']);dest=H/('checkpoint_'+str(i)+q.suffix);assert not dest.exists(),'NO_SOURCE_AUTO_REOPEN'
  with q.open('rb')as f:b=f.read(e['bytes']+1)
  assert len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'];dest.write_bytes(b);buffers.append(b);reads.append({'path':str(q),'original_authorized_path':e['path'],'bytes':len(b),'sha256':e['sha256'],'kind':'B32_checkpoint'if i==3 else'authorized_reference_source','opens':1,'local_checkpoint':str(dest)})
  put('checkpoint_provenance.json',{'reads':[r for r in reads if r['kind']!='current_C46'],'same_buffer_SHA_decode':True})
 daily=reference(buffers[0],'daily');rf=reference(buffers[2],'monthly');cal=list(csv.DictReader(io.StringIO(gzip.decompress(buffers[1]).decode())));sessions=sorted((date.fromisoformat(r['session_date']),tm(r['close']))for r in cal);price=pq.read_table(pa.BufferReader(buffers[3]),use_threads=True).to_pylist();del buffers
 from zoneinfo import ZoneInfo
 from datetime import timedelta
 def ready(monthstr):
  y,m=map(int,monthstr.split('-'));y,m=(y+1,1)if m==12 else(y,m+1);end=datetime(y,m,1,tzinfo=ZoneInfo('America/New_York'))-timedelta(microseconds=1);return end,next(t for d,t in sessions if t>end)
 signal=tm(p['signal']);economic,research=ready('2020-12');ck(research==signal,'completed_period_research_time');ck(economic<research,'economic_vs_research_time')
 dates=sorted({str(a['session_date'])[:10]for a in price if '2019-12-31'<=str(a['session_date'])[:10]<='2020-12-31'});index={(a['security_id'],str(a['session_date'])[:10]):a for a in price};proof=[]
 masks={'price_index':800,'price_split':776,'volume':784};field={'price_index':'closeadj','price_split':'close','volume':'volume'}
 def val(pid,d,role):
  a=index[pid,d];f=field[role]
  if not a['source_observation_present']or a[f+'_purpose_quality_ready']is not True or type(a['field_issue_mask'])is not int or a['field_issue_mask']&masks[role]or a['native_key_state']not in['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS']or type(a[f])is not float or not math.isfinite(a[f])or(a[f]<0 if role=='volume'else a[f]<=0):return None
  ck(a['assumed_available_at']is not None and a['calendar_assumed_available_at']<=a['assumed_available_at']<=signal,'price_field_clock',(pid,d,role));return F(a[f])
 for r in out:
  sid=r['source_id'];pid=r['security_id'];short=sid.split(':')[-1];binding=spec[sid]['binding'];key=(sid,pid,r['period_id']);ck(r['origin']=='REAL'and r['test_only']is False and r['native_security_id']==int(pid.split(':')[1])and r['score']is None,'identity',key);ck(r['source_version']==spec[sid]['source_version']and r['project_version']==binding['project_version']and r['parameters']==binding['parameters']and r['input_basis']==binding['input_basis'],'source_version_params',key);ck(r['FF3_is_boolean_only']is True and r['market_role']=='FF3_BOOL_DATE_MASK_ONLY_NO_MARKET_VALUE'and r['RF_input_role']=='MONTHLY_RF_PERCENT_SAME_MONTH_DIV100_DIV21','reference_roles',key)
  ck(r['actual_published_available_at']is None and r['actual_historical_publication_at']is None and r['actual_historical_available_at']is None and r['strict_PIT_proven']is False and r['signal_is_research_clock_only']is True,'actual_publication_unknown',key);ck(tm(r['signal_available_at'])==signal and tm(r['economic_dependency_end'])==economic and tm(r['research_use_not_before'])==research and tm(r['latest_dependency_available_at'])==research,'time_semantics',key)
  width=1 if short in['rmax1_21d','rmax5_21d']else 6 if short=='ami_126d'else 12;selected=[];expectedrefs={};excluded=[]
  for i,d in enumerate(dates):
   if not(mo('2020-12')-width+1<=mo(d)<=mo('2020-12'))or i==0:continue
   prev=dates[i-1];current=daily.get(d.replace('-',''));prior=daily.get(prev.replace('-',''))
   for dd,z in [(prev,prior),(d,current)]:
    if z is not None:expectedrefs['FF3:'+dd]='REAL_FF3_BOOL:'+z['member']+':'+str(z['line'])
   if current is None or prior is None:continue
   if current['values'][0]is None:excluded.append((d,'FF3_DATE_MASK_FALSE_NOT_ZERO_RETURN'));continue
   a=val(pid,d,'price_index');b=val(pid,prev,'price_index');rm=rf.get(d[:7].replace('-',''))
   for dd in[d,prev]:expectedrefs[pid+':'+dd+':price_index']='REAL_OHLCV:'+pid.split(':')[1]+':'+dd+':closeadj'
   if rm is not None:expectedrefs['RF:'+d[:7]]='REAL_FF_MONTH_PERCENT:'+rm['member']+':'+str(rm['line'])
   rfproxy=None if rm is None or rm['values'][3]is None else rm['values'][3]/100/21
   if a is None or b is None or rfproxy is None:excluded.append((d,'KNOWN_MISSING_OR_HELD_RETURN_RF'));continue
   if(date.fromisoformat(d)-date.fromisoformat(prev)).days>14:excluded.append((d,'CALENDAR_GAP_GT14_NO_COMPRESSED_RETURN'));continue
   ret=a/b-1;prc=volume=None
   if short in['prc_highprc_252d','ami_126d']:
    prc=val(pid,d,'price_split');expectedrefs[pid+':'+d+':price_split']='REAL_OHLCV:'+pid.split(':')[1]+':'+d+':close'
   if short=='ami_126d':volume=val(pid,d,'volume');expectedrefs[pid+':'+d+':volume']='REAL_OHLCV:'+pid.split(':')[1]+':'+d+':volume'
   selected.append({'date':d,'ret':ret,'exc':ret-rfproxy,'price':prc,'dolvol':prc*volume if prc is not None and volume is not None else None})
  zeros=Counter(a['date'][:7]for a in selected if a['ret']==0);base=[a for a in selected if zeros[a['date'][:7]]<10];excluded.extend((a['date'],'PROJECT_MONTHLY_ZERO_OBS_GE10')for a in selected if zeros[a['date'][:7]]>=10);ck(r['selected_rows']==len(base),'selected_count',key);ck(r['zero_count_by_month']==dict(zeros),'zero_month_guard',key);ck(r['dependency_locators']==expectedrefs,'exact_reference_and_price_locators',key);ck([(x['date'],x['reason'])for x in r['excluded']]==excluded,'all_exclusion_reasons',key)
  vals=[a['ret']for a in base];cur=[a for a in base if a['date'].startswith('2020-12')];rets=[a['ret']for a in cur];expected=None
  if short in['rmax1_21d','rmax5_21d','rmax5_rvol_21d']:
   mx=max(rets)if len(cur)>=15 and nonconstant(rets)else None;top=sum(sorted(rets)[-5:],F())/5 if mx is not None else None
   if short=='rmax1_21d':expected=mx
   elif short=='rmax5_21d':expected=top
   elif len(base)>=120 and nonconstant(vals)and top is not None:
    vv=var([a['exc']for a in base])
    with localcontext()as ctx:ctx.prec=80;expected=(D(top.numerator)/D(top.denominator))/(D(vv.numerator)/D(vv.denominator)).sqrt()if vv else None
  elif short=='prc_highprc_252d':
   pr=[a['price']for a in base if a['price']is not None]
   if len(base)>=120 and len(pr)>=120 and nonconstant(pr):expected=pr[-1]/max(pr)
  else:
   used=[a for a in base if a['dolvol']is not None];nonzero=[a for a in used if a['dolvol']!=0]
   if len(base)>=60 and len(used)>=60 and nonzero and nonconstant(vals):expected=sum((abs(a['ret'])/a['dolvol']*1000000 for a in nonzero),F())/len(nonzero)
  got=r['raw'];want=float(expected)if expected is not None else None;err=abs(got-want)if got is not None and want is not None else None;ok=got is None if want is None else got is not None and err<=1e-12+1e-10*max(1,abs(want));ck(ok,'independent_numeric',{'key':key,'got':got,'expected':want});ck(r['status']=='SOURCE_NULL'if want is None else r['status']=='FINITE','numeric_status',key);ck(r['known_null_reason']=='SOURCE_MINOBS_CONSTANT_OR_KNOWN_MISSING'if want is None else r['known_null_reason']is None,'NULL_reason',key);proof.append({'key':key,'expected':want,'actual':got,'error':err,'pass':ok,'selected':len(base),'known_null':want is None});put('independent_answers_checkpoint.json',proof)
 for q,v in states.items():ck((q.stat().st_size,q.stat().st_mtime_ns)==v,'final_stat_binding',str(q))
 return {'source_count':5,'keys':15,'finite':9,'SOURCE_NULL':6,'independent_numeric_comparisons':len(proof),'payload_bytes':sum(x['bytes']for x in reads if x['kind']!='current_C46'),'original_OHLCV_reads':0,'B32_checkpoint_reads':1,'reference_source_opens':3,'C46_producer_opens':4,'math_count_increment':0,'scope':'fixed3/202012; retrospective completed-period only; not strict historical publication/trading availability'}
if __name__=='__main__':
 detail={}
 try:detail=main()
 except Exception as e:fail.append({'exception':str(e),'traceback':traceback.format_exc()})
 out={'status':'PASS_SCOPED_WAIT_CONTROLLER'if not fail else'ISSUES_NO_SOURCE_AUTO_REOPEN','PID':os.getpid(),'actual_exit':0 if not fail else 1,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':checks,'findings':fail,'read_ledger':reads,'detail':detail,'threads2':True,'python':sys.version,'Arrow':pa.__version__};put('result.json',out);print(json.dumps({k:out[k]for k in ['status','PID','actual_exit','seconds','peak_RSS_bytes','detail']},ensure_ascii=False));print('findings',len(fail));sys.exit(out['actual_exit'])
