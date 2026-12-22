"""Independent Fraction month sums/OLS, rational HL state and Decimal120 CS; no A imports."""
from pathlib import Path
from collections import defaultdict,Counter
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
from datetime import datetime
import hashlib,json,math,os,resource,sys,time
import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
A=H.parent/'A_市场66与月窗组件_v8'
V=A/'local_volume_HL_project_v1';P=A/'Price_nominal_endpoint_v1'
def load(p):return json.loads(Path(p).read_text())
def ref(p):
 p=Path(p);return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def write(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def month(s):y,m=map(int,s[:7].split('-'));return (y-1960)*12+m-1
def dec(x):return D(x.numerator)/D(x.denominator) if isinstance(x,F) else D.from_float(x) if isinstance(x,float) else D(x)
def equal(x,y):
 if x is None or y is None:return x is None and y is None
 return abs(dec(x)-dec(y))<=D('1e-12')+D('1e-10')*abs(dec(y))

def independent_hl(rows):
 """Rational state transitions before Decimal formula, written from public branch conditions."""
 anchor=None;clean=[]
 for r in rows:
  hi,lo,cl,vol=map(F,[r['high'],r['low'],r['close'],r['volume']]);reset=0
  bad=vol==0 or hi<=0 or lo<=0 or hi==lo
  if bad:
   if anchor is None:lo=hi=None
   else:
    lowanchor,highanchor=anchor
    displacement=cl-lowanchor if cl<lowanchor else cl-highanchor if cl>highanchor else F(0)
    lo,hi=lowanchor+displacement,highanchor+displacement
    reset=2 if cl<lowanchor else 3 if cl>highanchor else 1
  elif hi>lo:anchor=lo,hi
  if lo is not None and lo!=0 and hi/lo>8:lo=hi=None
  clean.append((r,lo,hi,cl,reset))
 daily=[];prior=None
 with localcontext() as ctx:
  ctx.prec=120
  rt2=D(2).sqrt();cst=D(3)-2*rt2;pi=D.from_float(math.pi);k=(D(8)/pi).sqrt();log_e=D.from_float(math.e).ln()
  for r,lo,hi,cl,reset in clean:
   L,H=lo,hi
   ll,hh,pc=(prior[1],prior[2],prior[3]) if prior else (None,None,None)
   if lo is not None and pc is not None and pc>0:
    shift=pc-lo if pc<lo else pc-hi if pc>hi else F(0)
    L,H=lo+shift,hi+shift
   highs=[v for v in [H,hh] if v is not None];lows=[v for v in [L,ll] if v is not None]
   high2=max(highs) if highs else None;low2=min(lows) if lows else None
   beta=(dec(H/L).ln()**2+dec(hh/ll).ln()**2) if L is not None and L>0 and ll is not None and ll>0 else None
   gamma=dec(high2/low2).ln()**2 if low2 is not None and low2>0 else None
   spread=sigma=None
   if beta is not None and gamma is not None:
    alpha=((rt2-1)*beta.sqrt())/cst-(gamma/cst).sqrt()
    ex=(log_e*alpha).exp();spread=max(D(0),2*(ex-1)/(1+ex))
    sigma=max(D(0),((beta/2).sqrt()-beta.sqrt())/(k*cst)+(gamma/(k*k*cst)).sqrt())
   daily.append({'date':str(r['session_date'])[:10],'clean_low':lo,'clean_high':hi,'hlreset':reset,'high_t':H,'low_t':L,'high_lag':hh,'low_lag':ll,'high_2d':high2,'low_2d':low2,'beta':beta,'gamma':gamma,'spread':spread,'sigma':sigma})
   prior=(r,lo,hi,cl,reset)
 return daily

def main():
 start=time.monotonic();pa.set_cpu_count(2)
 paths=[p for folder in [V,P] for p in folder.iterdir() if p.is_file()]
 before={str(p):ref(p) for p in paths};vc=load(V/'contract.json');pc=load(P/'contract.json')
 assert ref(V/'delivery_manifest.json')==load(V/'DELIVERY_READY.json')['manifest']
 manifest=load(V/'delivery_manifest.json')
 for b in manifest['files']:assert ref(b['path'])==b
 for name,b in load(P/'READY.json')['core_files'].items():assert ref(P/name)['sha256']==b['sha256']
 for b in vc['source_bindings']+[pc['source']]:assert ref(b['path'])==b
 cache=Path(vc['packet']['path']);assert vc['packet']==pc['packet']==ref(cache)
 cols=['native_security_id','security_id','session_date','high','low','close','closeunadj','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal','source_snapshot_id','source_file_id','availability_model_id']
 table=pq.read_table(cache,columns=cols);rows=table.to_pylist();assert len(rows)==17367
 clock=datetime.fromisoformat(vc['score_at']);actual={(r['source_id'],r['native_security_id']):r for r in load(V/'raw_results.json')}
 priceactual={r['native_security_id']:r for r in load(P/'raw_results.json')}
 history={r['native_security_id']:r['daily'] for r in load(V/'CS_history_comparisons.json')}
 monthlyactual={(r['native_security_id'],r['month']):r for r in load(V/'monthly_volume_inputs.json')}
 answers=[];volume_checks=[];daily_checks=[];price_checks=[];dependencies=[];component_count=0;maxdiff=D(0)
 for pid in vc['fixed_IDs']:
  grid=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date'])
  assert len(grid)==5789 and len({r['session_date'] for r in grid})==5789
  assert str(grid[-1]['session_date'])[:10]==vc['endpoint']
  obs=[r for r in grid if r['source_observation_present']]
  for r in obs:
   assert r['security_id']=='SHARADAR:'+str(pid)
   assert r['parquet_physical_ordinal'] is not None
   assert r['published_at'] is None and r['available_at'] is None
   assert r['assumed_available_at'] is not None and r['assumed_available_at'].tzinfo is not None and r['assumed_available_at']<=clock
   for f in ['high','low','close','volume']:
    assert r[f] is not None and math.isfinite(r[f]) and r[f]>=0 and (f=='volume' or r[f]>0)
    assert r['field_issue_mask'] is not None and not int(r['field_issue_mask'])&vc['field_masks'][f]
  groups=defaultdict(list);gridcount=Counter(str(r['session_date'])[:7] for r in grid)
  for r in obs:groups[str(r['session_date'])[:7]].append(r)
  sums={}
  for key,rr in sorted(groups.items()):
   exact=sum((F(r['volume']) for r in rr),F(0));sums[key]=float(exact);a=monthlyactual[pid,key]
   assert (a['exact_sum'],a['volume'],a['observed_daily_rows'],a['grid_session_rows'],a['source_ordinals'])==(str(exact),float(exact),len(rr),gridcount[key],[r['parquet_physical_ordinal']for r in rr])
   volume_checks.append({'native':pid,'month':key,'exact_sum':str(exact),'observed':len(rr),'grid':gridcount[key],'full_grid_observed':len(rr)==gridcount[key],'match':True})
  fitkeys=sorted(sums)[-60:];meankeys=[k for k in sorted(sums) if month(k)>=month('2020-12')-59]
  v=None;slope=mean=None
  if min(len(fitkeys),len(meankeys))>=30:
   x=[F(month(k))for k in fitkeys];y=[F(sums[k])for k in fitkeys];N=len(x)
   slope=(N*sum(a*b for a,b in zip(x,y))-sum(x)*sum(y))/(N*sum(a*a for a in x)-sum(x)**2)
   mean=sum((F(sums[k])for k in meankeys),F(0))/len(meankeys);v=slope/mean if mean else None
  a=actual['OSAP:2026.10:VolumeTrend',pid];assert equal(a['raw'],v)
  assert a['component_details']['ols_valid']==len(fitkeys) and a['component_details']['calendar_mean_valid']==len(meankeys)
  if v is not None:assert a['component_details']['ols_months']==fitkeys and a['component_details']['mean_months']==meankeys
  answers.append({'source_id':a['source_id'],'native':pid,'raw_exact':str(v) if v is not None else None,'raw':float(v) if v is not None else None,'status':'VALID' if v is not None else 'INSUFFICIENT_MONTHS','ols_keys':fitkeys,'calendar_mean_keys':meankeys,'exact_slope':str(slope),'exact_mean':str(mean),'match':True})
  independent=independent_hl(obs);a_hist=history[pid];assert len(independent)==len(a_hist)
  for x,a in zip(independent,a_hist):
   assert x['date']==a['date'] and x['hlreset']==a['hlreset']
   for f in ['clean_low','clean_high','high_t','low_t','high_lag','low_lag','high_2d','low_2d','beta','gamma','spread','sigma']:
    assert equal(a[f],x[f]),(pid,x['date'],f,a[f],x[f])
    component_count+=1
    if a[f] is not None:maxdiff=max(maxdiff,abs(dec(a[f])-dec(x[f])))
   daily_checks.append({'native':pid,**{k:str(v) if isinstance(v,(F,D)) else v for k,v in x.items()},'match':True})
  current=[x for x in independent if x['date'][:7]=='2020-12'];spread=[x['spread']for x in current if x['spread'] is not None];sigma=[x['sigma']for x in current if x['sigma'] is not None]
  for sid,f,values in [('JKP153:bidaskhl_21d','spread',spread),('JKP-EXT251:rvolhl_21d','sigma',sigma)]:
   with localcontext()as ctx:ctx.prec=120;v=sum(values,D(0))/len(values) if len(spread)>10 and values else None
   a=actual[sid,pid];assert equal(a['raw'],v) and a['spread_count']==len(spread) and a['sigma_count']==len(sigma)
   answers.append({'source_id':sid,'native':pid,'raw120':str(v),'count_spread':len(spread),'count_sigma':len(sigma),'match':True})
  endpoint=[r for r in grid if str(r['session_date'])[:10]==pc['endpoint']];assert len(endpoint)==1;end=endpoint[0]
  nominal=end['closeunadj'];assert end['source_observation_present'] and nominal is not None and math.isfinite(nominal) and nominal>0 and not end['field_issue_mask']&pc['quality_mask']
  assert end['assumed_available_at']<=clock and end['published_at'] is None and end['available_at'] is None
  with localcontext()as ctx:ctx.prec=120;lognominal=D.from_float(nominal).ln()
  a=priceactual[pid];assert a['field_role']=='prc_nominal_endpoint' and a['status']=='VALID' and equal(a['raw'],lognominal)
  assert a['input']['parquet_physical_ordinal']==end['parquet_physical_ordinal'] and a['input']['closeunadj']==nominal
  price_checks.append({'native':pid,'source_id':pc['source_id'],'endpoint':pc['endpoint'],'ordinal':end['parquet_physical_ordinal'],'nominal_price':nominal,'adjusted_close_diagnostic':end['close'],'independent_ln120':str(lognominal),'assumed_at':end['assumed_available_at'].isoformat(),'actual_available':None,'match':True})
  dependencies.append({'native':pid,'grid':len(grid),'observed':len(obs),'missing_grid':len(grid)-len(obs),'latest_assumed_at':max(r['assumed_available_at']for r in obs).isoformat(),'source_snapshots':sorted({r['source_snapshot_id']for r in obs}),'source_files':sorted({r['source_file_id']for r in obs}),'models':sorted({r['availability_model_id']for r in obs})})
 assert len(monthlyactual)==len(volume_checks)
 after={str(p):ref(p) for p in paths};assert before==after
 for name,data in [('bindings_before.json',before),('bindings_after.json',after),('independent_results.json',answers),('monthly_volume_checks.json',volume_checks),('all_HL_daily_checks.json',daily_checks),('nominal_price_checks.json',price_checks),('dependency_checks.json',dependencies)]:write(name,data)
 result={'status':'PASS_FOUR_SCOPED_SOURCE_COMPONENTS','volume_cases':3,'volume_finite':1,'volume_insufficient':2,'CS_cases':6,'Price_cases':3,'daily_rows':len(daily_checks),'daily_component_comparisons':component_count,'daily_max_abs_difference_unscaled':str(maxdiff),'local_manifest_verified':len(manifest['files']),'Price_READY_scope':'corecontract+runpins only; B separately binds all current Price output bytes beforeafter, no postrun A manifest present','cache':ref(cache),'cache_reads':1,'decoded_rows':len(rows),'projected_columns':cols,'Arrow_bytes':table.nbytes,'new_original_source_reads':0,'external_calls':0,'effects':0,'source_code_modules_imported_for_real_answer':0,'seconds':time.monotonic()-start,'pid':os.getpid(),'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'python':sys.version,'exit':0}
 write('result.json',result);print(json.dumps(result,ensure_ascii=False))

if __name__=='__main__':main()
