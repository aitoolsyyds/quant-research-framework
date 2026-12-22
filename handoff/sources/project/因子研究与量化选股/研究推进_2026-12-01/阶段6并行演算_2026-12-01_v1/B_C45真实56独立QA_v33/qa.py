from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal as D,localcontext
from collections import defaultdict,Counter
from datetime import datetime,date
import json,hashlib,sys,os,math,time,resource,traceback
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_REAL月窗与市场56共享接入_v45';ledger=[];cache={};checks=Counter();errors=[];answers=[];start=time.monotonic()
pa.set_cpu_count(2);pa.set_io_thread_count(2)
def ck(ok,k,x=None):
 checks[k]+=1
 if not ok:errors.append({'check':k,'detail':x})
def write(n,x):
 b=(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n').encode();assert sum(p.stat().st_size for p in H.rglob('*')if p.is_file())+len(b)<32*2**20;(H/n).write_bytes(b)
def read(p):
 p=Path(p);assert p.is_relative_to(C)
 if p not in cache:
  b=p.read_bytes();ledger.append({'path':str(p),'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest(),'kind':'current_C45'});cache[p]=b;assert sum(x['bytes']for x in ledger if x['kind']=='current_C45')<=32*2**20
 return cache[p]
def js(p):return json.loads(read(p))
def tm(x):return datetime.fromisoformat(x)if isinstance(x,str)else x
def month(s):y,m=map(int,str(s)[:7].split('-'));assert 1<=m<=12;return y*12+m-1
def key(m):return f'{m//12:04d}-{m%12+1:02d}'
def moncalc(spec,rets,count):
 p=spec['parameters']
 if spec['group']=='JKP31':
  if count<p['minimum_count']:return None
  if p['kind']=='RET_RI_RATIO':ls=range(p['i'],p['j'])
  else:ls=p['annual_lags'] if p['part']=='an'else p['all_lags']
  if any(rets.get(i)is None for i in ls):return None
  if p['kind']=='RET_RI_RATIO':
   v=F(1)
   for i in ls:v*=1+rets[i]
   return v-1
  use=p['annual_lags'] if p['part']=='an' else sorted(set(p['all_lags'])-set(p['annual_lags']))
  return sum((rets[i]for i in use),F())/len(use)
 vals=[rets.get(i)for i in p['lags']]
 if p['kind']=='COMPOUND':
  if any(v is None for v in vals):return None
  v=F(1)
  for a in vals:v*=1+a
  return v-1
 if p['kind']=='SINGLE':return vals[0]
 vals=[v for v in vals if v is not None];return sum(vals,F())/len(vals)if vals else None

def volcalc(a,target):
 fit=a[-60:];mean=[v for m,v in a if month(m)>=month(target)-59]
 if len(fit)<30 or len(mean)<30:return None
 xs=[F(month(m))for m,v in fit];ys=[F(v)for m,v in fit];xb=sum(xs)/len(xs);yb=sum(ys)/len(ys);den=sum((x-xb)**2 for x in xs);mean=sum(map(F,mean))/len(mean)
 return sum((x-xb)*(y-yb)for x,y in zip(xs,ys))/den/mean if den and mean else None

def cs(a):
 # Independent Decimal arithmetic/state, no A component imported. High/low repair + overnight shifts.
 with localcontext() as ctx:
  ctx.prec=60;anchor=None;last=None;out=[];two=D(2);const=D(3)-two*two.sqrt();k=(D(8)/(D(3)*D(str(math.pi)))).sqrt()
  for r in a:
   hh,ll,price,v=map(lambda z:D.from_float(float(r[z])),['high','low','close','volume'])
   h,l=hh,ll
   if v==0 or l<=0 or h<=0 or l==h:
    if anchor is None:h=l=None
    else:
     lo,hi=anchor
     if price<lo:l,h=price,hi-lo+price
     elif price>hi:l,h=lo+price-hi,price
     else:l,h=lo,hi
   elif h>l:anchor=(l,h)
   if l is not None and h/l>8:h=l=None
   ht,lt=h,l
   if last is not None and h is not None:
    pp,ph,pl=last
    if pp<l:ht,lt=h-l+pp,pp
    elif pp>h:ht,lt=pp,l+pp-h
   else:ph=pl=None
   spread=sigma=None
   if lt is not None and lt>0 and pl is not None and pl>0:
    beta=(ht/lt).ln()**2+(ph/pl).ln()**2;gamma=(max(ht,ph)/min(lt,pl)).ln()**2
    alpha=((two.sqrt()-1)*beta.sqrt())/const-(gamma/const).sqrt();z=alpha.exp();spread=max(two*(z-1)/(1+z),D(0));sigma=max(((beta/2).sqrt()-beta.sqrt())/(k*const)+(gamma/(k*k*const)).sqrt(),D(0))
   out.append({'date':str(r['session_date'])[:10],'spread':spread,'sigma':sigma});last=(price,h,l)
  return out

def public():
 spec={'group':'OSAP16','parameters':{'lags':[0,1],'kind':'COMPOUND'}};assert moncalc(spec,{0:F(1,10),1:F(1,5)},3)==F(8,25)
 assert moncalc(spec,{0:F(1,10),1:None},3)is None
 spec['parameters']['kind']='MEAN_SKIP_STRUCTURAL_MISSING';assert moncalc(spec,{0:F(1,10),1:None},3)==F(1,10)
 assert month('2020-12')-month('2019-12')==12
 assert key(month('2020-01')-1)=='2019-12'
 assert volcalc([('2020-01',0)],'2020-12')is None
 assert volcalc([(key(month('2020-12')-i),0)for i in range(60)][::-1],'2020-12')is None
 # Literal HL zero-volume/flat repair is deterministic and finite after anchor.
 a=[dict(session_date='2020-12-01',high=12.,low=10.,close=11.,volume=5.),dict(session_date='2020-12-02',high=11.,low=11.,close=11.,volume=0.)];assert cs(a)[1]['spread'] is not None
 write('public_precheck.json',{'status':'PASS_BEFORE_REAL_OPEN','assertions':8,'origin':'ARTIFICIAL_PARAMETERS_CALENDAR_DENOMINATOR_REPAIR_ONLY','PID':os.getpid()})

def main():
 public();plan=js(C/'plan.json');man=js(C/'delivery_manifest.json');ck(hashlib.sha256(cache[C/'delivery_manifest.json']).hexdigest()=='e22f691d2a67cf71052c82c88b612826e254c3808210d1b082c5a756e1b72b2b','manifest')
 stats={}
 for e in man['files']:
  p=Path(e['path']);b=read(p);ck(len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'],'C45_frozen_member',str(p));stats[p]=(p.stat().st_size,p.stat().st_mtime_ns)
 eff=js(C/'effective_outputs.json');overlay=js(C/'role_unit_overlay.json')['sources'];orig=[]
 for e in js(C/'run_real1/source_outputs_manifest.json')['files']:orig+=js(e['path'])
 def outkey(r):return r['source_id'],r['security_id'],r['period_id']
 old={outkey(r):r for r in orig};new={outkey(r):r for r in eff};expected={(sid,'SHARADAR:'+str(p),plan['period'])for sid in plan['source_ids'] for p in plan['ids']};expected|={(sid,'SHARADAR:'+str(plan['long_id']),plan['period'])for sid in plan['long11']}
 ck(len(eff)==len(new)==len(old)==179 and set(new)==expected,'179_complete_unique_keys');ck(Counter(x['status']for x in eff)=={'FINITE':76,'SOURCE_NULL':96,'HELD':7},'states')
 for k,r in new.items():
  a=old[k];same={x for x in a if x not in ['unit','project_version']};ck(all(a[f]==r[f]for f in same),'overlay_nonnumeric_preservation',k)
  ck(r['output_unit']==overlay[k[0]]['output_unit']and r['input_role_units']==overlay[k[0]]['input_role_units'],'overlay_units',k)
  if k[0]!='OSAP:2026.10:High52':ck(a['project_version']==r['project_version'],'project_preserved',k)
  else:ck(r['emission_project_version_legacy']==a['project_version']and r['project_version']==overlay[k[0]]['approved_math_project_version'],'High52_project_metadata_only',k)
 # Two approved packets; base is prior B32 exact checkpoint, avoiding a new original-source read.
 data=[]
 for i,e in enumerate(plan['packets']):
  p=N/'B_C44真实265独立续验_v32/OHLCV_grid_REAL_QA_checkpoint.parquet'if i==0 else Path(e['path']);cp=H/('base_checkpoint.parquet'if i==0 else 'long_checkpoint.parquet');assert not cp.exists(),'NO_AUTO_SOURCE_REOPEN'
  with p.open('rb')as f:b=f.read(e['bytes']+1)
  sh=hashlib.sha256(b).hexdigest();assert sh==e['sha256']and len(b)==e['bytes'];cp.write_bytes(b);ledger.append({'path':str(p),'original_authorized_path':e['path'],'bytes':len(b),'sha256':sh,'opens':1,'kind':'B32_checkpoint_reuse'if i==0 else'B33_long_original_source'})
  data.append(pq.read_table(pa.BufferReader(b),use_threads=True).to_pylist());write('checkpoint_provenance.json',{'inputs':ledger[-len(data):],'scope':'single-buffer SHA and Arrow decode; local checkpoints for recovery','B32_original_OHLCV_read':1,'B31_original_OHLCV_read':1,'C45_producer_OHLCV_and_long_each':1,'B33_original_OHLCV_read':0})
 base,long=data;ck(len(base)==17367 and len(long)==5789,'packet_shapes');rows={};by=defaultdict(list);cal=sorted({str(a['session_date'])[:10]for a in base});ends={d[:7]:d for d in cal};signal=tm(plan['signal']);target=month(plan['month'])
 for islong,arr in enumerate(data):
  for i,a0 in enumerate(arr):
   a=dict(a0)
   if islong:a.update(source_snapshot_id=a['snapshot_id'],native_key_state='EXACT_ACCEPTED_LONG_INPUT',closeadj_purpose_quality_ready=not bool(a['field_issue_mask']&800))
   sid=a['security_id'];d=str(a['session_date'])[:10];loc=('LONG'if islong else'OHLCV')+':'+sid+':'+d;ck(loc not in rows,'input_unique_locator',loc);rows[loc]=a;by[sid].append((loc,a));ck(a['published_at']is None and a['available_at']is None,'actual_clocks_NULL',loc)
 locator=js(C/'run_real1/input_locator_index.json');ck(set(locator)==set(rows),'locator_complete')
 for loc,a in rows.items():
  for f,v in locator[loc].items():ck((str(a[f])if hasattr(a.get(f),'isoformat')else a.get(f))==v,'locator_scalar',{'locator':loc,'field':f})
 def good(a,f):return a is not None and a['source_observation_present']and a.get(f+'_purpose_quality_ready')is True and type(a['field_issue_mask'])is int and not a['field_issue_mask']&plan['masks'][f]and type(a.get(f))in[int,float]and math.isfinite(a[f])and(a[f]>=0 if f=='volume'else a[f]>0)and a['assumed_available_at']is not None and tm(a['assumed_available_at'])<=signal and a['native_key_state']in['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS','EXACT_ACCEPTED_LONG_INPUT']
 monthly={};prepared=js(C/'run_real1/prepared_monthly.json');origin={}
 for sid,arr in by.items():
  arr.sort(key=lambda z:str(z[1]['session_date']));obs=[a for loc,a in arr if a['source_observation_present']];origin[sid]=month(obs[0]['session_date']);idx={str(a['session_date'])[:10]:a for loc,a in arr}
  for m in range(origin[sid],target+1):
   a=idx.get(ends.get(key(m)));b=idx.get(ends.get(key(m-1)));deps=[x for x in[b,a]if x is not None];ts=[x['assumed_available_at']or x.get('calendar_assumed_available_at')or signal for x in deps];at=max(map(tm,ts))if ts else signal;v=F(a['closeadj'])/F(b['closeadj'])-1 if m>origin[sid]and good(a,'closeadj')and good(b,'closeadj')else None
   monthly[sid,m]={'v':v,'state':'VALID'if v is not None else'HELD','at':at,'deps':deps}
  for p in prepared[sid]:
   z=monthly[sid,month(p['month'])];ck(p['state']==z['state']and tm(p['assumed_available_at'])==z['at'],'prepared_month_state_clock',(sid,p['month']));ck(p['value']is None if z['v']is None else abs(p['value']-float(z['v']))<=1e-14,'prepared_month_value',(sid,p['month']))
 def compare(r,v,note):
  got=r['raw'];want=float(v)if v is not None else None;er=abs(got-want)if got is not None and want is not None else None;ok=got is None if want is None else got is not None and er<=1e-12+1e-10*max(1,abs(want));ck(ok,'independent_numeric',outkey(r));answers.append({'key':outkey(r),'expected':want,'actual':got,'absolute_error':er,'pass':ok,'note':note});write('representative_numeric_checkpoint.json',answers)
 selected=set(plan['long11'])|{'OSAP:2026.10:Mom12m','JKP153:ret_12_1','JKP153:ret_1_0'}
 status_review=[]
 for r in eff:
  sid,p,period=outkey(r);ck(r['origin']=='REAL'and r['test_only']is False and r['native_security_id']==int(p.split(':')[1])and r['scalar_kind']=='float64'and(r['raw']is None or type(r['raw'])is float),'identity_type',outkey(r));ck(tm(r['signal_available_at'])==signal and r['actual_published_at']is None and r['actual_available_at']is None and r['score']is None,'clock_schema',outkey(r));ck(r['source_version']==plan['mapping'][sid]['source_version'],'source_version',outkey(r));ck(bool(r['reason']),'reason_present',outkey(r))
  ats=[]
  for loc,state in zip(r['dependency_locators'],r['dependency_states']):
   if loc.startswith('REAL_MONTH:'):
    m=month(loc[-7:]);z=monthly[p,m];ats.append(z['at']);ck(state==z['state'],'monthly_dependency_state',(outkey(r),loc))
   else:
    rowloc,f=loc.rsplit(':',1);a=rows[rowloc];ck(a['security_id']==p,'dependency_native',loc);ck(f in r['input_role_units'].keys() or 'stocks.'+f in r['input_role_units'],'dependency_role',{'source':sid,'field':f});ats.append(tm(a['assumed_available_at']or a.get('calendar_assumed_available_at')or signal));expectedstate='VALID'if good(a,f)else'HELD'if a['source_observation_present']else'KNOWN_ABSENT_OBSERVATION';ck(state==expectedstate,'dependency_quality',(outkey(r),loc))
  ck((tm(r['latest_input_available_at'])if r['latest_input_available_at']else None)==(max(ats)if ats else None),'maxclock',outkey(r));ck(all(t<=signal for t in ats),'no_future',outkey(r))
  if sid in plan['monthly48']and sid!='OSAP:2026.10:High52':
   spec=plan['monthly48'][sid];pars=spec['parameters'];ls=pars['lags']if spec['group']=='OSAP16'else list(range(pars['i'],pars['j']))if pars['kind']=='RET_RI_RATIO'else pars['annual_lags']if pars['part']=='an'else pars['all_lags'];count=target-origin[p]+1;used=[monthly[p,target-k]for k in ls if target-k>=origin[p]];short=spec['group']=='JKP31'and count<pars['minimum_count'];held=not short and any(z['state']=='HELD'for z in used)
   ck(r['dependency_locators']==['REAL_MONTH:'+p+':'+key(target-k)for k in ls if target-k>=origin[p]],'selected_lag_keys',outkey(r))
   if short:ck(r['status']=='SOURCE_NULL'and r['reason']=='INSUFFICIENT_MONTH_COUNT','short_history_NULL',outkey(r))
   elif held:ck(r['status']=='HELD'and r['reason']=='UNRESOLVED_REQUIRED_RETURN','unresolved_month_HELD',outkey(r))
   else:ck(r['status']in['FINITE','SOURCE_NULL'],'resolved_month_status',outkey(r))
   if sid in selected and (int(p.split(':')[1])==plan['long_id']or sid not in plan['long11']):compare(r,None if held else moncalc(spec,{k:monthly[p,target-k]['v']for k in ls if target-k>=origin[p]},count),{'independent_fraction_window':pars,'count_calendar_slots':count})
  if r['status']!='FINITE':status_review.append({'key':outkey(r),'status':r['status'],'reason':r['reason'],'dependency_states':Counter(r['dependency_states'])})
 # Independent market representatives, reuse each security stream for all related outputs.
 for p,arr in by.items():
  if int(p.split(':')[1])not in plan['ids']:continue
  idx={str(a['session_date'])[:10]:a for loc,a in arr};obs=[a for loc,a in arr if a['source_observation_present']];get=lambda s:new[s,p,plan['period']]
  a=idx[cal[-1]];q=F(a['closeunadj'])if good(a,'closeunadj')else None
  compare(get('JKP153:prc'),q,'same-day nominal abs(closeunadj)')
  with localcontext()as ctx:ctx.prec=80;v=D.from_float(float(q)).ln()if q is not None else None
  compare(get('OSAP:2026.10:Price'),v,'Decimal80 ln same-day nominal closeunadj')
  rr=[];bad=False
  for d in cal:
   if d[:7]!=plan['month']:continue
   i=cal.index(d);a=idx[d];b=idx.get(cal[i-1]);bad|=any(x and x['source_observation_present']and not good(x,'closeadj')for x in[a,b]);rr.append(F(a['closeadj'])/F(b['closeadj'])-1 if good(a,'closeadj')and good(b,'closeadj')else None)
  vals=[v for v in rr if v is not None];mx=max(vals)if vals and not bad else None;compare(get('OSAP:2026.10:MaxRet'),mx,'exact consecutive calendar-session closeadj ratio max')
  skew=None
  if not bad and sum(str(a['session_date'])[:7]==plan['month']for a in obs)>=15 and vals:
   mean=sum(vals,F())/len(vals);m2=sum((v-mean)**2 for v in vals)/len(vals);m3=sum((v-mean)**3 for v in vals)/len(vals)
   if m2:
    with localcontext()as ctx:ctx.prec=80;dd=lambda v:D(v.numerator)/D(v.denominator);skew=dd(m3)/dd(m2)**D('1.5')
  compare(get('OSAP:2026.10:ReturnSkew'),skew,'15 source-observation gate, population m3/m2^1.5 over finite valid returns; no 15-valid-return threshold')
  cur=[a for a in obs if month(a['session_date'])>=target-11];bad=any(not good(a,'close')and not(a['close']is None and type(a['field_issue_mask'])is int and a['field_issue_mask']&8 and not a['field_issue_mask']&(776^8))for a in cur);prices=[a['close']for a in cur if good(a,'close')];last=[a['close']for a in cur if str(a['session_date'])[:7]==plan['month']and good(a,'close')];v=F(last[-1])/F(max(prices))if not bad and last and prices else None;compare(get('OSAP:2026.10:High52'),v,'current last valid split-P / max daily split-P in12calendar months; no second adjustment')
  vols=defaultdict(list)
  for a in obs:vols[str(a['session_date'])[:7]].append(a)
  vv=[(m,sum((F(a['volume'])for a in x),F())if all(good(a,'volume')for a in x)else None)for m,x in sorted(vols.items())];v=volcalc(vv,plan['month'])if all(v is not None for m,v in vv[-60:])else None;compare(get('OSAP:2026.10:VolumeTrend'),v,'exact observed60 OLS/monthmean60calendar, no clipping')
  bad=any(not good(a,f)for a in obs for f in ['high','low','close','volume']);out=cs(obs)if not bad else[];vs=[x for x in out if x['date'][:7]==plan['month']];sp=[x['spread']for x in vs if x['spread']is not None];sg=[x['sigma']for x in vs if x['sigma']is not None]
  compare(get('JKP153:bidaskhl_21d'),sum(sp)/len(sp)if len(sp)>10 else None,'Decimal60 independent HL repair/overnight/beta/gamma/spread, >10monthly')
  compare(get('JKP-EXT251:rvolhl_21d'),sum(sg)/len(sg)if len(sp)>10 and sg else None,'Decimal60 sigma matched observed-day count')
  compare(get('OSAP:2026.10:BidAskSpread'),sum(sp)/len(sp)if len(sp)>=12 else None,'same CS native project; OSAP count>=12 alias')
 write('NULL_HELD_review.json',status_review)
 for p,s in stats.items():ck((p.stat().st_size,p.stat().st_mtime_ns)==s,'final_stat_binding',str(p))
 return {'source_count':56,'keys':179,'states':Counter(r['status']for r in eff),'representative_comparisons':len(answers),'input_counts':[len(x)for x in data],'C45_members_SHA_verified':len(man['files']),'no_producer_math_import':True,'math_count_added':0,'original_source_OHLCV_opens_B33':0,'B32_checkpoint_opens_B33':1,'long_original_opens_B33':1,'scope':'all179 structural/time/unit/dependency; selected independent numeric answers only; named snapshot projects not author dataset/PIT equivalence'}
if __name__=='__main__':
 detail={}
 try:detail=main()
 except Exception as e:errors.append({'exception':str(e),'traceback':traceback.format_exc()})
 out={'status':'PASS_SCOPED_WAIT_CONTROLLER'if not errors else'ISSUES_NO_AUTO_REREAD','PID':os.getpid(),'actual_exit':0 if not errors else 1,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'checks':checks,'findings':errors,'detail':detail,'read_ledger':ledger,'threads2':True,'python':sys.version,'Arrow':pa.__version__};write('result.json',out);print(json.dumps({k:out[k]for k in ['status','PID','actual_exit','seconds','peak_RSS_bytes','detail']},ensure_ascii=False,default=str));print('findings',len(errors));sys.exit(out['actual_exit'])
