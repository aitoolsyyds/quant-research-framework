"""One-buffer readers for exact accepted cached facts/qualification, no original provider reads."""
from pathlib import Path
from datetime import date,datetime,timedelta,timezone
import io,json,csv,gzip,hashlib,math,collections,gc
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
from runtime import PLAN,RealContext
FIELDS=['open','high','low','close','volume'];MASKS=dict(open=897,high=898,low=900,close=776,volume=784)
def iso(x):return datetime.fromisoformat(x).isoformat(timespec='seconds') if isinstance(x,str) else x.isoformat(timespec='seconds')
class Meter:
 def __init__(self,phase,out):
  self.phase=phase;self.out=Path(out);self.refs=PLAN[phase+'_readset'];self.allowed={r['path']:r for r in self.refs};self.seen=set();self.reads=[];self.bytes=0;self.decoded_rows=0
 def read(self,path):
  path=str(path);r=self.allowed[path]
  if path in self.seen:raise RuntimeError('NO_INPUT_REOPEN:'+path)
  if self.bytes+r['bytes']>PLAN['caps'][self.phase]:raise RuntimeError('INPUT_PHASE_BYTE_CAP')
  self.seen.add(path)
  with Path(path).open('rb') as f:b=f.read(r['bytes']+1)
  self.bytes+=len(b);actual=hashlib.sha256(b).hexdigest();self.reads.append(dict(path=path,bytes=len(b),sha256=actual,opens=1));self.flush()
  if len(b)!=r['bytes'] or actual!=r['sha256']:raise RuntimeError('INPUT_PIN_DRIFT:'+path)
  return b
 def flush(self):
  (self.out/'input_IO.json').write_text(json.dumps(dict(phase=self.phase,bytes=self.bytes,cap=PLAN['caps'][self.phase],reads=self.reads,source_original_reads=0),ensure_ascii=False,indent=2)+'\n')
 def table(self,path,columns=None):
  raw=self.read(path);pf=pq.ParquetFile(pa.BufferReader(raw));nrg=pf.num_row_groups;t=pf.read(columns=columns,use_threads=True);self.decoded_rows+=t.num_rows;self.reads[-1].update(decoded_rows=t.num_rows,row_groups=nrg,columns=t.column_names);self.flush();return t
 def obj(self,path):return json.loads(self.read(path))

def daily(meter):
 refs=meter.refs;csvrefs=[r for r in refs if Path(r['path']).suffix=='.csv'];namespace=list(csv.DictReader(io.StringIO(meter.read(csvrefs[0]['path']).decode())));calrows=list(csv.DictReader(io.StringIO(meter.read(csvrefs[1]['path']).decode())));namespace_ids={int(r['native_security_id']) for r in namespace};assert len(namespace_ids)==21052 and len(calrows)==253
 cal=[dict(period_id=r['session_date'],close_at=iso(r['close']),input_ready_at=iso(r['assumed_available_at'])) for r in calrows];dates=[r['period_id'] for r in cal];di={d:i for i,d in enumerate(dates)};poolmap={};poolproof=[]
 schedules=[r for r in refs if Path(r['path']).name=='pool_schedule.json']
 for pin in schedules:
  s=meter.obj(pin['path']);pools={d:r['eligible_native_ids'] for d,r in s['pools'].items()} if 'pools' in s else s['historical_pools']
  known={d:s['pools'][d].get('qualification_asof',cal[di[d]]['close_at']) for d in pools} if 'pools' in s else {d:cal[di[d]]['close_at'] for d in pools}
  for d,vals in pools.items():
   if d in poolmap and set(poolmap[d]['members'])!={'SHARADAR:'+str(p) for p in vals}:raise ValueError('REFERENCE_ROSTER_CONFLICT')
   members=['SHARADAR:'+str(p) for p in vals];poolmap[d]=dict(members=members,expected_members=members[:],unknown_candidates=[],known_at=iso(known[d]),bound=True,source_binding=pin)
  poolproof.append(dict(source=pin,rule=s.get('rule'),conditional_counts=s.get('counts'),dates=list(pools),limit='Declared accepted conditional history roster, not proof of perfect actual-known-at identity; aggregate unknown/transition assumptions retained. Unknown_candidates here means unresolved required roster inputs, distinct from original conditional-history exclusions.'))
 endpoint=poolmap['2020-12-31']['members'];assert len(endpoint)==2590
 ids=sorted({p for z in poolmap.values() for p in z['members']});assert all(int(p.split(':')[1]) in namespace_ids for p in ids);index={int(p.split(':')[1]):i for i,p in enumerate(ids)};shape=len(ids),253
 pools=[poolmap.get(d,dict(members=[],expected_members=[],unknown_candidates=[],known_at=cal[t]['close_at'],bound=False,source_binding='NO_REGISTERED_POOL_FOR_UNUSED_DATE')) for t,d in enumerate(dates)]
 unit_meta=meter.obj(next(r['path'] for r in refs if Path(r['path']).name=='unit_metadata.json'));unitbase={r['native_security_id']:r for r in unit_meta}
 ut=meter.table(next(r['path'] for r in refs if Path(r['path']).name=='input_unit_scaffold.parquet'));unitday={(r['native_security_id'],r['date']):r['common_input_unit_ready'] for r in ut.to_pylist()};del ut
 unit=np.full(shape,-1,dtype=np.int8)
 for pid,i in index.items():
  r=unitbase.get(pid)
  for j,d in enumerate(dates):
   if r:unit[i,j]=int(not r['explicit_unit_class'] and (r['common_unit_start'] is None or d>=r['common_unit_start']))
   elif (pid,d) in unitday:unit[i,j]=int(unitday[pid,d])
 values={f:np.full(shape,np.nan) for f in FIELDS};ordinals=np.full(shape,-1,dtype=np.int64);masks=np.zeros(shape,dtype=np.int32);badclock=np.zeros(shape,dtype=bool);snapshots=set();selected=0;seen=set();all_decoded=0
 for pin in refs[:64]:
  t=meter.table(pin['path'],PLAN['daily_columns']);all_decoded+=len(t);wanted=pc.is_in(t['native_security_id'],value_set=pa.array(list(index),pa.int64()));sub=t.filter(wanted)
  for r in sub.to_pylist():
   pid=r['native_security_id'];d=str(r['date']);i,j=index[pid],di[d];key=i,j
   if key in seen or r['origin']!='REAL' or r['security_id']!='SHARADAR:'+str(pid) or r['published_at'] is not None or r['available_at'] is not None:raise ValueError('REAL_CLASS_DATE_OR_ACTUAL_TIME')
   if r['source_snapshot_id']!=PLAN['source_snapshot_id'] or r['source_file_id']!=PLAN['source_file_id'] or r['unit_version']!=PLAN['unit_version']:raise ValueError('SNAPSHOT_FILE_OR_UNIT_VERSION')
   seen.add(key);snapshots.add(r['source_snapshot_id']);ordinals[i,j]=r['parquet_physical_ordinal'];masks[i,j]=r['field_issue_mask'];badclock[i,j]=r['assumed_available_at'] is None or iso(r['assumed_available_at'])!=cal[j]['input_ready_at']
   for f in FIELDS:
    ready=(int(r['field_issue_mask'])&MASKS[f])==0
    if ready!=r[f+'_purpose_quality_ready']:raise ValueError('MASK_PURPOSE_FLAG_CONFLICT')
    v=r[f];values[f][i,j]=np.nan if v is None else float(v)
   selected+=1
  del t,sub;gc.collect()
 assert all_decoded==1478286
 schedule=dict(period_id='2020-12-31',asof_index=252,signal_available_at=PLAN['signal'],output_ids=endpoint[:],eligibility_known_at=cal[-1]['close_at']);ctx=RealContext(ids,cal,pools,schedule,'daily',snapshots=sorted(snapshots),input_refs=[dict(path=r['path'],sha256=r['sha256']) for r in refs])
 def leaf(p,t,f):
  pid=int(p.split(':')[1]);i=index[pid];ordinal=int(ordinals[i,t]);loc=(ordinal,f)
  if ordinal<0:return None,'KNOWN_DOMAIN_INVALID',cal[t]['input_ready_at'],('KNOWN_ABSENT_CACHE_OBSERVATION',pid,t,f)
  if badclock[i,t]:return None,'UNKNOWN_CLOCK',None,loc
  if unit[i,t]<0:return None,'UNKNOWN_UNIT',cal[t]['input_ready_at'],loc
  if unit[i,t]==0:return None,'KNOWN_DOMAIN_INVALID',cal[t]['input_ready_at'],loc
  v=float(values[f][i,t]);valid=math.isfinite(v) and (v>=0 if f=='volume' else v>0) and not int(masks[i,t])&MASKS[f]
  return v if valid else None,'VALID' if valid else 'KNOWN_DOMAIN_INVALID',cal[t]['input_ready_at'],loc
 ctx.leaf_provider=leaf
 return ctx,dict(namespace=21052,required_dynamic_union=len(ids),bound_rank_dates=len(poolmap),output=2590,decoded=all_decoded,selected=selected,unit_unknown_points=int((unit<0).sum()),pool_evidence=poolproof),dict(**values,ordinals=ordinals,field_issue_mask=masks,bad_clock=badclock,common_unit_ready=unit,native_ids=np.array(sorted(index,key=index.get),dtype=np.int64))

def monthly(meter):
 refs=meter.refs;targetpin=next(r for r in refs if Path(r['path']).name=='decision_202012_20210104_eligible.parquet');target=meter.table(targetpin['path'],['permaticker']);native=[int(p) for p in target['permaticker'].to_pylist()];assert len(native)==len(set(native))==2590;ids=['SHARADAR:'+str(p) for p in native];index={p:i for i,p in enumerate(native)}
 calpin=next(r for r in refs if r['path'].endswith('.gz'));cal=list(csv.DictReader(io.StringIO(gzip.decompress(meter.read(calpin['path'])).decode())));sessions=[(r['session_date'],iso(r['close'])) for r in cal];ends={d[:7]:(d,at) for d,at in sessions};months=[];first=2017*12+10
 for t in range(38):
  n=first+t;y,m=divmod(n,12);mo=f'{y:04d}-{m+1:02d}';end,close=ends[mo];ready=next(at for d,at in sessions if d>end);months.append(dict(period_id=mo.replace('-',''),close_at=close,input_ready_at=ready))
 mi={r['period_id'][:4]+'-'+r['period_id'][4:]:t for t,r in enumerate(months)};shape=2590,38;values=np.full(shape,np.nan);ordinal=np.full(shape,-1,dtype=np.int64);clock_bad=np.zeros(shape,dtype=bool);countlower=np.zeros(2590,dtype=np.int64);countloc=[None]*2590;countat=[PLAN['signal']]*2590
 for pin in refs[:64]:
  t=meter.table(pin['path'],PLAN['monthly_columns']);t=t.filter(pc.is_in(t['permaticker'],value_set=pa.array(native,pa.int64())))
  for r in t.to_pylist():
   pid=r['permaticker'];i=index[pid];mo=r['month'];at=r['assumed_available_at'];n=r['vendor_observed_month_count']
   if mo>'2020-12':raise ValueError('FUTURE_MONTH_INPUT')
   if n>countlower[i]:countlower[i]=n;countloc[i]=(r['endpoint_source_row_id'],'NATIVE_OBSERVED_MONTH_COUNT_LOWER_BOUND');countat[i]=iso(at) if at is not None else None
   if mo in mi:
    j=mi[mo];ordinal[i,j]=r['endpoint_source_row_id'];v=r['last_observed_closeadj'];good=r['last_price_is_calendar_final_session'] and not r['endpoint_field_issue_mask']&800 and v is not None and math.isfinite(v) and v>0
    if good:values[i,j]=float(v);clock_bad[i,j]=at is None or iso(at)!=months[j]['input_ready_at']
  del t;gc.collect()
 volpin=next(r for r in refs if Path(r['path']).name=='monthly_volume_inputs_REAL.parquet');vol=meter.table(volpin['path'],['native_security_id','month','volume','status','max_dependency_assumed_available']);volume=np.full(shape,np.nan);volstate={};volloc={};volclock={}
 for r in vol.to_pylist():
  if r['native_security_id'] not in index or r['month'] not in mi:raise ValueError('MONTH_VOLUME_SCOPE')
  i,j=index[r['native_security_id']],mi[r['month']];status=r['status'];known=status in ['VALID_STRICT_MONTH','PROJECT_INCOMPLETE_OR_INVALID_MONTH','NO_SOURCE_OBSERVATIONS'];volstate[i,j]=known;volloc[i,j]=(r['month'],status);volclock[i,j]=iso(r['max_dependency_assumed_available']) if r['max_dependency_assumed_available'] is not None else None
  if status=='VALID_STRICT_MONTH':volume[i,j]=r['volume']
 del vol
 idxpin=next(r for r in refs if Path(r['path']).name=='security_index.csv');sourceidx={int(r['permaticker']):r['source_min_date'] for r in csv.DictReader(io.StringIO(meter.read(idxpin['path']).decode()))};upper=np.full(2590,-1,dtype=np.int64)
 for pid,i in index.items():
  d=sourceidx.get(pid)
  if d:y,m=map(int,d[:7].split('-'));upper[i]=max(0,(2020-y)*12+12-m+1)
 pool=dict(members=ids[:],expected_members=ids[:],unknown_candidates=[],known_at=PLAN['signal'],bound=True,source_binding=targetpin);pools=[dict(members=[],expected_members=[],unknown_candidates=[],known_at=r['close_at'],bound=False,source_binding='UNUSED_HISTORICAL_MONTH_REFERENCE') for r in months];pools[-1]=pool
 schedule=dict(period_id='202012',asof_index=37,signal_available_at=PLAN['signal'],output_ids=ids[:],eligibility_known_at=PLAN['signal']);ctx=RealContext(ids,months,pools,schedule,'monthly',snapshots=[PLAN['source_snapshot_id']],input_refs=[dict(path=r['path'],sha256=r['sha256']) for r in refs])
 def leaf(p,t,f):
  i=index[int(p.split(':')[1])];at=months[t]['input_ready_at']
  if f=='price_index':v=float(values[i,t]);state='UNKNOWN_CLOCK' if clock_bad[i,t] else 'VALID' if math.isfinite(v) else 'KNOWN_DOMAIN_INVALID';return v if state=='VALID' else None,state,at,(int(ordinal[i,t]),'closeadj_calendar_endpoint')
  if f=='monthly_volume':v=float(volume[i,t]);state='UNKNOWN_QUALITY' if (i,t) in volstate and not volstate[i,t] else 'VALID' if math.isfinite(v) else 'KNOWN_DOMAIN_INVALID';at=volclock.get((i,t)) if state=='VALID' else at;return v if state=='VALID' else None,state,at,volloc.get((i,t),('NO_PREPARED_VOLUME_MONTH',t))
  return None,'UNKNOWN_UNIT',at,('UNBOUND_MONTH_ROLE',f)
 ctx.leaf_provider=leaf;ctx.count_provider=lambda p,t:(int(countlower[index[int(p.split(':')[1])]]),None if upper[index[int(p.split(':')[1])]]<0 else int(upper[index[int(p.split(':')[1])]]),countat[index[int(p.split(':')[1])]],dict(lower_locator=countloc[index[int(p.split(':')[1])]],upper_source_date=sourceidx.get(int(p.split(':')[1])),upper_source_pin=idxpin))
 return ctx,dict(output_pool=2590,logical_months=38,price_endpoint_points=int(np.isfinite(values).sum()),prepared_volume_points=int(np.isfinite(volume).sum()),count_lower_ge24=int((countlower>=24).sum()),count_upper_lt24=int(((upper>=0)&(upper<24)).sum()),count_rule='Full accepted A16 observed-month-count supplies lower bound; sourceindex earliest observation supplies upper calendar bound, never IPO. No old factor vectors used.'),dict(price_index=values,monthly_volume=volume,ordinals=ordinal,bad_clock=clock_bad,observed_count_lower=countlower,observed_count_upper=upper,native_ids=np.array(native,dtype=np.int64))
