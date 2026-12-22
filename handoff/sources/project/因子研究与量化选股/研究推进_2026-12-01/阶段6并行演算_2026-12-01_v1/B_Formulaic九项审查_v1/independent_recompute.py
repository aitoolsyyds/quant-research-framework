"""B independent manual-formula evaluator; no C production/oracle imports."""
import sys,json,math,csv,hashlib,time,resource,os
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from collections import Counter
from datetime import date,datetime
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic九项横截面组合_v4'
IDS=('002','004','015','016','022','030','045','055','060')
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  while b:=f.read(1048576):h.update(b)
 return h.hexdigest()
def stats(x,y):
 if any(v is None for v in x+y):return None
 n=len(x);sx=sum(x);sy=sum(y)
 return n*sum(a*b for a,b in zip(x,y))-sx*sy,n*sum(a*a for a in x)-sx*sx,n*sum(a*a for a in y)-sy*sy
def pearson(x,y):
 s=stats(x,y)
 if s is None or s[1]==0 or s[2]==0:return None
 a,b,c=s
 with localcontext()as ctx:
  ctx.prec=80
  dec=lambda q:Decimal(q.numerator)/Decimal(q.denominator)
  return float(dec(a)/(dec(b)*dec(c)).sqrt())
def corrkey(x,y):
 s=stats(x,y)
 if s is None or s[1]==0 or s[2]==0:return None
 a,b,c=s;return F((a>0)-(a<0))*a*a/(b*c)
def mean(xs):return None if any(x is None for x in xs)else sum(xs)/len(xs)
def variance(xs):
 if any(x is None for x in xs):return None
 n=len(xs);return (n*sum(x*x for x in xs)-sum(xs)**2)/(n*(n-1))
def avg_rank(values):
 valid=sorted((v,p)for p,v in values.items()if v is not None);out={p:None for p in values};i=0
 while i<len(valid):
  j=i+1
  while j<len(valid)and valid[j][0]==valid[i][0]:j+=1
  r=F(i+j+1,2*len(valid))
  for _,p in valid[i:j]:out[p]=r
  i=j
 return out
class Manual:
 def __init__(self,data,pools,units):
  self.data=data;self.pools=pools;self.units=units;self.nodes={};self.node_stats=[]
 def x(self,p,t,f):
  if t<0 or not self.units.get((p,t),False):return None
  row=self.data.get((p,t));return None if row is None else row[f]
 def w(self,p,t,n,f):return [self.x(p,k,f)for k in range(t-n+1,t+1)]
 def rank(self,label,t,fn):
  key=label,t
  if key not in self.nodes:
   values={p:fn(p)for p in self.pools[t]};self.nodes[key]=avg_rank(values)
   self.node_stats.append(dict(node=label,t=t,full=len(values),valid=sum(v is not None for v in values.values())))
  return self.nodes[key]
 def rfield(self,f,t):return self.rank('field:'+f,t,lambda p:self.x(p,t,f))
 def sum(self,p,t,n,f,lag=0):
  xs=self.w(p,t-lag,n,f);return None if any(x is None for x in xs)else sum(xs)
 def c015(self,p,t):return corrkey([self.rfield('high',k).get(p)for k in range(t-2,t+1)],[self.rfield('volume',k).get(p)for k in range(t-2,t+1)])
 def c016(self,p,t):
  a=[self.rfield('high',k).get(p)for k in range(t-4,t+1)];b=[self.rfield('volume',k).get(p)for k in range(t-4,t+1)];s=stats(a,b)
  return None if s is None else s[0]/20 # n(n-1), samplecov n5
 def ratio002(self,p,t):
  a=self.x(p,t,'volume');b=self.x(p,t-2,'volume')
  return None if a is None or b is None or a<=0 or b<=0 else a/b
 def intraday(self,p,t):
  c=self.x(p,t,'close');o=self.x(p,t,'open');return None if c is None or o is None or o==0 else(c-o)/o
 def c045(self,p,t):return corrkey([self.sum(p,k,5,'close')for k in [t-1,t]],[self.sum(p,k,20,'close')for k in [t-1,t]])
 def ratio055(self,p,t):
  ls=self.w(p,t,12,'low');hs=self.w(p,t,12,'high');c=self.x(p,t,'close')
  if c is None or any(x is None for x in ls+hs):return None
  d=max(hs)-min(ls);return None if d==0 else(c-min(ls))/d
 def sign3(self,p,t):
  xs=self.w(p,t,4,'close');return None if any(x is None for x in xs)else F(sum((b>a)-(b<a)for a,b in zip(xs,xs[1:])))
 def balance(self,p,t):
  c,h,l,v=[self.x(p,t,f)for f in ['close','high','low','volume']]
  return None if any(x is None for x in [c,h,l,v])or h==l else(2*c-l-h)/(h-l)*v
 def arg(self,p,t):
  xs=self.w(p,t,10,'close');return None if any(x is None for x in xs)else F(next(i+1 for i,x in enumerate(xs)if x==max(xs)))
 def value(self,s,p,t):
  if s=='002':
   a=[self.rank('logratio002',k,lambda p:self.ratio002(p,k)).get(p)for k in range(t-5,t+1)]
   b=[self.rank('intraday002',k,lambda p:self.intraday(p,k)).get(p)for k in range(t-5,t+1)];v=pearson(a,b);return None if v is None else-v
  if s=='004':
   xs=[self.rfield('low',k).get(p)for k in range(t-8,t+1)]
   if any(x is None for x in xs):return None
   q=xs[-1];return-F(2*sum(x<q for x in xs)+sum(x==q for x in xs)+1,18)
  if s=='015':
   xs=[self.rank('corr015',k,lambda p:self.c015(p,k)).get(p)for k in range(t-2,t+1)];return None if any(v is None for v in xs)else-sum(xs)
  if s=='016':
   v=self.rank('cov016',t,lambda p:self.c016(p,t)).get(p);return None if v is None else-v
  if s=='022':
   a=pearson(self.w(p,t,5,'high'),self.w(p,t,5,'volume'));b=pearson(self.w(p,t-5,5,'high'),self.w(p,t-5,5,'volume'));r=self.rank('var022',t,lambda p:variance(self.w(p,t,20,'close'))).get(p)
   return None if any(v is None for v in [a,b,r])else-(a-b)*float(r)
  if s=='030':
   r=self.rank('sign030',t,lambda p:self.sign3(p,t)).get(p);a=self.sum(p,t,5,'volume');b=self.sum(p,t,20,'volume')
   return None if any(v is None for v in [r,a,b])or b==0 else(1-r)*a/b
  if s=='045':
   r=self.rank('delmean045',t,lambda p:mean(self.w(p,t-5,20,'close'))).get(p);v=pearson(self.w(p,t,2,'close'),self.w(p,t,2,'volume'));z=self.rank('correlations045',t,lambda p:self.c045(p,t)).get(p)
   return None if any(x is None for x in [r,v,z])else-float(r)*v*float(z)
  if s=='055':
   a=[self.rank('range055',k,lambda p:self.ratio055(p,k)).get(p)for k in range(t-5,t+1)];b=[self.rfield('volume',k).get(p)for k in range(t-5,t+1)];v=pearson(a,b);return None if v is None else-v
  if s=='060':
   a=self.rank('balance060',t,lambda p:self.balance(p,t));b=self.rank('arg060',t,lambda p:self.arg(p,t))
   da=sum(abs(v)for v in a.values()if v is not None);db=sum(abs(v)for v in b.values()if v is not None)
   if a[p]is None or b[p]is None or da==0 or db==0:return None
   return -2*a[p]/da+b[p]/db
  raise KeyError(s)
def main():
 start=time.monotonic();cfg=json.loads((C/'contract.json').read_text());manifest=json.loads(Path(cfg['cache_input_manifest']['path']).read_text());sc=json.loads((C/'pool_schedule.json').read_text());dates=sc['date_order'];pools=[sc['pools'][d]['eligible_native_ids']for d in dates];union={p for row in pools for p in row};assert len(union)==2603 and len(pools[-1])==2590 and len(dates)==25
 dateidx={date.fromisoformat(d):i for i,d in enumerate(dates)};ut=pq.read_table(C/'input_unit_scaffold.parquet');units={};invalid_unit=0
 for batch in ut.to_batches(max_chunksize=8192):
  for r in batch.to_pylist():
   if r['native_security_id']in union:
    key=r['native_security_id'],dates.index(r['date']);assert key not in units;units[key]=r['common_input_unit_ready'];invalid_unit+=not r['common_input_unit_ready']
 assert len(units)==2603*25
 del ut
 cal={r['session_date']:r for r in csv.DictReader((C/'calendar25.csv').open())}
 cols=['date','native_security_id','open','high','low','close','volume','field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','parquet_physical_ordinal','unit_version','source_snapshot_id','source_file_id']
 data={};decoded=0;readlog=[];clockchecks=0;fieldcounts=Counter();pa.set_cpu_count(2);pa.set_io_thread_count(2)
 for part in manifest['parts']:
  f=Path(part['path']);st=f.stat();assert st.st_size==part['bytes'] and sha(f)==part['sha256'];pf=pq.ParquetFile(f);rgs=[];names=pf.schema_arrow.names
  for i in range(pf.num_row_groups):
   statsdate=pf.metadata.row_group(i).column(names.index('date')).statistics
   if statsdate and statsdate.has_min_max and(statsdate.max<min(dateidx)or statsdate.min>max(dateidx)):continue
   rgs.append(i)
  projected_bytes=sum(pf.metadata.row_group(i).column(names.index(k)).total_compressed_size for i in rgs for k in cols)
  for batch in pf.iter_batches(columns=cols,row_groups=rgs,batch_size=4096,use_threads=False):
   decoded+=len(batch);assert decoded<=1478286
   tab=pa.Table.from_batches([batch]);tab=tab.filter(pc.and_(pc.is_in(tab['date'],value_set=pa.array(list(dateidx))),pc.is_in(tab['native_security_id'],value_set=pa.array(sorted(union),type=pa.int64()))))
   for r in tab.to_pylist():
    t=dateidx[r['date']];pid=r['native_security_id'];key=pid,t;assert key not in data
    assert r['published_at'] is None and r['available_at']is None
    assert r['bar_close_at']==datetime.fromisoformat(cal[dates[t]]['close']) and r['assumed_available_at']==datetime.fromisoformat(cal[dates[t]]['assumed_available_at'])<=datetime.fromisoformat(cfg['time_policy']['signal'])
    assert r['source_snapshot_id']==manifest['source_snapshot_id']and r['source_file_id']==manifest['source_file_id']
    assert r['unit_version']==manifest['field_units_clock']['unit_version'] if 'unit_version'in manifest['field_units_clock'] else True
    clockchecks+=1;values={}
    for i,field in enumerate(['open','high','low','close','volume']):
     value=r[field];mask=256|512|(1<<i)|(128 if field in ['open','high','low']else 0);ok=not(r['field_issue_mask']&mask)and value is not None and math.isfinite(value)and(value>=0 if field=='volume'else value>0)
     values[field]=F.from_float(float(value))if ok else None;fieldcounts[field+':valid'if ok else field+':invalid']+=1
    data[key]=values
  assert(f.stat().st_size,f.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
  readlog.append(dict(path=str(f),sha256=part['sha256'],file_bytes=st.st_size,hash_read_bytes=st.st_size,columns=cols,row_groups=rgs,projected_compressed_bytes=projected_bytes))
 print(json.dumps(dict(stage='CACHE_SELECTED',decoded=decoded,selected=len(data))),flush=True)
 manual=Manual(data,pools,units);outputs=pq.read_table(C/'runs/nine_cs_fullpool_20201231_v4/raw_outputs.parquet').to_pylist();assert len(outputs)==23310
 issues=[];counts={};maxdiff=0;exact_count=0;keyset=set()
 for row in outputs:
  sid=row['source_id'].split(':')[-1];p=row['native_security_id'];key=sid,p;assert key not in keyset;keyset.add(key)
  expected=manual.value(sid,p,24);actual=row['raw'];valid=expected is not None
  counts.setdefault(sid,Counter());counts[sid]['valid'if valid else'invalid']+=1
  ok=(actual is None)==(expected is None);diff=None
  if valid and actual is not None:
   ef=float(expected);diff=abs(actual-ef);maxdiff=max(maxdiff,diff);ok=ok and diff<=1e-12+1e-10*abs(ef)
   if isinstance(expected,F):
    exact_count+=1;ok=ok and row['raw_exact_fraction']==str(expected)
  if row['value_status']!=('VALID'if valid else'INVALID'):ok=False
  assert row['signal_available_at']==cfg['time_policy']['signal']and row['strict_known_at_proven']is False and row['period_id']=='2020-12-31'and row['security_id']=='SHARADAR:'+str(p)
  if not ok:issues.append(dict(source_id=sid,native=p,expected=str(expected),actual=actual,diff=diff))
 assert all({p for sid,p in keyset if sid==s}==set(pools[-1])for s in IDS)
 result=dict(status='PASS_INDEPENDENT_23310_ENDPOINTS'if not issues else'ISSUES',issues=issues,comparisons=len(outputs),expected_valid_counts={s:dict(c)for s,c in counts.items()},max_abs_diff=maxdiff,exact_fraction_cells=exact_count,decoded_cache_rows=decoded,selected_quote_rows=len(data),unit_cells=len(units),unit_invalid=invalid_unit,clock_rows_verified=clockchecks,cache_file_bytes=sum(r['file_bytes']for r in readlog),hash_read_bytes=sum(r['hash_read_bytes']for r in readlog),projected_compressed_bytes=sum(r['projected_compressed_bytes']for r in readlog),readlog=readlog,native_rank_nodes=manual.node_stats,source_raw_reads=0,production_or_oracle_imports=0,elapsed_seconds=time.monotonic()-start,maxRSS_Darwin_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,python=sys.version)
 (H/'independent_numeric_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 print(json.dumps({k:v for k,v in result.items()if k not in ['issues','readlog','native_rank_nodes']},ensure_ascii=False),flush=True)
 if issues:sys.exit(2)
if __name__=='__main__':main()

