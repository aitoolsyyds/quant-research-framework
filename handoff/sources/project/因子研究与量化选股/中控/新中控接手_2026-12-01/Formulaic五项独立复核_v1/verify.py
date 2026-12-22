"""Controller QA only: independent five explicit formulae, accepted cache, no C math imports."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import date,datetime,timezone
import json,csv,hashlib,time,resource,collections,importlib.util,sys
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent
ROOT=H.parents[2]
C=ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_Formulaic五项时序计算_v3'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def check(r):
 p=Path(r['path']);assert p.stat().st_size==r['bytes']and sha(p)==r['sha256'],str(p);return p
def corr(a,b):
 if any(x is None for x in a+b):return None
 n=len(a);xy=n*sum(x*y for x,y in zip(a,b))-sum(a)*sum(b);xx=n*sum(x*x for x in a)-sum(a)**2;yy=n*sum(x*x for x in b)-sum(b)**2
 if not xx or not yy:return None
 with localcontext()as q:
  q.prec=90;D=lambda z:Decimal(z.numerator)/Decimal(z.denominator)
  return D(xy)/(D(xx)*D(yy)).sqrt()
def main():
 t0=time.monotonic();manifest=json.loads((C/'delivery_manifest.json').read_text());rs=manifest['files'].values()if isinstance(manifest['files'],dict)else manifest['files']
 for r in rs:check(r)
 cfg=json.loads((C/'contract.json').read_text());specs=cfg['specs'];sp=importlib.util.spec_from_file_location('root5spec',check(cfg['source_specs_reader']));mod=importlib.util.module_from_spec(sp);sys.modules[sp.name]=mod;sp.loader.exec_module(mod);current={s['source_id']:s for s in mod.effective_specs()}
 for s in specs:
  for k in ['exact_formula','source_version','required_fields']:assert s[k]==current[s['source_id']][k]
 schedule=json.loads(check(cfg['pool_schedule']).read_text());dates=schedule['date_order'];idx={date.fromisoformat(d):i for i,d in enumerate(dates)};pids=schedule['pools'][dates[-1]]['eligible_native_ids'];assert len(dates)==20 and len(pids)==2590
 units={(r['native_security_id'],idx[date.fromisoformat(r['date'])]):r['common_input_unit_ready']for r in pq.read_table(check(cfg['input_unit_scaffold'])).to_pylist()}
 cache=json.loads(check(cfg['cache_input_manifest']).read_text());uc=json.loads(check(cfg['cache_unit_contract']).read_text());calendar={r['session_date']:r for r in csv.DictReader(check(cfg['calendar']).open())};fields=['open','high','low','close','volume'];data={};ordinals={};decoded=0;readbytes=0;clockrows=0
 cols=['date','native_security_id','security_id','origin',*fields,'field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','parquet_physical_ordinal']
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 for part in cache['parts']:
  p=check(part);readbytes+=part['bytes'];pf=pq.ParquetFile(p);groups=[];di=pf.schema_arrow.names.index('date')
  for rg in range(pf.num_row_groups):
   s=pf.metadata.row_group(rg).column(di).statistics
   if s and s.has_min_max and(s.max<min(idx)or s.min>max(idx)):continue
   groups.append(rg)
  for batch in pf.iter_batches(columns=cols,row_groups=groups,batch_size=8192,use_threads=False):
   decoded+=len(batch);tab=pa.Table.from_batches([batch]);tab=tab.filter(pc.and_(pc.is_in(tab['date'],value_set=pa.array(list(idx))),pc.is_in(tab['native_security_id'],value_set=pa.array(pids,pa.int64()))))
   for row in tab.to_pylist():
    pid=row['native_security_id'];t=idx[row['date']];key=pid,t;assert key not in data;assert row['security_id']=='SHARADAR:'+str(pid)and row['origin']=='REAL';assert row['published_at']is None and row['available_at']is None;assert row['source_snapshot_id']==cache['source_snapshot_id']and row['source_file_id']==cache['source_file_id']and row['unit_version']==uc['unit_version'];cal=calendar[dates[t]];assert row['bar_close_at']==datetime.fromisoformat(cal['close'])and row['assumed_available_at']==datetime.fromisoformat(cal['assumed_available_at'])<=datetime.fromisoformat(cfg['time_policy']['signal']);clockrows+=1
    vals={}
    for i,f in enumerate(fields):
     v=row[f];mask=256|512|(1<<i)|(128 if i<3 else 0);ok=v is not None and not(row['field_issue_mask']&mask)and (v>=0 if f=='volume'else v>0)
     vals[f]=F.from_float(float(v))if ok else None
    data[key]=vals;ordinals[key]=row['parquet_physical_ordinal']
 def get(p,t,f):return None if not units.get((p,t),False)or(p,t)not in data else data[p,t][f]
 def window(p,t,n,f):return[get(p,k,f)for k in range(t-n+1,t+1)]
 def tr(p,t,f):
  a=window(p,t,5,f)
  return None if any(v is None for v in a)else F(2*sum(v<a[-1]for v in a)+sum(v==a[-1]for v in a)+1,10)
 def imbalance(p,t):
  c,l,h=[get(p,t,f)for f in ['close','low','high']]
  return None if any(x is None for x in [c,l,h])or c==l else(2*c-l-h)/(c-l)
 def expected(s,p):
  if s=='006':
   v=corr(window(p,19,10,'open'),window(p,19,10,'volume'));return None if v is None else-v
  if s=='023':
   a=window(p,19,20,'high');return None if any(v is None for v in a)else a[-3]-a[-1]if sum(a)<20*a[-1]else F(0)
  if s=='026':
   qs=[corr([tr(p,k,'volume')for k in range(t-4,t+1)],[tr(p,k,'high')for k in range(t-4,t+1)])for t in [17,18,19]];return None if any(v is None for v in qs)else-max(qs)
  if s=='053':
   a,b=imbalance(p,10),imbalance(p,19);return None if a is None or b is None else a-b
  if s=='054':
   o,h,l,c=[get(p,19,f)for f in ['open','high','low','close']];return None if any(x is None for x in [o,h,l,c])or l==h or c==0 else-(l-c)*o**5/((l-h)*c**5)
  raise ValueError(s)
 run=C/'runs/five_ts_fullpool_20201231_v3';rows=pq.read_table(run/'raw_outputs.parquet').to_pylist();assert rows==json.loads((run/'raw_outputs.json').read_text());assert len(rows)==12950 and len({(r['source_id'],r['native_security_id'])for r in rows})==12950
 issues=[];counts=collections.Counter();exact=0;maxdiff=0
 for r in rows:
  sid=r['source_id'].split(':')[-1];v=expected(sid,r['native_security_id']);a=r['raw'];ok=(v is None)==(a is None)
  if v is not None:
   diff=abs(float(v)-a);maxdiff=max(maxdiff,diff);ok=ok and diff<=1e-12+1e-10*abs(float(v))
   if isinstance(v,F):exact+=1;ok=ok and r['raw_exact_fraction']==str(v)
  assert r['endpoint_source_ordinal']==ordinals.get((r['native_security_id'],19));assert r['signal_available_at']==cfg['time_policy']['signal']and r['strict_known_at_proven']is False
  if not ok:issues.append({'source_id':sid,'native':r['native_security_id'],'actual':a,'expected':str(v)})
  counts['valid'if v is not None else'NULL']+=1
 assert not issues,issues[:3];assert json.loads((run/'exit.json').read_text())['actual_exit']==0
 result={'status':'ROOT_INDEPENDENT_12950_MATCH','at_utc':datetime.now(timezone.utc).isoformat(),'outputs':12950,'counts':dict(counts),'exact_fraction_cells':exact,'max_abs_diff':maxdiff,'cache_rows_decoded':decoded,'cache_bytes_hashed':readbytes,'selected_rows':len(data),'clock_rows':clockrows,'original_source_reads':0,'C_calculator_or_oracle_imports':0,'manifest_files_verified':len(manifest['files']),'elapsed_seconds':time.monotonic()-t0,'RSS':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'issues':issues,'C_manifest_sha256':sha(C/'delivery_manifest.json')};(H/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
