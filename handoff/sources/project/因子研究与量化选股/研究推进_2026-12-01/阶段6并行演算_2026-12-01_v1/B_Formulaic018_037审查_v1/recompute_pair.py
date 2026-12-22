"""Independent two-formula audit; cache only, no C kernel/oracle imports."""
from pathlib import Path
from datetime import date,datetime
from fractions import Fraction as F
from decimal import Decimal,localcontext
from math import isqrt
from collections import Counter
import ast,json,hashlib,csv,sys,math,time,resource
sys.dont_write_bytecode=True
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq,pyarrow.compute as pc
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic018_037计算_v5'
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb')as f:
  while s:=f.read(1048576):h.update(s)
 return h.hexdigest()
def pinned(b):
 p=Path(b['path']);assert p.stat().st_size==b['bytes']and sha(p)==b['sha256'];return p
def rawmom(a,b):
 n=len(a);sx=sum(a);sy=sum(b);return n*sum(x*y for x,y in zip(a,b))-sx*sy,n*sum(x*x for x in a)-sx*sx,n*sum(y*y for y in b)-sy*sy
def dec(q):return Decimal(q.numerator)/Decimal(q.denominator)
def ranks(v):
 items=sorted((x,p)for p,x in v.items()if x is not None);N=len(items);out={p:None for p in v};i=0
 while i<N:
  j=i+1
  while j<N and items[j][0]==items[i][0]:j+=1
  for _,p in items[i:j]:out[p]=F(i+j+1,2*N)
  i=j
 return out
def rational_sqrt(q):
 a=isqrt(q.numerator);b=isqrt(q.denominator)
 return F(a,b)if a*a==q.numerator and b*b==q.denominator else None
def exact_equivalent(left,right):
 base=left[0]-right[0];terms=list(left[1])+[(r,-c)for r,c in right[1]]
 while terms:
  rad,coef=terms.pop()
  if coef==0:continue
  root=rational_sqrt(rad)
  if root is not None:base+=coef*root;continue
  rest=[]
  for r,c in terms:
   ratio=rational_sqrt(r/rad)
   if ratio is not None:coef+=c*ratio
   else:rest.append((r,c))
  if coef!=0:return False
  terms=rest
 return base==0
def parse_expression(text):
 def visit(n):
  if isinstance(n,ast.Tuple):return tuple(visit(x)for x in n.elts)
  if isinstance(n,ast.Constant)and type(n.value)is int:return n.value
  if isinstance(n,ast.UnaryOp)and isinstance(n.op,ast.USub):return-visit(n.operand)
  if isinstance(n,ast.Call)and isinstance(n.func,ast.Name)and n.func.id=='Fraction'and len(n.args)==2 and not n.keywords:return F(*(visit(x)for x in n.args))
  raise ValueError('UNEXPECTED_EXPRESSION_SYNTAX')
 return visit(ast.parse(text,mode='eval').body)
def enclosed_root(q):
 exact=rational_sqrt(q)
 if exact is not None:return exact,exact
 with localcontext()as c:
  c.prec=200;s=dec(q).sqrt();center=F(s);step=F(1,10**180)*max(F(1),abs(center));lo=max(F(0),center-step);hi=center+step
  while not(lo*lo<q<hi*hi):
   step*=2;lo=max(F(0),center-step);hi=center+step
 assert lo>=0 and lo*lo<q<hi*hi
 return lo,hi
def enclosed_expr(expr):
 low=high=expr[0]
 for rad,c in expr[1]:
  a,b=enclosed_root(rad);low+=c*(a if c>=0 else b);high+=c*(b if c>=0 else a)
 return low,high
def main():
 start=time.monotonic();cfg=json.loads((C/'contract.json').read_text());calendar=list(csv.DictReader(pinned(cfg['calendar']).open()));dates=[r['session_date']for r in calendar];assert len(dates)==201 and dates[0]=='2020-03-18' and dates[-1]=='2020-12-31';di={date.fromisoformat(d):i for i,d in enumerate(dates)}
 pids=json.loads(pinned(cfg['expected_pool']).read_text())['native_ids'];assert len(pids)==len(set(pids))==2590;ix={p:i for i,p in enumerate(pids)}
 unit=json.loads(pinned(cfg['units']).read_text());assert len(unit)==2590;units=np.ones((2590,201),bool)
 for r in unit:units[ix[r['native_security_id']]]=[not r['explicit_unit_class']and(r['common_unit_start']is None or d>=r['common_unit_start'])for d in dates]
 source=json.loads(pinned(cfg['cache_input_manifest']).read_text());uc=json.loads(pinned(cfg['cache_unit_contract']).read_text());O=np.full((2590,201),np.nan);CL=O.copy();ordinal=np.full((2590,201),-1,np.int64)
 cols=['date','native_security_id','open','close','field_issue_mask','bar_close_at','assumed_available_at','published_at','available_at','source_snapshot_id','source_file_id','unit_version','parquet_physical_ordinal']
 log=[];decoded=selected=0;pa.set_cpu_count(2);pa.set_io_thread_count(2)
 for part in source['parts']:
  p=Path(part['path']);st=p.stat();assert st.st_size==part['bytes']and sha(p)==part['sha256'];pf=pq.ParquetFile(p);names=pf.schema_arrow.names;rgs=[]
  for rg in range(pf.num_row_groups):
   ss=pf.metadata.row_group(rg).column(names.index('date')).statistics
   if ss and ss.has_min_max and(ss.max<min(di)or ss.min>max(di)):continue
   rgs.append(rg)
  pbytes=sum(pf.metadata.row_group(rg).column(names.index(f)).total_compressed_size for rg in rgs for f in cols)
  for batch in pf.iter_batches(columns=cols,row_groups=rgs,batch_size=4096,use_threads=False):
   decoded+=len(batch);assert decoded<=1478286
   tab=pa.Table.from_batches([batch]);tab=tab.filter(pc.and_(pc.is_in(tab['date'],value_set=pa.array(list(di))),pc.is_in(tab['native_security_id'],value_set=pa.array(pids,pa.int64()))))
   for r in tab.to_pylist():
    i=ix[r['native_security_id']];j=di[r['date']];assert ordinal[i,j]<0
    assert r['published_at']is None and r['available_at']is None
    assert r['bar_close_at']==datetime.fromisoformat(calendar[j]['close'])and r['assumed_available_at']==datetime.fromisoformat(calendar[j]['assumed_available_at'])<=datetime.fromisoformat(cfg['time_policy']['signal'])
    assert r['unit_version']==uc['unit_version']and r['source_snapshot_id']==source['source_snapshot_id']and r['source_file_id']==source['source_file_id']
    for field,mask,arr in [('open',897,O),('close',776,CL)]:
     x=r[field]
     if not(r['field_issue_mask']&mask)and units[i,j]and x is not None and math.isfinite(x)and x>0:arr[i,j]=x
    ordinal[i,j]=r['parquet_physical_ordinal'];selected+=1
  assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
  log.append(dict(path=str(p),bytes=st.st_size,sha256=part['sha256'],columns=cols,row_groups=rgs,projected_compressed_bytes=pbytes))
 np.savez(H/'bounded_review_input_checkpoint.npz',O=O,CL=CL,ordinal=ordinal,units=units,pids=np.array(pids,dtype=np.int64))
 print(json.dumps(dict(stage='CACHE_COMPLETE',decoded=decoded,selected=selected)),flush=True)
 composite={};exprs={};longkey={};short={};raw037={}
 with localcontext()as c:
  c.prec=200
  for i,p in enumerate(pids):
   short[p]=F.from_float(float(O[i,-1]))-F.from_float(float(CL[i,-1]))if np.isfinite(O[i,-1])and np.isfinite(CL[i,-1])else None
   composite[p]=exprs[p]=longkey[p]=None
   if np.isfinite(O[i,-10:]).all()and np.isfinite(CL[i,-10:]).all():
    a=[F.from_float(float(v))for v in CL[i,-10:]];b=[F.from_float(float(v))for v in O[i,-10:]];xy,xx,yy=rawmom(a,b)
    if xx and yy:
     z=[abs(x-y)for x,y in zip(a[-5:],b[-5:])];v=(5*sum(x*x for x in z)-sum(z)**2)/20;sgn=(xy>0)-(xy<0);rho2=xy*xy/(xx*yy)
     exprs[p]=(a[-1]-b[-1],((v,F(1)),(rho2,F(sgn))))
     composite[p]=dec(v).sqrt()+dec(a[-1]-b[-1])+dec(xy)/(dec(xx)*dec(yy)).sqrt()
   if np.isfinite(O[i]).all()and np.isfinite(CL[i]).all():
    a=[F.from_float(float(O[i,k]))-F.from_float(float(CL[i,k]))for k in range(200)];b=[F.from_float(float(v))for v in CL[i,1:]];xy,xx,yy=rawmom(a,b)
    if xx and yy:longkey[p]=F((xy>0)-(xy<0))*xy*xy/(xx*yy)
 r18=ranks(composite);r18={p:None if v is None else-v for p,v in r18.items()};rA=ranks(longkey);rB=ranks(short);r37={p:None if rA[p]is None or rB[p]is None else rA[p]+rB[p]for p in pids}
 print(json.dumps(dict(stage='MATH_DONE',valid018=sum(v is not None for v in r18.values()),corr037=sum(v is not None for v in rA.values()),short037=sum(v is not None for v in rB.values()))),flush=True)
 outputs=pq.read_table(C/'runs/pair018037_fullpool_20201231_v5/raw_outputs.parquet').to_pylist();assert len(outputs)==5180;issues=[];bounds_by_group={};exact_equiv=intervals=0;counts=Counter();keys=set()
 for r in outputs:
  p=r['native_security_id'];s=r['source_id'].split(':')[-1];assert(s,p)not in keys;keys.add((s,p));v=r18[p]if s=='018'else r37[p]
  ok=(r['raw_exact_fraction']is None and v is None)or(v is not None and r['raw_exact_fraction']==str(v));ok=ok and((r['raw']is None and v is None)or(v is not None and r['raw']==float(v)))
  counts[s+':valid'if v is not None else s+':invalid']+=1
  assert r['strict_known_at_proven']is False and r['signal_available_at']==cfg['time_policy']['signal']and r['security_id']=='SHARADAR:'+str(p)
  if s=='018'and v is not None:
   expression=parse_expression(r['018_exact_expression']);assert exact_equivalent(exprs[p],expression);exact_equiv+=1
   lo=F(r['018_proven_lower']);hi=F(r['018_proven_upper']);ownlo,ownhi=enclosed_expr(expression);assert lo<=ownlo<=ownhi<=hi;intervals+=1
   assert r['018_exact_expression']not in bounds_by_group or bounds_by_group[r['018_exact_expression']]==(lo,hi)
   bounds_by_group[r['018_exact_expression']]=lo,hi
  if s=='037':
   assert r['component1_valid_denominator']==sum(x is not None for x in longkey.values())and r['component2_valid_denominator']==sum(x is not None for x in short.values())
   assert r['037_corr_order_key']==(None if longkey[p]is None else str(longkey[p]))
   assert r['037_OC_key']==(None if short[p]is None else str(short[p]))
  if not ok:issues.append(dict(source_id=s,native_id=p,expected=str(v),actual=r['raw_exact_fraction']))
 ordered=sorted(bounds_by_group.values());separations=[b[0]-a[1]for a,b in zip(ordered,ordered[1:])];assert all(x>0 for x in separations)
 assert all({p for s,p in keys if s==sid}==set(pids)for sid in ['018','037'])
 result=dict(status='PASS_INDEPENDENT5180_EXACT_RANKS_AND_ROOT_CERTIFICATES'if not issues else'ISSUES',comparisons=5180,differences=issues,counts=dict(counts),f018_exact_equivalences=exact_equiv,f018_enclosing_intervals=intervals,f018_groups=len(bounds_by_group),f018_strict_interval_separations=len(separations),minimum_certified_gap=str(min(separations)),f037_rank1_N=sum(x is not None for x in longkey.values()),f037_rank2_N=sum(x is not None for x in short.values()),f037_currentvalid_but_longinvalid=sum(short[p]is not None and longkey[p]is None for p in pids),decoded_cache_rows=decoded,selected_observations=selected,matrix_bytes=O.nbytes+CL.nbytes+ordinal.nbytes+units.nbytes,clock_and_unit_checked_rows=selected,cache_hash_bytes=sum(x['bytes']for x in log),projected_compressed_bytes=sum(x['projected_compressed_bytes']for x in log),cache_reads=log,original_source_reads=0,C_kernel_or_oracle_imports=0,f018_reference_decimal_precision=200,elapsed_seconds=time.monotonic()-start,Darwin_RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
 (H/'independent_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k not in ['cache_reads','differences']}),flush=True)
 if issues:sys.exit(2)
if __name__=='__main__':main()

