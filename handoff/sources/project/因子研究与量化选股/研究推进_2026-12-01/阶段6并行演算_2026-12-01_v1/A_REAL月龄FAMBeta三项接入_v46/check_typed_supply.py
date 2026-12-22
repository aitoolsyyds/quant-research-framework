"""Owned narrow supply readback; no original monthly sources or Beta payload."""
from pathlib import Path
import json,hashlib,os,math
from fractions import Fraction
import pyarrow as pa,pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;ledger=[]
def read(p):
 b=p.read_bytes();ledger.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return b
rows=pq.read_table(pa.BufferReader(read(Q/'prepared/age_fam_context_REAL.parquet'))).to_pylist();lookup={(r['permaticker'],r['month']):r for r in rows};age=json.loads(read(Q/'age_REAL.json'));fam=json.loads(read(Q/'fam_REAL.json'));checks=0
for x in age:
 assert x['origin']=='REAL'and x['raw_kind']=='integer'and x['available_at']is None and x['published_at']is None
 if x['value']is not None:assert type(x['value'])is int and x['value']==lookup[x['permaticker'],'2020-12']['vendor_observed_month_count']
 checks+=1
# Rank reference includes every endpoint passing only age/nominal filter, independently of momentum.
rank=[]
for x in fam:
 r=lookup.get((x['permaticker'],'2020-12'))
 if r and r['vendor_observed_month_count']>=12 and r['nominal_price_quality_ready']and abs(r['last_observed_closeunadj'])>=5:rank.append(r['vendor_observed_month_count'])
sorted_age=sorted(rank)
def quantile(p):
 j=Fraction(len(sorted_age)-1)*p;k=j.numerator//j.denominator;w=j-k
 return Fraction(sorted_age[k])*(1-w)+Fraction(sorted_age[min(k+1,len(sorted_age)-1)])*w
edges=sorted(set(quantile(Fraction(j,5))for j in range(6)))
for x in fam:
 assert x['origin']=='REAL'and x['raw_kind']=='float'and x['available_at']is None and x['published_at']is None
 if 'age_quintile'in x:
  a=Fraction(x['age']);code=next((i for i in range(1,len(edges))if a<=edges[i]),None)
  assert code==x['age_quintile'];assert x['rank_reference_n']==len(rank)
 if x['value']is not None:
  assert type(x['value'])is float and math.isfinite(x['value']);n=x['permaticker'];v=Fraction(1)
  for m in ['2020-11','2020-10','2020-09','2020-08','2020-07']:
   r=lookup[n,m];assert r['monthly_return_status']==0 and r['nominal_price_quality_ready']and abs(r['last_observed_closeunadj'])>=5 and r['vendor_observed_month_count']>=12
   v*=1+Fraction.from_float(r['monthly_price_index_return_last_observed'])
  assert abs(x['value']-float(v-1))<=1e-12
 checks+=1
run=json.loads((Q/'run_result.json').read_text());n=sum(e['bytes']for e in ledger);assert run['payload_source_bytes']+n<67108864
result=dict(status='PASS_OWNED_TYPED_SUPPLY_SELF_CHECK_NOT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),checks=checks,age_integer_keys=len(age),fam_float_keys=len(fam),FAM_finite_Fraction_values=sum(x['value']is not None for x in fam),endpoint_rank_reference=len(rank),Fraction_linear_qcut_edges=[str(x)for x in edges],own_numeric_read_bytes=n,total_monthly_and_owned_check_read_bytes=run['payload_source_bytes']+n,cap=67108864,Beta_payload_bytes=0,new_source_monthly_reads=0,ledger=ledger)
(Q/'typed_supply_check.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='ledger'}))
