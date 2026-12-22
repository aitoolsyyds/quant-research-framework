from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
from datetime import datetime
import json,hashlib
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parents[4]
# Resolve workspace from the fixed controller location, without loading producer modules.
ROOT=next(p for p in Path(__file__).resolve().parents if (p/'总体规划与验收标准.md').exists())
N=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';P=N/'D_JKP流量比率算子_v10'
def read(n):return json.loads((P/n).read_text())
def verify(r):
 p=Path(r['path']);v=p.read_bytes();assert len(v)==r['bytes'] and hashlib.sha256(v).hexdigest()==r['sha256'];return p
ready=read('READY.json');verify(ready['manifest']);manifest=read('delivery_manifest.json');frozen=[verify(r) for r in (manifest['files'].values() if isinstance(manifest['files'],dict) else manifest['files'])]
cache=N/'D_财报计算扩展_v1/shared33_cache_v1/selected33.parquet';assert hashlib.sha256(cache.read_bytes()).hexdigest()=='3a142c8cfbee31b7b7ef7f612a902f16ae472f7870b399b58a561cf5943a3cf5'
# This audit reconstructs arithmetic from bound input-cell references; input selection/quality independently audited by B.
rows=pq.read_table(cache).to_pylist();lookup={r['parquet_physical_ordinal']:r for r in rows};evidence=read('calculation_evidence.json');contract=read('batch_contract.json');spec={r['source_id']:r['expression'] for r in contract['sources']}
checks=[];nulls=[];cell_count=0
for item in evidence:
 exp=spec[item['source_id']]
 for dim,b in item['branches'].items():
  groups={}
  for c in b['input_cells']:
   sr=c['source_ref'];r=lookup[sr['parquet_physical_ordinal']]
   assert r['ticker']==sr['ticker'] and r['dimension']==dim and str(r['reportperiod'])==c['reportperiod'] and str(r['date'])==c['filing_date']
   assert c['security_id']==item['security_id'];cell_count+=1
   key=(c['requested_field'],c['requested_calendar_lag']);groups.setdefault(key,{})[r['parquet_physical_ordinal']]=r
  def val(field,lag=0):
   rs=list(groups[(field,lag)].values());assert all(r[field] is not None for r in rs)
   if dim=='ARQ' and field in {'gp','revenue','cor','ebit','ebitda','ebt','intexp','rnd','taxexp'}:
    assert len(rs)==4
    seq=sorted(int(r['fiscalperiod'][:4])*4+int(r['fiscalperiod'][-1]) for r in rs);assert seq==list(range(seq[0],seq[0]+4))
    return sum((F(r[field]) for r in rs),F(0))
   assert len(rs)==1;return F(rs[0][field])
  if b['value'] is None:
   nulls.append({'source_id':item['source_id'],'security_id':item['security_id'],'dimension':dim,'reason':b['reason']});continue
  num=exp['numerator'];den=exp['denominator'];lag=exp['denominator_calendar_lag']
  n=val('gp') if num=='gp' and dim=='ARY' and ('gp',0)in groups else val('revenue')-val('cor') if num=='gp' else val(num)
  d=val(den,lag);assert d!=0 and (exp['mode']!=3 or d>0)
  ans=n/d;assert ans==F(b['value']),(item['source_id'],item['security_id'],dim)
  checks.append({'source_id':item['source_id'],'security_id':item['security_id'],'dimension':dim,'exact_rational':str(ans)})
raw=read('raw_values.json');assert len(raw)==42 and len({(r['source_id'],r['security_id'])for r in raw})==42
for item,r in zip(evidence,raw):
 assert (item['source_id'],item['security_id'])==(r['source_id'],r['security_id'])
 branches=item['branches'];a,q=branches['ARY'],branches['ARQ'];choice=q if a['value']is None or q['value']is not None and q['reportperiod']>a['reportperiod'] else a
 assert choice['dimension']==item['merged_dimension']
 assert (r['raw_value'] is None)==(choice['value']is None)
 if r['raw_value'] is not None:
  with localcontext() as ctx:
   ctx.prec=90;v=F(choice['value']);expected=Decimal(v.numerator)/Decimal(v.denominator);assert abs(Decimal(r['raw_value'])-expected)<Decimal('1e-50')
 times=[b['model_available_at'] for b in branches.values() if b['model_available_at']]
 times += [c['native_assumed_available_at']for b in branches.values()for c in b['input_cells']]
 assert datetime.fromisoformat(r['latest_input_available_at'])==max(map(datetime.fromisoformat,times))
 assert datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at'])
out={'status':'PASS_ARITHMETIC_AND_BINDINGS_ONLY_AWAIT_B_INPUT_SELECTION_AUDIT','frozen_files':len(frozen),'cache_rows':len(rows),'finite_branch_exact_checks':len(checks),'null_branch_count':len(nulls),'cell_reference_checks':cell_count,'merged_keys':len(raw),'checks':checks,'nulls':nulls,'original_fact_reads':0,'coverage_increment':0,'limitations':'Not an independent re-selection of source records or quality acceptance; tax_pi has no real finite case. Not source accounting equivalence or efficacy.'}
(Path(__file__).parent/'result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in out.items()if k not in ['checks','nulls']},ensure_ascii=False))
