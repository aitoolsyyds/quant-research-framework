from pathlib import Path
from fractions import Fraction as F
import json,collections,datetime as dt
H=Path(__file__).resolve().parent;D=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_经营七项角色修正实现_v20')
def read(p):return json.loads(p.read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
c=read(D/'batch_contract.json');snapshot=read(H/'decoded_projection.json');q={r['parquet_physical_ordinal']:r for r in snapshot['quality']};refs={r['parquet_physical_ordinal']:r for r in read(Path(c['source_refs']['path']))}
def month(date):d=dt.date.fromisoformat(date[:10]);return d.year*12+d.month-1
records=collections.defaultdict(dict)
for row in snapshot['data']:
 if row['dimension']!='ARQ':continue
 sec=refs[row['parquet_physical_ordinal']]['security_id'];m=month(row['reportperiod'])
 old=records[sec].get(m)
 assert dt.date.fromisoformat(row['date'][:10])<=dt.date(2020,12,31)
 if old is None or row['date']>old['date']:records[sec][m]=row
checks=[]
for actual in read(D/'four_quarter_evidence.json'):
 sec=actual['security_id'];m=actual['report_month'];field=actual['field'];local=records[sec];window=sorted(mm for mm in local if mm<=m)[-4:]
 def key(mm):
  label=local[mm]['fiscalperiod'];y=int(label[:4]);quarter=int(label[-1]);return 4*y+quarter,((mm%12+1)+3*(4-quarter)-1)%12+1
 k,fy=key(m);continuous=len(window)==4 and [key(mm)[0]for mm in window]==list(range(k-3,k+1))and all(key(mm)[1]==fy for mm in window)
 state='VALID';values=[]
 if not continuous:state='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'
 else:
  for mm in window:
   row=local[mm];qq=q[row['parquet_physical_ordinal']];assert qq[field]<4 and qq['domain__'+field]==0
   if row[field]is None:state='HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND'if local[m]['fiscalperiod'].endswith('4')else'SOURCE_MISSING'
   else:values.append(F(row[field]))
 value=sum(values,F(0))if state=='VALID'else None
 assert window==actual['window_report_months']and continuous==actual['continuous']and fy==actual['inferred_fyr']and state==actual['state']
 assert value==(F(actual['exact_rational'])if actual['exact_rational']is not None else None)
 checks.append(dict(security_id=sec,month=m,field=field,state=state,exact=str(value)if value is not None else None))
save('four_quarter_checks.json',dict(status='PASS_ALL_ACTUAL_4Q_RECORDS',count=len(checks),records=checks,additional_cache_decodes=0))
print('PASS_ALL_4Q',len(checks),'extra_cache_decodes0')
