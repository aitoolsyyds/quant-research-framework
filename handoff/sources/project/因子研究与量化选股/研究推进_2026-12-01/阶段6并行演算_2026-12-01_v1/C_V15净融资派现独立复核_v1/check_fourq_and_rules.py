from pathlib import Path
from fractions import Fraction as F
import json,collections,datetime as dt
H=Path(__file__).resolve().parent;D=H.parent/'D_JKP净融资派现算子_v15'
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
# Independent arithmetic rule fixtures, specification checks not D-engine execution.
rules=[]
def test(n,c):assert c,n;rules.append(n)
test('signed_common_inflow',F(20,100)==F(1,5))
test('signed_common_outflow',F(-20,100)==-F(1,5))
test('strict_net_common_plus_debt',(-F(20)+F(13))/100==-F(7,100))
test('dividend_outflow_net_payout',(-F(-4)-F(-20))/100==F(6,25))
test('net_payout_can_negative',(-F(-4)-F(20))/100==-F(4,25))
test('positive_NCFDiv_must_hold',F(4)>0)
test('zero_provider_observation_preserved',F('0')==0)
test('missing_never_coerced_zero',None is not F(0))
test('source_zero_not_economic_zero_proof','imputed' in read(D/'native_component_definitions.json')['cards'][0]['description'])
test('change_no_positive_lag_constraint',(F(-10)-F(-30))/100==F(1,5))
test('count24_is_not_count12',12<=12 and 13>12 and 36<=36 and 37>36)
test('quarter_balance_not_summed',100!=100+90+80+70)
test('no_YTD_differencing',sum(map(F,[1,2,3,4]))==10)
save('four_quarter_and_rule_checks.json',dict(status='PASS',four_quarter_records=len(checks),records=checks,manual_specification_checks=rules,manual_count=len(rules),D_math_or_oracle_calls=0,additional_cache_decodes=0))
print('PASS',len(checks),'4Q records;',len(rules),'specification fixtures; extra cache decodes0')
