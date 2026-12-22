from pathlib import Path
from fractions import Fraction
from collections import Counter,defaultdict
from decimal import Decimal
import json,gzip,hashlib
r=Path.cwd();n=r/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';c=r/'因子研究与量化选股/中控/新中控接手_2026-12-01';p=n/'D_History2同供给双版本实际核算_v88';run=p/'run_v1'
m=json.loads((p/'delivery_manifest.json').read_text())
for name,pin in m['members'].items():
 b=(p/name).read_bytes();assert len(b)==pin['bytes'] and hashlib.sha256(b).hexdigest()==pin['sha256'],name
plan=json.loads((n/'D_历史69节点真实供给接入_v79/provider_plan.json').read_text());pins=[z for part in plan['ordered_tape_parts'].values() for z in part['tapes'].values()]+[plan['roster']]+plan['references'];want={z['path']:z for z in pins};assert len(want)==535
log=[json.loads(line) for line in (run/'read_ledger.jsonl').open()];starts=Counter(z['path'] for z in log if z['status']=='READ_STARTED' and z['path'] in want);returns=[z for z in log if z['status']=='READ_RETURNED' and z['path'] in want];assert set(starts)==set(want) and all(v==1 for v in starts.values()) and len(returns)==535
for z in returns:assert z['actual_bytes']==want[z['path']]['bytes'] and z['sha256']==want[z['path']]['sha256']
assert sum(z['actual_bytes'] for z in returns)==39140529
config=json.loads((c/'HISTORY2条件参考子池版本_事前配置_v2.json').read_text());target={(z['source_id'],z['period_id'],z['security_id'],z['signal_available_at']) for z in config['targets']};states={};finite=[]
for arm in ['strict_same_provider','conditional_subpool']:
 rows=[row for f in sorted(run.glob(arm+'_*.json')) for row in json.loads(f.read_text())['rows']];assert len(rows)==32
 assert {(z['source_id'],z['period_id'],z['security_id'],z['signal_available_at']) for z in rows}==target
 for row in rows:
  assert row['variant_key']==config['variants'][row['source_id']][arm];assert row['actual_available_at'] is None and row['actual_published_at'] is None
  if row['value_status']=='FINITE':finite.append(row)
  else:assert row['raw_value'] is None
 states[arm]=dict(Counter(z['value_status'] for z in rows))
assert len(finite)==1;row=finite[0];native=row['security_id'];inputs=defaultdict(dict);reported=defaultdict(dict)
with gzip.open(run/'conditional_subpool_201801.reference.jsonl.gz','rt') as f:
 for line in f:
  z=json.loads(line)
  if z['kind']=='RANK_MEMBER_INPUT':
   pair=z['pair']
   if all(a['status']=='VALID_CARRIER' and a['input'] and a['input']['state']=='VALID' for a in pair):
    now,old=[Fraction(Decimal(a['input']['value'])) for a in pair]
    if now>0 and old>0:inputs[z['node']][z['security_id']]=now/old
  elif z['kind']=='RANK_MEMBER_PRIMARY' and z['rank'] is not None:reported[z['node']][z['security_id']]=z['rank']
ranks=[]
for month in row['diagnostic']['rank_nodes']:
 node='HISTORY:'+month;ordered=sorted(inputs[node],key=lambda s:(-inputs[node][s],int(s.split(':')[1])));actual={s:i+1 for i,s in enumerate(ordered)};assert actual==reported[node];ranks.append(actual[native])
answer=sum(Fraction(w)*rank for w,rank in zip([5,4,3,2,1],ranks))/15;assert answer==Fraction(row['raw_exact_rational_diagnostic'])==Fraction(19442,15);assert abs(Decimal(row['raw_value'])-Decimal(answer.numerator)/Decimal(answer.denominator))<Decimal('1e-23')
out=dict(status='PASS_PAIRED_KEYS_READ_LEDGER_AND_SINGLE_FINITE_RANK_ARITHMETIC_ONLY',rows=64,states=states,prepared_objects=535,prepared_bytes=39140529,original_data_reopened=False,independent_rank_members=sum(len(v) for v in inputs.values()),independent_rank_nodes=len(inputs),target=native,ranks=ranks,answer=str(answer),selection_from_original_source_independently_replayed=False,RD_actual_finite_cases=0,full_history=False,effects=False)
(c/'D88双版本读账及唯一有限值中控限定验收_v1.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps(out,ensure_ascii=False))
