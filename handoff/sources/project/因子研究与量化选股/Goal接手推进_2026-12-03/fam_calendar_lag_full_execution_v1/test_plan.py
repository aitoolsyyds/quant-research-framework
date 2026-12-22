from pathlib import Path
import json
import pandas as pd
import phase_impl as phase
HERE=Path(__file__).resolve().parent
p=json.loads((HERE/'PLAN.json').read_text());seen=set();excluded={tuple(k)for k in p['excluded_keys']}
for b in p['batches']:
 d=json.loads(phase.checked(b['keys']).read_text());keys=[tuple(k)for k in d['keys']]
 assert 1<=len(keys)==b['count']<=1000 and all(n%64==b['bucket']for n,t in keys)
 assert keys==sorted(keys,key=lambda k:(k[1],k[0]))and not(seen&set(keys))and not(excluded&set(keys));seen.update(keys)
assert len(seen)==328261 and len(excluded)==100 and len(p['per_bucket'])==64
# Compile original code, replace only exact target slice; do not call prepare/compute.
raw=phase.load_raw([[1004,'2010-01'],[1068,'2010-02']])
rows=[dict(native=999,month='2009-12'),dict(native=1004,month='2010-01'),dict(native=1068,month='2010-02')]
assert raw._select_exact_targets(rows)==rows[1:]
for bad in [rows[:-1],rows+[rows[1]]]:
 try:raw._select_exact_targets(bad)
 except AssertionError:pass
 else:raise AssertionError('missing/duplicate selection accepted')
assert raw.oracle.at(pd.Timestamp('2010-01-04T21:00:00Z'))==raw.oracle.at('2010-01-04T21:00:00+00:00')
assert raw.oracle.at(pd.NaT)is None
assert (HERE/'oracle.py').read_bytes()==(HERE.parent/'fam_calendar_lag_real_v2/oracle.py').read_bytes()
result=dict(status='ALL363_DISJOINT_BATCH_PLANS_AND_NARROW_SOURCE_SELECTION_ADAPTER_PASSED',batches=len(p['batches']),remaining_keys=len(seen),excluded_keys=len(excluded),source_market_payload_opens=0,production_gate_calls=0,formal_credit=0,final_factor_certified=False)
with (HERE/'TEST_RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(result))
