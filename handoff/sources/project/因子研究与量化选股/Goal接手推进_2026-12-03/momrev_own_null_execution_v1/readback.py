"""Independent structural/canonical readback of actual1000 inputs/output only."""
from pathlib import Path
from datetime import datetime
from collections import Counter
import json,gzip,hashlib
H=Path(__file__).resolve().parent;C=H.parent/'momrev_own_null_scope_v2';D=C/'runs/bucket_00/batch_00'
def doc(p):return json.loads(p.read_text())
def pin(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def rows(ref):
 p=Path(ref['path']);assert pin(p)==ref
 with gzip.open(p,'rt')as f:
  for s in f:yield json.loads(s)
def at(s):d=datetime.fromisoformat(s);assert d.tzinfo is not None;return d
ready=doc(D/'EXPECTED_READY.json');made=doc(D/'PRODUCED.json');prep=doc(D/'PREPARED.json');check=doc(D/'CHECK.json');assert made['expected_ready']==pin(D/'EXPECTED_READY.json')and ready['inputs']==prep['inputs']
counts=Counter();seen=set();lags=[1,2,3,4,5,6]+list(range(13,38));states=Counter()
for b,r,w in zip(rows(prep['inputs']),rows(made['output']),rows(ready['expected']),strict=True):
 assert r==w and (r['native'],r['month'])==(b['native'],b['month']);k=r['native'],r['month'];assert k not in seen;seen.add(k)
 assert len(b['points'])==31 and [p['lag']for p in b['points']]==lags and b['complete_prefix_proven']is True
 assert r['source_id']=='OSAP:2026.10:MomRev'and r['source_version']=='9f053398c4995651d822e90d81526d0644c6f3e5'and r['project_version']=='PROJECT_DECISION20210104_NASDAQ202012_COMPLETE_MOMREV_STRICT_INDEX_QCUT_v1'and r['context_version']=='REAL_MOMREV_STRICT_INDEX_OWN_NULL_CANDIDATE_V2'
 assert r['origin']=='REAL'and r['period']==r['month'].replace('-','')and r['snapshot_id']==b['snapshot_id']and r['raw_kind']=='float64'and r['component']=='value'
 assert r['actual_available_at']is r['actual_published_at']is r['value']is None and r['own_qualification']==b['own_qualification']and r['own_qualification']['state']==1
 assert at(r['latest_input_available_at'])==at(r['signal_available_at'])==at(r['own_qualification']['known_at'])
 assert r['source_fact']==b['source_fact']and r['source_inputs']==b['input_pins']and r['input_ready']==b['input_ready']and not r['whole_reference_pool_used']and not r['full_factor_state_certified']
 assert r['finite_arithmetic_cases']==r['formal_credit']==r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0
 deps=r['necessary_own_index_dependencies'];assert all(at(p['event_ready_at'])<=at(r['signal_available_at'])for p in deps)
 if r['state_candidate']=='SOURCE_NULL':
  assert len(deps)==1 and deps[0]['lag']==r['witness_lag']and r['endpoint_states'][lags.index(r['witness_lag'])]=='KNOWN_DOMAIN_INVALID'
 else:assert len(deps)==31 and r['witness_lag']is None
 counts[r['state_candidate']]+=1;states.update(r['endpoint_states'])
assert len(seen)==prep['keys']==check['keys']==1000 and dict(counts)==check['counts']
with (H/'READBACK.json').open('x')as f:json.dump(dict(status='BOUNDED1000_CANONICAL_AND_31_LAG_STRUCTURE_READBACK_PASSED',keys=len(seen),counts=dict(counts),endpoint_states=dict(states),check=pin(D/'CHECK.json'),output=made['output'],inputs=prep['inputs'],expected=ready['expected'],finite_arithmetic_cases=0,all_keys_independent_arithmetic=False,formal_credit=0,final_factor_certified=False),f,indent=2)
