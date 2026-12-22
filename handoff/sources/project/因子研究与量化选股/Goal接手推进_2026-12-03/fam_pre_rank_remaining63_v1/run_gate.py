"""Admit existing buffers and exercise own pre-rank gate, not final FAM production."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import sys,json,hashlib,gzip,io,math
import pyarrow as pa
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent;HERE=ROOT;BASE=ROOT.parent;SOURCE=BASE/'fam_pre_rank_state_v2'
sys.path.insert(0,str(SOURCE));from input_adapter import adapt
from gate import evaluate

def pin(p,raw=None):
 raw=p.read_bytes() if raw is None else raw;return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def read(ref):
 p=Path(ref['path']);assert p.is_relative_to(BASE.parent) and 'dependency_windows' not in p.name and p.stat().st_size==ref['bytes'] and ref['bytes']<=32<<20;raw=p.read_bytes();assert pin(p,raw)==ref,'INPUT_PIN_DRIFT';return raw
def now(value):
 if value is None:return None
 d=datetime.fromisoformat(value) if isinstance(value,str) else value
 return d if d.utcoffset() is not None else None
def timely(value,signal):
 stamp=now(value);return stamp is not None and stamp<=signal

def timestamp_only(value):
 if isinstance(value,datetime) and value.utcoffset() is not None:return value.isoformat()
 raise TypeError('Unregistered proof value type:'+type(value).__name__)

def main(bucket):
 global HERE
 assert type(bucket) is int and 1<=bucket<64
 HERE=ROOT/'runs'/f'bucket_{bucket:02d}';HERE.mkdir(parents=True,exist_ok=False)
 assert not (HERE/'EXPECTED.json').exists() and not (HERE/'CANDIDATES.jsonl.gz').exists()
 ready=json.loads((SOURCE/'READY.json').read_text())
 for ref in ready['code']:read(ref)
 bindings=json.loads(read(ready['source_bindings']))
 for ref in bindings['pins'].values():read(ref)
 plan=json.loads(read(ready['input_plan']));record=next(r for r in plan['records'] if r['bucket']==bucket)
 read(record['monthly_input_ready'])
 facts=[json.loads(line) for line in gzip.decompress(read(record['firmage_fact_partition'])).splitlines()];assert len(facts)==record['target_keys']
 wanted={(f['native'],f['month']) for f in facts};assert len(wanted)==len(facts)
 table={};admitted=[]
 for role in ['prefix','monthly_extension']:
  ref=record['monthly_inputs'][role]
  raw=read(ref);admitted.append(ref)
  for row in pq.read_table(pa.BufferReader(raw)).to_pylist():
   key=(row['permaticker'],row['month'])
   if key in wanted:assert key not in table;table[key]=row
 expected=[]
 # Independent source-law projection of raw admitted facts, before gate outputs exist.
 for fact in facts:
  n,m=fact['native'],fact['month'];row=table.get((n,m));signal=now(fact['signal_available_at']);q=fact['own_qualification'];assert q['state']==1 and timely(q['known_at'],signal);assert fact['input_bundle']==record['monthly_input_ready']
  target=fact['target_observation'];complete=fact['prefix_complete'] is True;age=fact['observed_prefix_count'];age_ok=complete and type(age) is int and age>=1 and timely(fact.get('latest_input_available_at'),signal)
  if target=='CONFIRMED_NO_OBSERVATION':assert row is None and complete and timely(fact.get('latest_input_available_at'),signal);decision,reason='EXCLUDE','NO_OBSERVED_TARGET_MONTH'
  else:
   assert target=='OBSERVED' and row is not None;assert row['endpoint_source_row_id']==fact['target_input_ordinal'];assert row['vendor_observed_month_count']==age
   v=row['last_observed_closeunadj'];bits=row['endpoint_field_issue_mask'];price_ok=type(bits) is int and bits&832==0 and row['nominal_price_quality_ready'] is True and type(v) in (int,float) and math.isfinite(v) and v>0 and timely(row['assumed_available_at'],signal)
   if age_ok and age<12:decision,reason='EXCLUDE','EXCLUDED_AGE_LT12'
   elif price_ok and abs(v)<5:decision,reason='EXCLUDE','EXCLUDED_ABS_NOMINAL_LT5'
   elif age_ok and price_ok:decision,reason='PASS','OWN_SOURCE_FILTERS_PASS_REFERENCE_NOT_EVALUATED'
   else:decision,reason='HELD',None
  expected.append(dict(native=n,month=m,decision=decision,reason=reason))
 with (HERE/'EXPECTED.json').open('x') as f:json.dump(dict(status='INDEPENDENT_RAW_FACT_SOURCE_FILTER_EXPECTED_BEFORE_GATE',cases=expected,inputs=[record['firmage_fact_partition'],*admitted],formal_credit=0),f,ensure_ascii=False)
 counts=Counter();reasons=Counter();latest=None
 with gzip.open(HERE/'CANDIDATES.jsonl.gz','xt') as out:
  for fact,want in zip(facts,expected,strict=True):
   row=table.get((fact['native'],fact['month']));r=evaluate(**adapt(fact,row,fact_artifact=record['firmage_fact_partition'],monthly_artifact=admitted[0] if fact['month']<='2020-12' else admitted[1]));assert r['pre_filter_decision']==want['decision']
   if want['reason'] is not None:assert r['pre_filter_reason']==want['reason']
   assert r['qcut_calls']==r['momentum_calls']==r['return_zero_fill_calls']==0 and not r['factor_state_certified'] and not r['accepted_or_posted']
   if r['latest_required_at']:assert now(r['latest_required_at'])<=now(r['signal_available_at'])
   counts[r['pre_filter_decision']]+=1;reasons[r['pre_filter_reason']]+=1;out.write(json.dumps(r,ensure_ascii=False,separators=(',',':'),default=timestamp_only)+'\n')
 result=dict(status='REAL_BUCKET_OWN_PRE_FILTER_CANDIDATES_MATCH_INDEPENDENT_RAW_FACT_EXPECTED_NOT_FINAL_FACTOR',keys=len(facts),counts=dict(counts),reasons=dict(reasons),expected=pin(HERE/'EXPECTED.json'),candidates=pin(HERE/'CANDIDATES.jsonl.gz'),source_ready=pin(SOURCE/'READY.json'),final_factor_values_computed=0,qcut_calls=0,momentum_calls=0,null_zero_fill_calls=0,qualification_recomputed=False,formal_credit=0,all_factor_states_certified=False,efficacy_authorized=False,effects=False)
 with (HERE/'RESULT.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items() if k not in ['expected','candidates','source_ready']},ensure_ascii=False))
if __name__=='__main__':raise SystemExit('Use owned per-bucket native supervisor')
