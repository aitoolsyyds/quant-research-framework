from pathlib import Path
from datetime import datetime,timezone
from fractions import Fraction
from collections import Counter
import hashlib,json,gzip,time,os
import pyarrow as pa
import pyarrow.parquet as pq
C=Path(__file__).resolve().parent
B=C.parent.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
D=B/'C_PRICE188桶00恢复演算_v94';P=B/'C_PRICE188正式首批准备_v92'
t0=time.monotonic();m=json.loads((D/'delivery_manifest.json').read_text());buffers={}
for name,e in m['files'].items():
 raw=(D/name).read_bytes();assert len(raw)==e['bytes'] and hashlib.sha256(raw).hexdigest()==e['sha256'];buffers[name]=raw
result=json.loads(buffers['run1/result.json']);phase=result['phase0'];raw=Path(phase['path']).read_bytes();assert len(raw)==phase['bytes'] and hashlib.sha256(raw).hexdigest()==phase['sha256'];oracle=json.loads(raw)
assert phase['sha256']==json.loads(buffers['pre_run_freeze.json'])['original_oracle_sha256']
window=pq.read_table(pa.BufferReader(buffers['run1/window.parquet'])).to_pylist();by_cell={};by_ordinal={}
for row in window:
 key=(row['native_security_id'],row['date'].isoformat());assert key not in by_cell;by_cell[key]=row
 loc=(row['original_row_group'],row['original_row_offset'],row['source_row_id']);assert loc not in by_ordinal;by_ordinal[loc]=row
scope=json.loads((P/'scope_and_readplan.json').read_text());targets=set(next(x for x in scope['cache_buckets'] if x['bucket']==0)['targets'][i]['native'] for i in range(40))
expected={(n,s['source_id'],comp) for n in targets for s in scope['sources'] for comp in s['components']};seen={};states=Counter();loccount=0;absent=0
score=datetime.fromisoformat(scope['date_axis']['signal_at'])
for name,blob in buffers.items():
 if not name.startswith('run1/') or not name.endswith('.jsonl.gz'):continue
 for line in gzip.decompress(blob).splitlines():
  r=json.loads(line);key=(r['native_security_id'],r['source_id'],r['component_id']);assert key not in seen;seen[key]=r
  assert r['origin']=='REAL' and r['signal_available_at']==scope['date_axis']['signal_at']
  if r['latest_input_available_at'] is not None:assert datetime.fromisoformat(r['latest_input_available_at'])<score
  states[r['status']]+=1
  for loc in r['dependency_locators']:
   s=loc.split(':')
   if s[1]=='P':
    assert len(s)==6 and s[0]=='B54_REAL';row=by_ordinal[tuple(map(int,s[2:5]))]
    assert row['native_security_id']==r['native_security_id'] and s[-1] in ['open','high','low','close','closeadj','closeunadj','volume']
    assert datetime.fromisoformat(row['assumed_available_at'].isoformat())<score;loccount+=1
   else:assert s[1]=='ABSENT';absent+=1
assert set(seen)==expected and len(seen)==8360 and states=={'FINITE':8358,'SOURCE_NULL':2}
maxerr=0;numeric=0;cells=0
for stock in oracle['refs']:
 n=stock['native'];ref=next(x for x in stock['refs'] if x['source_id']=='TALIB::SMA');cs=ref['cells'];assert len(cs)==30
 vals=[]
 for cell in cs:
  row=by_cell[n,cell['date']];v=float.fromhex(cell['value_hex']);assert cell['state']=='VALID' and row['close']==v
  assert cell['locator']==[row['source_namespace_id'],row['original_row_group'],row['original_row_offset'],row['source_row_id']]
  vals.append(Fraction.from_float(v));cells+=1
 exact=sum(vals,Fraction())/30;assert exact==Fraction(*ref['expected'])
 out=seen[n,'TALIB::SMA','outReal'];assert out['status']=='FINITE';err=abs(out['raw']-float(exact));assert err<=1e-12+1e-10*abs(float(exact));maxerr=max(maxerr,err);numeric+=1
assert numeric==40 and cells==1200
r={'at':datetime.now(timezone.utc).isoformat(),'status':'PASS_C94_ALL8360_KEYS_LOCATORS_CLOCKS_AND_ROOT40_LITERAL_SMA','keys':8360,'sources':188,'components':209,'targets':40,'states':dict(states),'physical_leaf_occurrences_checked':loccount,'absent_leaf_occurrences':absent,'root_independent_numeric_cases':numeric,'literal_cells_checked':cells,'max_abs_sma_error':maxerr,'C94_other10_cases_selfcheck_only':True,'all188_independent_numeric_derivation_claim':False,'manifest_members_checked':len(buffers),'prior_oracle_binding_preserved':True,'native_pid':37282,'native_exit':0,'root_original_or_parent_cache_reads':0,'root_owned_checkpoint_rows':len(window),'elapsed_seconds':time.monotonic()-t0,'root_pid':os.getpid(),'efficacy':False}
(C/'C94技术188首完整桶中控独立验收_v1.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps(r,ensure_ascii=False))
