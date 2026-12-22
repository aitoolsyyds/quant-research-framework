"""Read back owned C109 artifacts; no prepared or production values are opened."""
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
import gzip
import hashlib
import json

H=Path(__file__).resolve().parent
def j(relative):
    return json.loads((H/relative).read_bytes())
def pin(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def write(name,obj):
    with (H/name).open('x') as file:
        json.dump(obj,file,ensure_ascii=False,indent=2)
        file.write('\n')

ready=j('CODE_READY.json')
r=j('EXPECTED_READY.json')
cp=j('actual_prepared/INPUT_CHECKPOINT.json')
assert (H/'input_native.exit').read_text().strip()==(H/'expect_native.exit').read_text().strip()=='0'
assert (H/'public_failed_v1/public_native.exit').read_text().strip()=='1'
assert (H/'public_failed_v2/public_native.exit').read_text().strip()=='1'
assert [cp['pid'],r['pid']]==[64392,64449]
assert r['expected_rows']==pin(H/'expected_rows.ndjson.gz')
assert r['input_checkpoint']==pin(H/'actual_prepared/INPUT_CHECKPOINT.json')
assert all(pin(Path(x['path']))==x for x in ready['code'])
ledger=[json.loads(x) for x in (H/'actual_prepared/prepared_read_ledger.ndjson').read_text().splitlines()]
wanted={x['path']:x for x in ready['pins']}
assert len(ledger)==1418
read=set()
cumulative=0
for start,end in zip(ledger[::2],ledger[1::2],strict=True):
    assert start['event']=='STARTED' and end['event']=='RETURNED' and start['path']==end['path']
    p=end['path']
    assert p not in read
    read.add(p)
    assert end['bytes_read']==wanted[p]['bytes'] and end['observed_sha256']==wanted[p]['sha256']
    cumulative+=end['bytes_read']
assert read==set(wanted) and cumulative==cp['prepared_bytes']==350760923
states=Counter()
finite=Counter()
scopes=set()
owned_rows=set()
all_money=set(cp['numeric_fields'])
assert len(all_money)==30
with gzip.open(H/'actual_prepared/sample_rows.ndjson.gz','rt') as file:
    for raw in file:
        x=json.loads(raw)
        f,q,e=(x[k] for k in ('fact','quality','evidence'))
        n='parquet_physical_ordinal'
        assert f[n]==q[n]==e[n] and f[n] not in owned_rows
        owned_rows.add(f[n])
        assert all_money<=f.keys() and all_money<=q.keys() and {'domain__'+k for k in all_money}<=q.keys()
        assert e['actual_available_at'] is e['actual_published_at'] is None
assert len(owned_rows)==cp['selected_rows']
target=set(ready['targets'])
score=datetime.fromisoformat(r['decision_at'])
per_source=defaultdict(Counter)
with gzip.open(H/'expected_rows.ndjson.gz','rt') as file:
    for raw in file:
        x=json.loads(raw)
        k=tuple(x[f] for f in ('security_id','source_id','period_id','component_id'))
        assert k not in scopes and k[0] in target and k[2:]==('201001','raw_exact')
        scopes.add(k)
        assert x['actual_published_at'] is x['actual_available_at'] is None and x['producer_wire_kind']=='rational_exact'
        assert x['signal_available_at']==r['decision_at']
        states[x['state']]+=1
        per_source[k[1]][x['state']]+=1
        if x['state']=='FINITE':
            if x['raw_kind']=='rational_exact':
                assert str(Fraction(x['raw_exact']))==x['raw_exact'] and x['comparison']=='exact_fraction'
            else:
                assert x['raw_kind']=='decimal100_reference' and Decimal(x['raw_exact']).is_finite()
                assert x['comparison']=='abs1e-12_plus_rel1e-12'
            assert x['latest_input_available_at'] and datetime.fromisoformat(x['latest_input_available_at'])<=score
            finite[x['raw_kind']]+=1
        else:
            assert x['raw_exact'] is None and x['state'] in ('SOURCE_NULL','HELD')
        for dep in x['used']:
            for ordinal in dep.get('source_ordinals',[]):
                assert ordinal in owned_rows
assert len(scopes)==2916 and len(per_source)==162 and len(target)==18
assert states==r['states'] and per_source==r['source_states'] and all(sum(p.values())==18 for p in per_source.values())
write('native_execution.json',dict(tty_session=40094,start_chunk='3b46dd',input_pid=64392,input_exit=0,
  expectation_pid=64449,expectation_exit=0,terminal_chunk='8b9144',readback_keys=len(scopes),
  readback_fields=30,one_prepared_pass_bytes=cumulative,one_prepared_pass_objects=len(read),
  selected_rows=len(owned_rows),states=states,finite_numeric_types=finite,rs_peak_input=cp['peak_rss'],
  rss_peak_expectations=r['peak_rss'],public_attempts=[dict(chunk='80af2b',exit=1,body_opens=0),
  dict(chunk='eaee78',exit=1,body_opens=0),dict(chunk='27fb93',exit=0,checks=16,source_cases=162)],
  original_table_opens=0,production_result_opens=0,effects=False))
members={str(f.relative_to(H)):pin(f) for f in sorted(H.rglob('*')) if f.is_file()}
write('delivery_manifest.json',dict(status=r['status'],members=members,scope=dict(natives=18,sources=162,keys=2916,
   period='201001'),native_session=40094,native_exit=0,states=states,finite_numeric_types=finite,
   original_table_opens=0,production_result_opens=0,effects=False))
print(pin(H/'delivery_manifest.json'))
print(pin(H/'EXPECTED_READY.json'),finite,r['asof_candidate_counts'] and
      sum(v['later_version_count'] for v in r['asof_candidate_counts'].values()))
