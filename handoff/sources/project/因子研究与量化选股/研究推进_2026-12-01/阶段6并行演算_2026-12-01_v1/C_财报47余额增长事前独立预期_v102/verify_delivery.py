"""Read back the owned C102 delivery and freeze its manifest without reopening an input."""
import gzip
import hashlib
import json
from collections import Counter
from datetime import datetime
from fractions import Fraction
from pathlib import Path

H=Path(__file__).resolve().parent
def read(path):
    return json.loads((H/path).read_bytes())
def rows(path):
    with gzip.open(H/path,'rt',encoding='utf-8') as file:
        yield from map(json.loads,file)
def pin(path):
    payload=path.read_bytes()
    return dict(path=str(path),bytes=len(payload),sha256=hashlib.sha256(payload).hexdigest())
def write(name,value):
    with (H/name).open('x') as file:
        json.dump(value,file,ensure_ascii=False,indent=2)
        file.write('\n')

ready=read('CODE_READY.json')
expected=read('EXPECTED_READY.json')
staged=read('actual_prepared/INPUT_CHECKPOINT.json')
ledger=[
    json.loads(line) for line in (H/'actual_prepared/prepared_read_ledger.ndjson').read_text().splitlines()]
inputs={p['path']:p for p in ready['inputs']}
assert all(len(group)==2 and [x['event'] for x in group]==['STARTED','RETURNED']
           for group in zip(ledger[::2],ledger[1::2],strict=True))
assert len(ledger)==1418
assert len({item['path'] for item in ledger[::2]}) == 709
for start,end in zip(ledger[::2],ledger[1::2],strict=True):
    assert start['path']==end['path'] and start['role']==end['role']
    expected_input=inputs[end['path']]
    assert end['bytes_read']==expected_input['bytes'] and end['observed_sha256']==expected_input['sha256']
assert sum(end['bytes_read'] for end in ledger[1::2])==staged['encoded_bytes']==350760923

reports=list(rows('actual_prepared/sample_rows.ndjson.gz'))
field_set=set(ready['numeric_fields'])
assert len(reports)==1339 and len({r['fact']['parquet_physical_ordinal'] for r in reports})==1339
assert len(field_set)==30
for r in reports:
    f,q,e=(r[k] for k in ('fact','quality','evidence'))
    assert f['parquet_physical_ordinal']==q['parquet_physical_ordinal']==e['parquet_physical_ordinal']
    assert field_set<=f.keys() and field_set<=q.keys() and {'domain__'+k for k in field_set}<=q.keys()
    assert e['actual_available_at'] is e['actual_published_at'] is None

states=Counter()
keys=set()
by_source={}
for row in rows('expected_rows.ndjson.gz'):
    key=tuple(row[k] for k in ('security_id','source_id','period_id','component_id'))
    assert key not in keys
    keys.add(key)
    state=row['state']
    states[state]+=1
    by_source.setdefault(row['source_id'],Counter())[state]+=1
    assert row['actual_published_at'] is row['actual_available_at'] is None
    if state=='FINITE':
        assert str(Fraction(row['raw_exact']))==row['raw_exact']
        assert datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at'])
    else:
        assert state in ('HELD','SOURCE_NULL') and row['raw_exact'] is None
sample=ready['sample']
assert keys=={(f'SHARADAR:{sid}',source,sample['period'],'raw_exact')
              for sid in sample['native_ids'] for source in sample['sources']}
assert states==expected['states'] and by_source==expected['source_states']
assert all((H/name).read_text().strip()=='0' for name in ('input_native.exit','oracle_native.exit'))
assert expected['result']==pin(H/'expected_rows.ndjson.gz')
assert expected['checkpoint']==pin(H/'actual_prepared/INPUT_CHECKPOINT.json')
for control in [*ready['code_pins'],ready['public_test']]:
    assert pin(Path(control['path']))==control
write('native_execution.json',dict(
    tool='functions.exec → exec_command / write_stdin',unified_pty=2148,
    native_command_start_chunk='278f48',native_observed_terminal_chunk='7916c7',
    input_pid=staged['native_pid'],oracle_pid=expected['pid'],input_exit=0,oracle_exit=0,unified_exit=0,
    input_peak_rss_bytes=staged['rss_peak_bytes'],oracle_peak_rss_bytes=expected['rss_peak_bytes'],
    control_bound_bytes=ready['conservative_code_control_bytes'],decoded_arrow_cumulative_bytes=staged['projected_arrow_bytes_cumulative'],
    complete_report_rows=len(reports),states=states,prepared_objects=709,prepared_bytes=staged['encoded_bytes'],
    old_producer_result_reads=0,original_source_reads=0,effects=False,
    readback=dict(keys=len(keys),source_states=len(by_source),shared_amount_fields=len(field_set))))
files={str(path.relative_to(H)):pin(path) for path in sorted(H.rglob('*')) if path.is_file()}
write('delivery_manifest.json',dict(status='C102_PRESPECIFIED_INDEPENDENT_EXPECTATIONS_AND_SAMPLE_CACHE_FROZEN',
    members=files,component_count=len(keys),source_count=len(by_source),result_file='EXPECTED_READY.json',
    original_source_reads=0,producer_result_reads=0,effects=False))
print(json.dumps(dict(manifest=pin(H/'delivery_manifest.json'),members=len(files),states=states),ensure_ascii=False))
