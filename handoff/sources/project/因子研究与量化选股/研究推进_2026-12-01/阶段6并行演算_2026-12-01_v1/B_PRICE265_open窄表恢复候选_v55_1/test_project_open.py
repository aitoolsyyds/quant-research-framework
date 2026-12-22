"""Test actual Parquet byte fencing, logical filtering, and completion with generated data."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import struct
from types import ModuleType

import pyarrow as pa
import pyarrow.parquet as pq
import project_open as p

out=p.H/'artificial_checks'
out.mkdir()
a34=ModuleType('_only_b55_guard')
a34.__file__=str(p.A34)
raw=p.A34.read_bytes()
assert sha256(raw).hexdigest()==p.A34_SHA
exec(compile(raw,str(p.A34),'exec'),vars(a34))
q=out/'typed_fixture.parquet'
s=out/'cache_fixture.parquet'
d0,d1,d2=map(date.fromisoformat,['2020-12-29','2020-12-30','2020-12-31'])
nan=struct.unpack('>d',bytes.fromhex('7ff8000000000055'))[0]
t=pa.table(dict(date=pa.array([d0,d0,d1,d2,d1,d2],type=pa.date32()),
                source_row_id=[21,22,23,24,25,26],permaticker=[101,202,101,101,202,202],
                open=pa.array([7.0,8.0,None,nan,1.0,-0.0],type=pa.float64()),
                forbidden_close=[99.,98.,97.,96.,95.,94.]))
pq.write_table(t,q,row_group_size=3,compression='zstd')
cache=t.select(['permaticker','date','source_row_id','forbidden_close']).rename_columns(
    ['native_security_id','date','source_row_id','forbidden_close'])
pq.write_table(cache,s,row_group_size=3,compression='zstd')
md=pq.read_metadata(q)
ranges={101:(d1,d2),202:(d2,d2)}
spec=dict(path=str(q),rows=6,row_groups=2,bytes=q.stat().st_size,mtime_ns=q.stat().st_mtime_ns)
groups=[dict(row_group=i,rows=3,chunks=p.group_chunks(md,i,p.SOURCE_COLS),usable_native_ids=[101,202]) for i in range(2)]
plan={'files':[dict(source=spec,row_groups=groups)]}
metadata=dict(parquet={'bytes':s.stat().st_size},row_counts={'selected':6},parquet_output_row_groups=2)
public=out/'public_metadata_check'
public.mkdir()
public_rec=p.Records(public)
_, _, actual_parent=p.bind_public(public_rec)
public_rec.log.close()
assert p.declared_cache_groups(actual_parent)==1314
assert actual_parent['row_counts']['selected']==46114
for wrong in ([0,1], True, 0, '1314'):
    try:
        p.declared_cache_groups(dict(parquet_output_row_groups=wrong))
    except ValueError as exc:
        assert str(exc)=='B51_CACHE_ROW_GROUP_COUNT_CONTROL_SCHEMA'
    else:
        raise AssertionError('wrong control scalar kind accepted')
rec=p.Records(out)
counters=dict(source_footer=0,source_body=0,cache_physical=0,decoded_cache_keys=0,decoded=0)
ledger=dict(run_id='artificial-lifecycle-fixture',complete=False)
expected=p.cache_keys(a34,s,metadata,ranges,rec,counters)
assert expected=={(101,d1):23,(101,d2):24,(202,d2):26}
x=p.source_project(a34,plan,ranges,expected,rec,counters,ledger)
assert ledger==dict(run_id='artificial-lifecycle-fixture',complete=True,selected=3)
assert x.schema==p.OPEN_SCHEMA and x['open'].null_count==1
values=x['open'].to_pylist()
assert values[0] is None and struct.pack('>d',values[1]).hex()=='7ff8000000000055'
assert struct.pack('>d',values[2]).hex()=='8000000000000000'
buf=pa.BufferOutputStream()
pq.write_table(x,buf,compression='zstd')
assert p.open_digest(x)==p.open_digest(pq.read_table(pa.BufferReader(buf.getvalue())))
events=[json.loads(row) for row in (out/'range_ledger.jsonl').read_text().splitlines()]
assert [r['rg'] for r in events if r['event']=='row_group' and r['kind']=='source']==[0,1]
assert [r['rg'] for r in events if r['event']=='row_group' and r['kind']=='cache']==[0,1]
for r in events:
    if r['event']=='read' and r['phase']=='BODY':
        f=md if r['kind']=='source' else pq.read_metadata(s)
        banned=p.group_chunks(f,r['rg'],['forbidden_close'])[0]
        assert r['offset']+r['bytes']<=banned['offset'] or banned['offset']+banned['compressed_bytes']<=r['offset']
rec.log.close()
# Artificial failure: an incorrect original ordinal cannot publish success.
out2=out/'wrong_key'
out2.mkdir()
rec2=p.Records(out2)
ledger2=dict(run_id='artificial-failed-completion',complete=True)
c2=dict(source_footer=0,source_body=0,cache_physical=0,decoded_cache_keys=0,decoded=0)
try:
    p.source_project(a34,plan,ranges,{**expected,(101,d1):999},rec2,c2,ledger2)
except ValueError as exc:
    assert 'SOURCE_NOT_EXACT_B51_NEEDED_KEY' in str(exc) and ledger2['complete'] is False
else:
    raise AssertionError('wrong key accepted')
finally:
    rec2.log.close()
# An unauthorized read goes through the same checked native range wrapper.
import io
m=p.meter_type(a34,lambda *_:None)(io.BytesIO(b'0123456789'),10,10,10)
m.seen=[];m.phase='BODY';m.ranges=[(2,4)];m.seek(4)
try:
    m.read(1)
except ValueError as exc:
    assert 'UNAUTHORIZED_BODY_RANGE' in str(exc)
else:
    raise AssertionError('unauthorized bytes accepted')
assert m.counts['BODY']==0
print(json.dumps(dict(state='PASS_ARTIFICIAL_SAME_RANGE_AND_JOIN_FUNCTIONS',selected=3,
    checks=['past_key_filter','exact_four_source_columns','exact_three_cache_columns',
      'no_unapproved_column_bytes','fresh_complete_after_all_groups',
      'actual_frozen_B51_group_count_integer_and_four_boundary_rejections','wrong_ordinal_stays_incomplete',
      'null_payload_nan_negative_zero_roundtrip','unauthorized_range_zero_bytes'],
    read_counts=counters,rss_bytes=p.rss(),pid=p.os.getpid())))
