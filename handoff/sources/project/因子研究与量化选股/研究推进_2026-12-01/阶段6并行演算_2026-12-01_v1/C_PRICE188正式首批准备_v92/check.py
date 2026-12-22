from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import importlib.util
import json
import math
import os
from pathlib import Path
import resource
import sys

import pyarrow as pa

import bridge

home=Path(__file__).resolve().parent
n=home.parent
plan=json.loads((home/'scope_and_readplan.json').read_bytes())
b56=n/'B_PRICE265真实拼接修复_v56'
man=(b56/'delivery_manifest.json').read_bytes()
assert sha256(man).hexdigest()=='731244de182473bbfaf91db3838b515fd603ab4bbecba75dc9f1779cda34d46d'
pin=next(x for x in json.loads(man)['files'] if x['relative_path']=='price_native.py')
p=b56/pin['relative_path']
source=p.read_bytes()
assert (len(source),sha256(source).hexdigest())==(pin['bytes'],pin['sha256'])
spec=importlib.util.spec_from_file_location('_c92_frozen_b56',p)
module=importlib.util.module_from_spec(spec)
sys.modules[spec.name]=module
exec(compile(source,str(p),'exec'),vars(module))
pa.set_cpu_count(2)
pa.set_io_thread_count(2)
api=module.NativeAPI(module.FIXTURE)

keys=tuple(r['source_id'] for r in plan['sources'])
end=date.fromisoformat(bridge.DAY)
z=lambda d:datetime.combine(d,datetime.min.time(),tzinfo=timezone.utc).replace(hour=21)
ds=[end-timedelta(days=i) for i in reversed(range(290)) if (end-timedelta(days=i)).weekday()<5][-200:]
cal=[]
rows=[]
fields=('open','high','low','close','closeadj','closeunadj','volume')
for i,d in enumerate(ds):
    ready=ds[i+1] if i+1<len(ds) else date(2021,1,4)
    cal.append(dict(date=d.isoformat(),close_at=z(d).isoformat(),ready_at=z(ready).isoformat()))
    close=70.0+i/8+(i%9)/4
    vs=(close-1,close+2,close-3,close,close*1.25,close*.875,float(0 if i==20 else 500+i))
    r=dict(date=d,native_security_id=90123,source_namespace_id=1,original_row_group=6,
           original_row_offset=i,source_row_id=1000+i,published_at=None,available_at=None,
           assumed_available_at=z(ready),field_issue_mask=0)
    for f,v in zip(fields,vs,strict=True):
        r.update({f:v,f+'_purpose_quality_ready':True,f+'_domain_ready':True})
    rows.append(r)
prov=dict(origin=module.FIXTURE,snapshot='B54_FIXTURE_C92_PUBLIC',
          calendar_id='B54_FIXTURE_C92_PUBLIC_CLOCK',open_projection_sha='1'*64,base_supply_sha='2'*64)
def run(records):
    obs,op=bridge.cache_rows(records,90123,(ds[0].isoformat(),bridge.DAY),api,origin=module.FIXTURE)
    return bridge.calculate(api,90123,cal,obs,op,prov,{90123},keys,origin=module.FIXTURE)
print('STARTED C92 artificial',os.getpid(),flush=True)
out=run(rows)
by={(r['source_id'],r['component_id']):r for r in out}
assert len(by)==len(out)==209 and set(by)=={(r['source_id'],c) for r in plan['sources'] for c in r['components']}
assert all(r['origin']==module.FIXTURE and r['signal_available_at']==bridge.SCORE and
           r['observation_endpoint']==bridge.DAY and r['actual_published_at'] is None for r in out)
sma=next(r for r in out if r['source_id']=='TALIB::SMA')
assert abs(sma['raw']-math.fsum(r['close'] for r in rows[-30:])/30)<1e-12
assert all(r['latest_input_available_at'] is None or datetime.fromisoformat(r['latest_input_available_at'])<=
           datetime.fromisoformat(bridge.READY) for r in out)
short=[*rows[:-1],dict(rows[-1],open=None,open_domain_ready=None)]
changed=run(short)
nov={r['source_id']:r for r in changed if r['source_id'] in {'TALIB::SMA','QLIB::KMID'}}
assert nov['TALIB::SMA']['raw']==sma['raw'] and nov['QLIB::KMID']['raw'] is None
probe=dict(rows[-1],field_issue_mask=16,volume_purpose_quality_ready=False)
bridge.cache_rows([probe],90123,(ds[0].isoformat(),bridge.DAY),api,origin=module.FIXTURE)
checks=[]
for bad,msg in [(dict(rows[-1],source_namespace_id=2),'EXACT_NATIVE_BASE_FRAME_AND_WINDOW'),
                (dict(rows[-1],date=date(2021,1,4)),'EXACT_NATIVE_BASE_FRAME_AND_WINDOW'),
                (dict(rows[-1],high_purpose_quality_ready=False),'EXACT_CACHE_FIELD_MASK:high')]:
    try:
        bridge.cache_rows([bad],90123,(ds[0].isoformat(),bridge.DAY),api,origin=module.FIXTURE)
    except ValueError as e:
        assert str(e)==msg
        checks.append(msg)
    else:
        raise AssertionError(msg)
for origin,ids,source_ids,msg in [('REAL',{90123},keys,'NATIVE_ORIGIN_MISMATCH'),
                                  (module.FIXTURE,{5},keys,'NOT_IN_EXACT_ENDPOINT_POOL'),
                                  (module.FIXTURE,{90123},keys[:-1]+('TALIB::RSI',),'EXACT_FINITE_REGISTRY')]:
    try:
        bridge.calculate(api,90123,cal,{}, {},prov,ids,source_ids,origin=origin)
    except ValueError as e:
        assert str(e)==msg
        checks.append(msg)
    else:
        raise AssertionError(msg)
import pyarrow.parquet as pq
# Exercise one real Parquet API path with two in-memory artificial native frames.
dest=pa.BufferOutputStream()
table=pa.Table.from_pylist(rows[-2:])
with pq.ParquetWriter(dest,table.schema) as w:
    w.write_table(table.slice(0,1))
    w.write_table(table.slice(1,1))
body=dest.getvalue().to_pybytes()
def frame_digest(table):
    return sha256(repr(table.to_pylist()).encode()).hexdigest()
part=dict(path='ARTIFICIAL_CACHE_ONLY',bytes=len(body),sha256=sha256(body).hexdigest())
bucket=dict(targets=[dict(native=90123,start=bridge.DAY,end=bridge.DAY,frames=[[6,0],[6,1]])],
            parts=[dict(pin=part,frames=[dict(native=90123,source_group=6,cache_rg=i,rows=1,
                                            frame_hash=frame_digest(table.slice(i,1))) for i in range(2)])])
reads=[]
def read(pin):
    reads.append(pin['path'])
    return body
loaded=bridge.load_bucket(bucket,read,frame_digest)
assert reads==['ARTIFICIAL_CACHE_ONLY'] and loaded=={90123:[rows[-1]]}
bucket['parts'][0]['frames'][1]['frame_hash']='0'*64
try:
    bridge.load_bucket(bucket,read,frame_digest)
except ValueError as e:
    assert str(e)=='CACHE_FRAME_HASH_OR_AXIS_MISMATCH'
    checks.append(str(e))
else:
    raise AssertionError('changed frame digest')
report=dict(pid=os.getpid(),exit=0,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    artificial_complete_keys=len(out),artificial_sources=len(keys),artificial_sma=sma['raw'],
    public_refused=checks,real_quote_opens=0,real_factor_calls=0,labels=0,effects=0)
(home/'test_result.json').write_text(json.dumps(report,indent=2)+'\n')
print(report,flush=True)
