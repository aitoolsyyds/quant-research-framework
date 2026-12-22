"""Small data checkpoint for the clipped windows, with a verified round-trip."""
from hashlib import sha256
from pathlib import Path
import json
import os
import struct
import pyarrow as pa
import pyarrow.parquet as pq

FIELDS=('open','high','low','close','closeadj','closeunadj','volume')
KEYS=('native_security_id','date','source_namespace_id','source_row_id','original_row_group',
      'original_row_offset','field_issue_mask','assumed_available_at','published_at','available_at')
COLUMNS=KEYS+FIELDS+tuple(f+s for f in FIELDS for s in ('_purpose_quality_ready','_domain_ready'))

def row_digest(rows):
    relevant=[]
    for r in rows:
        vals=[]
        for k in COLUMNS:
            v=r[k]
            vals.append(struct.pack('>d',v).hex() if isinstance(v,float) else v.isoformat() if hasattr(v,'isoformat') else v)
        relevant.append(vals)
    return sha256(json.dumps(relevant,separators=(',',':'),allow_nan=False).encode()).hexdigest()

def describe(payload):
    return [dict(native=n,rows=len(payload[n]),digest=row_digest(payload[n])) for n in sorted(payload)]

def save(root,payload,binding):
    schema=pa.schema([('native_security_id',pa.int64()),('date',pa.date32()),('source_namespace_id',pa.uint8()),
        ('source_row_id',pa.int64()),('original_row_group',pa.int32()),('original_row_offset',pa.int64()),
        ('field_issue_mask',pa.uint16()),*( (k,pa.timestamp('ns',tz='UTC')) for k in KEYS[-3:]),
        *((k,pa.float64()) for k in FIELDS),*((k,pa.bool_()) for k in COLUMNS[len(KEYS)+len(FIELDS):])])
    flat=[{k:r[k] for k in COLUMNS} for n in sorted(payload) for r in payload[n]]
    table=pa.Table.from_pylist(flat,schema=schema)
    buf=pa.BufferOutputStream()
    pq.write_table(table,buf,compression='zstd')
    b=buf.getvalue().to_pybytes()
    if len(b)>12<<20:
        raise ValueError('C94_WINDOW_CHECKPOINT_TOO_LARGE')
    out=root/'window.parquet'
    with out.open('xb') as f:
        f.write(b); f.flush(); os.fsync(f.fileno())
    manifest=dict(binding=binding,parquet=dict(bytes=len(b),sha256=sha256(b).hexdigest()),natives=describe(payload))
    with (root/'window_manifest.json').open('x') as f:
        json.dump(manifest,f,ensure_ascii=False,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
    # Check the exact serialized bytes before losing the in-memory input.
    verify(b,manifest)
    return manifest

def verify(data,manifest):
    info=manifest['parquet']
    if (len(data),sha256(data).hexdigest())!=(info['bytes'],info['sha256']):
        raise ValueError('C94_WINDOW_SHA')
    table=pq.read_table(pa.BufferReader(data),use_threads=False)
    if tuple(table.column_names)!=COLUMNS:
        raise ValueError('C94_WINDOW_SCHEMA')
    values={d['native']:[] for d in manifest['natives']}
    for r in table.to_pylist():
        values[r['native_security_id']].append(r)
    if describe(values)!=manifest['natives']:
        raise ValueError('C94_WINDOW_ROUNDTRIP')
    return values

def load(root,binding):
    manifest=json.loads((root/'window_manifest.json').read_bytes())
    if manifest['binding']!=binding:
        raise ValueError('C94_WINDOW_INPUT_BINDING')
    return verify((root/'window.parquet').read_bytes(),manifest),manifest
