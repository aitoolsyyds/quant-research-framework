"""D74-compatible cache frame verification independent of producer rules."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

MASKS={'open':897,'high':898,'low':900,'close':776,'closeadj':800,'closeunadj':832,'volume':784}
LOCAL_DATES=(np.datetime64('1997-12-31','D').astype(int),np.datetime64('2025-12-31','D').astype(int))
CLOCK_FIELDS=('published_at','available_at','ordinary_observation_ready')


def raw(array, dtype=None):
    a=array.cast(dtype) if dtype is not None else array
    return a.to_numpy(zero_copy_only=False)


def frame_digest(table):
    """Independently serialize the published A68 full Arrow-frame hash contract."""
    digest=sha256()
    for j,field in enumerate(table.schema):
        col=table.column(j).combine_chunks()
        present=raw(col.is_valid())
        digest.update(json.dumps([field.name,str(field.type),len(col)],ensure_ascii=False).encode()+b'\n')
        digest.update(np.packbits(~present,bitorder='little').tobytes())
        if pa.types.is_string(field.type) or pa.types.is_large_string(field.type):
            digest.update(json.dumps(col.to_pylist(),ensure_ascii=False,separators=(',',':')).encode())
        else:
            if pa.types.is_timestamp(col.type):
                col=col.cast(pa.int64())
            elif pa.types.is_date32(col.type):
                col=col.cast(pa.int32())
            fill=False if pa.types.is_boolean(col.type) else 0
            canonical=raw(pc.if_else(col.is_valid(),col,pa.scalar(fill,type=col.type)))
            digest.update(canonical.tobytes())
        digest.update(b'\n')
    return digest.hexdigest()


def listed_schema(schema):
    return [dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in schema]


def require(ok, reason):
    if not ok:raise ValueError(reason)


def compare_frame(t, bucket, record, native, candidate_ids, original_ranges, carrier_range, sessions, closes):
    """Check structure and clocks, role quality, and both physical location axes."""
    n=raw(t['native_security_id'])
    d=raw(t['date'],pa.int32())
    src=raw(t['source_row_id'])
    cr=raw(t['carrier_physical_ordinal'])
    pg=raw(t['original_row_group'])
    po=raw(t['original_row_offset'])
    rr=raw(t['carrier_row_group'])
    ro=raw(t['carrier_row_offset'])
    ns=raw(t['source_namespace_id'])
    keys=('native_security_id','date','source_row_id','carrier_physical_ordinal','original_row_group','original_row_offset',
          'carrier_row_group','carrier_row_offset','source_namespace_id','field_issue_mask','assumed_available_at')
    require(all(not t[k].null_count for k in keys),'nonnullable semantic key or clock')
    require(len(t)>0 and len(t)==record['rows'] and native in candidate_ids and native%64==bucket
            and np.all(n==native) and np.all(np.diff(d)>0) and d[0]>=LOCAL_DATES[0] and d[-1]<=LOCAL_DATES[1],
            'native frame dates or membership')
    if 'day_start' in record:
        require(str(np.datetime64(int(d[0]),'D'))==record['day_start'] and
                str(np.datetime64(int(d[-1]),'D'))==record['day_end'],'frame date summary')
    require(np.all(ns==1) and np.all(rr==carrier_range['row_group']) and
       np.all((ro>=0)&(ro<carrier_range['rows'])) and np.array_equal(cr,carrier_range['start']+ro),'typed-bucket carrier locators')
    start,size=original_ranges
    require(np.all((pg>=0)&(pg<len(start))) and np.all((po>=0)&(po<size[pg]))
            and np.array_equal(src,start[pg]+po),'original source locators')
    require(all(t[k].null_count==len(t) for k in CLOCK_FIELDS),'actual and ordinary fields must stay NULL')
    ix=np.searchsorted(sessions,d)
    require(np.all(ix+1<len(sessions)) and np.array_equal(sessions[ix],d)
          and np.array_equal(raw(t['assumed_available_at'],pa.int64()),closes[ix+1]),'own observation next model session')
    mask=raw(t['field_issue_mask'])
    qc=Counter()
    for f,bit in MASKS.items():
        got=raw(t[f+'_purpose_quality_ready'])
        require(np.array_equal(got,(mask&bit)==0),'purpose quality '+f)
        v=raw(t[f])
        values=raw(t[f].combine_chunks().is_valid())
        domain=t[f+'_domain_ready']
        wanted=np.isfinite(v)&((v>=0) if f=='volume' else (v>0))
        has=raw(domain.combine_chunks().is_valid())
        require(np.array_equal(has,values) and np.array_equal(raw(domain)[has],wanted[has]),'domain state '+f)
        qc[f+'_null']=int((~values).sum())
        qc[f+'_quality_blocked']=int(((mask&bit)!=0).sum())
        qc[f+'_domain_invalid_nonnull']=int((values&~wanted).sum())
    qc['zero_volume']=int((raw(t['volume'])==0).sum())
    require(frame_digest(t)==record['hash'],'full frame bits, NULL mask, row order or field order')
    return (n,d,src,cr),qc


def scan_verified_shard(payload, commit, entry, bucket, schema, candidates, original_ranges, carrier_range, sessions, closes):
    """Decode each native Parquet frame exactly once off the already verified buffer."""
    pf=pq.ParquetFile(pa.BufferReader(payload),pre_buffer=False)
    require(listed_schema(pf.schema_arrow)==schema,'full cache Arrow schema')
    records=commit['records']
    by_group={v['cache_row_group']:(int(n),v) for n,v in records.items()}
    require(len(records)==len(by_group)==pf.num_row_groups and set(by_group)==set(range(pf.num_row_groups)),
            'unbound native row groups')
    nums=Counter()
    axes=[[],[],[],[]]
    for i,(native,record) in sorted(by_group.items()):
        t=pf.read_row_group(i,use_threads=False)
        packed,counts=compare_frame(t,bucket,record,native,candidates,original_ranges,carrier_range,sessions,closes)
        require(any((w['source_group'],w['cache_row_group'],w['rows'],w['hash'])==
              (commit['source_group'],i,record['rows'],record['hash'])
              for w in entry['observations'][str(native)]['windows']),'frame index must bind row count and hash')
        for lane,val in zip(axes,packed,strict=True):lane.append(val)
        nums.update(counts)
        nums.update(decoded_arrow=t.nbytes,rows=len(t),frames=1)
    require(nums['rows']==commit['rows']==pf.metadata.num_rows,'total shard row count')
    return dict(nums,encoded_bytes=len(payload),opens=1),[np.concatenate(x) for x in axes]
