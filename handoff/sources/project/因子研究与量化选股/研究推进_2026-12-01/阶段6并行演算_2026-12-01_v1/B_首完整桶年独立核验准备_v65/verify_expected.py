"""Read back the independent B65 oracle artifacts from exclusive storage."""
from collections import Counter
from datetime import datetime
from fractions import Fraction
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import gzip
import json
import math
import os
import resource
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from freeze_scope import H,wire,pin
from input_qa import CTX,PRICE,SAMPLE_SHA,bounded_output,require

OUT=H/'expected_v1'


def load(f):
    return json.loads(Path(f).read_bytes())


def read_exact(ref):
    p=Path(ref['path'])
    require(p.is_relative_to(H) and p.stat().st_size==ref['bytes'],'OWN_NARROW_CHECKPOINT_ONLY')
    raw=p.read_bytes()
    require(pin(p,raw)==ref,'EXACT_OWN_CHECKPOINT')
    return raw


def assert_scalar(row):
    value=row['raw_value']
    bits=row['raw_float64_bits']
    require(row['raw_kind']=='float64' and row['state'] in {'FINITE','SOURCE_NULL','HELD'},'DECLARED_SCALAR_TYPE_AND_STATUS')
    if row['state']=='FINITE':
        require(type(value) is float and math.isfinite(value) and bits==struct.pack('>d',value).hex(),'EXACT_FINITE_BITS')
        exact=row['raw_exact']
        if isinstance(exact,dict):
            q=Fraction(int(exact['numerator_hex'],16),int(exact['denominator_hex'],16))
            require(struct.pack('>d',float(q)).hex()==bits,'EXACT_FRACTION_HEX_ROUNDTRIP')
            return 1
        if isinstance(exact,str):
            q=Fraction(exact)
            require(float(q)==value,'EXACT_FRACTION_TEXT_VALUE')
            return 1
    else:
        require(value is None and bits is None and row['raw_exact'] is None,'NULL_OR_HELD_IS_NOT_ZERO')
    return 0


def main():
    receipt=load(OUT/'oracle_receipt.json')
    verified=load(CTX/'input_receipt.json')
    spec=load(H/'prespecified_sample1464.json')
    axes=load(H/'benchmark_axes.json')['monthly_axis']
    require(sha256(wire(spec['keys'])).hexdigest()==SAMPLE_SHA,'EXACT_SCOPE_BINDING')
    require(receipt['status']=='EXPECTED_RUN_COMPLETE_PENDING_LOCAL_READBACK','ORACLE_RUN_COMPLETE')
    raw=read_exact(verified['sample'])
    leaf_table=pq.ParquetFile(pa.BufferReader(raw)).read(columns=['native_security_id','date','source_namespace_id','carrier_physical_ordinal'],use_threads=False)
    coords={(r['source_namespace_id'],r['carrier_physical_ordinal']):(r['native_security_id'],r['date'].isoformat())
            for r in leaf_table.to_pylist()}
    require(len(coords)==verified['prepared_sample_rows'],'UNIQUE_SAMPLE_COORDS')
    ref={Path(x['path']).name:x for x in receipt['artifacts']}
    g=read_exact(ref['dependency_nodes.jsonl.gz'])
    by_hash={}
    for line in gzip.GzipFile(fileobj=BytesIO(g)):
        ident,atoms,literals=json.loads(line)
        physical=[]
        for code in atoms:
            carrier,field=divmod(code,8)
            ns,ordinal=divmod(carrier,1<<40)
            require((ns+1,ordinal) in coords and field<6,'PHYSICAL_LEAF_USES_SAMPLE_CARRIER_FIELD')
            physical.append(f'Q:{ns+1}:{ordinal}:{PRICE[field]}')
        decoded=sorted(physical+literals)
        require(len(set(decoded))==len(decoded) and ident==sha256(wire(decoded)).hexdigest() and ident not in by_hash,
                'UNIQUE_EXACT_NODE')
        by_hash[ident]=(len(decoded),[(ns,ordinal) for loc in physical for _,ns,ordinal,_ in [loc.split(':')]])
    require(len(by_hash)==receipt['nodes'],'DEPENDENCY_NODE_COUNT')
    art=read_exact(ref['expected_rows.jsonl.gz'])
    states=Counter()
    visited=set()
    seen=set()
    exact=0
    for line in gzip.GzipFile(fileobj=BytesIO(art)):
        r=json.loads(line)
        key=tuple(r['key'])
        period,n,source,component=key
        require(key not in seen and component=='raw' and r['origin']=='REAL','UNIQUE_REAL_ORACLE_SCALAR')
        seen.add(key)
        states[r['state']]+=1
        exact+=assert_scalar(r)
        approved=receipt['source_contracts'][source]
        require((r['source_version'],r['project_version'],r['parameters'],r['unit_basis'])==
                (approved['source_version'],approved['project_version'],approved['parameters'],approved['unit']),
                'EXPECTED_VERSION_PARAMETERS_UNIT')
        ready=datetime.fromisoformat(r['signal_available_at'])
        latest=None if r['latest_input_available_at'] is None else datetime.fromisoformat(r['latest_input_available_at'])
        require(ready==datetime.fromisoformat(axes[period]['score_at']) and (latest is None or latest<=ready)
                and r['observation_endpoint']==axes[period]['observation_endpoint'] and
                r['signal_available_at']==r['qualification_model_at'] and r['conditional_qualification'] is True and
                r['actual_published_at'] is r['actual_available_at'] is r['actual_qualification_published_at'] is None,
                'QUOTE_AND_DECISION_CLOCK_CONTRACT')
        for leaf_ref in [r['direct_node'],*r['month_nodes'].values()]:
            h=leaf_ref['sha256']
            size,loc=by_hash[h]
            require(leaf_ref['count']==size and all(coords[int(ns),int(o)][0]==n and
                    coords[int(ns),int(o)][1]<=r['observation_endpoint'] for ns,o in loc),
                    'LEAF_EXPECTED_NATIVE_OBSERVATION_END')
            visited.add(h)
    require(seen==set(map(tuple,spec['keys'])) and states==receipt['states'] and visited==set(by_hash),
            'COMPLETE_SAMPLE_REAL_KEYS_AND_DEPENDENCIES')
    report=dict(status='READBACK_PASS',pid=os.getpid(),exact_keys=len(seen),actual_states=dict(states),
                dependency_nodes=len(by_hash),node_leaf_occurrences=sum(v[0] for v in by_hash.values()),
                exact_rational_or_decimal_scalars=exact,rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*
                (1 if sys.platform=='darwin' else 1024),own_checkpoint_read_bytes=len(raw)+len(g)+len(art),
                real_A73_reopens=0,A70_result_opens=0,efficacy_runs=0)
    bounded_output(OUT/'readback_receipt.json',wire(report)+b'\n')
    print(report,flush=True)


if __name__=='__main__':
    main()
