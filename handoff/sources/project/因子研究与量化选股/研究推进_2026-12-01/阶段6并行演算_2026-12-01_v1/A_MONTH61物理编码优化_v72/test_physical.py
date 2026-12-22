"""Literal boundary conditions for the installed Parquet writer and A71 coordinates."""
import inspect
import json
from pathlib import Path
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from optimize import (H, NUM, Input, attempt, config, controls, data_table,
                      digest, exact_table, need, plans, save)


def table(t,schema):
    return pa.Table.from_pylist(t,schema=schema)


def metadata_for(t):
    sink=pa.BufferOutputStream()
    pq.write_table(t,sink,use_dictionary=False,compression='zstd')
    return data_table(sink.getvalue())[1]


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    reader=Input()
    codec,_,_=controls(reader)
    doc=inspect.getdoc(pq.write_table)
    extracts={}
    for k in ('column_encoding :','compression_level :','use_compliant_nested_type :'):
        i=doc.index(k)
        extracts[k.rstrip(' :')]=doc[i:i+750]
    geom=codec.Geometry(dict(original_prefix=[0,10],original_limit=30,
                             carrier_ranges={'1':[[0,20]],'2':[[0,20]]}),
                 {(1,4):(12,1,17000,0),(2,4):(12,2,17000,None)})
    a='A61_REAL:P:1:0:4:4:1:2:12:volume'
    b='A61_REAL:P:2:0:4:4:1:2:12:volume'
    x,y=geom.parse(a),geom.parse(b)
    need(x!=y and geom.locator(x)==a and geom.locator(y)==b,'DUAL_NAMESPACE_LITERAL')
    coord=table([dict(namespace=ns,carrier=4,original=12,native=ns,date=17000,assumed_clock_ns=0 if ns==1 else None)
                 for ns in (1,2)],codec.SCHEMAS['coordinates'])
    path=table([dict(atoms=[x,y,x,y,-9,-9,0],names=[0,1,0,1,0,1,0]),
                dict(atoms=[],names=[]),dict(atoms=None,names=None),
                dict(atoms=[None,-1,50,50,0],names=[0,None,0,-1,0])],codec.SCHEMAS['paths'])
    dictionaries=table([dict(family='envelope',index=i,bytes=v) for i,v in enumerate(
                  (b'{"same_long_prefix":10}',b'{"same_long_prefix":11}',None,b'\x00\x01'))],codec.SCHEMAS['dictionaries'])
    special=pa.table({
       'raw_bits':pa.array([0,2**63,2**64-1,2**63-1,1,None,0],pa.uint64()),
       'float_literal':pa.array([-0.0,0.0,-1.0,1.0,5e-324,None,0.0],pa.float64()),
       'signed32':pa.array([-(2**31),2**31-1,-1,0,None,1,-1],pa.int32())})
    checks={}
    cases={'coordinates':(coord,plans('coordinates',metadata_for(coord))),
           'paths':(path,plans('paths',metadata_for(path))),
           'dictionaries':(dictionaries,plans('dictionaries',metadata_for(dictionaries))),
           'uint64_and_float_literal':(special,[config('prior_plain',6),
                                           config('unsigned_extreme_DELTA_BINARY_PACKED_probe',9,encoding={'raw_bits':NUM,'signed32':NUM}),
                                           config('unsigned_extreme_DELTA_only_probe',9,encoding={'raw_bits':NUM}),
                                           config('deliberate_unsupported_float_delta_probe',9,encoding={'float_literal':NUM})])}
    for kind,(t,opts) in cases.items():
        evidence=[]
        for cfg in opts:
            payload,result=attempt(t,kind,cfg)
            if payload is not None:
                back,_=data_table(payload)
                need(exact_table(back,t),'SYNTHETIC_VALUE_MISMATCH')
                if kind=='uint64_and_float_literal':
                    need([None if q is None else struct.pack('>d',q).hex() for q in back['float_literal'].to_pylist()][:2]==
                         ['8000000000000000','0000000000000000'],'SIGNED_ZERO_MUST_ROUNDTRIP')
                    need(back['raw_bits'].to_pylist()[1:3]==[2**63,2**64-1],'UINT64_EXTREMES')
            evidence.append(result)
        need(any(r['status']=='ACCEPTED_EXACT_TABLE' for r in evidence),'NO_VALID_ENCODING:'+kind)
        checks[kind]=evidence
    need(checks['uint64_and_float_literal'][-1]['status']=='RETAIN_FAILURE_NO_CAST_OR_FALLBACK',
         'FLOAT_DELTA_REJECTION_EXPECTED')
    wrong=special.set_column(1,'float_literal',pa.array([0.0,0.0,-1.0,1.0,5e-324,None,0.0],pa.float64()))
    need(not exact_table(wrong,special),'COMPARATOR_MUST_DETECT_SIGNED_ZERO')
    need(all(r['category']=='control' for r in reader.reads),'ARTIFICIAL_READ_SCOPE')
    save(H/'artificial_result.json',dict(status='ARTIFICIAL_BOUNDARIES_PASS',pid=__import__('os').getpid(),
        exact_artificial_values=True,opens_A71_numeric=0,docstrings=extracts,
        version=pa.__version__,pyarrow_module=str(Path(pq.__file__)),writer_signature=str(inspect.signature(pq.write_table)),
        installed_document_sha256=digest(doc.encode()),listed_codec='zstd',trials=checks,
        control_reads=reader.reads,dual_carrier_original_ordinal_collision_exact=True))
    print(json.dumps(dict(status='A72_ARTIFICIAL_BOUNDARIES_PASS',pid=__import__('os').getpid(),
                          attempts=sum(map(len,checks.values())),
                          rejected=sum(p['status']!='ACCEPTED_EXACT_TABLE' for group in checks.values() for p in group),
                          pyarrow=pa.__version__,numeric_opens=0)),flush=True)


if __name__=='__main__':
    main()
