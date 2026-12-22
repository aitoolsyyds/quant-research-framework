"""Independent artificial literals for the A71 wire, integrity and source namespace."""
from collections import Counter
from hashlib import sha256
import gzip
import io
import json
import math
import os
from pathlib import Path
import shutil
from struct import pack
import time

from codec import Encoder, Geometry, SCHEMAS, parquet_table, row_key
from run_codec import H, CAP, Inputs, Meter, canonical, controls, digest, load_decoded, record, verify_owned


def reject(fn,marker):
    try:
        fn()
    except (ValueError,KeyError) as err:
        if marker in str(err):
            return
        raise
    raise AssertionError('MISSED_REJECTION:'+marker)


def example_value(n,raw,state,leaf,derived,deps):
    r=dict(period_id='202001',native_security_id=n,security_id=f'SHARADAR:{n}',source_id='ARTIFICIAL_'+str(n),
       source_version='TEST+1',project_version='PROJECT_FIXTURE',component_id='raw',raw_kind='float64',
       raw=raw,raw_value=raw,state=state,dependency_locators=leaf,physical_month_dependencies=derived,
       origin='ARTIFICIAL',actual_published_at=None,actual_available_at=None,score=None,
       parameters={'possible_missing':None,'count':0,'ratio':-0.0,'bool':True},
       reason=None if raw is not None else '禁止补值',
       signal_available_at='2020-02-03T21:00:01+00:00',
       latest_input_available_at='2020-02-03T21:00:00+00:00',unit_basis='USD_PER_SHARE',
       details={'nested':[0,False,-0.0,0.0,{},None],'unicode':'测试', 'other':'EXACT_ORIGIN'})
    if deps is not None:r['dependency_states']=deps
    return r


def main():
    t=time.monotonic()
    out=H/'artificial_v1'
    out.mkdir()
    reader=Inputs()
    reuse,parts,_,c76=controls(reader)
    assert len(parts)==5 and all(r['kind']=='control' for r in reader.ledger)
    assert c76['bytes']==11341104
    coord={(1,7):(13,800008,18297,1_580_000_000_000_000_000),
           (2,7):(13,800027,18297,None),
           (1,12):(31,800008,18298,1_580_086_400_000_000_000)}
    contract=dict(original_prefix=[0,20],original_limit=40,
                  carrier_ranges={'1':[[0,10],[10,10]],'2':[[0,15]]})
    geom=Geometry(contract,coord)
    a='A61_REAL:P:1:0:7:7:0:13:13:closeadj'
    b='A61_REAL:P:2:0:7:7:0:13:13:closeadj'
    c='A61_REAL:P:1:1:2:12:1:11:31:volume'
    assert geom.parse(a)!=geom.parse(b)
    assert geom.locator(geom.parse(c))==c
    reject(lambda:geom.parse('A61_REAL:P:1:0:2:12:1:11:31:volume'),'PHYSICAL_SOURCE_COORDINATE_MISMATCH')
    reject(lambda:geom.parse('A61_REAL:P:2:0:7:007:0:13:13:closeadj'),'CANONICAL_PHYSICAL_COORDINATE')
    month='A61_REAL_STOCKS:SHARADAR:800008:2020-01:closeadj_return'
    ff='A61_REAL:FF3:fixture.csv:38'
    pattern=[a,b,a,c,month,month,ff]
    leaves=(pattern*41)[::-1]
    stat=['VALID','KNOWN_ABSENT_OBSERVATION','VALID']*100
    inputs=[
       example_value(800008,-0.0,'FINITE',leaves,{month:[c,a,b,a]},stat),
       example_value(800027,0.0,'FINITE',{'a':b,'b':b,'month':month,'z':ff},{month:[b,b,a]},[]),
       example_value(800028,math.nextafter(0,1),'FINITE',[],{},[]),
       example_value(800029,None,'SOURCE_NULL',{}, {},None),
       example_value(800030,None,'HELD',[a,a,b],{},['HELD','VALID','HELD']),
    ]
    coder=Encoder(reuse,geom)
    for x in inputs:
        coder.add(x)
    reject(lambda:coder.add(dict(inputs[0],raw=0.0)),'TYPED_RAW_AND_STATE')
    reject(lambda:coder.add(dict(inputs[0],raw=math.nan)),'EXPECTED_FINITE_FLOAT64_OR_NULL')
    tables={}
    for name,rows in coder.tables():
        file=name+'.parquet'
        tables[name]=dict(path=file,**parquet_table(out/file,name,rows,CAP['output']))
    assert set(tables)==set(SCHEMAS)
    raw=b''.join(canonical(x)+b'\n' for x in inputs)
    proof=dict(keys=len(inputs),state_counts=dict(Counter(r['state'] for r in inputs)),plain_sha256=digest(raw),
               key_sha256=digest(canonical(sorted(map(row_key,inputs)))),uncompressed_bytes=len(raw))
    report=dict(year='2020',source_proof=proof,tables=tables)
    sink=io.BytesIO()
    result=verify_owned(out,report,contract,out=sink)
    assert sink.getvalue()==raw
    roundtripped=[json.loads(x) for x in sink.getvalue().splitlines()]
    assert [pack('>d',x['raw_value']).hex() for x in roundtripped[:3]]==[
        '8000000000000000','0000000000000000','0000000000000001']
    assert roundtripped[0]['dependency_locators']==leaves and roundtripped[0]['physical_month_dependencies'][month]==[c,a,b,a]
    assert roundtripped[0]['dependency_states']==stat and roundtripped[1]['dependency_states']==[]
    assert 'dependency_states' not in roundtripped[3] and roundtripped[3]['dependency_locators']=={}
    assert roundtripped[1]['dependency_locators']==inputs[1]['dependency_locators']
    damaged=out/'damaged'
    damaged.mkdir()
    for item in tables.values():
        shutil.copyfile(out/item['path'],damaged/item['path'])
    path=damaged/'atoms.parquet'
    buffer=path.read_bytes();pos=len(buffer)//2
    path.write_bytes(buffer[:pos]+bytes([buffer[pos]^1])+buffer[pos+1:])
    reject(lambda:load_decoded(damaged,report,contract),'OUTPUT_PART_HASH')
    compressed=gzip.compress(raw,mtime=0)
    trace={'read_bytes':0}
    m=Meter(io.BytesIO(compressed),trace)
    with gzip.GzipFile(fileobj=m) as gz:
        assert gz.read()==raw
    assert trace['read_bytes']==len(compressed) and m.hash.hexdigest()==sha256(compressed).hexdigest()
    result.update(status='PUBLIC_ARTIFICIAL_FULL_WIRE_PASS',pid=os.getpid(),timestamp_seconds=time.monotonic()-t,
               positive_keys=5,checks=['dual namespace collision with same carrier and original ordinal',
       'full canonical wire and all source envelope extras','ordered duplicates across chunks and in derived children',
       'named refs and empty map vs list','state list order and distinction between absent and empty',
       'raw signed zeros and subnormal','source NULL and HELD','coordinate mismatches and noncanonical token',
       'single-byte corrupted physical file rejects','exact compressed bytes and SHA'],
               real_input_opens=0,control_ledger=reader.ledger)
    record(out/'result.json',result)
    print(json.dumps(dict(stage='A71_ARTIFICIAL_PASS',pid=os.getpid(),keys=5,checks=len(result['checks']),real_input_opens=0)),flush=True)


if __name__=='__main__':
    main()
