"""Exact A71/A72 codec + B66 decoder test with entirely invented data."""
from hashlib import sha256
from pathlib import Path
import os
import struct

import pyarrow as pa

from qa import A,H,get,import_frozen_thin,save
from result_compare import Budget,canonical,decode_part,fingerprint,key

def main():
    m=import_frozen_thin()
    rx=m.Inputs()
    codec=rx.import_member('codec',m.A71,'codec.py')
    optimizer=rx.import_member('_b66_a72_codec',m.A72,'optimize.py')
    engine=rx.import_member('_b66_a71_loader',m.A71,'run_codec.py')
    shared=engine.load_reuse(rx,rx.mapping(m.P/'A_正式月度61网格与列式原型_v66'))
    p=H/'public_codec_test_v2'
    p.mkdir()
    out=p/'committed'/'H1_01'
    out.mkdir(parents=True)
    side=p/'native_coordinates'
    side.mkdir()
    n=800008
    geometry=dict(original_prefix=[0,4],original_limit=8,carrier_ranges={'1':[[0,8]],'2':[[0,1]]})
    by_key={(1,0):(1,n,14600,1234567890000000000),(1,2):(5,n,14601,1234567900000000000)}
    g=codec.Geometry(geometry,by_key)
    a='A61_REAL:P:1:0:0:0:0:1:1:high'
    b='A61_REAL:P:1:0:2:2:1:1:5:volume'
    month='ARTIFICIAL:DERIVED_MONTH'
    order={'q_first':b,'q_second':a,'q_repeat':b,'q_month':month}
    rows=[dict(period_id='201001',native_security_id=n,security_id=f'SHARADAR:{n}',
       source_id=f'ARTIFICIAL:Codec_{i}',component_id='raw',raw_kind='float64',raw_value=v,raw=v,state=state,
       dependency_locators=order.copy(),physical_month_dependencies={month:[a,b,a]},
       dependency_states=['GOOD','GOOD','EMPTY','GOOD'],origin='ARTIFICIAL_NATIVE_SHAPE',
       actual_available_at=None,actual_published_at=None)
       for i,(state,v) in enumerate([('FINITE',-0.0),('FINITE',0.0),('FINITE',1.0000000000000002),
                    ('SOURCE_NULL',None),('HELD',None)])]
    enc=codec.Encoder(shared,g)
    for row in rows: enc.add(row)
    pins={}
    opts=m.settings_from_A72(rx)
    for k,v in enc.tables():
        table=pa.Table.from_pylist(v,schema=codec.SCHEMAS[k])
        at=side/f'{n}.parquet' if k=='coordinates' else out/f'{k}.parquet'
        # Same physical Arrow serialization route as the runner, distinct fixture.
        pins[k],_=m.write_table(codec,optimizer,k,table,at,opts)
    coordinates=pins.pop('coordinates')
    keys=sorted(key(r) for r in rows)
    commit=dict(files=pins,coordinate_pins=[coordinates],complete_wire_match=True,result_origin='ARTIFICIAL_NATIVE_SHAPE',
        keys=len(keys),key_sha256=sha256(canonical(keys)).hexdigest(),
        plain_sha256=sha256(b''.join(canonical(r)+b'\n' for r in rows)).hexdigest())
    reader=Budget([dict(r,role='current_payload') for r in [*pins.values(),coordinates]],
                  {'current_payload':2**20,'arrow':2**20})
    got=decode_part(commit,out,p,codec,geometry,reader,{},keys,'ARTIFICIAL_NATIVE_SHAPE')
    assert [fingerprint(r) for r in rows]==[fingerprint(r) for r in got]
    assert [struct.pack('>d',x['raw_value']).hex() if x['raw_value'] is not None else None for x in got]==[
        '8000000000000000','0000000000000000','3ff0000000000001',None,None]
    assert all(list(x['dependency_locators'].items())==list(order.items()) and
        x['physical_month_dependencies'][month]==[a,b,a] and x['dependency_states']==['GOOD','GOOD','EMPTY','GOOD'] for x in got)
    save(p/'probe_result.json',dict(status='ARTIFICIAL_A71_A72_TYPED_BIT_AND_ORDERED_LEAVES_PASS',pid=os.getpid(),
        rows=len(rows),read_files=len(reader.opens),read_bytes=dict(reader.used),data_origin='ARTIFICIAL_NATIVE_SHAPE',
        note='Fabricated coordinates exercise the exact physical locator wire prefix. No market data or answer read.',
        checks=['negative zero','positive zero','adjacent to one','typed NULL','typed HELD',
                'ordered keyed leaves and repetitions','ordered month-leaf repetitions','run-length dependency states']))
    print('codec fixture PASS',os.getpid(),len(rows),len(reader.opens),flush=True)

if __name__=='__main__':main()
