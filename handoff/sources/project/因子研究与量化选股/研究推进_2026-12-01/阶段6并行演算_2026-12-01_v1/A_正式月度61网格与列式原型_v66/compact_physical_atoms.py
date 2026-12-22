"""Try packed physical atoms and delta-coded paths using the A66 owned prototype only."""
from bisect import bisect_right
from collections import Counter
from itertools import accumulate
import json
import os
from pathlib import Path
import re
import time

import pyarrow as pa
import pyarrow.parquet as pq

from compact_codec_v2 import SCHEMAS, ROOT, HERE, fingerprint, restore, decode
from local_io import ref, rss, save, Inputs, MIB

CODEC_VERSION='A66_TYPED_PHYSICAL_ATOM_AND_DELTA_PATH_V3'
FIELDS=('high','low','close','closeadj','closeunadj','volume')
PAT=re.compile(r'A61_REAL:P:([0-9]+):([0-9]+):([0-9]+):([a-z]+)')
PINS='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
DESCRIPTOR=ROOT.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
INTLIST=pa.list_(pa.field('element',pa.int32()))
ATOMS=pa.schema([('packed_quote_leaf',pa.uint32()),('literal',pa.string())])
CHUNKS=pa.schema([('delta_atoms',INTLIST),('delta_names',INTLIST)])


def compressed_atoms(db,prefix,maxrows):
    output=[]
    for row in db['atoms']:
        path=row['locator']
        m=PAT.fullmatch(path)
        if m is None:
            assert not path.startswith('A61_REAL:P:')
            output.append(dict(packed_quote_leaf=None,literal=path))
            continue
        rg,off,ord_=map(int,m.groups()[:3])
        f=m.group(4)
        assert ord_<maxrows and f in FIELDS and rg==bisect_right(prefix,ord_)-1 and off==ord_-prefix[rg]
        code=ord_*len(FIELDS)+FIELDS.index(f)
        assert code < 2**32
        output.append(dict(packed_quote_leaf=code,literal=None))
    return output


def expand_atoms(arr,prefix,maxrows):
    out=[]
    for a in arr:
        code,literal=a['packed_quote_leaf'],a['literal']
        assert (code is None)!=(literal is None)
        if code is not None:
            ord_,field=divmod(code,len(FIELDS))
            assert ord_<maxrows
            rg=bisect_right(prefix,ord_)-1
            literal=f'A61_REAL:P:{rg}:{ord_-prefix[rg]}:{ord_}:{FIELDS[field]}'
        out.append(dict(locator=literal))
    return out


def delta(keys):
    if not keys:return []
    out=[a-b for a,b in zip(keys[1:],keys)]
    return [keys[0],*out]


def write(folder,name,rows,schema):
    path=folder/(name+'.parquet')
    with path.open('xb') as f:
        pq.write_table(pa.Table.from_pylist(rows,schema=schema),f,compression='zstd',compression_level=6,
                       use_dictionary=False,write_statistics=False)
        f.flush()
        os.fsync(f.fileno())
    return dict(ref(path),rows=len(rows))


def read(folder,name,schema):
    path=folder/(name+'.parquet')
    table=pq.read_table(path,use_threads=False)
    assert table.schema.equals(schema,check_metadata=True)
    return table.to_pylist()


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    started=time.monotonic()
    control=Inputs(dict(control=64*MIB))
    desc=control.load(DESCRIPTOR,PINS)
    source=desc['source']
    prefix=desc['source_row_group_prefix']
    limit=source['source_rows']
    assert prefix[0]==0 and prefix==sorted(set(prefix)) and prefix[-1]<=limit
    if prefix[-1]==limit:
        prefix=prefix[:-1]
    assert len(prefix)==source['source_row_groups']
    row_fp=json.loads((HERE/'owned_source_fingerprints.json').read_text())
    expected={tuple(k):v for k,v in row_fp['rows']}
    recovered=json.loads((HERE/'codec_result.json').read_text())
    base=HERE/'prototype_parts_v2'
    db=decode(base)
    assert len(expected)==len(db['facts'])==987 and len(db['scopes'])==1
    assert json.loads(db['scopes'][0]['scope_json'])['source_file_id']==source['source_file_id']
    atoms=compressed_atoms(db,prefix,limit)
    chunks=[dict(delta_atoms=delta(r['atoms']),delta_names=delta(r['ref_names'])) for r in db['chunks']]
    started_write=time.monotonic()
    folder=HERE/'physical_atom_overlay_v3'
    folder.mkdir()
    pin_a=write(folder,'atoms_packed',atoms,ATOMS)
    pin_c=write(folder,'chunks_deltas',chunks,CHUNKS)
    write_elapsed=time.monotonic()-started_write
    readback=time.monotonic()
    db['atoms']=expand_atoms(read(folder,'atoms_packed',ATOMS),prefix,limit)
    db['chunks']=[dict(atoms=list(accumulate(x['delta_atoms'])),ref_names=list(accumulate(x['delta_names'])))
                   for x in read(folder,'chunks_deltas',CHUNKS)]
    seen=set()
    total_leaf=0
    for f in db['facts']:
        row=restore(db,f)
        c=row['contract']
        key=(c['source_id'],row['native_security_id'],row['period_id'],c['component_id'])
        assert key in expected and key not in seen
        seen.add(key)
        these=fingerprint(row)
        these.pop('serialized')
        assert these==expected[key],key
        total_leaf+=these['leaf_count']
    assert set(expected)==seen and total_leaf==recovered['total_leaf_mentions']==480974
    assert rss()<1024*MIB
    reused={k:v for k,v in recovered['parts'].items() if k not in {'atoms','chunks'}}
    effective=sum(x['bytes'] for x in reused.values())+pin_a['bytes']+pin_c['bytes']
    report=dict(status='PASS_B53_987_OWNED_COLUMNAR_PACKED_LOCATORS_ROUNDTRIP',version=CODEC_VERSION,
         pid=os.getpid(),actual_exit=0,keys=len(seen),quote_leaf_fields=list(FIELDS),
         byte_geometry=dict(physical_atom_rows=sum(x['packed_quote_leaf'] is not None for x in atoms),
              nonphysical_atom_rows=sum(x['packed_quote_leaf'] is None for x in atoms),
              old_owned_codec_bytes=recovered['parquet_total_bytes'],new_effective_parts_bytes=effective),
         new_parts=dict(atoms=pin_a,chunks=pin_c),inherited_parts=reused,descriptor=control.reads[0],
         codebook='quote physical ordinal*6+field, single pinned file and bounded snapshot, canonical RG/offset from footer prefix; nonphysical exact literals. Ordered chunk identifiers delta-coded.',
         expanded_leaf_mentions=total_leaf,per_key_numeric_type_status_reason_clock_and_locator_match=True,
         basis='A66 owned compact v2 tables and independently retained original-B53 projection fingerprints; no B53 reopen in v3',
         elapsed_seconds=time.monotonic()-started,encode_seconds=write_elapsed,read_and_check_seconds=time.monotonic()-readback,
         peak_rss_bytes=rss(),B53_reopens=0,source_quote_opens=0,labels=0,effects=0)
    save('packed_codec_result.json',report)
    print(json.dumps(dict(pid=os.getpid(),size=effective,keys=len(seen),rss=rss()),ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
