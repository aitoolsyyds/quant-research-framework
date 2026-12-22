"""Sort the packed quote atoms before delta encoding, using A66 local data."""
from collections import Counter
from itertools import accumulate
from pathlib import Path
import json
import os
import time

import pyarrow as pa

from compact_codec_v2 import SCHEMAS, decode, fingerprint, restore
from compact_physical_atoms import ATOMS, CHUNKS, DESCRIPTOR, PINS, delta, expand_atoms, read, write
from local_io import HERE, Inputs, MIB, rss, save


def main():
    start=time.monotonic()
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    owned=HERE/'physical_atom_overlay_v3'
    source=Inputs(dict(control=64*MIB)).load(DESCRIPTOR,PINS)
    pref=source['source_row_group_prefix']
    limit=source['source']['source_rows']
    if pref[-1]==limit:
        pref=pref[:-1]
    v2=json.loads((HERE/'codec_result.json').read_text())
    v3=json.loads((HERE/'packed_codec_result.json').read_text())
    original=json.loads((HERE/'owned_source_fingerprints.json').read_text())
    expected={tuple(k):v for k,v in original['rows']}
    old_atoms=read(owned,'atoms_packed',ATOMS)
    old_chunks=read(owned,'chunks_deltas',CHUNKS)
    db=decode(HERE/'prototype_parts_v2')
    order=sorted(range(len(old_atoms)),key=lambda i: (old_atoms[i]['packed_quote_leaf'] is None,
                         old_atoms[i]['packed_quote_leaf'] if old_atoms[i]['packed_quote_leaf'] is not None else old_atoms[i]['literal']))
    inv=[None]*len(order)
    rebased=[]
    prev=0
    for i,k in enumerate(order):
        inv[k]=i
        code=old_atoms[k]['packed_quote_leaf']
        if code is None:
            rebased.append(old_atoms[k])
        else:
            assert code>=prev
            rebased.append(dict(packed_quote_leaf=code-prev,literal=None))
            prev=code
    newchunks=[dict(delta_atoms=delta([inv[k] for k in accumulate(x['delta_atoms'])]),delta_names=x['delta_names'])
                for x in old_chunks]
    derived=[dict(derived=inv[k['derived']],children=[inv[v] for v in k['children']]) for k in db['derived_months']]
    folder=HERE/'sorted_physical_overlay_v4'
    folder.mkdir()
    stamp=time.monotonic()
    newpins={'atoms':write(folder,'atoms_packed_sorted',rebased,ATOMS),
             'chunks':write(folder,'chunks_deltas_sorted',newchunks,CHUNKS),
             'derived_months':write(folder,'derived_months_sorted',derived,SCHEMAS['derived_months'])}
    write_seconds=time.monotonic()-stamp
    stamp=time.monotonic()
    raw=read(folder,'atoms_packed_sorted',ATOMS)
    prev=0
    for r in raw:
        if r['packed_quote_leaf'] is not None:
            prev+=r['packed_quote_leaf']
            r['packed_quote_leaf']=prev
    db['atoms']=expand_atoms(raw,pref,limit)
    db['chunks']=[dict(atoms=list(accumulate(x['delta_atoms'])),ref_names=list(accumulate(x['delta_names'])))
                   for x in read(folder,'chunks_deltas_sorted',CHUNKS)]
    db['derived_months']=read(folder,'derived_months_sorted',SCHEMAS['derived_months'])
    seen=set()
    checks=Counter()
    for r in db['facts']:
        out=restore(db,r)
        c=out['contract']
        k=(c['source_id'],out['native_security_id'],out['period_id'],c['component_id'])
        assert k not in seen and k in expected
        seen.add(k)
        fp=fingerprint(out)
        fp.pop('serialized')
        for field,value in expected[k].items():
            assert fp[field]==value,(k,field)
            checks[field]+=1
    assert seen==set(expected) and len(seen)==987
    inherited={k:v for k,v in v2['parts'].items() if k not in newpins}
    size=sum(x['bytes'] for x in [*inherited.values(),*newpins.values()])
    save('sorted_codec_result.json',dict(status='PASS_B53_987_SORTED_PACKED_AXIS_EXACT_ROUNDTRIP',
         pid=os.getpid(),actual_exit=0,keys=len(seen),checks=checks,
         effective_layered_part_bytes=size,new_parts=newpins,inherited_parts=inherited,
         before_unsorted_part_bytes=v3['byte_geometry']['new_effective_parts_bytes'],
         original_B53_parts_reopens=0,source_quote_opens=0,owned_encoded_bytes_only=True,
         format='Sort quote leaf codes and preserve other literals. Delta on sorted code axis and every ordered uint32 path; restore month groups by a typed index map.',
         descriptor_pin=v3['descriptor'],metrology='One local hot-cache encode and readback; not a production performance test.',
         encode_seconds=write_seconds,readback_seconds=time.monotonic()-stamp,
         elapsed_seconds=time.monotonic()-start,peak_rss_bytes=rss(),effects=0,labels=0))
    print(json.dumps(dict(stage='A66_SORTED_CODEC_PASS',pid=os.getpid(),keys=len(seen),bytes=size,rss=rss())),flush=True)

if __name__=='__main__':
    main()
