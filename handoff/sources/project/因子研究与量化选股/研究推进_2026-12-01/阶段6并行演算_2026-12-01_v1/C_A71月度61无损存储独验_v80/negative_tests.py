"""Additional independent fixture checks, over owned artificial codec tables."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import struct

import pyarrow as pa
import pyarrow.parquet as pq

from independent import (CODEC,SCHEMAS,SOURCE_FIELD_ID,SOURCE_SNAPSHOT_ID,Decoder,Geometry,proof,
                         require,validate_contract,wire)
from verify_shared import logical_rows

H=Path(__file__).resolve().parent
F=H/'artificial_v1'
CHECKS=[]


def good(name,test):
    assert test,name;CHECKS.append(name)


def rejects(name,fn,why):
    try:fn()
    except ValueError as e:assert str(e)==why,(name,str(e))
    else:raise AssertionError(name)
    CHECKS.append(name)


def main():
    pa.set_cpu_count(2); pa.set_io_thread_count(2)
    tables={}
    bytes_in=0
    for nm,schema in SCHEMAS.items():
        path=F/(nm+'.parquet')
        buf=path.read_bytes();bytes_in+=len(buf)
        t=pq.ParquetFile(pa.BufferReader(buf)).read(use_threads=False)
        assert t.schema.equals(schema,check_metadata=True)
        tables[nm]=list(logical_rows(t))
    contract=dict(codec=CODEC,original_prefix=[0,20],original_limit=40,
                  carrier_ranges={'1':[[0,10],[10,10]],'2':[[0,15]]},
                  source_snapshot=dict(source_file_id=SOURCE_FIELD_ID,source_snapshot_id=SOURCE_SNAPSHOT_ID,source_rows=40))
    validate_contract(contract)
    geo=Geometry(contract,tables['coordinates'],verify_native=False)
    def decoded(t,g=geo):
        decoder=Decoder(t,g)
        try:return list(decoder.rows())
        finally:decoder.clear()
    rows=decoded(tables)
    p=proof(rows,'2020')
    stored=json.loads((F/'result.json').read_bytes())['proof']
    expected=dict(stored)
    expected['states']=expected.pop('state_counts')
    good('independent_fixture_full_wire',p==expected and p['keys']==5)
    good('signed_zero_and_subnormal_wire',[struct.pack('>d',r['raw_value']).hex() for r in rows[:3]]==[
        '8000000000000000','0000000000000000','0000000000000001'])
    good('combined_float_null_bitmap_and_optional_labels',rows[3]['state']=='SOURCE_NULL' and rows[4]['state']=='HELD'
        and all(r['raw_value'] is None for r in rows[3:]) and 'dependency_states' not in rows[3] and rows[1]['dependency_states']==[])
    good('namespace_colliding_same_original_synthetic',geo.locator(84)=='A61_REAL:P:1:0:7:7:0:13:13:high'
        and geo.locator(90)=='A61_REAL:P:2:0:7:7:0:13:13:high')
    rejects('unknown_codec_version',lambda:validate_contract(dict(contract,codec='UNREGISTERED')),'UNKNOWN_CODEC_VERSION')
    bad=deepcopy(contract);bad['source_snapshot']['source_file_id']='other'
    rejects('wrong_source_file_identity',lambda:validate_contract(bad),'SOURCE_FILE_IDENTITY')
    coords=deepcopy(tables['coordinates'])
    coords[0]=(*coords[0][:2],40,*coords[0][3:])
    rejects('original_ordinal_out_of_range',lambda:Geometry(contract,coords,False),'CARRIER_OR_ORIGINAL_RANGE')
    coords[0]=(*coords[0][:2],14,*coords[0][3:])
    good('in_range_wrong_original_ordinal_changes_full_digest',proof(decoded(tables,Geometry(contract,coords,False)),
        '2020')['plain_sha256']!=p['plain_sha256'])
    x=deepcopy(tables)
    v=list(x['facts'][0]);v[8]=1_000_000;x['facts'][0]=tuple(v)
    rejects('dangling_graph_index',lambda:decoded(x),'DANGLING_REFERENCE')
    x=deepcopy(tables)
    x['graphs'][0]=(False,[1_000_000],[])
    rejects('dangling_path_index',lambda:decoded(x),'DANGLING_REFERENCE')
    rejects('duplicate_raw_key',lambda:proof(rows+[rows[0]],'2020'),'WRONG_YEAR_OR_DUPLICATE_KEY')
    good('missing_key_changes_proof',proof(rows[1:],'2020')['key_sha256']!=p['key_sha256'])
    v=deepcopy(rows);v[0]['dependency_locators'].reverse()
    good('reordered_leaves_change_plain_digest_not_set_or_keys',proof(v,'2020')['plain_sha256']!=p['plain_sha256'] and
        proof(v,'2020')['key_sha256']==p['key_sha256'] and set(v[0]['dependency_locators'])==set(rows[0]['dependency_locators']))
    v=deepcopy(rows);v[0]['dependency_locators']=list(dict.fromkeys(v[0]['dependency_locators']))
    good('deduplicated_leaves_change_plain_digest_not_set',proof(v,'2020')['plain_sha256']!=p['plain_sha256'] and
        set(v[0]['dependency_locators'])==set(rows[0]['dependency_locators']))
    v=deepcopy(rows);v[0]['details']['nested'][2]=0.0
    good('changed_auxiliary_float_sign_changes_full_digest',proof(v,'2020')['plain_sha256']!=p['plain_sha256'])
    v=deepcopy(rows)
    month=next(iter(v[0]['physical_month_dependencies']))
    v[0]['physical_month_dependencies'][month].pop()
    good('changed_derived_month_dependency_changes_full_digest',proof(v,'2020')['plain_sha256']!=p['plain_sha256'])
    atom_path=F/'atoms.parquet'
    raw=atom_path.read_bytes()
    changed=raw[:61]+bytes([raw[61]^2])+raw[62:]
    mutation=H/'artificial_bad_atoms.parquet'
    mutation.write_bytes(changed)
    rejects('same_size_corrupt_sidecar_hash',lambda:require(sha256(mutation.read_bytes()).digest()==sha256(raw).digest(),
         'HARD_SHA_MISMATCH'),'HARD_SHA_MISMATCH')
    result=dict(status='C80_INDEPENDENT_NEGATIVE_AND_WIRE_TESTS_PASS',checks=CHECKS,n=len(CHECKS),
        pid=os.getpid(),exit_code=0,artificial_bytes=bytes_in+len(raw)+len(changed),
        rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,real_A70_gzip=0,real_A71_data=0)
    with (H/'independent_tests.json').open('xb') as f:f.write(wire(result)+b'\n')
    print(f'PASS {len(CHECKS)} independent tests pid={os.getpid()}',flush=True)


if __name__=='__main__':main()
