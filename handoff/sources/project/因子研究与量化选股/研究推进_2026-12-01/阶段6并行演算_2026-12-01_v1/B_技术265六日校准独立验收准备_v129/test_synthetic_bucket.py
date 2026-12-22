"""Exercise the full bucket reader with one synthetic 316-component native-day."""
from collections import Counter
import csv
from datetime import date
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from audit_c127 import HOME_DIR, READSET, audit_bucket, read, setup
from independent_core import CODEC, COLUMNS, FIELDS, KEYS, PROFILE, digest, grid, time, wire


def write_file(path, data):
    path.write_bytes(data)
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def main():
    control=[]
    plan=json.loads(read(READSET,Path(READSET['path']),control))
    ref=plan['calendar']
    calendar=list(csv.DictReader(gzip.decompress(read(ref,Path(ref['path']),control)).decode('utf-8-sig').splitlines()))
    catalog,_,schedule,dates,positions,clocks,_=setup(plan,calendar)
    n=71; day='2010-01-29'; appointment=schedule[day]
    sample={(35,n,day)}
    observed_days=dates[positions[day]-29:positions[day]+1]
    fields=[('native_security_id',pa.int64()),('date',pa.date32()),('source_namespace_id',pa.uint8()),
        ('source_row_id',pa.int64()),('original_row_group',pa.int32()),('original_row_offset',pa.int64()),
        ('field_issue_mask',pa.uint16()),*((k,pa.timestamp('ns',tz='UTC')) for k in KEYS[-3:]),
        *((k,pa.float64()) for k in FIELDS),*((k,pa.bool_()) for k in COLUMNS[len(KEYS)+len(FIELDS):])]
    items=[]
    for i,d in enumerate(observed_days):
        r=dict(native_security_id=n,date=date.fromisoformat(d),source_namespace_id=1,source_row_id=i+42,
               original_row_group=0,original_row_offset=i,field_issue_mask=0,assumed_available_at=clocks[d],
               published_at=None,available_at=None)
        for f in FIELDS:
            r[f]=float(100+i)
            r[f+'_purpose_quality_ready']=r[f+'_domain_ready']=True
        items.append(r)
    schema=pa.schema(fields)
    out=pa.BufferOutputStream()
    pq.write_table(pa.Table.from_pylist(items,schema=schema),out)
    body=out.getvalue().to_pybytes()
    import struct
    checkpoint_sha=sha256(json.dumps([
        [struct.pack('>d',v).hex() if isinstance(v,float) else v.isoformat() if hasattr(v,'isoformat') else v
         for v in (row[f] for f in COLUMNS)] for row in items],
        separators=(',',':'),allow_nan=False).encode()).hexdigest()
    keys=sorted(grid(n,[day],catalog))
    key_sha=digest(keys)
    target=dict(native=n,dates=[day],start=observed_days[0],end=day)
    atoms=[f'B54_REAL:P:0:{i}:{i+42}:close' for i in range(30)]
    rows=[]; canonical=sha256()
    for _,sid,source,comp in keys:
        spec=catalog[source]; declared=spec.get('raw_kind',spec.get('scalar_kinds'))
        kind=declared[comp] if isinstance(declared,dict) else declared
        row=dict(period_id=day,observation_endpoint=day,origin='REAL',history_profile=PROFILE,
                 input_frequency='daily',score_frequency='daily_observation',native_security_id=n,security_id=sid,
                 actual_available_at=None,actual_published_at=None,score=None,signal_available_at=appointment['score_at'],
                 qualification_asof_at=appointment['qualification_asof_at'],latest_input_available_at=None,
                 source_id=source,component_id=comp,scalar_kind='float64' if kind=='float' else kind,
                 parameters=spec['parameters'],route_id=spec['route_id'],source_version=spec['source_version'],
                 project_version=spec['project_version'],status='SOURCE_NULL',raw=None,reason_codes=['SYNTHETIC_NULL'],
                 dependency_locators=[])
        seed=spec.get('prefix_seed_date')
        if seed:
            row['seed_identity']=dict(seed_date=seed,seed_index=0)
            if day<seed:
                row['reason_codes']=['BEFORE_REGISTERED_SEED']
            else:
                row['prefix_bars']=positions[day]-positions[seed]+1
        if source=='TALIB::SMA':
            row.update(status='FINITE',raw=114.5,reason_codes=[],dependency_locators=atoms+[atoms[0]],
                       latest_input_available_at=clocks[day].isoformat())
        canonical.update(wire(row)+b'\n')
        rows.append(row|dict(dependency_locators=[[0,30],[0,1]] if source=='TALIB::SMA' else []))
    assert len(rows)==316
    with TemporaryDirectory(prefix='public_fixture_',dir=HOME_DIR) as tmp:
        run=Path(tmp); folder=run/'bucket_35'; ck=folder/'native_checkpoints'/str(n)
        ck.mkdir(parents=True)
        raw_pin=write_file(ck/'window.parquet',body); short={k:raw_pin[k] for k in ('bytes','sha256')}
        auth=dict(producer_release=dict(path='synthetic',bytes=1,sha256='a'*64))
        binding=dict(release=auth['producer_release'],readset=READSET,bucket=35,inputs=[])
        manifest=write_file(ck/'window_manifest.json',wire(dict(
            binding=binding,parquet=short,natives=[dict(native=n,rows=len(items),digest=checkpoint_sha)])))
        index=write_file(folder/'CHECKPOINTS.json',wire([dict(native=n,manifest=manifest,body=short)]))
        native_result=write_file(folder/f'{n}.native.json.gz',gzip.compress(
            wire(dict(codec=CODEC,atoms=atoms,rows=rows)),mtime=0))
        native_result.update(canonical_sha256=canonical.hexdigest(),keys=316)
        bound=dict(keys=316,keys_sha256=key_sha,targets=[target],parts=[])
        commit_payload=dict(keys=316,keys_sha256=key_sha,role=PROFILE,cache_objects=[],files=[native_result],
                            states=Counter(r['status'] for r in rows))
        commit=write_file(folder/'COMMIT.json',wire(commit_payload))
        plan_inputs=(catalog,{35:bound},schedule,dates,positions,clocks,sample)
        ledger=[]
        result=audit_bucket(dict(bucket=35,commit=commit,checkpoints=index),run,auth,plan_inputs,ledger)
        assert result['passed'] and result['keys']==316 and result['sample_count']==3 and result['issue_count']==0
        assert result['ordered_locator_count']==31 and result['duplicate_locator_occurrences']==1
        assert len(ledger)==5 and len({r['path'] for r in ledger})==5 and all(r['verified'] for r in ledger)
        print(json.dumps(dict(pid=os.getpid(),status='PASS_SYNTHETIC_COMMIT_ONLY',origin='ARTIFICIAL_TEST_BYTES',
              keys=result['keys'],literals=result['sample_count'],leaves=result['ordered_locator_count'],
              ordered_repeats=result['duplicate_locator_occurrences'],states=result['states'],
              synthetic_reads=len(ledger),synthetic_bytes=sum(r['returned'] for r in ledger),
              real_results_checkpoints_or_caches_read=0,effects=False)),flush=True)


if __name__=='__main__':
    main()
