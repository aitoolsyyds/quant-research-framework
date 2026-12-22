"""Bounded file closure, independent decode and original A70 plain digest replay."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
import time
import traceback

import pyarrow as pa
import pyarrow.parquet as pq

from independent import (CODEC, SCHEMAS, SOURCE_RUN_ID, Decoder, Geometry, proof, validate_contract, wire)

H=Path(__file__).resolve().parent
N=H.parent
A71=N/'A_月度61无损存储校准_v71'
A70=N/'A_月度61真实校准_v70'
C78=N/'C_A70月度61真实结果独验_v78'
ROOT70=N/'A_MONTH61共享计算与恢复_v69/real_calibration_v70'
PINS={A71:'1067f5c992ab73e9ada96838f188d56bae3d88b4bfe391d17c213183d9ee672a',
      A70:'fbe5f51feb5e3ef27d2eaf78e91d497133f82e55ff13aed55cad307f8c0bcd95',
      C78:'57906567e7b436bce0f02fff96417da91c0fe442475536e6ce1f7ba4f52838d3'}
YEARS=('2010','2019','2020','2024','2025')
MIB=1<<20


def pin(path,raw):
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())


def save(name,obj):
    dst=H/name
    b=wire(obj)+b'\n'
    assert len(b)+sum(x.stat().st_size for x in H.rglob('*') if x.is_file())<=8*MIB
    with dst.open('xb') as f:f.write(b)
    return pin(dst,b)


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def logical_rows(t):
    for batch in t.to_batches(max_chunksize=4096):
        cols=(c.to_pylist() for c in batch.columns)
        yield from zip(*cols,strict=True)


class Ledger:
    def __init__(self):
        self.reads={}
        self.charges=Counter()
        self.tables=Counter()
        self.permitted=set()
    def buffer(self,path,ref,lane='control'):
        path=Path(path).resolve()
        assert path not in self.reads
        assert path.is_relative_to(A71) or path.is_relative_to(A70) or path.is_relative_to(C78) or (
                path.parent.parent==ROOT70/'shards' and path.name=='commit.json')
        if lane=='table':
            assert path in self.permitted and path.suffix=='.parquet'
        else:assert path.suffix=='.json'
        st=path.stat()
        expected={'sha256':ref} if isinstance(ref,str) else {k:ref[k] for k in ('bytes','sha256')}
        assert st.st_size==expected.get('bytes',st.st_size)
        assert self.charges[lane]+st.st_size<=32*MIB
        b=path.read_bytes()
        f=pin(path,b)
        self.reads[path]=dict(f,lane=lane,opens=1)
        self.charges[lane]+=len(b)
        assert all(f[k]==v for k,v in expected.items()) and len(b)==st.st_size
        t=path.stat()
        assert (st.st_ino,st.st_size,st.st_mtime_ns)==(t.st_ino,t.st_size,t.st_mtime_ns)
        return b
    def table(self,path,ref,name):
        b=self.buffer(path,ref,'table')
        p=pq.ParquetFile(pa.BufferReader(b))
        t=p.read(use_threads=False)
        assert t.schema.equals(SCHEMAS[name],check_metadata=True) and len(t)==ref['rows']
        self.tables['count']+=1
        self.tables['rows']+=len(t)
        self.tables['decoded_arrow_bytes']+=t.nbytes
        return t


def verify(read):
    manifests={}
    for folder,fp in PINS.items():
        m=json.loads(read.buffer(folder/'delivery_manifest.json',fp))
        manifests[folder]=(m,{r['relative_path']:r for r in m['files']})
    a71,m71=manifests[A71]
    a70,m70=manifests[A70]
    c78,m78=manifests[C78]
    assert a71['member_count']==90 and a70['file_count']==132 and c78['file_count']==16
    def doc(root,rel,index):
        return json.loads(read.buffer(root/rel,index[rel]))
    proof78=doc(C78,'actual_compare_v1/result.json',m78)
    assert proof78['exit_code']==0 and proof78['counts']['math_compared']==16287
    assert proof78['difference_rows']=={'math':0,'resume_vs_baseline':0}
    assert set(proof78['full_row_roundtrip'].values())=={16287}
    c78parts={r['path']:r for r in proof78['reads'] if r['role']=='candidate'}
    shared=doc(A71,'shared_coordinates_v1/commit.json',m71)
    assert shared['run_id']==a71['run_id'] and shared['formula_calls']==0 and set(shared['years'])==set(YEARS)
    format_path='pilot_v1/format_contract.json'
    assert shared['source_format_contract']['path']==str(A71/format_path)
    assert shared['source_format_contract']['sha256']==m71[format_path]['sha256']
    format=doc(A71,format_path,m71)
    assert format['run_id']==a70['run_id']==SOURCE_RUN_ID
    assert format['clock_model']=='MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL'
    validate_contract(format)
    assert format['carrier_namespace']['1']['path'].endswith('/full_daily_v1/store/bucket_08.parquet')
    assert format['carrier_namespace']['2']['frozen_sha256']=='56e910ff3af5d4d7a0b18416035c5a684cae99ced1fd50a3baebf93062f28477'
    assert len(format['original_prefix'])==372
    capacity=doc(A71,'capacity_plan.json',m71)

    coordpath=A71/'shared_coordinates_v1/coordinates.parquet'
    sources={coordpath:(shared['coordinate_union'],'coordinates')}
    expected={}
    table_plan={}
    for y in YEARS:
        baseline=ROOT70/'shards'/y
        commit_path=baseline/'commit.json'
        c=json.loads(read.buffer(commit_path,m70[str(commit_path.relative_to(N))]))
        expect=c78parts[str(baseline/'features.jsonl.gz')]
        assert (expect['sha256'],expect['bytes'])==(c['compressed']['sha256'],c['compressed']['bytes'])
        assert c['year']==y and c['run_id']==SOURCE_RUN_ID and c['readback']=='COMPLETE'
        s=shared['years'][y]
        assert set(s['retained'])==set(SCHEMAS)-{'coordinates'}
        assert all(s['proof'][k]==c[k] for k in ('keys','key_sha256','plain_sha256')) and s['proof']['state_counts']==c['states']
        expected[y]=dict(keys=c['keys'],key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256'],
                         states=c['states'],uncompressed_bytes=s['proof']['uncompressed_bytes'])
        table_plan[y]={}
        for name,sp in s['retained'].items():
            path=A71/'pilot_v1/committed'/y/(name+'.parquet')
            assert Path(sp['absolute_path'])==path and sp['path']==name+'.parquet'
            assert path not in sources
            sources[path]=sp,name
            table_plan[y][name]=path
    for p,(spec,_) in sources.items():
        baseline=m71[str(p.relative_to(A71))]
        assert all(spec[k]==baseline[k] for k in ('bytes','sha256'))
    total=sum(c['bytes'] for c,_ in sources.values())
    assert len(sources)==36 and total==shared['effective_encoded_bundle_bytes']==9879650
    read.permitted=set(sources)
    authorized=save('exact_readset.json',dict(paths=[dict(path=str(p),name=name,bytes=s['bytes'],sha256=s['sha256']) for p,(s,name) in sources.items()],
        effective_bytes=total,old_year_coordinate_tables_authorized=0,source_gzip_authorized=0,
        notes='No separate remap table in frozen shared format. Existing packed carrier+namespace values are stable and per-year atom/delta tables retain mapping.'))
    print(f'READSET paths=36 bytes={total}',flush=True)
    coord=read.table(coordpath,shared['coordinate_union'],'coordinates')
    geo=Geometry(format,logical_rows(coord))
    del coord
    assert geo.count=={1:259976,2:778} and geo.collision==255
    # Recover at least one equal carrier ordinal to two distinct fully located leaves.
    x=next(c for ns,c in geo.lookup if ns==2 and (1,c) in geo.lookup)
    same_carrier=[geo.locator((2*x+i)*6+3) for i in (0,1)]
    assert len(set(same_carrier))==2
    diagnostics=Counter()
    yearly={}
    for y in YEARS:
        tables={}
        for name,p in table_plan[y].items():
            t=read.table(p,sources[p][0],name)
            tables[name]=logical_rows(t) if name in ('atoms','dictionaries') else list(logical_rows(t))
        decoder=Decoder(tables,geo)
        del t
        row_stats=Counter()
        actual=proof(decoder.rows(verify_source=True),y,row_stats)
        assert actual==expected[y],(y,'C80_FULL_CANONICAL_WIRE_DIGEST_MISMATCH')
        yearly[y]=dict(actual,observed_wire_features=dict(row_stats),A70_all_fields_plain_and_key_match=True)
        diagnostics.update(row_stats)
        decoder.clear()
        del decoder,tables
        assert rss()<1<<30
        print(f'YEAR {y} rows={actual["keys"]} exact_plain={actual["plain_sha256"]}',flush=True)
    assert sum(y['keys'] for y in yearly.values())==16287 and read.charges['table']==total
    stats=os.statvfs(H)
    free=stats.f_frsize*stats.f_bavail
    reserve=8*(1<<30);temporary=3*(1<<30)
    projected=round(total*29870297/16287)
    return dict(status='C80_A71_SHARED_FULL_WIRE_MATCH',years=yearly,wire_diagnostics=dict(diagnostics),
        full_rows=sum(y['keys'] for y in yearly.values()),full_canonical_bytes=sum(y['uncompressed_bytes'] for y in yearly.values()),
        namespaces=dict(geo.count),same_carrier_between_namespaces=geo.collision,same_carrier_example=same_carrier,
        readset=authorized,effective_encoded_payload_bytes=total,independent_code='independent.py',
        capacity=dict(accepted_geometry_keys=16287,whole_projected_bytes=projected,live_free_bytes=free,
                     reserve_bytes=reserve,temporary_and_shared_scenario_bytes=temporary,
                     live_headroom_after_reserve_temporary_and_projection=free-reserve-temporary-projected,
                     scope='Single calibration scaling scenario; no full capacity or throughput conclusion.',
                     original_A71_scenario=capacity['projection_scenarios']),
        A70_quote_gzip_opens=0,old_year_coordinates_opens=0,raw_sources=0,formula_runs=0,effect_runs=0)


if __name__=='__main__':
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    start=time.monotonic();ledger=Ledger();result={};rc=2
    print(f'START C80 pid={os.getpid()}',flush=True)
    try:
        result=verify(ledger)
        rc=0
    except Exception:
        result['failure']=traceback.format_exc()
        print(result['failure'],flush=True)
    finally:
        usage=rss()
        if usage>1<<30:rc=2
        result.update(pid=os.getpid(),exit_code=rc,seconds=time.monotonic()-start,peak_rss_bytes=usage,
            reads=list(ledger.reads.values()),read_bytes=ledger.charges,table_coverage=ledger.tables,
            threads=2,source_formula_value_loads=0)
        save('run_receipt.json',result)
        print(f'END C80 pid={os.getpid()} exit={rc} rows={result.get("full_rows")}',flush=True)
    sys.exit(rc)
