"""Time actual D111 phase calls on its already-frozen artificial provider."""
from collections import Counter
import cProfile
from functools import wraps
from pathlib import Path
import gzip
import hashlib
import json
import os
import pstats
from statistics import median
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace

import pyarrow as pa

H=Path(__file__).resolve().parent
D111=H.parent/'D_财报162前两月统一批次准备_v111'
D111_MANIFEST_SHA='2bf3e342926dc47953bcb8adf027e6c3cdf6e6d6f3f8b4153b3dcce14b0b8738'
sys.path.insert(0,str(D111))
import batch as run


def timed(fun,label,ts,ct):
    @wraps(fun)
    def wrapper(*a,**k):
        start=perf_counter()
        try:
            return fun(*a,**k)
        finally:
            ts[label]+=perf_counter()-start
            ct[label]+=1
    return wrapper


def fixture(runtime):
    manifest,raw=run.pin(D111/'delivery_manifest.json',D111_MANIFEST_SHA)
    pins=json.loads(raw)['members']
    p='artificial_v1/synthetic_input/'
    paths={role:pins[p+file] for role,file in (
        ('facts','facts.parquet'),('quality','quality.parquet'),('keys','keys.parquet'),
        ('report_context','report_context.jsonl.gz'))}
    ref=pins[p+'reference.json.gz']
    for x in (*paths.values(),ref):
        run.pin(x['path'],x)
    evidence=gzip.decompress(run.pin(paths['report_context']['path'],paths['report_context'])[1])
    occurrences=[json.loads(s) for s in evidence.splitlines()]
    part=dict(part_id=occurrences[0]['source_key_locator']['part_id'],rows=len(occurrences),files=paths)
    same=dict(runtime.plan,reference_snapshot=ref,prepared_reads=dict(parts=[part]))
    pairs=[dict(same,period='201002',decision_at='2010-03-01T21:00:01+00:00',
                    targets=['SHARADAR:101','SHARADAR:303'],expected_keys=324),
           dict(same,period='201003',decision_at='2010-04-01T20:00:01+00:00',
                targets=['SHARADAR:101'],expected_keys=162)]
    runtime.sample_by_month={'201002':['SHARADAR:303'],'201003':['SHARADAR:101']}
    return {m['period']:m for m in pairs},[*paths.values(),ref],manifest


def snapshot(pr):
    data=pstats.Stats(pr).stats
    rows=[dict(file=Path(f).name,line=l,function=n,primitive=pc,calls=nc,exclusive_s=tt,cumulative_s=ct)
          for (f,l,n),(pc,nc,tt,ct,_) in data.items()]
    return dict(exclusive=sorted(rows,key=lambda r:r['exclusive_s'],reverse=True)[:18],
                cumulative=sorted(rows,key=lambda r:r['cumulative_s'],reverse=True)[:18])


def one(old,runtime,plans,pins,profile=False):
    ts=Counter()
    ct=Counter()
    codec=runtime.codec
    original=old.calculate_native
    old.calculate_native=timed(original,'native_calculate',ts,ct)

    class Encoder(codec.Encoder):
        add=timed(codec.Encoder.add,'codec_add',ts,ct)

    # Methods are measured as called by the frozen writer. The codec's internal
    # JSON operations are still visible to cProfile in the separate run.
    rt=SimpleNamespace(**(vars(runtime)|{'codec': SimpleNamespace(**(vars(codec)|dict(
        Encoder=Encoder, Decoder=timed(codec.Decoder,'codec_decode_index',ts,ct),
        line=timed(codec.line,'canonical_line',ts,ct),
        write_tables=timed(codec.write_tables,'parquet_write',ts,ct),
        read_tables=timed(codec.read_tables,'parquet_read_hash',ts,ct))))}))
    reader=runtime.provider.d92.PreparedReader(pins,lambda e:None,sum(p['bytes'] for p in pins))
    reader.read=timed(reader.read,'prepared_same_buffer_read_hash',ts,ct)
    with TemporaryDirectory(prefix='artificial_phase_',dir=H) as home:
        out=Path(home)
        t0=perf_counter()
        pr=cProfile.Profile() if profile else None
        if pr is not None:
            pr.enable()
        try:
            t=perf_counter()
            shared=run.prepare(old,rt,plans,reader,'ARTIFICIAL')
            ts['provider_including_read']=perf_counter()-t
            for m,p in plans.items():
                rt.samples=rt.sample_by_month[m]
                path=out/m
                path.mkdir()
                t=perf_counter()
                res=run.write_month(old,rt,p,shared,'ARTIFICIAL',path,out,lambda _:None,0)
                ts['writer_including_math_and_codec']+=perf_counter()-t
                assert res['keys']==p['expected_keys'] and sum(res['states'].values())==p['expected_keys']
                ct['completed_keys']+=res['keys']
                ct['committed_buckets']+=len(res['buckets'])
        finally:
            if pr is not None:
                pr.disable()
            old.calculate_native=original
        ts['elapsed_measured_batch']=perf_counter()-t0
        assert len(reader.seen)==ct['prepared_same_buffer_read_hash']==5
        assert ct['completed_keys']==486 and ct['committed_buckets']==3 and ct['native_calculate']==3
        assert ct['canonical_line']==2*ct['completed_keys'] and ct['codec_add']==ct['completed_keys']
        return dict(seconds=ts,calls=ct,artificial_prepared_bytes=reader.bytes,
                    profiler=snapshot(pr) if pr is not None else None)


def main():
    old,rt,_,_=run.setup()
    excluded={p['path'] for p in rt.pins}
    actual=[]
    def guard(event,args):
        if event=='open' and isinstance(args[0],(str,bytes)) and os.fsdecode(args[0]) in excluded:
            actual.append(os.fsdecode(args[0]))
            raise ValueError('D113_REAL_BODY_FORBIDDEN')
    sys.addaudithook(guard)
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    plans,pins,manifest=fixture(rt)
    trace=one(old,rt,plans,pins,True)
    seq=[one(old,rt,plans,pins) for i in range(5)]
    medians={k:dict(median_s=median(r['seconds'][k] for r in seq),
                   min_s=min(r['seconds'][k] for r in seq),max_s=max(r['seconds'][k] for r in seq))
             for k in seq[0]['seconds']}
    assert not actual and all(r['calls']==seq[0]['calls'] for r in seq)
    run.save(H/'artificial_profile.json',dict(status='D113_ARTIFICIAL_HOTSPOT_OBSERVATION_ONLY',
         prepared_real_opens=actual,native_pid=os.getpid(),effects=0,freeze=manifest,fixture_pins=pins,
         profiled_trace=trace,plain_runs=seq,plain_summary=medians))
    print('D113_PROFILE',os.getpid(),ct_summary(seq[0]))
    print(json.dumps(medians,sort_keys=True))


def ct_summary(r):
    return {k:r['calls'][k] for k in ('completed_keys','native_calculate','committed_buckets','canonical_line')}


if __name__=='__main__':
    main()
