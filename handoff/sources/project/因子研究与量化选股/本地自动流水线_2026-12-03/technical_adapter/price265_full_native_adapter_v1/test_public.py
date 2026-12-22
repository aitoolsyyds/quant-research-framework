"""A 252-date artificial year, exact C140 wire and native/chunk recovery."""
from collections import Counter
from datetime import date,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

import pyarrow.parquet as pq

from annual import HERE,MATCH,PRODUCER,dir_size,need,run
from compact import Book


def exercise():
    base=PRODUCER.frozen_base()
    prior=MATCH.probe.BOUNDARY.PRIOR/'public_final'
    req=base.obj(base.pin(MATCH.probe.BOUNDARY.PRIOR.parent/'price_production_real/mock_request_v3.json'))
    original_ready=base.obj(base.pin(prior/'produced/READY.json'))
    req.update(mode='synthetic',year='2010',bucket=3,stc_profile=original_ready['stc_profile'],
               disk_reserve=8<<30,output_cap=64<<20,rss_cap=1<<30,chunk_days=4)
    _,codec,rt,frame=base.runtime(req)
    core,_,api,_,checkpoint,_=rt
    sys.path.insert(0,str(MATCH.probe.BOUNDARY.PRIOR.parent/'price_production_real'))
    original=sys.modules['annual']
    sys.modules['annual']=base
    try:
        from seed_candidate import fixture,NATIVE
    finally:
        sys.modules['annual']=original
    raw,_,_,_=fixture(api.origin,constant=True)
    start=date(2009,3,1)
    end=date(2011,1,12)
    day=start
    sessions=[]
    while day<=end:
        if day.weekday()<5 and day not in {date(2010,1,1),date(2010,1,18),date(2010,7,5),date(2010,12,24),date(2010,11,25),date(2010,9,6),date(2010,5,31),date(2010,2,15),date(2010,4,2)}:
            sessions.append(day.isoformat())
        day+=timedelta(days=1)
    # Make the fixture exactly the adopted number of scoring intervals.
    d2010=[d for d in sessions if d[:4]=='2010']
    while len(d2010)>252:
        sessions.remove(d2010.pop(len(d2010)//2))
    need(len(d2010)==252,'EXACT_ARTIFICIAL_YEAR_COUNT')
    calendar=[dict(date=a,close_at=a+'T21:00:00+00:00',ready_at=b+'T21:00:00+00:00')
              for a,b in zip(sessions,sessions[1:])]
    cal_by={s['date']:s for s in calendar}
    # Intentional later outage keeps the time bound while preserving actual
    # finite STC and nonempty dependency paths at early 2010 endpoints.
    raw=[r for r in raw if str(r['date']) in cal_by]
    for r in raw:
        r['assumed_available_at']=core.ss(cal_by[str(r['date'])]['ready_at'])
    out=HERE/'public_fixture'
    out.mkdir()
    f=out/'carrier'
    f.mkdir()
    checkpoint.save(f,{NATIVE:raw},dict(artificial=True))
    part=base.pin(f/'window.parquet')
    t=pq.ParquetFile(part['path']).read_row_group(0)
    index=dict(accepted_range=[calendar[0]['date'],calendar[-1]['date']],
               observations={str(NATIVE):{'windows':[dict(path=part['path'],part_sha256=part['sha256'],
                   cache_row_group=0,rows=t.num_rows,day_start=str(raw[0]['date']),
                   day_end=str(raw[-1]['date']),hash=frame.frame_digest(t))]}},
               natives_without_observations=[],native_coverage_unresolved=[],blocking_input_issues=False,
               duplicate_native_date_rows=0)
    put=lambda name,obj:core.put(out/name,core.wire(obj))
    req.update(parts=[part],native_index=put('native_index.json',index),
               calendar=put('calendar.json',dict(calendar=calendar)),
               input_complete=put('INPUT_COMPLETE.json',dict(artificial=True)),
               target_sha256=PRODUCER.digest({str(NATIVE):d2010}))
    req['input_manifest_sha256']=PRODUCER.digest([part,req['native_index'],req['calendar'],req['input_complete']])
    apps=[dict(observation_session=d,quote_ready_at=cal_by[d]['ready_at'],qualification_asof_at=cal_by[d]['ready_at'],
               score_at=(core.ss(cal_by[d]['ready_at'])+timedelta(seconds=1)).isoformat()) for d in d2010]
    first=run(req,out/'year',appointments=apps,targets={NATIVE:d2010},stop_after=2)
    need(not first['complete'] and first['opens']==[part] and first['published']==2,'TWO_DURABLE_CHUNKS')
    prefix=sorted((out/'year'/str(NATIVE)).glob('block_*'))
    saved=[base.pin(x/'COMMIT.json') for x in prefix]
    baseline_sizes=Counter()
    baseline_hashes={}
    def audit(codec,rows,native,days,window,meta):
        # Record independently regenerated C140 tables and per-block canonical
        # hashes before calling the new encoder. Compress only sizes in memory.
        import pyarrow as pa
        tables,h=codec.encode(rows,window)
        baseline_hashes[days[0]]=h
        for name in ('evidence','paths','facts'):
            buf=pa.BufferOutputStream()
            pq.write_table(tables[name],buf,compression='zstd',use_dictionary=True,write_statistics=True)
            baseline_sizes[name]+=buf.getvalue().size
    second=run(req,out/'year',appointments=apps,targets={NATIVE:d2010},reference=audit)
    need(second['complete'] and second['keys']==79632 and second['resumed']==2 and second['opens']==[]
         and [base.pin(x/'COMMIT.json') for x in prefix]==saved,'FULL_252_YEAR_RECOVERY_WITHOUT_SOURCE')
    got={}
    for p in (out/'year'/str(NATIVE)).glob('block_*/COMMIT.json'):
        cm=json.loads(p.read_bytes())
        got[cm['dates'][0]]=cm['canonical']
    need(len(got)==63 and all(got[d]==h for d,h in baseline_hashes.items()),'FULL_PRECOMPACT_CANONICAL')
    book=Book(codec)
    long=book.prefix('path',[[1,8],[20,4],[90,1]])
    smaller=book.prefix('path',[[1,8],[20,2]])
    need(long[0]==smaller[0] and book.restore(smaller,'path')==[[1,8],[20,2]],'RUN_LENGTH_TAIL_PREFIX')
    dc=dict(pid=os.getpid(),artificial_year_dates=252,keys=79632,chunks=63,exact_old_c140_wire=True,
            original_c140_codec_table_bytes_on_61_chunks=dict(baseline_sizes),resumed_blocks=2,
            additional_source_reads_during_resume=0,output_bytes=second['output_bytes'],peak_rss=second['peak_rss'],
            real_formula_calls=0,real_quote_reads=0,effects=False)
    put('result.json',dc)
    print(json.dumps(dc),flush=True)


if __name__=='__main__':
    exercise()
