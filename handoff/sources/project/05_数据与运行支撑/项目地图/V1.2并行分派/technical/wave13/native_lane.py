"""Annual PRICE265 candidate. Per-native immutable commits, frozen numerical kernels."""
from collections import Counter
from contextlib import ExitStack
from dataclasses import asdict
from datetime import date,timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from types import ModuleType
from uuid import uuid4

from compact import need,read_committed
from wire_book import WireBook as Book

HERE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03/technical_adapter/price265_full_native_adapter_v1')
V2=HERE.parent/'incremental_recursive_candidate_v2'


def load_v2():
    path=V2/'compare.py'
    raw=path.read_bytes()
    need(sha256(raw).hexdigest()=='747ed93792b40629e73994d63c4c8d2e8b01012ca7703b89ae17dd1e07354b83',
         'FROZEN_V2_PROBE_SOURCE')
    module=ModuleType('_annual_price265_kernel_reuse')
    module.__file__=str(path)
    sys.modules[module.__name__]=module
    exec(compile(raw,str(path),'exec'),vars(module))
    return module


MATCH=load_v2()
PRODUCER=MATCH.probe.BOUNDARY.producer
PROFILE=MATCH.probe.BOUNDARY.REAL_PROFILE
KEY=PRODUCER.KEY


def expected_grid(catalog,native,days):
    return {(d,f'SHARADAR:{native}',s,c) for d in days for s,c in catalog}


def dir_size(root):
    return sum(p.stat().st_size for p in root.rglob('*') if p.is_file())


def run(req,out,*,appointments,targets,stop_after=None,reference=None,observe=None):
    import carrier as base
    batch,codec,rt,frame=base.runtime(req)
    core,plan,api,bridge,checkpoint,sources=rt
    catalog={(r['source_id'],c) for r in plan['sources'] for c in r['components']}
    recursive=[s for s in sources if s in api.engine.seeds]
    finite=[s for s in sources if s not in api.engine.seeds]
    need(len(catalog)==316 and len(recursive)==77 and len(finite)==188
         and req['stc_profile']==PRODUCER.STC_PROFILE,'FULL_265_316_FROZEN_CATALOG')
    nplan=base.obj(req['native_index'])
    need(not nplan['blocking_input_issues'] and not nplan['native_coverage_unresolved']
         and not nplan['duplicate_native_date_rows'],'D74_FRAMES_CLOSED')
    calendar=(base.obj(req['calendar'])['calendar'] if req['mode']=='synthetic'
              else core.as_sessions(base.consume(req['calendar'],2<<20)))
    start,finish=nplan['accepted_range']
    calendar=[s for s in calendar if start<=s['date']<=finish]
    apps={a['observation_session']:a for a in appointments}
    clock={s['date']:s['ready_at'] for s in calendar}
    need(all(a['quote_ready_at']==a['qualification_asof_at']==clock[d]
             and core.ss(a['score_at'])==core.ss(clock[d])+timedelta(seconds=1) for d,a in apps.items()),
         'ADOPTED_CALENDAR_AND_SCORE')
    need(all(ds==sorted(set(ds)) and ds and set(ds)<=apps.keys() for ds in targets.values())
         and PRODUCER.digest({str(n):ds for n,ds in targets.items()})==req['target_sha256'],'PINNED_NATIVE_TARGET_GEOMETRY')
    provenance=dict(origin=api.origin,snapshot=req['snapshot'],
        calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],
        open_projection_sha=req['native_index']['sha256'],base_supply_sha=req.get('frozen_source_input_sha256', req['input_manifest_sha256']))
    binding=dict(schedule=req['target_sha256'],input=req['input_manifest_sha256'],mode=req['mode'],
                 format='NATIVE_SHARED_COMPACT_V1',chunk_days=req['chunk_days'],scope=sorted(targets))
    out.mkdir(exist_ok=True)
    meta=out/'SCOPE.json'
    if meta.exists():
        need(json.loads(meta.read_bytes())==binding,'RESUME_IDENTITY')
    else:
        core.put(meta,core.wire(binding))
    opens=[]
    total=0
    resumed=0
    published=0
    counts=Counter()
    peak=0
    log=out/('RUN_'+uuid4().hex+'.jsonl')

    def guard():
        nonlocal peak
        peak=max(peak,core.peak_rss())
        need(peak<=req['rss_cap'] and dir_size(out)<=req['output_cap']
             and shutil.disk_usage(out).free>=req['disk_reserve'],'ANNUAL_OUTPUT_RSS_OR_DISK')

    with ExitStack() as stack,log.open('xb') as journal:
        def event(value):
            journal.write(core.wire(value)+b'\n')
            journal.flush()
            os.fsync(journal.fileno())
        event(dict(event='START',pid=os.getpid(),binding=binding))
        frames=None
        def locate():
            nonlocal frames
            if frames is not None:
                return frames
            frames=base.Frames(dict(req,parts=[]),nplan,stack,frame,req['arrow_cap'])
            need(sum(r['bytes'] for r in req['parts'])<=req['prepared_encoded_cap']
                 and len({r['path'] for r in req['parts']})==len(req['parts']),'EXACT_ONCE_PREPARED_SET')
            for part in req['parts']:
                event(dict(event='BEFORE_OPEN',member=part))
                one=base.Frames(dict(req,parts=[part]),nplan,stack,frame,req['arrow_cap'])
                frames.readers.update(one.readers)
                opens.append(part)
                event(dict(event='VERIFIED_BUFFER_AND_FOOTER',member=part))
            return frames

        recalc=PRODUCER.recursive_dispatch(base)
        for native,days in sorted(targets.items()):
            guard()
            last=days[-1]
            cal=[s for s in calendar if s['date']<=last]
            folder=out/str(native)
            folder.mkdir(exist_ok=True)
            owned=folder/'source_frame'
            cb=binding|dict(native=native,end=last)
            if owned.exists():
                source_meta=json.loads((owned/'BOUNDARY.json').read_bytes())
                raw=checkpoint.load(owned,cb)[0][native]
                boundary=PRODUCER.D74Boundary(**source_meta['boundary'])
                windows=source_meta['windows']
                indexed=nplan['observations'].get(str(native),{})
                expected_windows=[x for x in indexed.get('windows',[]) if x['day_start']<=last]
                need(windows==expected_windows and boundary.native_id==native and boundary.qualification_target_sha256==req['target_sha256']
                     and boundary.verified_frame_set_sha256==PRODUCER.digest(windows)
                     and boundary.input_complete_sha256==req['input_complete']['sha256']
                     and boundary.native_index_sha256==req['native_index']['sha256'],'OWNED_FRAME_SCOPE')
            else:
                raw,boundary,windows=PRODUCER.frame_boundary(req,locate(),nplan,native,days,cal,api.origin)
                pending=folder/('.frame_pending_'+uuid4().hex)
                pending.mkdir()
                checkpoint.save(pending,{native:raw},cb)
                core.put(pending/'BOUNDARY.json',core.wire(dict(boundary=asdict(boundary),windows=windows)))
                guard()
                os.rename(pending,owned)
                event(dict(event='NATIVE_FRAME_COMMITTED',native=native,rows=len(raw)))
            obs,opening=bridge.cache_rows(raw,native,(cal[0]['date'],last),api,origin=api.origin)
            del raw
            p=api.prepare(native,cal,obs,opening,provenance=provenance)
            atoms=[x['locator'] for row in p.context.rows.values() for x in row['fields'].values()]
            del p
            table=codec.window({f'SHARADAR:{native}':atoms})
            win=codec.Window(table)
            window_file=folder/'coordinate_window.parquet'
            if window_file.exists():
                member=core.pin(window_file)
                need(codec.table_from_pin(member,'window',16<<20).equals(table),'RESUME_WINDOW_COORDINATES')
            else:
                draft=folder/('.coordinates_'+uuid4().hex)
                codec.write_parquet(draft,table)
                os.link(draft,window_file)
                draft.unlink()
                member=core.pin(window_file)
            del table,atoms
            book=Book(codec)
            ncounts=Counter()
            owned_blocks=[]
            scope=MATCH.candidate.endpoint_scope(api,boundary,provenance,PROFILE)
            order=list(reversed(range(0,len(days),req['chunk_days'])))
            existing={x.name for x in folder.glob('block_*')}
            need(existing=={f'block_{off:03}' for off in order[:len(existing)]},
                 'RESUME_COMMITTED_BLOCKS_MUST_FORM_LATEST_PREFIX')
            with MATCH.candidate.using_reuse(api,scope) as pool:
                if observe is not None:
                    observe('opened', pool, api, cal, obs, opening, windows, boundary, provenance, order[len(existing)])
                for off in order:
                    blk=days[off:off+req['chunk_days']]
                    grid=expected_grid(catalog,native,blk)
                    dest=folder/f'block_{off:03}'
                    metadata=dict(binding=binding,native=native,dates=blk,window=member)
                    if dest.exists():
                        commit=json.loads((dest/'COMMIT.json').read_bytes())
                        need(all(commit[k]==v for k,v in metadata.items()),'BLOCK_RESUME_IDENTITY')
                        k,hit=read_committed(codec,commit,dest,book,win,absorb=True)
                        resumed+=1
                    else:
                        rows=[]
                        for day in reversed(blk):
                            view,slots,visible,opens_=PRODUCER.clip(boundary,cal,obs,opening,windows,day)
                            pool.require_scope(MATCH.candidate.endpoint_scope(api,view,provenance,PROFILE))
                            rows.extend(batch.NativePrefix(rt,native,slots,visible,opens_,provenance).rows(appointments,[day],finite))
                            rows.extend(recalc(api,view,slots,visible,opens_,provenance,[apps[day]],recursive,
                                               stc_profile=PRODUCER.STC_PROFILE))
                        core.validate_rows(rows,plan,{})
                        rows.sort(key=lambda r:tuple(r[k] for k in KEY))
                        need({tuple(r[k] for k in KEY) for r in rows}==grid and len(rows)==len(grid),'FULL_ACTUAL_OUTPUT_GRID')
                        if reference is not None:
                            reference(codec,rows,native,blk,win,metadata)
                        tables,hash_expected=codec.encode(rows,win)
                        commit=metadata|dict(keys=len(rows),canonical=hash_expected,states=dict(Counter(r['status'] for r in rows)))
                        del rows
                        compact=book.pack(tables)
                        temporary=folder/('.block_pending_'+uuid4().hex)
                        temporary.mkdir()
                        refs={}
                        for name,t in compact.items():
                            refs[name]=codec.write_parquet(temporary/(name+'.parquet'),t)
                            guard()
                        del compact,tables,t
                        k,hit=read_committed(codec,commit|dict(tables=refs),temporary,book,win,absorb=False)
                        commit['tables']={n:r|dict(path=str(dest/(n+'.parquet'))) for n,r in refs.items()}
                        core.put(temporary/'COMMIT.json',core.wire(commit))
                        guard()
                        os.rename(temporary,dest)
                        published+=1
                        event(dict(event='BLOCK_COMMITTED',native=native,offset=off,keys=len(grid)))
                    need(k==grid,'RESUME_FULL_COMPONENT_GRID')
                    owned_blocks.append(core.pin(dest/'COMMIT.json'))
                    ncounts.update(hit)
                    total+=len(grid)
                    if stop_after and published==stop_after:
                        event(dict(event='SYNTHETIC_INTERRUPT_AFTER_COMMIT',native=native,offset=off))
                        if observe is not None:
                            observe('committed', pool, api, cal, obs, opening, windows, boundary, provenance, off)
                        return dict(complete=False,published=published,keys=total,opens=opens)
            counts.update(ncounts)
            native_ready=folder/'READY.json'
            record=core.wire(dict(binding=binding,keys=len(days)*316,states=dict(ncounts),blocks=owned_blocks))
            if native_ready.exists():
                need(native_ready.read_bytes()==record,'NATIVE_READY_IDENTITY')
            else:
                core.put(native_ready,record)
            event(dict(event='NATIVE_READY',native=native,keys=len(days)*316,reuse=dict(pool.counts)))
            del book,win,obs,opening
        need(total==316*sum(map(len,targets.values())) and sum(counts.values())==total,'ANNUAL_COMPLETE_GRID')
        ready=out/'READY.json'
        record=dict(binding=binding,keys=total,states=dict(counts),natives=[core.pin(out/str(n)/'READY.json') for n in sorted(targets)],
                    effects=False)
        encoded=core.wire(record)
        need(dir_size(out)+len(encoded)<=req['output_cap'],'ANNUAL_READY_BYTE_CAP')
        if ready.exists():
            need(ready.read_bytes()==encoded,'ANNUAL_RESUME_READY_IDENTITY')
        else:
            core.put(ready,encoded)
        event(dict(event='READY',keys=total,opened=len(opens),resumed=resumed,published=published))
        return dict(complete=True,keys=total,resumed=resumed,published=published,
                    opens=opens,peak_rss=peak,output_bytes=dir_size(out),ready=core.pin(ready))
