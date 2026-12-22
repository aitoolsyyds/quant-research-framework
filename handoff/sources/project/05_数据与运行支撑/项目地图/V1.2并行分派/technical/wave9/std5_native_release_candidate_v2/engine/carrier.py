"""One bucket-year over existing native-frame carriers and the adopted output roster."""
import argparse
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import date
from hashlib import sha256
import importlib.util
import io
import json
import math
import os
from pathlib import Path
import re
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

HERE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/本地自动流水线_2026-12-03/technical_adapter/price_production_real')
PIPELINE=HERE.parents[1]
PROJECT=PIPELINE.parent
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
ROOT=PROJECT/'中控/新中控接手_2026-12-01'
CODEC=NUM/'C_技术265列式有界对照入口_v140/codec.py'
BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave9/std5_native_release_candidate_v2/engine/batch.py')
STAGE='calculation_correctness_only'
TASK='price265-prepared-carrier-fixture'
FULL=316


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def pin(path,data=None):
    if data is None:
        data=path.read_bytes()
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def consume(ref,limit):
    p=Path(ref['path'])
    need(p.is_absolute() and p.resolve()==p and (p.is_relative_to(PROJECT) or p == BASE or (p.suffix == '.json' and p.is_relative_to(Path('/Users/LOCAL_USER/Documents/项目/量化研究/05_数据与运行支撑/项目地图/V1.2并行分派/technical/wave9/std5_native_release_candidate_v2/outputs')))) and
         p.name!='dependency_windows.json' and 0<=ref['bytes']<=limit and p.stat().st_size==ref['bytes'],
         'PIN_PATH_SIZE_OR_SCOPE')
    with p.open('rb') as f:
        data=f.read(ref['bytes']+1)
    need(pin(p,data)==ref,'FROZEN_INPUT_PIN')
    return data


def obj(ref):
    return json.loads(consume(ref,8<<20))


def module(ref,name):
    raw=consume(ref,128<<10)
    spec=importlib.util.spec_from_file_location(name,ref['path'])
    mod=importlib.util.module_from_spec(spec)
    sys.modules[name]=mod
    exec(compile(raw,ref['path'],'exec'),vars(mod))
    return mod


def check_request(path,digest,out):
    need(path.is_absolute() and out.is_absolute() and path.resolve()==path and out.resolve()==out and
         path.is_relative_to(HERE) and out.is_relative_to(HERE/'outputs'),'EXACT_JOB_PATH')
    body=path.read_bytes()
    need(sha256(body).hexdigest()==digest,'EXACT_REQUEST_HASH')
    req=json.loads(body)
    need(req['stage']==STAGE and req['efficacy_authorized'] is False and req['output']==str(out)
         and req['components']==FULL and req['sources']==265 and 1<=req['endpoint_block']<=8,
         'EXACT_STAGE_AND_OUTPUT_CONTRACT')
    need(req['mode'] in ('synthetic','prepared_real'),'KNOWN_CARRIER_MODE')
    if req['mode']=='prepared_real':
        # This implementation contains the fixed engine, never the formal
        # early-history recursion. A concrete approval can only run a reference.
        need(req.get('use')=='legacy_fixed_reference_only' and
             req.get('reference_profile')=='C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1',
             'FORMAL_EARLY_HISTORY_PROFILE_NOT_REGISTERED')
        # The scheduler policy pins this registered specification after one adoption.
        # No per-child mutable authorization file is consumed.
        authority=req.get('adopted_production_policy')
        oracle=req.get('independent_expected')
        need(type(authority) is dict and type(oracle) is dict and
             Path(authority['path']).parent==ROOT and Path(oracle['path']).is_relative_to(PIPELINE/'validation'),
             'REAL_CARRIER_NOT_REGISTERED_OR_NO_INDEPENDENT_EXPECTATION')
        approved=obj(authority)
        need(approved['status']=='ADOPTED_PRICE265_BUCKET_YEAR_PREPARED_INPUTS' and
             approved['scope_pin']==req['scope_pin'] and approved['effect_calls']==0,'EXACT_REAL_ADOPTION')
        s=obj(req['scope_pin'])
        need(req['bucket']==s['bucket']==44 and req['year']==s['year']=='2010' and
             req['parts']==s['parts'] and req['qual_npz']==s['qual_npz'] and req['qual_index']==s['qual_index']
             and req['native_index']==s['native_index'] and req['census']==s['census']
             and req['calendar']==s['calendar'],'EXACT_ADOPTED_FIRST_BUCKET_BINDING')
    return req


def selected_targets(req,index,arrays,census):
    apps=index['appointments']
    days=[r['observation_session'] for r in apps]
    require_dates=(days and days==sorted(set(days)) and all(d[:4]==req['year'] for d in days))
    need(require_dates and arrays['date'].tolist()==[x['decision_session'] for x in apps]
         and index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
         and index['actual_available_at'] is index['actual_published_at'] is None,'EXACT_ROSTER_AXIS_AND_TIMING')
    natives=arrays['native']
    state=arrays['state']
    need(natives.ndim==1 and natives.dtype.kind in 'iu' and len(set(map(int,natives)))==len(natives)
         and state.shape==(len(days),len(natives)) and state.dtype.kind in 'iu'
         and np.isin(state,[0,1,2]).all(),'EXACT_THREE_STATE_ROSTER')
    if req['mode']=='prepared_real':
        need(len(natives)==21052 and len(days)==252,'ACTUAL_FULL_BUCKET_YEAR_REQUIRED')
    ids=[int(n) for n in natives if int(n)%64==req['bucket']]
    need(set(ids)=={m['native'] for m in census['rows']},'BUCKET_CENSUS_DRIFT')
    positions=np.flatnonzero(natives%64==req['bucket'])
    targets={}
    for j in positions:
        flags=state[:,j]==1
        if flags.any():
            targets[int(natives[j])]=[d for d,t in zip(days,flags,strict=True) if t]
    return apps,targets


class Frames:
    """Each accepted Parquet container is hashed and opened once. Decode one native at a time."""
    def __init__(self,req,native_index,stack,frame,active_arrow):
        self.by_native=native_index['observations']
        self.frame=frame
        self.reads=[]
        self.readers={}
        self.used=set()
        self.active_arrow=active_arrow
        whole=req['prepared_encoded_cap']
        need(sum(x['bytes'] for x in req['parts'])<=whole and len({x['path'] for x in req['parts']})==len(req['parts']),
             'PREPARED_CONTAINER_BYTE_CAP')
        for ref in req['parts']:
            raw=consume(ref,whole)
            reader=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False)
            stack.callback(reader.close)
            self.readers[ref['path']]=(reader,ref)
            self.reads.append(ref)
            del raw

    def native(self,native,end):
        raw=[]
        for f in self.by_native.get(str(native),{}).get('windows',[]):
            if f['day_start']>end:
                continue
            reader,ref=self.readers[f['path']]
            loc=(f['path'],f['cache_row_group'])
            need(loc not in self.used and f['part_sha256']==ref['sha256'],'FRAME_IDENTITY_OR_REPEAT')
            self.used.add(loc)
            need(reader.metadata.row_group(f['cache_row_group']).total_byte_size<=self.active_arrow,
                 'PREDECODE_FRAME_CAP')
            table=reader.read_row_group(f['cache_row_group'],use_threads=False)
            need(len(table)==f['rows'] and table.nbytes<=self.active_arrow
                 and self.frame.frame_digest(table)==f['hash'],'D77_EXACT_FRAME_HASH')
            for row in table.to_pylist():
                need(row['native_security_id']==native,'FRAME_CONTAINS_WRONG_NATIVE')
                if row['date'].isoformat()<=end:
                    raw.append(row)
        raw.sort(key=lambda r:r['date'])
        need(len(raw)==len({r['date'] for r in raw}),'DUPLICATE_NATIVE_DAILY_ROW')
        return raw


def runtime(req):
    need(req['code']['batch']['path']==str(BASE) and req['code']['codec']['path']==str(CODEC),'FROZEN_ENGINE_PATHS')
    b=module(req['code']['batch'],'_prepared_group_batch')
    codec=module(req['code']['codec'],'_prepared_group_codec')
    rt=b.runtime(artificial=req['mode']=='synthetic')
    core,plan,_,_,_,_=rt
    frame=core.frozen_module(plan['upstream_code']['frame'],'_prepared_group_frames')
    return b,codec,rt,frame


def compute(req,out):
    need(not out.exists(),'EXCLUSIVE_OUTPUT')
    b,codec,rt,frame=runtime(req)
    core,_,api,_,_,_=rt
    request_end=req['year']+'-12-31'
    control=obj(req['qual_index'])
    data=consume(req['qual_npz'],req['mask_encoded_cap'])
    with np.load(io.BytesIO(data),allow_pickle=False) as arr:
        apps,targets=selected_targets(req,control,{x:arr[x] for x in ('native','date','state')},obj(req['census']))
    del data
    need(bool(targets),'NO_ELIGIBLE_NATIVE_ENDPOINT')
    nplan=obj(req['native_index'])
    need(nplan['blocking_input_issues'] is False and not nplan['native_coverage_unresolved']
         and not nplan['duplicate_native_date_rows'],'UNBOUND_HARD_INPUT_ISSUE')
    if req['mode']=='synthetic':
        cal=obj(req['calendar'])['calendar']
    else:
        cal=core.as_sessions(consume(req['calendar'],2<<20))
    cal=[r for r in cal if r['date']<=request_end]
    lookup={r['date']:r for r in cal}
    need(all(a['qualification_asof_at']==lookup[a['observation_session']]['ready_at'] for a in apps),'ROSTER_MARKET_CLOCK_MISMATCH')
    prov=dict(origin=api.origin,snapshot=req['snapshot'],calendar_id=api.origin_prefix+'CAL_'+req['calendar']['sha256'],
              open_projection_sha=req['native_index']['sha256'],base_supply_sha=req['input_manifest_sha256'])
    out.mkdir()
    output_pins=[]
    counts=Counter()
    expected=sum(map(len,targets.values()))*FULL
    if req['mode']=='prepared_real':
        gold=obj(req['independent_expected'])
        projected={str(k):v for k,v in sorted(targets.items())}
        need(gold['target_sha256']==sha256(core.wire(projected)).hexdigest() and
             gold['component_keys']==expected,'INDEPENDENT_TARGETS_CONFIRM_ACTUAL_ROSTER_SCOPE')
    with ExitStack() as stack:
        frames=Frames(req,nplan,stack,frame,req['arrow_cap'])
        for native,days in sorted(targets.items()):
            raw=frames.native(native,days[-1])
            # Cache census preserves legitimate absent quote history. It is not an output filter.
            if not raw:
                listed=nplan['observations'].get(str(native))
                need(native in nplan['natives_without_observations'] or
                     (listed is not None and all(f['day_start']>days[-1] for f in listed['windows'])),
                     'UNEXPLAINED_ABSENT_NATIVE_PREFIX')
            prefix=b.NativePrefix.prepare(rt,native,cal,raw,prov)
            end=date.fromisoformat(days[-1])
            slots=[r for r in cal if r['date']<=days[-1]]
            prepared=api.prepare(native,slots,{k:v for k,v in prefix.observed.items() if k<=end},
                                 {k:v for k,v in prefix.opening.items() if k[1]<=end},provenance=prov)
            lookup_loc=[v['locator'] for row in prepared.context.rows.values() for v in row['fields'].values()]
            del prepared
            window_table=codec.window({f'SHARADAR:{native}':lookup_loc})
            window=codec.Window(window_table)
            dest=out/str(native)
            dest.mkdir()
            win=codec.write_parquet(dest/'window.parquet',window_table)
            del window_table
            output_pins.append(win)
            for i in range(0,len(days),req['endpoint_block']):
                sub=days[i:i+req['endpoint_block']]
                rows=prefix.rows(apps,sub)
                counts.update(x['status'] for x in rows)
                target=dest/f'block_{i:03}'
                available=req['output_cap']-core.footprint(out)
                need(available>0,'BUCKET_YEAR_OUTPUT_CAP')
                def observe(_):
                    need(core.peak_rss()<=req['rss_cap'] and core.footprint(out)<=req['output_cap'],
                         'BUCKET_YEAR_STAGE_RESOURCE_CAP')
                codec.publish_year(target,req['year'],rows,win,req['input_manifest_sha256'],available,locators=window,observe=observe)
                output_pins.append(core.pin(target/'COMMIT.json'))
                del rows
            need(core.peak_rss()<=req['rss_cap'] and core.footprint(out)<=req['output_cap'],'BUCKET_YEAR_RUNTIME_CAP')
            del raw,prefix,window,lookup_loc
        receipts=dict(prepared_once=frames.reads,selected_row_groups=len(frames.used))
    need(sum(counts.values())==expected,'BUCKET_YEAR_COMPONENT_COUNT')
    core.put(out/'READY.json',core.wire(dict(year=req['year'],bucket=req['bucket'],scope=req['mode'],
       expected=expected,observed=counts,targets=targets,files=output_pins,receipts=receipts,
       profile_use='fixed_reference_only',
       input_manifest_sha256=req['input_manifest_sha256'],peak_rss=core.peak_rss(),effects=False)))
    print(f'PRICE265_PREPARED_BUCKET_DONE rows={expected}',flush=True)


def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('mode',choices=('compute','check'))
    ap.add_argument('request',type=Path)
    ap.add_argument('sha256')
    ap.add_argument('out',type=Path)
    args=ap.parse_args()
    req=check_request(args.request,args.sha256,args.out)
    if args.mode=='compute':
        compute(req,args.out)
    else:
        from independent_adapter import check
        check(req,args.out)


if __name__=='__main__':
    main()
