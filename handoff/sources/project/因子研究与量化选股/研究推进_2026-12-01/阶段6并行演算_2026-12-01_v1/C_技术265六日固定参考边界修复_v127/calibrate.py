"""Six adopted PRICE265 dates with frozen fixed-seed kernels and one cache read per bucket."""
import argparse
from collections import Counter
from datetime import date, datetime, timedelta
from fractions import Fraction
from hashlib import file_digest, sha256
from pathlib import Path
from types import ModuleType
import csv
import gzip
import json
import math
import os
import resource
import shutil
import sys

HERE=Path(__file__).resolve().parent
C125=HERE.parent/'C_技术265六日两桶校准入口准备_v125'
FIXED='C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1'
SEED='2018-01-02'
STC_SEED='1997-12-31'
OPEN_BOUND=103990729


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def wire(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def hash_bytes(raw):
    return sha256(raw).hexdigest()


def read(desc):
    p=Path(desc['path'])
    require(p.resolve()==p,'EXACT_PATH')
    raw=p.read_bytes()
    require((len(raw),hash_bytes(raw))==(desc['bytes'],desc['sha256']),f'PIN {p.name}')
    return raw


def pin(path):
    with path.open('rb') as handle:
        return dict(path=str(path),bytes=path.stat().st_size,sha256=file_digest(handle,'sha256').hexdigest())


def obj(desc):
    return json.loads(read(desc))


def frozen_module(desc,name):
    m=ModuleType(name)
    m.__file__=desc['path']
    sys.modules[name]=m
    exec(compile(read(desc),desc['path'],'exec'),vars(m))
    return m


def ss(value):
    return datetime.fromisoformat(value)


def peak_rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def as_sessions(calendar):
    rows=list(csv.DictReader(gzip.decompress(calendar).decode('utf-8-sig').splitlines()))
    return [dict(date=r['session_date'],close_at=ss(r['close']).isoformat(),ready_at=ss(s['close']).isoformat())
            for r,s in zip(rows,rows[1:])]


def groups(api,days,sources):
    finite=[s for s in sources if s not in api.engine.seeds]
    standard=[s for s in sources if api.engine.seeds.get(s)==SEED]
    stc=[s for s in sources if api.engine.seeds.get(s)==STC_SEED]
    require(len(finite)+len(standard)+len(stc)==len(sources),'EXACT_REGISTERED_SEED_AXIS')
    early=[a for a in days if a<SEED]
    late=[a for a in days if a>=SEED]
    for era, routes in ((early,finite+standard),(late,finite)):
        if era and routes:
            yield era,routes,None
    if late and standard:
        yield late,standard,SEED
    if days and stc:
        yield days,stc,STC_SEED


def calculate(api,native,days,calendar,appointments,observed,opens,provenance,sources):
    """Prepare per distinct logical window, with shared decoded observations for all routes."""
    positions={slot['date']:i for i,slot in enumerate(calendar)}
    require(days==sorted(set(days)) and all(a in appointments for a in days),'EXACT_AUTHORIZED_DAY_LIST')
    asset=f'SHARADAR:{native}'
    out=[]
    for period_days,routes,seed in groups(api,days,sources):
        require(seed is None or seed in positions,'REGISTERED_SEED_CALENDAR_NOT_BOUND')
        last=positions[period_days[-1]]
        first=positions[seed] if seed else positions[period_days[0]]-199
        require(0<=first<=last,'EXACT_SEED_OR_FINITE_CONTAINER')
        segment=calendar[first:last+1]
        begin,end=map(date.fromisoformat,(segment[0]['date'],segment[-1]['date']))
        input_rows={d:r for d,r in observed.items() if begin<=d<=end}
        input_open={k:r for k,r in opens.items() if begin<=k[1]<=end}
        qs=[]
        for day in period_days:
            r=appointments[day]
            slot=calendar[positions[day]]
            require(r['quote_ready_at']==slot['ready_at']==r['qualification_asof_at'] and
                    ss(r['score_at'])==ss(slot['ready_at'])+timedelta(seconds=1),'EXACT_DAILY_CLOCK')
            qs.append(dict(period_id=day,observation_endpoint=day,signal_at=r['score_at'],output_ids=[asset]))
        prepared=api.prepare(native,segment,input_rows,input_open,provenance=provenance)
        locator_dates={}
        for (_,i),cell in prepared.context.rows.items():
            for info in cell['fields'].values():
                loc=info['locator']
                cur=segment[i]['date']
                require(locator_dates.setdefault(loc,cur)==cur,'AMBIGUOUS_LOCATOR_DATE')
        with api.mod.LOCK:
            try:
                answer=api.engine.calculate(prepared,api.engine.bind(prepared,qs,routes))
            finally:
                api.engine.runtime.ht_cache.clear()
                api.engine.runtime.cert_cache.clear()
        for row in answer:
            when=row['period_id']
            require(when in period_days and row['origin']==api.origin and row['security_id']==asset
                    and row['signal_available_at']==appointments[when]['score_at'],'EXACT_NATIVE_OUTPUT')
            latest=row['latest_input_available_at']
            require(latest is None or ss(latest)<=ss(row['signal_available_at']),'DEPENDENCY_IN_FUTURE')
            require(all(loc in locator_dates and locator_dates[loc]<=when
                        for loc in row['dependency_locators']),'PHYSICAL_DEPENDENCY_AFTER_OBSERVATION_OR_UNBOUND')
            if row['source_id'] in api.engine.seeds:
                expected=api.engine.seeds[row['source_id']]
                require(row['seed_identity']['seed_date']==expected,'SEED_DRIFT')
                if when<expected:
                    require(row['status']=='SOURCE_NULL' and row['raw'] is None and
                            row['reason_codes']==['BEFORE_REGISTERED_SEED'],'EARLY_FIXED_SEED_MUST_REMAIN_NULL')
                else:
                    require(row['prefix_bars']==positions[when]-positions[expected]+1
                            and row['seed_identity']['seed_index']==0,'FIXED_PREFIX_EXACT_LENGTH')
            row.update(history_profile=FIXED,actual_available_at=None,actual_published_at=None,
                       native_security_id=native,input_frequency='daily',score_frequency='daily_observation',
                       qualification_asof_at=appointments[when]['qualification_asof_at'])
        out.extend(answer)
    keys=lambda r:(r['period_id'],r['security_id'],r['source_id'],r['component_id'])
    result=sorted(out,key=keys)
    expected={(d,asset,s,c) for d in days for s in sources for c in api.engine.catalog[s]['components']}
    require(len(result)==len(expected) and {keys(row) for row in result}==expected,'EXACT_COMPONENT_GRID')
    return result


def encode_rows(rows):
    """Intern locator atoms, coalesce only consecutive dictionary positions, preserve ordered duplicates."""
    atoms=[]
    lookup={}
    coded=[]
    source=sha256()
    for row in rows:
        source.update(wire(row)+b'\n')
        runs=[]
        for item in row['dependency_locators']:
            require(isinstance(item,str),'EXACT_LOCATOR_SCALAR')
            i=lookup.get(item)
            if i is None:
                i=len(atoms)
                lookup[item]=i
                atoms.append(item)
            if runs and runs[-1][0]+runs[-1][1]==i:
                runs[-1][1]+=1
            else:
                runs.append([i,1])
        stored=dict(row)
        stored['dependency_locators']=runs
        coded.append(stored)
    compressed=gzip.compress(wire(dict(codec='C125_ORDERED_ATOM_RUNS_V1',atoms=atoms,rows=coded)),
                             compresslevel=4,mtime=0)
    restored=sha256()
    count=0
    for row in decode_rows(compressed):
        restored.update(wire(row)+b'\n')
        count+=1
    require(count==len(rows) and restored.hexdigest()==source.hexdigest(),'ORDERED_CANONICAL_CODEC_ROUNDTRIP')
    return compressed,source.hexdigest()


def decode_rows(blob):
    pack=json.loads(gzip.decompress(blob))
    require(pack['codec']=='C125_ORDERED_ATOM_RUNS_V1','EXACT_CODEC_VERSION')
    atoms=pack['atoms']
    for row in pack['rows']:
        ordered=[]
        for start,length in row['dependency_locators']:
            require(type(start) is type(length) is int and length>0 and
                    0<=start<start+length<=len(atoms),'LOCATOR_RUN_BOUNDS')
            ordered.extend(atoms[start:start+length])
        row['dependency_locators']=ordered
        yield row


def independent(plan,native,days,source_rows,calendar,appointments,oracle):
    """Freeze literal only for prespecified cases before any use of the registered numeric kernels."""
    chosen={(z[0],int(str(z[1]).split(':')[-1])) for v in plan['proposed_anchor_selection'].values() for z in v}
    if (native%64,native) not in chosen:
        return {}
    pos={c['date']:i for i,c in enumerate(calendar)}
    by={r['date']:r for r in source_rows}
    out={}
    for day in days:
        cutoff=ss(appointments[day]['score_at'])
        i=pos[day]
        require(i>=29,'SMA30_LITERAL_CALENDAR_HISTORY')
        sample=calendar[i-29:i+1]
        raw=[by.get(date.fromisoformat(s['date'])) for s in sample]
        good=len(raw)==30 and all(r is not None and r['close'] is not None and math.isfinite(r['close'])
                    and r['close']>0 and not r['field_issue_mask']&776 and r['assumed_available_at'] is not None
                    and r['assumed_available_at']<=cutoff for r in raw)
        values={}
        if good:
            values['TALIB::SMA']=dict(state='FINITE',expected=oracle.pack(
                sum((Fraction.from_float(r['close']) for r in raw),Fraction())/30))
        if day<SEED:
            values.update({k:dict(state='SOURCE_NULL',expected=None) for k in ('TALIB::EMA','TALIB::RSI')})
        else:
            seq=calendar[pos[SEED]:i+1]
            require(len(seq)>=30,'PILOT_LITERAL_SELECTED_WINDOW')
            literal=oracle.reference(source_rows,seq,cutoff)
            values.update({k:dict(state=literal['state'],expected=v) for k,v in literal['expected'].items()})
        out[day]=values
    return out


def validate_rows(rows,plan,expected):
    specs={x['source_id']:x for x in plan['sources']}
    for r in rows:
        s=specs[r['source_id']]
        k=r['component_id']
        kind=s.get('raw_kind',s.get('scalar_kinds'))
        kind=kind[k] if isinstance(kind,dict) else kind
        kind='float64' if kind=='float' else kind
        require(r['parameters']==s['parameters'] and r['route_id']==s['route_id'] and r['source_version']==s['source_version']
                and r['project_version']==s['project_version'] and r['scalar_kind']==kind,'EXACT_SOURCE_VERSION_OR_TYPE')
        require(r['status'] in {'SOURCE_NULL','HELD','FINITE'} and
                (r['raw'] is not None)==(r['status']=='FINITE'),'EXACT_OUTPUT_STATE')
        e=expected.get(r['period_id'],{}).get(r['source_id'])
        if e is not None:
            v=e['expected']
            require(r['status']==e['state'] and ((v is None and r['raw'] is None) or
                (v is not None and r['raw'] is not None and math.isclose(r['raw'],
                 float(Fraction(int(v[0],16),int(v[1],16))),rel_tol=1e-12,abs_tol=1e-12))),
                 'INDEPENDENT_LITERAL_DIFFERENCE '+str((r['period_id'],r['security_id'],r['source_id'])))


def put(path,blob):
    draft=path.with_name(path.name+'.pending')
    with draft.open('xb') as f:
        f.write(blob)
        f.flush()
        os.fsync(f.fileno())
    os.link(draft,path)
    draft.unlink()
    return dict(path=str(path),bytes=len(blob),sha256=hash_bytes(blob))


def footprint(folder):
    return sum(p.stat().st_size for p in folder.rglob('*') if p.is_file())


def room(run,bucket,caps,pending):
    require(footprint(run)+pending<=caps['combined_outputs_bytes'] and
            (bucket is None or footprint(bucket)+pending<=caps['output_bytes_per_bucket'])
            and shutil.disk_usage(run).free>=caps['disk_reserve_bytes']+pending,
            'OUTPUT_OR_FREE_SPACE_BUDGET')


def run_with_receipt(out,body,ledger,commits):
    try:
        return body()
    except BaseException as error:
        try:
            put(out/'FAILURE.json',wire(dict(error=repr(error),pid=os.getpid(),ledger=ledger,
                  commits=commits,automatic_retry=False,effects=False)))
        except OSError as record_error:
            print('C127_FAILURE_RECEIPT_WRITE_FAILED',repr(record_error),file=sys.stderr,flush=True)
        raise


def main():
    import pyarrow as pa
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--release',required=True,type=Path)
    parser.add_argument('--release-sha256',required=True)
    args=parser.parse_args()
    release=pin(args.release.resolve())
    require(release['sha256']==args.release_sha256,'EXACT_RELEASE')
    auth=obj(release)
    ready=obj(auth['code_ready'])
    mf=obj(ready['manifest'])
    plan=obj(auth['readset'])
    require(auth['status']=='ROOT_RELEASED_C127_SIX_PRICE_DATES_TWO_BUCKETS_FIXED_REFERENCE'
            and Path(auth['code_ready']['path'])==HERE/'CODE_READY.json' and Path(auth['readset']['path'])==C125/'readset.json'
            and mf['members']['calibrate.py']==pin(Path(__file__).resolve()) and ready['readset']==auth['readset']
            and auth['qualification_acceptance']==plan['qualification_acceptance']
            and auth['profiles']==[FIXED] and auth['native_first_enabled'] is False and auth['effects'] is False
            and auth['caps']==plan['caps'] and auth['keys']==plan['price_key_count']==162108,
            'EXACT_ROOT_RELEASE_SCOPE')
    coverage=obj(auth['coverage_clearance'])
    require(coverage['status']=='ROOT_ACCEPTED_C125_BASE_CACHE_OR_PROVEN_EQUIVALENT_COVERAGE'
            and coverage['readset']==auth['readset'] and coverage['uncovered_eligible_native_keys']==[]
            and coverage['unbound_effective_overlay_native_keys']==[], 'BASE_CACHE_COVERAGE_AND_NAMESPACE')
    out=Path(auth['out'])
    require(out.resolve()==out and out.parent==HERE and not out.exists(),'EXCLUSIVE_RUN')
    require(shutil.disk_usage(HERE).free>=plan['caps']['disk_reserve_bytes']+plan['caps']['combined_outputs_bytes'],'RESERVE')
    require(sum(b['keys'] for b in plan['expected_bucket_bounds'])==auth['keys'],'SUM_OF_BUCKET_KEY_COUNTS')
    require(max(s['sessions'] for s in plan['sources'] if 'sessions' in s)==200,'FROZEN_FINITE_MAX_WINDOW')
    out.mkdir()
    ledger=[]
    committed=[]
    print(f'C127_START pid={os.getpid()}',flush=True)
    def work():
        pa.set_cpu_count(2)
        pa.set_io_thread_count(2)
        mods={label:frozen_module(desc,'_c125_'+label) for label,desc in plan['upstream_code'].items()}
        calendar=as_sessions(read(plan['calendar']))
        appointments={x['observation_session']:x for x in plan['adopted_price_days']}
        api=mods['b56'].NativeAPI(mods['b56'].REAL)
        sources=[s['source_id'] for s in plan['sources']]
        require(set(sources)==set(api.engine.sources) and len(sources)==265,'ACTUAL_SOURCE_REGISTRY')
        total_keys=0
        for bucket in plan['expected_bucket_bounds']:
            h=out/f"bucket_{bucket['bucket']}"
            h.mkdir()
            before=len(ledger)
            def read_once(desc):
                require(desc['path'] not in {x['path'] for x in ledger},'DUPLICATE_PREPARED_OPEN')
                ledger.append(dict(path=desc['path'],returned=False,bytes=0))
                path=Path(desc['path'])
                require(path.resolve()==path and path.stat().st_size==desc['bytes'],'CACHE_STAT')
                with path.open('rb') as handle:
                    buf=handle.read(desc['bytes']+1)
                ledger[-1].update(returned=True,bytes=len(buf))
                require(len(buf)==desc['bytes'] and hash_bytes(buf)==desc['sha256'],'CACHE_PIN')
                ledger[-1]['pin_verified']=True
                return buf
            def frame(table):
                require(pa.total_allocated_bytes()<=plan['caps']['peak_active_arrow_bytes'],'ACTIVE_ARROW_LIMIT')
                return mods['frame'].frame_digest(table)
            for t in bucket['targets']:
                require(t['start']==STC_SEED and t['end']==t['dates'][-1] and
                        all(a in appointments for a in t['dates']),'EXACT_BOUND_NATIVE_ARCHIVE_WINDOW')
            payload=mods['bridge'].load_bucket(bucket,read_once,frame)
            require(len(ledger)-before==len(bucket['parts']) and peak_rss()<=plan['caps']['peak_rss_bytes'],'BUCKET_READ_OR_RSS_BUDGET')
            put(h/'cache_ledger.json',wire(ledger[before:]))
            controls={Path(x['path']).name:x for x in bucket['controls']}
            parents={'release':release,'readset':auth['readset'],'bucket':bucket['bucket'],'inputs':[p['pin'] for p in bucket['parts']]}
            checkpoint_root=h/'native_checkpoints'
            checkpoint_root.mkdir()
            checkpoints=[]
            for target in bucket['targets']:
                native=target['native']
                own=checkpoint_root/str(native)
                own.mkdir()
                require(pa.total_allocated_bytes()<=plan['caps']['peak_active_arrow_bytes'],'ACTIVE_ARROW_LIMIT')
                room(out,h,plan['caps'],(12<<20)+(256<<10))
                ck=mods['checkpoint'].save(own,{native:payload[native]},parents)
                checkpoints.append(dict(native=native,manifest=pin(own/'window_manifest.json'),body=ck['parquet']))
                require(sum(p.stat().st_size for p in h.rglob('*') if p.is_file())+(256<<10)
                        <=plan['caps']['output_bytes_per_bucket'] and peak_rss()<=plan['caps']['peak_rss_bytes'],
                        'CHECKPOINT_OUTPUT_OR_RSS_BUDGET')
            put(h/'CHECKPOINTS.json',wire(checkpoints))
            count=0
            state=Counter()
            files=[]
            keys=[]
            for target in bucket['targets']:
                native=target['native']
                raw=payload.pop(native)
                cases=independent(plan,native,target['dates'],raw,calendar,appointments,mods['oracle'])
                if cases:
                    put(h/f'{native}.literal.json',wire(cases))
                obs,opens=mods['bridge'].cache_rows(raw,native,(target['start'],target['end']),api,origin=api.origin)
                provenance=dict(origin=api.origin,snapshot='B54_REAL_C125_D77_FIXED',
                    calendar_id='B54_REAL_XNAS_C125',open_projection_sha=auth['readset']['sha256'],
                    base_supply_sha=controls['INPUT_COMPLETE.json']['sha256'])
                rows=calculate(api,native,target['dates'],calendar,appointments,obs,opens,provenance,sources)
                validate_rows(rows,plan,cases)
                coded,exact=encode_rows(rows)
                room(out,h,plan['caps'],len(coded)+(128<<10))
                require(peak_rss()<=plan['caps']['peak_rss_bytes'],'BUCKET_RSS_BUDGET')
                files.append(dict(**put(h/f'{native}.native.json.gz',coded),canonical_sha256=exact,keys=len(rows)))
                count+=len(rows)
                state.update(r['status'] for r in rows)
                keys.extend((r['period_id'],r['security_id'],r['source_id'],r['component_id']) for r in rows)
                del rows
            require(count==bucket['keys'] and hash_bytes(wire(sorted(keys)))==bucket['keys_sha256'],'EXACT_BUCKET_KEYSET')
            commit=wire(dict(keys=count,states=state,files=files,role=FIXED,
                        keys_sha256=bucket['keys_sha256'],cache_objects=ledger[before:]))
            room(out,h,plan['caps'],len(commit))
            committed.append(put(h/'COMMIT.json',commit))
            total_keys+=count
            print(f'C125_BUCKET_DONE {bucket["bucket"]} keys={count}',flush=True)
        require(len(ledger)==22 and sum(x['bytes'] for x in ledger)==OPEN_BOUND,'EXACT_CACHE_ONE_PASS')
        require(total_keys==auth['keys'],'FINAL_COMPUTED_KEYS')
        ready_bytes=wire(dict(profile=FIXED,commits=committed,keys=total_keys,
             source_reads=0,native_first_rows=0,effects=False,peak_rss=peak_rss(),pid=os.getpid()))
        room(out,None,plan['caps'],len(ready_bytes))
        put(out/'READY.json',ready_bytes)
    run_with_receipt(out,work,ledger,committed)


if __name__=='__main__':
    main()
