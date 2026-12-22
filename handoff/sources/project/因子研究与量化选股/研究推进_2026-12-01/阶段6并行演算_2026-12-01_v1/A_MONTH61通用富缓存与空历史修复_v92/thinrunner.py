"""MONTH61 producer with the A86 rich cache and A89 empty-history unit repair."""
import argparse
import fcntl
from collections import Counter
from contextlib import ExitStack, contextmanager
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import traceback
from uuid import uuid4

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from frozen_a73 import A73, HERE, INPUT_SHA, THIN_SHA, ORIGINAL_RUNNER_SHA, load_prepare
from batch_axis import C79_SHA, A66_SHA, GLOBAL_KEYS
from types import ModuleType

VERIFIER_PATH=HERE/'commit_guard.py'
VERIFIER_BYTES=VERIFIER_PATH.read_bytes()
VERIFIER_SHA=sha256(VERIFIER_BYTES).hexdigest()
_VERIFIER=ModuleType('_a74_commit_guard')
_VERIFIER.__file__=str(VERIFIER_PATH)
exec(compile(VERIFIER_BYTES,str(VERIFIER_PATH),'exec'),vars(_VERIFIER))
CommitVerifier,COMMIT_VERSION=_VERIFIER.CommitVerifier,_VERIFIER.VERSION

PREPARE_SHA=load_prepare()
from prepare_bucket import (A69, A71, A72, CAP, CTL, P, Inputs,
                            canonical, frozen_context, module, need, pin, rss, sha, stat, sync)

H=HERE
LAUNCHER_SHA=sha(Path(__file__).read_bytes())
AXIS_CODE_SHA=sha((H/'batch_axis.py').read_bytes())
A89=H.parent/'A_MONTH61空历史单位修复_v89'
A89_UNITS={
    name:dict(path=str(A89/name),bytes=size,sha256=digest)
    for name,size,digest in (
        ('supply_a89.py',13240,'d7ca7c5972b3a8fa95a07a76232c006be14ecb91878dceb1c4fe158eb26258dc'),
        ('scoped_a89.py',28116,'fc4bf46ccd65c524e96ece742b66bf0f1576505af63f18ec1404a520d7080464'),
    )
}
RUNTIME_BYTES=(H/'runtime_config.json').read_bytes()
RUNTIME_SHA=sha(RUNTIME_BYTES)
RUNTIME_CONFIG=json.loads(RUNTIME_BYTES)
assert set(RUNTIME_CONFIG)=={'schema_version','peak_process_rss_cap_bytes'}
assert RUNTIME_CONFIG['schema_version']=='A78_FIRST_BUCKET_RESOURCE_CONFIG_V1'
RSS_CAP=RUNTIME_CONFIG['peak_process_rss_cap_bytes']
assert type(RSS_CAP) is int and RSS_CAP==2147483648
OWNED_OUTPUT_CAP=64*1024*1024
FAILURE_RESERVE=1024*1024
FAILURE_RECEIPT_CAP=64*1024
COORDINATE_PART_CAP=2*1024*1024
PROFILE='MONTH61_C79_FORMAL_BUCKET_YEAR_NEXT_CLOSE_PLUS_ONE_V1'
OVERLAY_IDS={641563,641950}
D74_CONTRACT='D74_SHARED_BASE_QUOTE_INPUT_V1'
D74_SCHEMA='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
D74_CLEAN_STATUS='D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA'
PUBLIC_REFERENCE_PINS={
    'F-F_Research_Data_Factors_CSV.zip':(13078,'b03d39e4bb253dda0f14893db3b78e64b40b8d6549a0fc0fd4111dae84c98618'),
    'F-F_Research_Data_Factors_daily_CSV.zip':(178326,'96c23b88e651cbfff3740a53f8225e59ee39893371e96385a1d8125ec2cd9c89'),
    'XNAS_alias_schedule_1971_2026.csv.gz':(110144,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'),
}


def owned_bytes(root):
    return sum(p.stat().st_size for p in root.rglob('*') if p.is_file())


def local_room(root):
    peak=rss()
    disk_free=shutil.disk_usage(H).free
    free=disk_free-CAP['disk']
    need(peak<RSS_CAP,f'OUTPUT_PEAK_RSS_CAP: peak_rss_bytes={peak} limit_bytes={RSS_CAP} free_disk_bytes={disk_free}')
    need(free>=FAILURE_RESERVE,
         f'OUTPUT_DISK_RESERVE_CAP: free_disk_bytes={disk_free} minimum_bytes={CAP["disk"]+FAILURE_RESERVE}')
    remaining=min(OWNED_OUTPUT_CAP-owned_bytes(root),free)-FAILURE_RESERVE
    need(remaining>0,'A75_NORMAL_OUTPUT_CAP')
    return remaining


def publish(path,body):
    """Publish a fully flushed file without replacing any existing object."""
    stage=path.with_name(f'.{path.name}.{uuid4().hex}.pending')
    try:
        with stage.open('xb') as f:
            f.write(body)
            f.flush()
            os.fsync(f.fileno())
        os.link(stage,path)
        sync(path.parent)
    finally:
        stage.unlink(missing_ok=True)


def persist(path,body):
    run_root=H/path.relative_to(H).parts[0]
    need(run_root.name.startswith('run_'),'A80_OWNED_OUTPUT_PATH')
    need(len(body)+4096<=local_room(run_root),'A75_NORMAL_OUTPUT_CAP')
    publish(path,body)


def save(path,value):
    persist(path,canonical(value)+b'\n')


def current_rss():
    try:
        p=subprocess.run(['/bin/ps','-o','rss=','-p',str(os.getpid())],capture_output=True,check=True,timeout=1)
        return int(p.stdout.strip())*1024
    except (OSError,ValueError,subprocess.SubprocessError):
        return None


def failure_metrics(progress,rx,tot):
    cache=progress.get('cache')
    verifier=progress.get('verifier')
    return dict(commit_stage=progress['stage'],active_part=progress.get('part'),active_table=progress.get('table'),
                active_native=progress.get('native'),committed_parts=progress.get('committed',[]),
                new_keys_committed=progress.get('new_keys',0),
                peak_rss_bytes=rss(),current_rss_bytes=current_rss(),current_rss_source='/bin/ps rss KiB',
                free_disk_bytes=shutil.disk_usage(H).free,peak_rss_cap_bytes=RSS_CAP,
                disk_reserve_bytes=CAP['disk'],runtime_config_sha256=RUNTIME_SHA,
                audited_control_bytes=tot['control'],completed_control_read_bytes=rx.count['control'],
                completed_reference_read_bytes=rx.count['references'],
                prepared_cache_footer_bytes=0 if cache is None else sum(m.counts['footer'] for m in cache.meters),
                prepared_cache_body_bytes=0 if cache is None else sum(m.counts['body'] for m in cache.meters),
                decoded_verified_arrow_bytes=0 if cache is None else cache.cache_decode_bytes,
                checkpoint_owned_read_bytes=0 if verifier is None else verifier.owned_bytes,
                checkpoint_control_read_bytes=0 if verifier is None else verifier.control_bytes)


def save_failure(root,phase,real,trace,error,metrics):
    """A small failure-only channel within the total output and disk limits."""
    tail=''.join(traceback.format_exception(error,limit=32))[-4096:]
    events=[{'path':event['path'][:256],'role':event['role'][:64]} for event in trace[-16:]]
    body=canonical(dict(pid=os.getpid(),read_control_events=events,
                        read_event_count=len(trace),read_events_truncated=len(trace)>len(events) or
                        any(len(event['path'])>256 or len(event['role'])>64 for event in trace[-16:]),
                        traceback=tail,failure_type=type(error).__name__,resources_at_failure=metrics,
                        authorized_mode='REAL_RELEASE_REQUIRED' if real else 'ARTIFICIAL',
                        source_quotes_reopened=0))+b'\n'
    used_reserve=sum(p.stat().st_size for p in root.glob('failed_*.json') if p.is_file())
    room=min(FAILURE_RESERVE-used_reserve,OWNED_OUTPUT_CAP-owned_bytes(root),
             shutil.disk_usage(H).free-CAP['disk'])
    need(len(body)<=min(room,FAILURE_RECEIPT_CAP),'A75_FAILURE_RECEIPT_RESERVE_CAP')
    publish(root/f'failed_{phase}_{uuid4().hex}.json',body)


@contextmanager
def record_run_failure(root,phase,real,trace,progress,rx,tot):
    try:
        yield
    except BaseException as error:
        try:
            save_failure(root,phase,real,trace,error,failure_metrics(progress,rx,tot))
        except BaseException as receipt_error:
            error.add_note(f'Failure receipt could not be stored ({type(receipt_error).__name__}): {str(receipt_error)[:512]}')
        raise


def close_cache(cache):
    original=sys.exception()
    try:
        cache.close()
    except Exception as error:
        if original is None:
            raise
        original.add_note(f'Native cache close also failed: {str(error)[:512]}')

CALC_ART='ARTIFICIAL_NATIVE_SHAPE'
OWNED_FOOTER_CAP=2*1024*1024


def verified_small(rx,item):
    return rx.json(Path(item['path']),item)


def rows_key(r):
    return r['period_id'],r['native_security_id'],r['source_id'],r['component_id']


def check_table(p,b,tdna):
    need(len(b)==tdna['bytes'] and sha(b)==tdna['sha256'],'OWNED_PART_BYTE_PIN:'+str(p))
    return pq.ParquetFile(pa.BufferReader(b)).read(use_threads=False)


def expiry(days,cap):
    latest=pa.scalar(date.fromisoformat(cap),pa.date32())
    return pc.fill_null(pc.less_equal(days,latest),False)


def staged_phase_axis(plan):
    scope=plan['exact_scope']
    compare=lambda p,n:[(p,n,s,'raw') for s in scope['source_ids']]
    allkeys=sorted(k for month,ns in scope['membership'].items() for n in ns for k in compare(month,n))
    need(len(allkeys)==len(set(allkeys))==scope['keys'] and sha(canonical(allkeys))==scope['canonical_keys_sha256'],
         'WHOLE_BOUND_SCOPE_AXIS')
    ids=set(scope['native_ids'])
    need(ids=={n for _,n,_,_ in allkeys} and len(ids)==len(scope['native_ids']),'WHOLE_BOUND_NATIVE_AXIS')
    observed=set()
    for label,phase in plan['phase_keys'].items():
        phase_keys=set()
        for idx,node in enumerate(phase['microbatches'],1):
            owners=node['native_ids']
            need(type(owners) is list and owners and len(owners)==len(set(owners)),
                 'DUPLICATE_OR_EMPTY_MICROBATCH_NATIVE_AXIS')
            expected={k for k in allkeys if k[0] in phase['periods'] and k[1] in owners}
            need(len(expected)==node['keys']<=2048 and node['sequence']==idx and
                 {k[1] for k in expected}==set(owners) and
                 sha(canonical(sorted(expected)))==node['expected_canonical_key_sha256'] and
                 not phase_keys.intersection(expected),'BOUND_SUBGROUP_KEY_AXIS')
            phase_keys.update(expected)
        need(len(phase_keys)==phase['keys'] and sha(canonical(sorted(phase_keys)))==phase['key_sha256']
             and not observed.intersection(phase_keys),'EXACT_PHASE_KEYS')
        observed.update(phase_keys)
    need(observed==set(allkeys) and set(plan['phase_keys'])=={'H1','H2'},'FULL_YEAR_PHASE_UNION')
    return allkeys


def native_endpoints(scope):
    endpoints={}
    for month,ids in sorted(scope['membership'].items()):
        end=scope['scheduled_clocks'][month]['observation_endpoint']
        for n in ids:
            endpoints[n]=end
    return endpoints


def require_prepared_scope(scope,complete,index,owned_root,allowed,unavailable_overlays=()):
    need(index['run_id']==complete['run_id'],'MATCHING_PREPARED_INDEX_RUN')
    start,end=index['accepted_range']
    caps=native_endpoints(scope)
    need(start=='1997-12-31' and all(cap<=end for cap in caps.values()),'COMPLETE_BATCH_WARMUP_RANGE')
    absence=set(complete['natives_without_observations'])
    observed=index['observations']
    groups={r['facts']['path']:r['facts'] for r in complete['source_groups']}
    need(len(groups)==len(complete['source_groups']),'UNIQUE_PREPARED_FILE_PINS')
    selected=set()
    owner={}
    for n,cap in caps.items():
        if n in unavailable_overlays:
            continue
        windows=observed[str(n)]['windows'] if str(n) in observed else []
        need(type(windows) is list and bool(windows)!=(n in absence),
             'EXACT_NATIVE_PREPARED_OR_EXPLICITLY_ABSENT:'+str(n))
        for w in windows:
            if w['day_start']>cap:
                continue
            file=Path(w['path'])
            key=(file,w['cache_row_group'])
            need(key not in owner and file.suffix=='.parquet' and file.is_relative_to(owned_root) and
                 file==file.resolve() and w['path'] in groups and
                 w['part_sha256']==groups[w['path']]['sha256'],'PREPARED_WINDOW_OWNER_AND_PIN')
            owner[key]=n
            selected.add(file)
    allowed.update(selected)


def prepared_namespace(scope,index,geometry,unavailable_overlays=()):
    carriers=index['source_carriers']
    by_namespace={1:{},2:{}}
    for k,v in carriers.items():
        variant,rg=map(int,k.split(':'))
        need(variant in by_namespace and rg>=0 and k==f'{variant}:{rg}','CANONICAL_CARRIER_ROW_GROUP')
        by_namespace[variant][rg]=[v['start'],v['rows']]
    overlays=(set(scope['native_ids'])&OVERLAY_IDS)-set(unavailable_overlays)
    binding=index.get('overlay',{})
    tickers=binding.get('tickers',{})
    separation=binding.get('separation',{})
    need(all(str(n) in tickers and str(n) in separation for n in overlays),
         'REQUIRED_ORDINARY_OVERLAY_PREPARED_INPUT_UNAVAILABLE')
    need(by_namespace[1] and (not overlays or by_namespace[2]),'REQUIRED_CARRIER_NAMESPACE_UNAVAILABLE')
    for ns,rgs in by_namespace.items():
        need(set(rgs)==set(range(len(rgs))),'EXACT_CARRIER_GROUP_AXIS')
        ranges=[rgs[i] for i in range(len(rgs))]
        need(not ranges or (ranges[0][0]==0 and all(n>0 for _,n in ranges) and
             all(a+n==b for (a,n),(b,_) in zip(ranges,ranges[1:]))),'CONTIGUOUS_CARRIER_GROUPS')
        # A71 keeps two format slots. The unused one has no verified sidecar rows.
        geometry['carrier_ranges'][str(ns)]=ranges or [[0,1]]
    return dict(carriers=carriers,overlay_ids=sorted(overlays),overlay_tickers=tickers,separation=separation,
                unavailable_ordinary_overlay_ids=list(unavailable_overlays))


def require_same_original_archive(geometry,descriptor):
    # G2 stores an exclusive terminal boundary; A71 stores it separately.
    source=descriptor['source']
    limit=geometry['original_limit']
    starts=geometry['original_prefix']
    boundaries=descriptor['source_row_group_prefix']
    need(geometry['source_snapshot']==source and type(limit) is int and limit==source['source_rows'] and
         type(starts) is list and len(starts)==source['source_row_groups'] and bool(starts) and
         all(type(s) is int for s in starts) and starts[0]==0 and starts[-1]<limit and
         all(a<b for a,b in zip(starts,starts[1:])) and
         type(boundaries) is list and all(type(b) is int for b in boundaries) and
         boundaries==starts+[limit],
         'SAME_ORIGINAL_PHYSICAL_ARCHIVE')


class PreparedCache:
    def __init__(self,rx,c,p,schema,complete,index,owned_root):
        self.rx,self.c,self.p,self.schema,self.complete,self.index=rx,c,p,schema,complete,index
        self.owned_root=owned_root
        self.rows_read=0
        self.cache_decode_bytes=0
        self.cache_physical_events=[]
        self.wanted={str(v['facts']['path']):v['facts'] for v in complete['source_groups']}
        self.encoded_bytes=0
        self.handles={}
        self.meters=[]
        self.stack=ExitStack()

    def owned_file(self,path,before):
        entry=self.handles.get(path)
        if entry is not None:
            need(entry['stat']==before,'OWNED_CACHE_CHANGED_ACROSS_USE')
            return entry,0
        f=self.stack.enter_context(path.open('rb',buffering=0))
        st=os.fstat(f.fileno())
        need((st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns)==before,'OWNED_CACHE_IDENTITY_ON_OPEN')
        m=self.c.RangeFile(f,before[2],OWNED_FOOTER_CAP,CAP['encoded_plus_arrow'])
        self.meters.append(m)
        md,footer=self.c.parquet_footer(m)
        need(md.schema.to_arrow_schema().equals(self.schema,check_metadata=True),'OWNED_CACHE_FOOTER_SCHEMA')
        pf=pq.ParquetFile(pa.PythonFile(m,mode='r'),metadata=md,pre_buffer=False)
        self.stack.callback(pf.close)
        entry=dict(file=pf,metadata=md,footer=footer,meter=m,stat=before)
        self.handles[path]=entry
        got=m.counts['footer']
        self.encoded_bytes+=got
        return entry,got

    def close(self):
        self.stack.close()

    def native(self,n,cap):
        clips=[]
        refs=self.index['observations'].get(str(n),{'windows':[]})['windows']
        need(len(refs)==len({(r['path'],r['cache_row_group']) for r in refs}),'REPEATED_NATIVE_RG_INDEX')
        for ref in refs:
            if ref['day_start']>cap:
                continue
            path=Path(ref['path'])
            binding=self.wanted.get(str(path))
            need(binding is not None and path.is_relative_to(self.owned_root) and path.resolve()==path,'OWNED_ONLY_NATIVE_READ')
            before=stat(path)
            need(before[2]==binding['bytes'] and ref['part_sha256']==binding['sha256'],'OWNED_PART_IDENTITY')
            g=ref['cache_row_group']
            handle,footer_bytes=self.owned_file(path,before)
            meter=handle['meter']
            actual=handle['metadata'].row_group(g)
            ranges=[self.c.chunk(actual,k,i,handle['footer'])[:2] for i,k in enumerate(self.schema.names)]
            meter.enable_body(ranges)
            prev=meter.counts['body']
            part=handle['file'].read_row_group(g,use_threads=False)
            body_bytes=meter.counts['body']-prev
            need(body_bytes==sum(b-a for a,b in ranges),'NATIVE_LOCAL_COLUMN_BYTES')
            self.encoded_bytes+=body_bytes
            need(stat(path)==before and part.schema.equals(self.schema,check_metadata=True) and len(part)==ref['rows']
                 and self.p.exact_hash(part)==ref['hash'],'EXACT_OWNED_NATIVE_ARROWS')
            need(set(part['native_security_id'].to_pylist())=={n},'UNRELATED_NATIVE_IN_OWNED_GROUP')
            self.rows_read+=len(part)
            self.cache_decode_bytes+=part.nbytes
            clipped=part.filter(expiry(part['date'],cap))
            self.cache_physical_events.append(dict(path=str(path),cache_rg=ref['cache_row_group'],observed_rows=len(part),
                                          selected_rows=len(clipped),excluded_after_native_cap=len(part)-len(clipped),
                                          bytes_arrow=part.nbytes,encoded_body_bytes=body_bytes,
                                          footer_bytes=footer_bytes,logical_hash=ref['hash']))
            need(self.cache_decode_bytes+self.encoded_bytes<=CAP['encoded_plus_arrow'],'OWNED_NATIVE_ARROW_DECODE_BUDGET')
            clips.append(clipped)
        t=pa.concat_tables(clips).sort_by([('date','ascending')]) if clips else pa.Table.from_batches([],schema=self.schema)
        need(len(t)<=7400 and len(set(t['date'].to_pylist()))==len(t),'UNIQUE_DATED_NATIVE_HISTORY')
        return t.select(self.p.SCHEMA.names)


def native_coords(table):
    names=('source_namespace_id','carrier_physical_ordinal','source_row_id','native_security_id','date','assumed_available_at')
    grid=table.select(names)
    cols=[grid[k].to_pylist() if j<4 else pc.cast(grid[k],pa.int32() if j==4 else pa.int64()).to_pylist()
          for j,k in enumerate(names)]
    return list(zip(*cols,strict=True))


def settings_from_A72(rx):
    rt=json.loads(rx.member(A72,'variant_v1/runtime.json'))
    need(rt['status']=='EXACT_A70_WIRE_RECONSTRUCTED_FROM_SELECTED_A72_PARQUET_ENCODINGS','A72_CODEC_STATUS')
    active=rt['active_bundle']
    choices=[{k:item[k]['settings'] for k in ('paths','dictionaries')} for key,item in active.items() if key.isdigit()]
    need(choices and all(item==choices[0] for item in choices),'A72_SHARED_PHYSICAL_ENCODINGS')
    return dict(choices[0],coordinates=active['coordinates']['settings'])


def write_table(codec,a72,kind,table,target,opts,progress=None):
    if progress is not None:
        progress.update(stage='encode_result_table',table=kind)
    choice=opts.get(kind,dict(level=6,dictionary=kind in ('facts','dictionaries')))
    kwargs=dict(compression='zstd',compression_level=choice['level'],use_dictionary=choice['dictionary'],
                row_group_size=32768,write_statistics=kind in ('coordinates','facts'))
    if 'column_encoding' in choice:
        kwargs['column_encoding']=choice['column_encoding']
    sink=pa.BufferOutputStream()
    pq.write_table(table,sink,**kwargs)
    bb=sink.getvalue().to_pybytes()
    if progress is not None:
        progress['stage']='publish_result_table'
    persist(target,bb)
    receipt=pin(target,bb)
    back=check_table(target,target.read_bytes(),receipt)
    need(back.schema.equals(codec.SCHEMAS[kind],check_metadata=True) and a72.exact_table(table,back),
         'DIRECT_CODEC_PHYSICAL_ROUNDTRIP')
    return receipt,back


class LocalCodec:
    def __init__(self,rx,root,codec,a72,geo,opts):
        self.rx,self.root,self.codec,self.a72,self.geo,self.opts=rx,root,codec,a72,geo,opts
        self.dir=root/'native_coordinates'
        self.dir.mkdir(exist_ok=True)
        need(self.dir.resolve()==self.dir,'NATIVE_COORDINATE_DIRECTORY_CHANGED')
        # Reuse frozen A66 Intern and delta through the A71 side-effect-free loader.
        base=rx.import_member('_a73_a71_runtime',A71,'run_codec.py')
        self.reuse=base.load_reuse(rx,rx.mapping(P/'A_正式月度61网格与列式原型_v66'))

    def sidecar(self,n,table,expected_namespace):
        c=self.codec
        tuples=native_coords(table)
        keys=[(ns,co) for ns,co,*x in tuples]
        need(len(set(keys))==len(keys) and all(ns==expected_namespace for ns,co in keys),
             'EXACT_BATCH_NATIVE_CARRIER_NAMESPACE')
        need(all(values[3]==n for values in tuples),'EXACT_NATIVE_COORDINATE_OWNER')
        rows=[dict(zip(c.CARRIER_NAMES,values,strict=True)) for values in tuples]
        path=self.dir/f'{n}.parquet'
        marker=path.with_suffix('.json')
        t=pa.Table.from_pylist(rows,schema=c.SCHEMAS['coordinates'])
        if path.exists() or path.is_symlink() or marker.exists() or marker.is_symlink():
            need(path.resolve()==path and not path.is_symlink() and path.is_file(),
                 'NATIVE_SHARED_COORDINATE_BODY_MISSING_OR_REDIRECTED')
            before=stat(path)
            need(0<before[2]<=COORDINATE_PART_CAP,'NATIVE_SHARED_COORDINATE_BODY_CAP')
            with path.open('rb',buffering=0) as f:
                opened=os.fstat(f.fileno())
                need((opened.st_dev,opened.st_ino,opened.st_size,opened.st_mtime_ns)==before,
                     'NATIVE_SHARED_COORDINATE_BODY_CHANGED')
                body=f.read(before[2]+1)
            need(stat(path)==before and len(body)==before[2],'NATIVE_SHARED_COORDINATE_BODY_CHANGED')
            bound=pin(path,body)
            if marker.exists() or marker.is_symlink():
                need(marker.resolve()==marker and not marker.is_symlink() and marker.is_file() and
                     marker.stat().st_size<=4096 and json.loads(marker.read_bytes())==bound,
                     'NATIVE_SHARED_COORDINATE_MARKER_MISMATCH')
            existing=check_table(path,body,bound)
            need(existing.schema.equals(t.schema,check_metadata=True) and self.a72.exact_table(t,existing),
                 'NATIVE_SHARED_COORDINATES_CHANGED')
            if not marker.exists():
                save(marker,bound)
        else:
            bound,_=write_table(c,self.a72,'coordinates',t,path,self.opts)
            save(marker,bound)
        return bound,rows

    def pack(self,codec,folder,producer,geom,sidecars,progress):
        # Consume objects directly. Canonical JSON exists only one row at a time for SHA.
        enc=codec.Encoder(self.reuse,geom)
        h=sha256()
        keyset=set()
        statuses=Counter()
        for row in producer:
            k=rows_key(row)
            need(k not in keyset,'DIRECT_ENCODE_DUPLICATE_KEY')
            keyset.add(k)
            statuses[row['state']]+=1
            h.update(canonical(row)+b'\n')
            enc.add(row)
        result={}
        decoded={}
        for kind,rows in enc.tables():
            if kind=='coordinates':
                # Native-local coordinate parts are already immutable; do not duplicate them by phase.
                continue
            t=pa.Table.from_pylist(rows,schema=codec.SCHEMAS[kind])
            result[kind],back=write_table(codec,self.a72,kind,t,folder/(kind+'.parquet'),self.opts,progress)
            decoded[kind]=back.to_pylist()
        del enc
        d=codec.Decoder(dict(coordinates=sidecars,**decoded),self.geo)
        progress.update(stage='verify_complete_result_wire',table=None)
        wire=sha256();cp_keys=set()
        try:
            for row in d.rows():
                cp_keys.add(rows_key(row))
                wire.update(canonical(row)+b'\n')
        finally:
            d.path.cache_clear(); d.graph.cache_clear();d.state_list.cache_clear()
        need(cp_keys==keyset and h.hexdigest()==wire.hexdigest(),'DIRECT_CODEC_COMPLETE_WIRE_MISMATCH')
        a=dict(files=result,plain_sha256=wire.hexdigest(),key_sha256=sha(canonical(sorted(cp_keys))),
               keys=len(cp_keys),states=dict(statuses),complete_wire_match=True)
        return a


def future_release(rx,path,args,root):
    need(path is not None and path.resolve()==path and path.parent==CTL and path.suffix=='.json' and
         len(os.environ.get('A73_FIRST_YEAR_RELEASE_SHA256',''))==64,
         'REAL_FIRST_BUCKET_FORMULA_RELEASE_PENDING')
    release=rx.json(path,os.environ['A73_FIRST_YEAR_RELEASE_SHA256'])
    need(release.get('profile')==PROFILE and release.get('real_factor_execution_released') is True and
         release.get('checkpoint_schema_version')==COMMIT_VERSION and release.get('verifier_sha256')==VERIFIER_SHA and
         release.get('launcher_sha256')==LAUNCHER_SHA and release.get('batch_axis_code_sha256')==AXIS_CODE_SHA and
         release.get('runtime_config_sha256')==RUNTIME_SHA and release.get('peak_rss_cap_bytes')==RSS_CAP and
         release.get('empty_history_unit_members')==A89_UNITS and
         release.get('bucket')==args.bucket and release.get('year')==args.year and release.get('run_path')==str(root) and
         args.phase in release.get('released_phases',[]) and
         release.get('batch_plan',{}).get('path')==str(args.batch_plan) and
         release.get('prepared_manifest',{}).get('path')==str(args.prepared_manifest) and
         all(type(release.get(k))is str and len(release[k])==64 for k in (
             'independent_input_acceptance_sha256','independent_expectations_sha256')),
         'EXPLICIT_REAL_MONTH61_BATCH_AND_PREPARED_INPUT_REQUIRED')
    return release


def calculation_engine(rx,origin):
    supply_ref=A89_UNITS['supply_a89.py']
    supply_path=Path(supply_ref['path'])
    supply=module('_a92_shared_month61_engine',supply_path,rx.read(supply_path,supply_ref))
    engine=supply.Engine(rx,origin,A89_UNITS['scoped_a89.py'])
    engine.kernel_scope_profile=supply.SCOPE
    engine.qualification_model=supply.CLOCK
    return engine


def require_d74_usable_metadata(manifest,complete,index):
    statuses=(manifest.get('status'),complete.get('status'))
    need(statuses==(D74_CLEAN_STATUS,D74_CLEAN_STATUS),
         f'D74_INPUT_STATUS_REQUIRES_EXPLICIT_USE_DECISION: {statuses}')
    need(index.get('blocking_input_issues') is False,
         f'D74_BLOCKING_INPUT_ISSUES_REQUIRE_EXPLICIT_USE_DECISION: {index.get("blocking_input_issues")}')
    for name in ('base_clock_inconsistency_rows','duplicate_native_date_rows'):
        value=index.get(name)
        need(type(value) is int and value==0,f'D74_INPUT_COUNTER_REQUIRES_EXPLICIT_USE_DECISION: {name}={value}')


def missing_ordinary_overlays(scope,index,kind,declared):
    need(type(declared) is list and all(type(native) is int for native in declared) and
         declared==sorted(set(declared)),'CANONICAL_UNAVAILABLE_ORDINARY_OVERLAY_SCOPE')
    if kind!=D74_CONTRACT:
        need(not declared,'UNAVAILABLE_OVERLAY_DECLARATION_ONLY_FOR_BASE_RICH_CACHE')
        return declared
    required=sorted(set(scope['native_ids'])&OVERLAY_IDS)
    need(declared==required,'D74_BASE_NEEDS_SEPARATE_ORDINARY_OVERLAY_OR_EXACT_UNAVAILABLE_SCOPE')
    need(all(str(native) not in index['observations'] and
         str(native) not in index.get('provider_only_observations',{}) for native in declared) and
         (not declared or not index.get('overlay')),
         'D74_UNAVAILABLE_OVERLAY_CONFLICTS_WITH_PREPARED_INPUT')
    return declared


def prepared_metadata(rx,binding,scope,base_schema,rich_schema,prepared_paths,declared_overlays=None):
    manifest=verified_small(rx,binding)
    kind=manifest.get('contract')
    storage=rich_schema
    if binding['sha256']==INPUT_SHA:
        need(scope['bucket']==8 and Path(binding['path'])==A73/'INPUT_DATA_MANIFEST.json','A73_CACHE_IS_BUCKET08_ONLY')
    elif kind==D74_CONTRACT:
        need(manifest.get('bucket')==scope['bucket'] and manifest.get('schema')==D74_SCHEMA and
             manifest.get('source_body_read_once') is True and manifest.get('no_fallback_to_source') is True,
             'EXACT_D74_SHARED_FULL_ARROW_CACHE')
    else:
        need(kind=='A80_MONTH61_PREPARED_INPUT_V1' and
             manifest.get('bucket')==scope['bucket'] and manifest.get('schema')=='MONTH61_BASE_PROJECTION',
             'EXACT_PREPARED_BUCKET_AND_SCHEMA')
        storage=base_schema
    complete=verified_small(rx,manifest['input_complete'])
    owned_root=Path(manifest['input_complete']['path']).parent/'parts'
    ctr={Path(item['path']).name:item for item in complete['controls']}
    index=verified_small(rx,ctr['native_index.json'])
    if kind==D74_CONTRACT:
        require_d74_usable_metadata(manifest,complete,index)
        need(manifest['run_id']==complete['run_id']==index['run_id'] and
             complete.get('bucket')==scope['bucket'] and
             manifest['prepared_observation_rows']==complete['observations'] and
             complete.get('native_coverage_unresolved')==index.get('native_coverage_unresolved')==[] and
             complete['natives_without_observations']==index['natives_without_observations'] and
             index['source_carriers'] and all(k.startswith('1:') for k in index['source_carriers']),
             'EXACT_D74_BASE_RUN_INDEX_AND_ABSENCE')
    unavailable=missing_ordinary_overlays(
        scope,index,kind,[] if declared_overlays is None else declared_overlays)
    require_prepared_scope(scope,complete,index,owned_root,prepared_paths,unavailable)
    return complete,index,owned_root,storage


def real_packet(rx,release,scope,c,p,schema,engine,prepared_paths):
    binding=release['prepared_manifest']
    unavailable=release.get('unavailable_ordinary_overlay_ids',[])
    complete,index,owned_root,storage=prepared_metadata(
        rx,binding,scope,p.SCHEMA,schema,prepared_paths,unavailable)
    cache=PreparedCache(rx,c,p,storage,complete,index,owned_root)
    need({fn:(item['bytes'],item['sha256']) for fn,item in complete['public_references'].items()}==PUBLIC_REFERENCE_PINS,
         'EXACT_FROZEN_FF3_RF_AND_XNAS_VINTAGES')
    refs={fn:rx.read(Path(item['path']),item,'references') for fn,item in complete['public_references'].items()}
    sessions,ref=engine.references(refs,{fn:{k:item[k] for k in ('bytes','sha256')}
                      for fn,item in complete['public_references'].items()})
    days={s['date']:s for s in sessions}
    need(len(days)==len(sessions)<=7400 and all(
        datetime.fromisoformat(days[clock['observation_endpoint']]['input_ready_at'])==
        datetime.fromisoformat(clock['observation_ready_at']) for clock in scope['scheduled_clocks'].values()),
        'EXACT_QUOTE_CALENDAR_CLOCK_AT_TARGETS')
    geo=json.loads(rx.member(A71,'pilot_v1/format_contract.json'))
    require_same_original_archive(geo,engine.descriptor)
    ns=prepared_namespace(scope,index,geo,unavailable)
    return cache,sessions,ref,geo,ns,dict(input_run=complete['run_id'],
           input_manifest=binding['sha256'],axis_plan=release['batch_plan']['sha256'],
           independent_QA=release['independent_input_acceptance_sha256'],
           independent_oracle=release['independent_expectations_sha256'],geometry=sha(canonical(geo)),
           unavailable_ordinary_overlay_ids=unavailable)



def concrete_target(scope,n,month):
    clock=scope['scheduled_clocks'][month]
    return dict(period_id=month,score_at=clock['signal_available_at'],
                qualification_model_clock=clock['qualification_model_clock'],
                observation_end=clock['observation_endpoint'],native_security_id=n)


def held_overlay_rows(engine,native,table,sessions,refs,namespace,targets,identity):
    need(table.num_rows==0,'UNAVAILABLE_ORDINARY_OVERLAY_HAS_PREPARED_ROWS')
    ctx,_=engine.prepared(native,table,sessions,refs,namespace)
    sid=f'SHARADAR:{native}'
    schedules=[]
    for target in targets:
        calendar_ready=engine.b52.clock(ctx.by_day[target['observation_end']]['input_ready_at'])
        need(engine.b52.clock(target['score_at'])==
             engine.b52.clock(target['qualification_model_clock'])==
             calendar_ready+timedelta(seconds=1),'EXACT_UNAVAILABLE_OVERLAY_TARGET_CLOCK')
        schedules.append(dict(period_id=target['period_id'],
            observation_endpoint=target['observation_end'],score_at=target['score_at'],output_ids=[sid]))
    scope=engine.api.bind(ctx,schedules)
    for q in scope['schedules']:
        for source_id in scope['sources']:
            spec=engine.catalog[source_id]
            row=dict(origin=engine.origin,source_id=source_id,security_id=sid,period_id=q['period_id'],
                     source_version=spec['source_version'],project_version=spec['project_version'],
                     signal_available_at=q['score_at'],unit_basis=spec['unit'],raw=None,status='HELD',
                     reason='ORDINARY_OVERLAY_UNAVAILABLE_FOR_EXACT_SCOPE',
                     dependency_locators=[],latest_input_available_at=None)
            result=engine.api.feature(row,source_id,q,scope,spec['family'])
            yield dict(result,native_security_id=native,factor_input_origin=engine.origin,
                       typed_supply_manifest_hash=identity,scope_profile=engine.kernel_scope_profile,
                       qualification_model_clock=q['score_at'],qualification_model_id=engine.qualification_model,
                       assumed_model_id=engine.b52.MODE,
                       source_file_id=(engine.descriptor['source']['source_file_id'] if engine.origin=='REAL'
                                       else 'ARTIFICIAL_A69_FILE'),
                       source_snapshot_id=(engine.descriptor['source']['source_snapshot_id'] if engine.origin=='REAL'
                                           else 'ARTIFICIAL_A69_SNAPSHOT'),
                       physical_locator_convention='P:namespace:carrier_rg:carrier_offset:carrier_ordinal:orig_rg:orig_offset:orig_ordinal',
                       physical_month_dependencies={})


def decoded_microbatch(codec,folder,commit,geo):
    """One owned microbatch plus just its referenced native coordinate sidecars."""
    data={}
    for kind,ref in commit['files'].items():
        path=Path(ref['path'])
        need(path.parent==folder and path.name==kind+'.parquet','EXACT_COMMITTED_PART_PATH')
        table=check_table(path,path.read_bytes(),ref)
        need(table.schema.equals(codec.SCHEMAS[kind]),'COMMITTED_CODEC_SCHEMA')
        data[kind]=table.to_pylist()
    coordinates=[]
    for ref in commit['coordinate_pins']:
        path=Path(ref['path'])
        need(path.parent==folder.parent.parent/'native_coordinates','LOCAL_NATIVE_SIDECAR_PATH')
        table=check_table(path,path.read_bytes(),ref)
        need(table.schema.equals(codec.SCHEMAS['coordinates']),'COMMITTED_COORDINATE_SCHEMA')
        coordinates.extend(table.to_pylist())
    d=codec.Decoder(dict(coordinates=coordinates,**data),geo)
    try:
        yield from d.rows()
    finally:
        d.graph.cache_clear();d.path.cache_clear();d.state_list.cache_clear()


def comparison_projection(row):
    """Comparable against A70 January; omit only known scope/whole-context digests."""
    exact=('period_id','native_security_id','source_id','component_id','raw_kind','state','unit_basis',
           'source_version','project_version','parameters','signal_available_at','latest_input_available_at',
           'observation_endpoint','dependency_locators','physical_month_dependencies','dependency_states',
           'actual_published_at','actual_available_at','reason','known_null_reason','held_reasons')
    return dict({k:row[k] for k in exact if k in row},raw_bits=(
         None if row['raw_value'] is None else __import__('struct').pack('>d',row['raw_value']).hex()))


def run_phase(root,phase,rx,engine,plan,cache,session,refs,geo,ns,parent,progress):
    started=time.monotonic()
    allkeys=staged_phase_axis(plan)
    scope=plan['exact_scope']
    codes=dict(launcher=LAUNCHER_SHA,runtime_config=RUNTIME_SHA,batch_axis_code=AXIS_CODE_SHA,
               empty_history_unit_members={name:ref['sha256'] for name,ref in A89_UNITS.items()},
               commit_version=COMMIT_VERSION,commit_verifier=VERIFIER_SHA,
               a73_prepare=PREPARE_SHA,a73_input_manifest=INPUT_SHA,a73_thin_manifest=THIN_SHA,
               a73_original_thinrunner=ORIGINAL_RUNNER_SHA)
    identity=sha(canonical(dict(profile=PROFILE,calculation=engine.bindings,parent=parent,
       codes=codes,bucket=scope['bucket'],year=scope['year'],axis=scope['canonical_keys_sha256'],
       target_key_count=len(allkeys))))
    d0=root/('baseline' if phase=='baseline' else 'committed')
    d0.mkdir(exist_ok=True)
    codec=rx.import_member('codec',A71,'codec.py')
    a72=rx.import_member('_a73_a72_physical',A72,'optimize.py')
    local=LocalCodec(rx,root,codec,a72,geo,settings_from_A72(rx))
    overlays=set(ns['overlay_ids'])
    unavailable=set(ns.get('unavailable_ordinary_overlay_ids',()))
    verifier=CommitVerifier(codec,geo,VERIFIER_SHA,LAUNCHER_SHA,RUNTIME_SHA,engine.origin,identity,rss,RSS_CAP,overlays)
    progress.update(stage='verify_checkpoints',verifier=verifier)
    allowed={f'{label}_{node["sequence"]:02d}':(label,node)
             for label,s in plan['phase_keys'].items() for node in s['microbatches']}
    existing={}
    for directory in sorted(d0.iterdir()):
        progress['part']=directory.name
        need(directory.is_dir() and directory.name in allowed,'UNKNOWN_CHECKPOINT_IN_COMMITTED_ROOT')
        label,node=allowed[directory.name]
        existing[directory.name]=verifier.verify(directory,label,node)
    if phase=='H2':
        need(all(tag in existing for tag,(label,_) in allowed.items() if label=='H1'),
             'INCOMPLETE_H1_PREFIX')
    schedule=['H1','H2'] if phase=='baseline' else [phase]
    counts=Counter()
    source_max=native_endpoints(scope)
    for label in schedule:
        for node in plan['phase_keys'][label]['microbatches']:
            tag=f'{label}_{node["sequence"]:02d}'
            final=d0/tag
            if tag in existing:
                old=existing[tag]
                counts['skipped_existing_keys']+=old['keys']
                continue
            temp=root/(tag+'_pending_'+uuid4().hex)
            temp.mkdir()
            progress.update(stage='prepare_native_context',part=tag,table=None,native=None)
            selected={}
            local_rows=[]
            coord_pins=[]
            for n in node['native_ids']:
                progress.update(stage='read_prepared_native',native=n)
                if n in unavailable:
                    t=pa.Table.from_batches([],schema=cache.p.SCHEMA)
                else:
                    t=cache.native(n,source_max[n])
                need(len(t)<=7400 and all(d.isoformat()<=source_max[n] for d in t['date'].to_pylist()),
                     'C79_PER_NATIVE_PREFIX_BOUNDS')
                progress['stage']='write_or_verify_native_coordinates'
                p,coordinates=local.sidecar(n,t,2 if n in overlays else 1)
                local_rows.extend(coordinates)
                coord_pins.append(p)
                selected[n]=t
            by_coord={(r['namespace'],r['carrier']):tuple(r[x] for x in codec.CARRIER_NAMES[2:]) for r in local_rows}
            need(len(by_coord)==len(local_rows),'SUBGROUP_LOCAL_COORDINATE_DUPLICATE')
            geometry=codec.Geometry(geo,by_coord)
            def stream():
                for n,t in selected.items():
                    progress.update(stage='calculate_native',native=n)
                    periods=[m for m in plan['phase_keys'][label]['periods'] if n in scope['membership'][m]]
                    targets=[concrete_target(scope,n,m) for m in periods]
                    if n in unavailable:
                        counts['unavailable_overlay_keys']+=len(targets)*len(engine.catalog)
                        rows=held_overlay_rows(engine,n,t,session,refs,ns,targets,identity)
                    else:
                        counts['engine_native_calls']+=1
                        rows=engine.calculate(n,t,session,refs,ns,targets,identity)
                    for row in rows:
                        row['kernel_scope_profile']=row['scope_profile']
                        row['scope_profile']=PROFILE
                        row['commit_schema_version']=COMMIT_VERSION
                        yield row
            packed=local.pack(codec,temp,stream(),geometry,local_rows,progress)
            need(packed['keys']==node['keys'] and packed['key_sha256']==node['expected_canonical_key_sha256'],'EACH_C79_MICROBATCH_KEYS')
            # Make committed directory paths describe their final immutable location.
            for f in packed['files'].values():
                f['path']=str(final/Path(f['path']).name)
            packed.update(identity=identity,coordinate_pins=coord_pins,phase=label,part=tag,
                          result_origin=engine.origin,no_intermediate_gzip=True,**verifier.version_fields())
            progress.update(stage='publish_part_commit',native=None,table=None)
            save(temp/'commit.json',packed)
            os.rename(temp,final)
            sync(d0)
            counts['new_keys']+=packed['keys']
            progress.setdefault('committed',[]).append(tag)
            progress['new_keys']=counts['new_keys']
            print(json.dumps(dict(stage='A80_MICROBATCH_COMMITTED',pid=os.getpid(),phase=label,part=tag,
                keys=packed['keys'],scope=identity,physical_codec=True)),flush=True)
    progress.update(stage='publish_invocation_receipt',part=None,table=None,native=None)
    local_room(root)
    result=dict(identity=identity,phase=phase,bucket=scope['bucket'],year=scope['year'],
                scope_key_sha256=scope['canonical_keys_sha256'],checkpoint_owned_read_bytes=verifier.owned_bytes,
                checkpoint_control_read_bytes=verifier.control_bytes,checkpoint_validation_versions=verifier.version_fields(),pid=os.getpid(),origin=engine.origin,counts=counts,
                original_quote_opens=0,reference_cache_bytes=rx.count['references'],control_bytes=rx.count['control'],
                owned_native_events=cache.cache_physical_events,owned_cache_arrow_bytes=cache.cache_decode_bytes,
                owned_cache_encoded_bytes=getattr(cache,'encoded_bytes',None),
                emitted_intermediate_gzip=0,peak_rss_bytes=rss(),peak_rss_cap_bytes=RSS_CAP,
                runtime_config_sha256=RUNTIME_SHA,wall_s=time.monotonic()-started)
    save(root/f'invocation_{phase}_{os.getpid()}.json',result)
    print(json.dumps(dict(stage='A84_THIN_INVOCATION_DONE',pid=os.getpid(),identity=identity,
                          phase=phase,counts=counts,real=engine.origin=='REAL')),flush=True)
    return result


@contextmanager
def exclusive(root):
    root.mkdir(exist_ok=True)
    with (root/'run.lock').open('a+b') as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(f,fcntl.LOCK_UN)


def observe_io(rx,root,real,prepared_paths):
    """Audit project interactions in this process; also catch pinned framework direct opens."""
    board=P.parents[1]
    runtime=P.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
    trace=[]
    totals=Counter()
    def audit(event,args):
        if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
            return
        file=Path(os.fsdecode(args[0])).absolute()
        if not file.is_relative_to(board):
            return
        if args[2]&(os.O_CREAT|os.O_WRONLY|os.O_TRUNC|os.O_RDWR):
            need(file.is_relative_to(root),'WRITE_OUTSIDE_THIN_RUN_DIRECTORY')
            return
        if file.is_relative_to(root):
            return
        if file in rx.plans:
            role=rx.plans[file][2]
        elif file.is_relative_to(runtime) and file.suffix in ('.py','.pyc','.so'):
            role='control'
        elif file.parent==H and file.suffix=='.py':
            role='control'
        elif real and file in prepared_paths:
            role='EXACT_PREPARED_NATIVE_PART'
        else:
            raise ValueError('OUT_OF_SCOPE_THIN_OPEN:'+str(file))
        need(real or role=='control','ARTIFICIAL_SCOPE_DENIES_REAL_PAYLOAD')
        size=file.stat().st_size
        if role=='control':
            totals[role]+=size
            need(totals[role]<=CAP['control'],'THIN_CONTROL_CAP')
        trace.append(dict(path=str(file),role=role))
    sys.addaudithook(audit)
    return trace,totals


def main():
    ap=argparse.ArgumentParser()
    mode=ap.add_mutually_exclusive_group(required=True)
    mode.add_argument('--artificial',action='store_true')
    mode.add_argument('--real',action='store_true')
    ap.add_argument('--run-dir',type=Path,required=True)
    ap.add_argument('--phase',choices=['H1','H2','baseline'],required=True)
    ap.add_argument('--bucket',type=int,choices=range(64),required=True)
    ap.add_argument('--year',type=int,choices=range(2010,2026),required=True)
    ap.add_argument('--batch-plan',type=lambda x:Path(x).resolve())
    ap.add_argument('--prepared-manifest',type=lambda x:Path(x).resolve())
    ap.add_argument('--release',type=Path)
    args=ap.parse_args()
    d=args.run_dir.resolve()
    need(d.parent==H and d.name.startswith('run_'),'EXCLUSIVE_THIN_RUN_PATH')
    need(args.real==all(x is not None for x in (args.release,args.batch_plan,args.prepared_manifest)) and
         (args.real or all(x is None for x in (args.release,args.batch_plan,args.prepared_manifest))),
         'EXPLICIT_REAL_CONTROL_INPUTS')
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    with exclusive(d):
        rx=Inputs()
        rx.register({A73/'prepare_bucket.py':PREPARE_SHA})
        prepared_paths=set()
        trace,tot=observe_io(rx,d,args.real,prepared_paths)
        progress=dict(stage='initial_preflight')
        with ExitStack() as resources, record_run_failure(d,args.phase,args.real,trace,progress,rx,tot):
            need(shutil.disk_usage(H).free>=CAP['disk']+CAP['output'],'THIN_INITIAL_DISK_CAPACITY')
            if args.real:
                progress['stage']='verify_real_release'
                release=future_release(rx,args.release,args,d)
                plan=verified_small(rx,release['batch_plan'])
                scope=plan['exact_scope']
                authority=plan['authority']
                need(scope['bucket']==args.bucket and scope['year']==args.year and
                     scope['keys']==release['expected_keys'] and
                     scope['canonical_keys_sha256']==release['batch_key_sha256'] and
                     authority['c79_manifest_sha256']==C79_SHA and authority['a66_manifest_sha256']==A66_SHA and
                     authority['total_bucket_years']==1024 and authority['total_keys']==GLOBAL_KEYS,
                     'EXACT_FORMAL_BATCH_AXIS_AND_AUTHORITY')
                staged_phase_axis(plan)
            progress['stage']='bind_context'
            _,c,p,_,_,schema=frozen_context(rx)
            engine=calculation_engine(rx,'REAL' if args.real else CALC_ART)
            if args.real:
                need(set(scope['source_ids'])==set(engine.catalog),'EXACT_REAL_MONTH61_SOURCES')
                cache,ss,refs,geo,ns,parent=real_packet(rx,release,scope,c,p,schema,engine,prepared_paths)
            else:
                fixture_path=H/'artificial_fixture.py'
                fixture_body=fixture_path.read_bytes()
                fixture=module('_a80_artificial_fixture',fixture_path,fixture_body)
                plan,cache,ss,refs,geo,ns,parent=fixture.packet(d,rx,c,p,schema,engine,PreparedCache,
                                                               args.bucket,args.year,save,persist)
                parent['fixture_code']=sha(fixture_body)
            resources.callback(close_cache,cache)
            progress.update(stage='validate_run_axis',cache=cache)
            out=run_phase(d,args.phase,rx,engine,plan,cache,ss,refs,geo,ns,parent,progress)
            progress['stage']='publish_io_receipt'
            save(d/f'io_{args.phase}_{os.getpid()}.json',dict(paths=trace,control_bytes_actual_audit=tot['control'],
                   native_origin=engine.origin,formula_native_calls=out['counts'].get('engine_native_calls',0),raw_source_opens=0))


if __name__=='__main__':
    main()
