"""Exact D77 receipt/readback over owned cache outputs. Original typed feeds are not opened."""
import csv
from collections import Counter, defaultdict
from datetime import date, datetime
import gzip
import hashlib
import io
import json
import resource
from pathlib import Path
from types import ModuleType

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
BASE=H.parent
D74=BASE/'D_其余63桶价量共享缓存准备_v74'
D75=BASE/'D_桶00全价量缓存实际准备_v75'
A68=BASE/'A_MONTH61校准输入物化_v68'
G2=BASE.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'


def load(p):
    return json.loads(p.read_bytes())


def module(path,raw,name):
    m=ModuleType(name)
    m.__file__=str(path)
    exec(compile(raw,str(path),'exec'),m.__dict__)
    return m


def publish(n,j):
    f=H/n
    with f.open('x') as o:
        json.dump(j,o,ensure_ascii=False,indent=2)
        o.write('\n')
    return helpers.pin(f)


def stat_identity(p):
    s=Path(p).stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def events(source,src,scope,native):
    p=scope['source']
    assert source['opens']==1 and source['path']==p['path'] and stat_identity(p['path'])==p['source_stat']
    assert [source['body_bytes'],source['footer_bytes']]==[p['body_bytes'],p['footer_bytes']]
    journal=source['events']
    f=src['source_identity']['footer_span']
    assert [(e['phase'],e['offset'],e['bytes']) for e in journal[:3]]==[
        ('footer',0,4),('footer',p['source_stat'][2]-8,8),('footer',f['start'],f['bytes'])]
    assert journal[2]['sha256']==f['sha256']
    rg_offset=3
    for g,j in zip(src['groups'],source['groups'],strict=True):
        i=g['row_group']
        expected=Counter((lo,hi-lo) for lo,hi,_ in g['chunks'].values())
        n=len(expected)
        window=journal[rg_offset:rg_offset+n]
        assert n==14 and all(e['phase']=='body' and len(e['sha256'])==64 for e in window)
        assert expected==Counter((e['offset'],e['bytes']) for e in window)
        assert i==j['source_group'] and j['source_rows']==g['rows'] and j['selected_rows']==native[i]['selected']
        rg_offset+=n
    assert rg_offset==len(journal)
    return len(journal)-3


def check_bucket(native,scope,src,plan,frame,calendar,original,expected_schema):
    b=native['bucket']
    pid=native['pid']
    cache=Path(scope['output'])
    assert native['exit']==0 and native['pty']
    lines=[json.loads(s) for s in native['stdout'].splitlines() if s]
    assert all(x['pid']==pid and x['bucket']==b for x in lines)
    rows=lines[-1]['rows']
    phase=lines[-1]['stage']
    assert phase=='D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA'
    assert [x['rg'] for x in lines[:-1]]==list(range(scope['source']['row_groups']))
    manifest,mp=helpers.read(cache/'INPUT_DATA_MANIFEST.json')
    comp=json.loads(helpers.bound(manifest['input_complete']))
    boot,bootpin=helpers.read(cache/'started.json')
    assert boot['release']==scope['release'] and boot['pid']==comp['pid']==pid
    assert boot['run_id']==manifest['run_id']==comp['run_id']
    assert manifest['status']==comp['status']==phase and manifest['prepared_observation_rows']==comp['observations']==rows
    assert manifest['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1' and manifest['schema']=='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
    assert not comp['strict_PIT_claim'] and not comp['consumer_certified'] and comp['formula_calls']==0
    pins={Path(x['path']).name:x for x in comp['controls']}
    idx,cs,journal,units=(json.loads(helpers.bound(pins[k])) for k in
                          ('native_index.json','native_census.json','source_read_ledger.json','input_contract.json'))
    assert journal['formula_calls']==journal['legacy_B5_or_overlay_opens']==journal['original_vendor_archive_opens']==0
    events_count=events(journal['source'],src,scope,lines)
    assert units['carrier_namespace']=={'1':scope['source']['path']} and not units['overlay_namespace_2_used']
    assert units['actual_available_at'] is None and units['actual_published_at'] is None and units['open_mask']==897
    assert comp['public_references']==plan['public_references']
    linked=[bootpin,mp,manifest['input_complete'],*pins.values()]
    dday,cclock=calendar
    cseen=set()
    oseen=set()
    dates_by_native=defaultdict(set)
    frame_n=0
    obs=Counter()
    q=Counter()
    for g,srcg,stage in zip(comp['source_groups'],src['groups'],lines[:-1],strict=True):
        i=srcg['row_group']
        commit,cp=helpers.read(cache/'parts'/f'source_rg{i:02d}.commit.json')
        mark,sp=helpers.read(cache/f'rg_{i:02d}_started.json')
        assert g['commit']==cp and g['facts']==commit['facts'] and mark['source_group']==i and mark['run_id']==comp['run_id']
        assert mark['body_before']==(lines[i-1]['body_bytes'] if i else 0)
        assert stage['body_bytes']-mark['body_before']==sum(e-a for a,e,u in srcg['chunks'].values())
        reader=pq.ParquetFile(pa.BufferReader(helpers.bound(g['facts'])))
        assert reader.metadata.num_rows==g['rows']==commit['rows'] and reader.num_row_groups==len(commit['records'])
        assert [dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in reader.schema_arrow]==expected_schema
        linked.extend((cp,sp,g['facts']))
        for sid,w in commit['records'].items():
            t=reader.read_row_group(w['cache_row_group'],use_threads=False)
            assert (len(t),frame.exact_hash(t))==(w['rows'],w['hash'])
            assert dict(w,source_group=i,path=g['facts']['path'],part_sha256=g['facts']['sha256']) in idx['observations'][sid]['windows']
            frame_n+=1
            arr=lambda name,dtype=None:helpers.arrays(t,name,dtype)
            d=arr('date',pa.int32())
            assert t['date'][0].as_py().isoformat()==w['day_start'] and t['date'][-1].as_py().isoformat()==w['day_end']
            assert np.all(np.diff(d)>0) and not dates_by_native[sid].intersection(d)
            dates_by_native[sid].update(d)
            assert np.all(arr('native_security_id')==int(sid)) and int(sid)%64==b
            assert all(t[k].null_count==len(t) for k in ('published_at','available_at','ordinary_observation_ready'))
            p=np.searchsorted(dday,d)
            assert np.array_equal(dday[p],d) and np.array_equal(cclock[p+1],arr('assumed_available_at',pa.int64()))
            q['assumed_next_close_exact']+=len(t)
            roots=arr('source_row_id')
            cs0=arr('carrier_physical_ordinal')
            off=arr('carrier_row_offset')
            rg=np.searchsorted(original,roots,side='right')-1
            assert np.array_equal(rg,arr('original_row_group')) and np.array_equal(roots-original[rg],arr('original_row_offset'))
            assert np.all((off>=0)&(off<srcg['rows'])) and np.array_equal(cs0,off+srcg['file_row_start'])
            assert np.all(arr('carrier_row_group')==i) and np.all(arr('source_namespace_id')==1)
            assert not oseen.intersection(roots) and not cseen.intersection(cs0)
            oseen.update(roots);cseen.update(cs0)
            mask=t['field_issue_mask']
            for field,bit in helpers.FIELDS.items():
                raw=t[field]
                qual=t[field+'_purpose_quality_ready']
                dom=t[field+'_domain_ready']
                assert qual.equals(pc.equal(pc.bit_wise_and(mask,pa.scalar(bit,pa.uint16())),0))
                assert dom.equals(pc.and_kleene(pc.is_finite(raw),pc.greater_equal(raw,0) if field=='volume' else pc.greater(raw,0)))
                q[field+'_source_null']+=raw.null_count
                q[field+'_purpose_quality_unknown']+=qual.null_count
                q[field+'_purpose_blocked']+=pc.sum(pc.invert(qual)).as_py() or 0
                q[field+'_domain_unknown']+=dom.null_count
                q[field+'_domain_invalid']+=pc.sum(pc.invert(dom)).as_py() or 0
            q['observed_zero_volume']+=pc.sum(pc.equal(t['volume'],0)).as_py() or 0
            obs[sid]+=len(t)
    assert len(cseen)==len(oseen)==sum(obs.values())==rows
    assert all(comp['counts'].get(k,0)==v for k,v in q.items())
    assert {k:v['observations'] for k,v in idx['observations'].items()}==obs
    assert sum(len(v['windows']) for v in idx['observations'].values())==frame_n
    counts=Counter()
    defined=set(scope['source']['candidate_ids'])
    for n in cs['rows']:
        sid=n['native']
        assert sid in defined and n['counts'].get('CANONICAL_A66:IN_RANGE',0)==obs[str(sid)]
        counts.update(n['counts'])
    na=set(comp['natives_without_observations'])
    assert defined==set(map(int,obs))|na and not set(map(int,obs))&na
    physical=src['pin']['rows']
    assert counts=={'CANONICAL_A66:IN_RANGE':rows,'CANONICAL_A66:AFTER':physical-rows}
    assert not idx['provider_only_observations'] and idx['unknown_assumed_clocks']==0 and not idx['blocking_input_issues']
    assert comp['native_coverage_unresolved']==[]
    rss=max([comp['peak_rss_bytes'],lines[-1]['peak_rss_bytes'],*(r['rss_bytes'] for r in lines[:-1])])
    size=sum(p.stat().st_size for p in cache.rglob('*') if p.is_file())
    assert rss<=scope['caps']['rss_bytes'] and size<=scope['caps']['output_bytes']
    return dict(bucket=b,pid=pid,session=native['session'],actual_native_exit=native['exit'],real_run_seconds=comp['elapsed_seconds'],
        source_open_count=1,source_body_bytes=scope['source']['body_bytes'],source_footer_bytes=scope['source']['footer_bytes'],
        source_column_requests=events_count,source_physical_rows=physical,source_stat_after_run=scope['source']['source_stat'],
        prepared_rows=rows,frames_checked=frame_n,candidate_count=len(defined),natives_with_observations=len(obs),
        typed_base_no_inrange_obs=len(na),raw_census=counts,unknown_assumed_clock_rows=0,published_and_available_null_rows=rows,
        provider_only_rows=0,quality_counts=q,observed_peak_RSS_bytes=rss,output_bytes=size,source_cache_manifest=mp,linked=linked)


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    pre=load(H/'preflight.json')
    run=load(H/'native_execution.json')
    plan=json.loads(helpers.bound(pre['plan']))
    d74=json.loads(helpers.bound(pre['producer']))
    for p in d74['members'].values(): helpers.bound(p)
    d62=json.loads(helpers.bound(plan['d62_readset']))
    by={p['pin']['bucket']:p for p in d62['physical_parts']}
    a68=load(A68/'delivery_manifest.json'); items=a68.get('files',a68.get('members'))
    if isinstance(items,list): items={v['relative_path']:v for v in items}
    path=A68/'projection_domain.py'
    frame=module(path,helpers.bound(dict(items[path.name],path=str(path))),'_d77_hash_contract')
    desc=G2/'source_descriptor.json'
    raw=helpers.bound(dict(path=str(desc),bytes=desc.stat().st_size,sha256='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'))
    orig=np.array(json.loads(raw)['source_row_group_prefix'],dtype=np.int64)
    epo=date(1970,1,1)
    times=list(csv.DictReader(io.StringIO(gzip.decompress(helpers.bound(plan['calendar'])).decode())))
    days=np.array([(date.fromisoformat(x['session_date'])-epo).days for x in times],dtype=np.int32)
    close=np.array([int(datetime.fromisoformat(x['close']).timestamp())*10**9 for x in times],dtype=np.int64)
    assert np.all(np.diff(days)>0)
    assert times[np.searchsorted(days,(date(2025,12,31)-epo).days)+1]['session_date']=='2026-01-02'
    schema=load(D74/'prepared_contract.json')['storage']['exact_schema']
    results=[check_bucket(n,pre['requested'][str(n['bucket'])],by[n['bucket']],plan,frame,(days,close),orig,schema) for n in run]
    st='D77_TWO_CACHES_PREPARED_OWN_READBACK_PASS_WAIT_INDEPENDENT_QA'
    rb=publish('readback.json',dict(status=st,buckets=results,sampled_peak_readback_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    original_source_readback_body_or_footer_opens=0,atoms_formula_labels_or_effect_calls=0))
    names=['preflight.json','native_execution.json','README.md','readback.py','readback.json','readback_attempt1.json']
    manifest=publish('delivery_manifest.json',dict(status=st,members={n:helpers.pin(H/n) for n in names},
         linked_owned_outputs=[p for b in results for p in b['linked']],D74_producer=pre['producer'],readback=rb,independent_input_QA_passed=False))
    publish('DATA_READY.json',dict(status=st,manifest=manifest,buckets=[b['bucket'] for b in results],
            prepared_rows=sum(b['prepared_rows'] for b in results),frames=sum(b['frames_checked'] for b in results)))
    print(st,[(b['bucket'],b['frames_checked']) for b in results],manifest['sha256'],flush=True)


if __name__=='__main__':
    p=D75/'verify.py'
    frozen=D75/'delivery_manifest.json'
    assert hashlib.sha256(frozen.read_bytes()).hexdigest()=='03fbedbebb7cc4005c720673a7a2aaaea60013d3cb679e7e0a76826ec326c813'
    code=p.read_bytes()
    assert hashlib.sha256(code).hexdigest()==load(frozen)['members'][p.name]['sha256']
    helpers=module(p,code,'_d77_reuse_d75_readback_primitives')
    main()
