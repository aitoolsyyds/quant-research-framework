"""D75 cache-only readback. The original source path is stat-checked only."""
import csv
import gzip
import hashlib
import io
import json
from collections import Counter
from datetime import date, datetime
from pathlib import Path
import resource
from types import ModuleType

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
BASE=H.parent
D74=BASE/'D_其余63桶价量共享缓存准备_v74'
D62=BASE/'D_剩余39真实供给与共享读集_v62'
A68=BASE/'A_MONTH61校准输入物化_v68'
A73=BASE/'A_首完整桶年共享输入与薄接入_v73'
G2=BASE.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
FIELDS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784)
START=date(1997,12,31)
END=date(2025,12,31)
EPOCH=date(1970,1,1)


def pin(path, raw=None):
    if raw is None:
        raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def bound(p):
    f=Path(p['path'])
    b=f.read_bytes()
    got=pin(f,b)
    assert all(got[k]==p[k] for k in got), f.name
    return b


def read(path):
    b=path.read_bytes()
    return json.loads(b),pin(path,b)


def save(name,value):
    dest=H/name
    with dest.open('x') as f:
        json.dump(value,f,ensure_ascii=False,indent=2)
        f.write('\n')
    return pin(dest)


def arrays(table,key,dtype=None):
    a=table[key].combine_chunks()
    return (a if dtype is None else a.cast(dtype)).to_numpy(zero_copy_only=False)


def inspect_events(source,part,plan):
    assert source['opens']==1 and source['path']==part['pin']['path']
    assert (source['body_bytes'],source['footer_bytes'])==(24501838,22863)
    events=source['events']
    footer=part['source_identity']['footer_span']
    assert [(e['phase'],e['offset'],e['bytes']) for e in events[:3]]==[
             ('footer',0,4),('footer',plan['source_stat'][2]-8,8),('footer',footer['start'],footer['bytes'])]
    assert events[2]['sha256']==footer['sha256']
    expected=Counter((s,e-s) for g in part['groups'] for s,e,u in g['chunks'].values())
    assert expected==Counter((x['offset'],x['bytes']) for x in events[3:] if x['phase']=='body')
    assert len(events)==3+12*14 and all(len(x['sha256'])==64 for x in events)
    assert [x['source_group'] for x in source['groups']]==list(range(12))
    return len(events)-3


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    pf,_=read(H/'preflight.json')
    ev,_=read(H/'native_execution.json')
    assert ev['exit']==0 and ev['pid']==24025 and ev['pty'] is True
    commands=[json.loads(s) for s in ev['terminal_output'].splitlines()]
    assert [r['rg'] for r in commands[:-1]]==list(range(12))
    assert all(r['pid']==24025 and r['bucket']==0 for r in commands)
    release=json.loads(bound(pf['release']))
    plan=json.loads(bound(pf['plan']))
    frozen=json.loads(bound(pf['producer']))
    for member in frozen['members'].values():
        bound(member)
    required=plan['buckets']['0']
    assert pf['source']==required
    s=Path(required['path']).stat()
    assert list((s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns))==required['source_stat']
    src=next(x for x in json.loads(bound(plan['d62_readset']))['physical_parts'] if x['pin']['bucket']==0)
    cache=Path(pf['output'])
    start,sp=read(cache/'started.json')
    manifest,mp=read(cache/'INPUT_DATA_MANIFEST.json')
    complete=json.loads(bound(manifest['input_complete']))
    assert start['release']==pf['release'] and start['pid']==complete['pid']==24025
    assert start['run_id']==manifest['run_id']==complete['run_id']
    assert manifest['status']==complete['status']=='D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA'
    assert manifest['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1'
    assert manifest['schema']=='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
    assert not complete['strict_PIT_claim'] and not complete['consumer_certified'] and complete['formula_calls']==0
    controls={Path(x['path']).name:x for x in complete['controls']}
    idx, census, journal, units=(json.loads(bound(controls[n])) for n in
                          ('native_index.json','native_census.json','source_read_ledger.json','input_contract.json'))
    assert journal['original_vendor_archive_opens']==journal['legacy_B5_or_overlay_opens']==journal['source_whole_file_hash']==journal['formula_calls']==0
    exact_body_requests=inspect_events(journal['source'],src,required)
    assert units['actual_published_at'] is None and units['actual_available_at'] is None and units['base_only'] is True
    assert units['open_mask']==FIELDS['open'] and units['carrier_namespace']=={'1':required['path']}
    assert complete['public_references']==plan['public_references']
    cal=json.loads((D74/'prepared_contract.json').read_bytes())['storage']['exact_schema']
    rows=list(csv.DictReader(io.StringIO(gzip.decompress(bound(plan['calendar'])).decode())))
    day=np.array([(date.fromisoformat(d['session_date'])-EPOCH).days for d in rows],dtype=np.int32)
    close=np.array([int(datetime.fromisoformat(r['close']).timestamp())*10**9 for r in rows],dtype=np.int64)
    assert np.all(np.diff(day)>0)
    last=np.searchsorted(day,(END-EPOCH).days)
    assert date.fromisoformat(rows[last+1]['session_date'])==date(2026,1,2)
    # Same frozen logical hash contract as the downstream reader. Original prices are never reread.
    transform_pin=json.loads((A68/'delivery_manifest.json').read_bytes())
    entries=transform_pin.get('files',transform_pin.get('members'))
    if isinstance(entries,list): entries={x['relative_path']:x for x in entries}
    pth=A68/'projection_domain.py'
    dp=entries['projection_domain.py']
    raw=bound(dict(dp,path=str(pth)))
    m=ModuleType('_d75_same_frame_hash_contract')
    exec(compile(raw,str(pth),'exec'),m.__dict__)
    raw=bound(dict(path=str(G2/'source_descriptor.json'),bytes=(G2/'source_descriptor.json').stat().st_size,
        sha256='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'))
    orig=np.array(json.loads(raw)['source_row_group_prefix'],dtype=np.int64)
    seen_orig=set(); seen_carrier=set(); seen_dates=set()
    found=Counter()
    qtotals=Counter()
    link=[sp,mp,manifest['input_complete'],*controls.values()]
    observed={}
    for j,(b,stage,srcg) in enumerate(zip(complete['source_groups'],commands[:-1],src['groups'],strict=True)):
        c,cp=read(cache/'parts'/f'source_rg{j:02d}.commit.json')
        started,ps=read(cache/f'rg_{j:02d}_started.json')
        assert cp==b['commit'] and started['source_group']==j and started['run_id']==complete['run_id']
        assert c['facts']==b['facts'] and b['rows']==stage['selected']==c['rows'] and c['source_group']==j
        assert started['body_before']==(commands[j-1]['body_bytes'] if j else 0)
        assert stage['body_bytes']-started['body_before']==sum(hi-lo for lo,hi,u in srcg['chunks'].values())
        blob=bound(b['facts'])
        link.extend((cp,ps,b['facts']))
        reader=pq.ParquetFile(pa.BufferReader(blob))
        assert [dict(name=f.name,type=str(f.type),nullable=f.nullable) for f in reader.schema_arrow]==cal
        assert reader.metadata.num_rows==b['rows'] and reader.num_row_groups==len(c['records'])
        for ns,rg in c['records'].items():
            nid=int(ns)
            t=reader.read_row_group(rg['cache_row_group'],use_threads=False)
            assert len(t)==rg['rows'] and set(t['native_security_id'].to_pylist())=={nid}
            assert m.exact_hash(t)==rg['hash']
            ref=dict(rg,path=b['facts']['path'],source_group=j,part_sha256=b['facts']['sha256'])
            assert ref in idx['observations'][ns]['windows'], (j,ns)
            assert (ns,j) not in observed
            observed[ns,j]=ref
            d=arrays(t,'date',pa.int32()); a=arrays(t,'assumed_available_at',pa.int64())
            offsets=arrays(t,'carrier_row_offset'); carrier=arrays(t,'carrier_physical_ordinal')
            o=arrays(t,'source_row_id'); g=arrays(t,'original_row_group'); off=arrays(t,'original_row_offset')
            assert np.all(np.diff(d)>0) and d[0]>=(START-EPOCH).days and d[-1]<=(END-EPOCH).days
            assert rg['day_start']==t['date'][0].as_py().isoformat() and rg['day_end']==t['date'][-1].as_py().isoformat()
            assert not any((nid,int(x)) in seen_dates for x in d)
            seen_dates.update((nid,int(x)) for x in d)
            assert np.all((offsets>=0)&(offsets<srcg['rows'])) and np.array_equal(carrier,offsets+srcg['file_row_start'])
            assert np.array_equal(g,np.searchsorted(orig,o,side='right')-1) and np.array_equal(off,o-orig[g])
            assert np.all(arrays(t,'carrier_row_group')==j) and np.all(arrays(t,'source_namespace_id')==1)
            assert not seen_orig.intersection(o) and not seen_carrier.intersection(carrier)
            seen_orig.update(o);seen_carrier.update(carrier)
            assert len(seen_orig)==len(seen_carrier)==len(seen_dates)
            for field in ('published_at','available_at','ordinary_observation_ready'):
                assert t[field].null_count==len(t)
            p=np.searchsorted(day,d)
            assert np.array_equal(day[p],d) and np.array_equal(a,close[p+1])
            qtotals['assumed_next_close_exact']+=len(t)
            mask=t['field_issue_mask']
            for field,bit in FIELDS.items():
                q=t[field+'_purpose_quality_ready']
                dom=t[field+'_domain_ready']
                value=t[field]
                wantq=pc.equal(pc.bit_wise_and(mask,pa.scalar(bit,pa.uint16())),0)
                wantdom=pc.and_kleene(pc.is_finite(value),pc.greater_equal(value,0) if field=='volume' else pc.greater(value,0))
                assert q.equals(wantq) and dom.equals(wantdom)
                qtotals[field+'_purpose_quality_unknown']+=q.null_count
                qtotals[field+'_domain_unknown']+=dom.null_count
                qtotals[field+'_source_null']+=value.null_count
                qtotals[field+'_purpose_blocked']+=pc.sum(pc.invert(q)).as_py() or 0
                qtotals[field+'_domain_invalid']+=pc.sum(pc.invert(dom)).as_py() or 0
            qtotals['observed_zero_volume']+=pc.sum(pc.equal(t['volume'],0.0)).as_py() or 0
            found[ns]+=len(t)
    assert all(complete['counts'].get(k,0)==v for k,v in qtotals.items())
    assert len(seen_orig)==sum(found.values())==manifest['prepared_observation_rows']==704361
    assert sum(len(v['windows']) for v in idx['observations'].values())==len(observed)
    assert {k:v['observations'] for k,v in idx['observations'].items()}==found
    all_ids=set(required['candidate_ids'])
    census_totals=Counter()
    for c in census['rows']:
        assert c['native'] in all_ids
        assert all(k.startswith('CANONICAL_A66:') for k in c['counts'])
        assert c['counts'].get('CANONICAL_A66:IN_RANGE',0)==found[str(c['native'])]
        census_totals.update(c['counts'])
    assert set(int(x) for x in found)|set(complete['natives_without_observations'])==all_ids
    assert not idx['provider_only_observations'] and not idx['blocking_input_issues']
    assert sum(census_totals.values())==required['physical_rows'] and census_totals=={
        'CANONICAL_A66:IN_RANGE':704361,'CANONICAL_A66:AFTER':22102}
    total=sum(x.stat().st_size for x in cache.rglob('*') if x.is_file())
    assert total<=release['caps']['output_bytes']
    assert all(r['rss_bytes']<=release['caps']['rss_bytes'] for r in commands[:-1])
    st='D75_BUCKET00_PREPARED_OWN_READBACK_PASS_WAIT_INDEPENDENT_QA'
    rb=save('readback.json',dict(status=st,pid=24025,session=ev['session'],actual_exit=ev['exit'],
        expected_source_rows=required['physical_rows'],owned_rows=704361,checked_cache_frames=len(observed),
        source_body_bytes=24501838,source_footer_bytes=22863,source_chunk_read_requests=exact_body_requests,
        readback_source_body_opens=0,readback_source_footer_opens=0,cache_total_bytes=total,
        source_post_run_stat_observed=required['source_stat'],native_ledger_has_stat_after=False,
        peak_producer_rss_bytes=complete['peak_rss_bytes'],
        peak_readback_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        quality_counts=qtotals,census_counts=census_totals,source_candidate_ids=len(all_ids),
        candidates_with_observation=len(found),base_without_observation=len(complete['natives_without_observations']),
        wrong_bucket_rows=0,provider_only_rows=0,unknown_clock_rows=idx['unknown_assumed_clocks'],
        actual_publication_and_availability_null_rows=704361,retained_output_bindings=link,
        no_formulas_atoms_or_effects=True))
    names=['preflight.json','native_execution.json','README.md','consumer_handoff.json','verify.py','readback.json','readback_attempt1.json']
    m=save('delivery_manifest.json',dict(status=st,source_cache_manifest=mp,readback=rb,
            members={n:pin(H/n) for n in names},linked_outputs=link,
            complete_cache_in_original_envelope=True,independent_QA_passed=False))
    save('DATA_READY.json',dict(status=st,manifest=m,bucket=0,raw_cache_manifest=mp,rows=704361,frame_hashes=len(observed)))
    print(st, len(observed), total,m['sha256'],flush=True)


if __name__=='__main__':
    main()
