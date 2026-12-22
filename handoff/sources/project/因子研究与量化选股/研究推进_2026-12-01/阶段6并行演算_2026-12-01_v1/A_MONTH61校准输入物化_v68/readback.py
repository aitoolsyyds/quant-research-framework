"""Verify the committed A68 cache and inventory its target coverage without reopening sources."""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import date, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from materialize import G2, DESC_SHA, H, LIMITS, OUTPUT, fsync_dir, save_json
from projection_domain import PRICES, SCHEMA, exact_hash


def read_once(path, ledger, pin=None):
    before=path.stat()
    with path.open('rb') as f:
        data=f.read(before.st_size+1)
    after=path.stat()
    digest=sha256(data).hexdigest()
    assert (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==(
            after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)
    assert len(data)==before.st_size
    if pin is not None:
        assert digest==pin['sha256'] and len(data)==pin['bytes']
    ledger.append(dict(path=str(path),opens=1,bytes=len(data),sha256=digest))
    return data


def load(path, ledger, pin=None):
    return json.loads(read_once(path,ledger,pin))


def raw_quality(t, name, bit):
    x=t[name]
    excluded=(1<<8)|(1<<9)|(1<<bit)
    if name in ('high','low'):
        excluded|=1<<7
    mask=t['field_issue_mask']
    expected=pc.equal(pc.bit_wise_and(mask,pa.scalar(excluded,pa.uint16())),0)
    assert expected.equals(t[name+'_purpose_quality_ready'])
    valid=pc.and_kleene(pc.is_finite(x),pc.greater_equal(x,0) if name=='volume' else pc.greater(x,0))
    assert valid.equals(t[name+'_domain_ready'])
    use=pc.fill_null(pc.and_kleene(expected,valid),False)
    return use.to_numpy(zero_copy_only=False),{
        'source_null':x.null_count,'accepted_quality_and_domain':int(pc.sum(use).as_py() or 0),
        'purpose_flag_false':int(pc.sum(pc.invert(expected)).as_py() or 0),
        'purpose_flag_unknown':expected.null_count,
        'physical_nonfinite':int(pc.sum(pc.invert(pc.is_finite(x))).as_py() or 0),
        'physical_zero':int(pc.sum(pc.equal(x,0)).as_py() or 0)}


def verify_parts(manifest, targets, descriptor, ledger):
    original_prefix=np.array(descriptor['source_row_group_prefix'],dtype=np.int64)
    rows=defaultdict(list)
    claim=Counter()
    quality=defaultdict(Counter)
    keys=set()
    ordinals=set()
    all_carriers=set()
    finished=[]
    boundary={int(k):date.fromisoformat(v).toordinal() for k,v in targets['max_observation_end_by_native'].items()}
    for entry in manifest['output_parts']:
        pin=entry['payload']
        relative=Path(pin['relative_path'])
        path=OUTPUT/relative
        assert not relative.is_absolute() and relative.parent==Path('committed_parts') and path.resolve()==path
        assert path==Path(pin['path'])
        marker=path.with_suffix('.commit.json')
        assert load(marker,ledger)==entry
        payload=read_once(path,ledger,pin)
        t=pq.ParquetFile(pa.BufferReader(payload)).read(use_threads=False)
        assert t.schema.equals(SCHEMA,check_metadata=True)
        assert len(t)==entry['selected_rows']
        assert exact_hash(t)==entry['logical_row_and_value_sha256']
        assert exact_hash(t,PRICES)==entry['price_values_exact_sha256']
        assert t['published_at'].null_count==t['available_at'].null_count==len(t)
        as_overlay=entry['source']=='overlay'
        ns=2 if as_overlay else 1
        assert t['ordinary_observation_ready'].to_pylist()==([True] if as_overlay else [None])*len(t)
        vector=np.zeros(len(t),np.uint8)
        for i,(name,bit) in enumerate(zip(PRICES,(1,2,3,5,6,4),strict=True)):
            use,details=raw_quality(t,name,bit)
            quality[ns,name].update(details)
            vector|=(use.astype(np.uint8)<<i)
        get=lambda k:t[k].to_pylist()
        days=[d.toordinal() for d in get('date')]
        loc=list(zip(get('source_namespace_id'),get('carrier_row_group'),get('carrier_row_offset'),
                     get('carrier_physical_ordinal'),strict=True))
        original=np.asarray(get('source_row_id'),dtype=np.int64)
        assert np.all((original>=0)&(original<descriptor['source']['source_rows']))
        group=np.searchsorted(original_prefix,original,side='right')-1
        assert np.array_equal(group,np.asarray(get('original_row_group'),dtype=np.int64))
        assert np.array_equal(original-original_prefix[group],np.asarray(get('original_row_offset'),dtype=np.int64))
        for n,d,clock,raw_o,carrier,bitmap in zip(get('native_security_id'),days,get('assumed_available_at'),
                                                 original,loc,vector,strict=True):
            nspace,rg,off,ord_ = carrier
            assert n in boundary and date(1997,12,31).toordinal()<=d<=boundary[n]
            assert (n in (641563,641950))==as_overlay and nspace==ns and rg==entry['group']
            assert 0<=off<entry['source_group_rows'] and ord_==entry['initial_carrier_rg_ordinal']+off
            assert (n,d) not in keys and carrier not in all_carriers and raw_o not in ordinals
            keys.add((n,d))
            all_carriers.add(carrier)
            ordinals.add(raw_o)
            rows[n].append((d,clock,int(raw_o),bitmap,carrier))
        claim[entry['source']]+=len(t)
        finished.append(dict(part=relative.as_posix(),rows=len(t),sha256=pin['sha256'],
                whole_typed_table_and_raw_bits_equal=True,provenance_and_quality_equal=True))
    assert len(ledger)==len({r['path'] for r in ledger})
    assert len(keys)==len(ordinals)==len(all_carriers)==manifest['prepared_counts']['prepared_rows']
    assert {str(k):len(v) for k,v in rows.items()}==manifest['obs_by_id']
    return rows,claim,{str(k[0])+':'+k[1]:v for k,v in quality.items()},finished


def coverage(targets, rows, reference):
    sorted_rows={n:sorted(x,key=lambda r:r[0]) for n,x in rows.items()}
    day_axis={n:[r[0] for r in x] for n,x in sorted_rows.items()}
    out=[]
    totals=Counter()
    for target in targets['targets']:
        n=target['native_security_id']
        endpoint=date.fromisoformat(target['observation_end']).toordinal()
        score=datetime.fromisoformat(target['score_at'])
        assert score==datetime.fromisoformat(target['qualification_model_clock']) and score.microsecond==0 and score.second==1
        dlist=day_axis.get(n,[])
        i=bisect_right(dlist,endpoint)
        past=sorted_rows.get(n,[])[:i]
        exact=past[-1] if past and past[-1][0]==endpoint else None
        available=[r for r in past if r[1] is not None and r[1]<=score]
        expiry=Counter('UNKNOWN_ASSUMED_CLOCK' if r[1] is None else 'ASSUMED_CLOCK_AFTER_SCORE'
                        for r in past if r[1] is None or r[1]>score)
        role={name:sum(bool(r[3]&(1<<k)) for r in available) for k,name in enumerate(PRICES)}
        month_bins={(d.year,d.month) for d in (date.fromordinal(r[0]) for r in available)}
        selected_months={}
        for k in (1,6,12,60,120,240):
            end=date.fromordinal(endpoint)
            full=end.year*12+end.month-1
            selected_months[str(k)]=sum(full-k+1<=y*12+m-1<=full for y,m in month_bins)
        outcome='MISSING_EXACT_SESSION'
        locator=None
        if exact is not None:
            outcome='EXACT_SESSION_AVAILABLE' if exact[1] is not None and exact[1]<=score else 'EXACT_SESSION_CLOCK_UNAVAILABLE'
            locator=dict(original_parquet_row_ordinal=exact[2],carrier=list(exact[4]),
                         assumed_available_at=exact[1].isoformat() if exact[1] is not None else None,
                         purpose_and_domain_ready={name:bool(exact[3]&(1<<k)) for k,name in enumerate(PRICES)})
        assert target['period_id'] in reference
        t=dict(target,exact_endpoint_state=outcome,exact_endpoint_locator=locator,
                shared_prefix_observed_rows=len(past),shared_prefix_assumed_available_rows=len(available),
                shared_prefix_assumed_clock_exclusions=expiry,
                shared_prefix_oldest_observed_date=date.fromordinal(past[0][0]).isoformat() if past else None,
                shared_prefix_latest_assumed_available_at=max((r[1] for r in available),default=datetime.min).isoformat() if available else None,
                shared_prefix_usable_rows_by_field=role,observed_calendar_month_counts_by_horizon=selected_months,
                public_reference_period_key=target['period_id'])
        out.append(t)
        totals[outcome]+=1
        totals['security_periods_with_observation']+=bool(past)
        totals['security_periods_with_assumed_available_input']+=bool(available)
        totals['raw_key_slots']+=target['raw_keys']
        totals['security_periods']+=1
        totals['overlay_security_periods']+=target['origin']=='B5_ORDINARY_OVERLAY'
    assert totals['security_periods']==267 and totals['raw_key_slots']==16287 and totals['overlay_security_periods']==38
    return out,totals


def main():
    assert len(sys.argv)==1
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    import resource
    def rss():
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    assert (H/'materialize_native.exit').read_text().strip()=='0'
    assert not (OUTPUT/'CACHE_COMPLETE.json').exists()
    ledger=[]
    manifest=load(OUTPUT/'prepared_manifest.json',ledger)
    man_pin=ledger[-1]
    pinmap={Path(pin['path']).name:pin for pin in manifest['control_pins']}
    targets=load(OUTPUT/'targets.json',ledger,pinmap['targets.json'])
    ref_coverage=load(OUTPUT/'public_reference_coverage.json',ledger,pinmap['public_reference_coverage.json'])
    descriptor_body=read_once(G2/'source_descriptor.json',ledger)
    assert ledger[-1]['sha256']==DESC_SHA
    descriptor=json.loads(descriptor_body)
    for ref in manifest['public_references']:
        read_once(Path(ref['path']),ledger,ref)
    rows,source_counts,quality,parts=verify_parts(manifest,targets,descriptor,ledger)
    target_detail,counts=coverage(targets,rows,ref_coverage)
    assert rss()<LIMITS['rss']
    assert sum(p.stat().st_size for p in OUTPUT.rglob('*') if p.is_file())<LIMITS['output']
    assert shutil.disk_usage(OUTPUT).free>=LIMITS['min_free']
    target_file=OUTPUT/'coverage_267_targets.json'
    save_json(target_file,dict(status='INPUT_COVERAGE_ONLY',run_id=manifest['run_id'],targets=target_detail,
        counts=counts,source_family_coverage='61 listed definitions share cache; window/valid numeric outputs not exercised'))
    report=dict(run_id=manifest['run_id'],pid=os.getpid(),command=[sys.executable,*sys.argv],
        producer_prepared_manifest=man_pin,source_counts=source_counts,coverage=counts,part_readback=parts,
        quality_exact=quality,cache_and_controls_read_once=ledger,cache_and_controls_read_bytes=sum(x['bytes'] for x in ledger),
        quote_source_opens=0,public_reference_source_opens=0,produced_formulas=0,peak_rss_bytes=rss())
    save_json(OUTPUT/'readback.json',report)
    fsync_dir(OUTPUT)
    print(json.dumps(dict(stage='A68_CACHE_READBACK_PASS',pid=os.getpid(),run_id=manifest['run_id'],
                 source_counts=source_counts,coverage=counts,peak_rss_bytes=rss())),flush=True)


if __name__=='__main__':
    main()
