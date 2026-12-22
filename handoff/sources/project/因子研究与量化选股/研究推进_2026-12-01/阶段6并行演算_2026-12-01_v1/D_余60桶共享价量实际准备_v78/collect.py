"""Reconcile actual native terminal records and committed D74 cache metadata.

This collector does not open original source, cache Parquet, or previous bucket bodies.
"""
import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

H=Path(__file__).resolve().parent


def load(p, wanted=None):
    b=p.read_bytes()
    pin=dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
    if wanted:
        assert pin==wanted, p
    return json.loads(b),pin


def save(p,o):
    with p.open('x') as f:
        json.dump(o,f,ensure_ascii=False,indent=2)
        f.write('\n')
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())


def examine(r,proof,physical,plan):
    bucket=proof['bucket']
    output=Path(proof['cache_dir'])
    assert r['bucket']==bucket
    if r['exit']!=0:
        failed=output/'failed.json'
        start=output/'started.json'
        f,fx=load(failed) if failed.is_file() else (None,None)
        started,sx=load(start) if start.is_file() else (None,None)
        if started:
            assert r['pid']==started['pid'] and started['release']==proof['release']
        return dict(bucket=bucket,state='RETAINED_FAILURE_OR_NOT_STARTED',native=r,started=sx,failed=fx,
             measured_source_body_bytes=f['source']['body_bytes'] if f else None,
             measured_source_footer_bytes=f['source']['footer_bytes'] if f else None,
             committed_source_groups=len(f['previous_commits']) if f else None,
             no_auto_retry=True)
    st,sp=load(output/'started.json')
    assert st['bucket']==bucket and st['pid']==r['pid'] and st['release']==proof['release']
    manifest,mp=load(output/'INPUT_DATA_MANIFEST.json')
    complete,cp=load(Path(manifest['input_complete']['path']),manifest['input_complete'])
    assert st['run_id']==manifest['run_id']==complete['run_id']
    assert complete['bucket']==bucket and complete['pid']==r['pid']
    assert manifest['status']==complete['status'] in (
           'D74_BUCKET_PREPARED_WAIT_INDEPENDENT_INPUT_QA','D74_BUCKET_PREPARED_WITH_INPUT_ISSUES')
    assert manifest['schema']=='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1'
    assert manifest['source_body_read_once'] and manifest['no_fallback_to_source']
    assert not complete['strict_PIT_claim'] and not complete['consumer_certified'] and complete['formula_calls']==0
    expected=proof['source']
    assert complete['candidate_natives']==len(expected['candidate_ids'])
    refs={Path(x['path']).name:x for x in complete['controls']}
    idx,cs,j,o=(load(Path(refs[k]['path']),refs[k])[0]
                for k in ('native_index.json','native_census.json','source_read_ledger.json','input_contract.json'))
    assert st['run_id']==idx['run_id']==cs['run_id']==j['run_id']
    assert j['source']['opens']==1 and j['source']['path']==expected['path']
    assert (j['source']['body_bytes'],j['source']['footer_bytes'])==(expected['body_bytes'],expected['footer_bytes'])
    assert j['formula_calls']==j['legacy_B5_or_overlay_opens']==j['original_vendor_archive_opens']==j['source_whole_file_hash']==0
    assert o['actual_available_at'] is None and o['actual_published_at'] is None and not o['overlay_namespace_2_used']
    assert len(j['source']['groups'])==len(complete['source_groups'])==len(physical['groups'])==expected['row_groups']
    assert sum(x['rows'] for x in complete['source_groups'])==manifest['prepared_observation_rows']==complete['observations']
    log=j['source']['events']
    foot=physical['source_identity']['footer_span']
    assert [(l['phase'],l['offset'],l['bytes']) for l in log[:3]]==[('footer',0,4),
            ('footer',expected['source_stat'][2]-8,8),('footer',foot['start'],foot['bytes'])]
    assert log[2]['sha256']==foot['sha256']
    n=3
    overlays=[]
    for g,u,p in zip(j['source']['groups'],complete['source_groups'],physical['groups'],strict=True):
        i=p['row_group']
        expected_spans=Counter((a,b-a) for a,b,x in p['chunks'].values())
        observed=log[n:n+len(expected_spans)]
        assert all(q['phase']=='body' and len(q['sha256'])==64 for q in observed)
        assert Counter((s['offset'],s['bytes']) for s in observed)==expected_spans
        n+=len(expected_spans)
        assert u['facts']==g['facts'] and u['commit']==g['commit'] and g['source_group']==i
        commit,commitpin=load(Path(u['commit']['path']),u['commit'])
        started,startpin=load(output/f'rg_{i:02d}_started.json')
        assert commit['source_group']==started['source_group']==i
        assert commit['run_id']==started['run_id']==st['run_id']
        assert commit['facts']==u['facts'] and commit['typed_roundtrip'] and Path(u['facts']['path']).stat().st_size==u['facts']['bytes']
        overlays.append(dict(started=startpin,commit=commitpin,facts=u['facts'],rows=u['rows'],prepared_frames=len(commit['records'])))
    assert n==len(log)
    census=Counter()
    for v in cs['rows']: census.update(v['counts'])
    assert sum(census.values())==expected['physical_rows']
    assert sum(x['observations'] for part in ('observations','provider_only_observations') for x in idx[part].values())==complete['observations']
    assert len(idx['provider_only_observations'])==complete['provider_only_natives']
    samples=[complete['peak_rss_bytes']]
    for line in r['stdout'].splitlines():
        if line and line.startswith('{'):
            a=json.loads(line)
            assert a['pid']==r['pid'] and a['bucket']==bucket
            samples += [a[k] for k in ('rss_bytes','peak_rss_bytes') if k in a]
    maxrss=max(samples)
    outbytes=sum(p.stat().st_size for p in output.rglob('*') if p.is_file())
    assert maxrss<=plan['resource_caps']['rss_bytes'] and outbytes<=plan['resource_caps']['output_bytes']
    return dict(bucket=bucket,state=manifest['status'],native={k:v for k,v in r.items() if k!='stdout'},
      source_body_bytes=j['source']['body_bytes'],source_footer_bytes=j['source']['footer_bytes'],
      source_chunk_reads=n-3,source_open_count=1,source_physical_rows=expected['physical_rows'],
      retained=complete['observations'],prepared_frames=sum(x['prepared_frames'] for x in overlays),
      counts=complete['counts'],census=census,explicit_typed_base_absent=len(idx['natives_without_observations']),
      unresolved_native_candidates=len(idx['native_coverage_unresolved']),provider_only_natives=len(idx['provider_only_observations']),
      out_bytes=outbytes,max_observed_RSS_bytes=maxrss,producer_wall_seconds=complete['elapsed_seconds'],
      prepared_manifest=mp,completed_cache=cp,source_started=sp,controls=refs,parts=overlays)


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--preflight',type=Path,required=True)
    a=p.parse_args()
    pre,fp=load(a.preflight)
    plan,_=load(Path(pre['plan']['path']),pre['plan'])
    readset,_=load(Path(plan['d62_readset']['path']),plan['d62_readset'])
    physical={p['pin']['bucket']:p for p in readset['physical_parts']}
    evidence=sorted((H/'native').glob('wave_*.json'))
    report={}
    pins=[]
    for q in evidence:
        b,pin=load(q)
        pins.append(pin)
        for r in b:
            v=r['bucket']
            assert str(v) not in report and str(v) in pre['buckets']
            report[str(v)]=examine(r,pre['buckets'][str(v)],physical[v],plan)
    good=[r for r in report.values() if 'prepared_manifest' in r]
    incomplete=set(pre['buckets'])-{str(r['bucket']) for r in good}
    issues=[r['bucket'] for r in good if r['state']=='D74_BUCKET_PREPARED_WITH_INPUT_ISSUES']
    metrics=Counter()
    for q in good: metrics.update(q['counts'])
    blocked=not good or incomplete or issues
    status=('D78_COMPLETE_PHYSICAL_PREPARATION_PENDING_INDEPENDENT_INPUT_QA' if not blocked else
            'D78_PARTIAL_OR_INPUT_ISSUES_PRESERVED')
    result=save(H/'readback.json',dict(status=status,complete_bucket_count=len(good),missing_or_failed=sorted(incomplete,key=int),
      completed_input_issues=issues,per_bucket=report,new_prepared_rows=sum(r['retained'] for r in good),
      completed_source_body_bytes=sum(r['source_body_bytes'] for r in good),
      completed_source_footer_bytes=sum(r['source_footer_bytes'] for r in good),
      completed_source_chunk_requests=sum(r['source_chunk_reads'] for r in good),
      physical_rows=sum(r['source_physical_rows'] for r in good),
      prepared_frames=sum(r['prepared_frames'] for r in good),total_new_output_bytes=sum(r['out_bytes'] for r in good),
      maximum_worker_RSS_peak_bytes=max((r['max_observed_RSS_bytes'] for r in good),default=0),aggregate_counts=metrics,
      independent_QA_passed=False,raw_source_or_cache_parquet_reopened_for_collection=0,
      effects_or_formulas=0))
    earlier,earlier_pin=load(H/'preflight_nested_receipts.json')
    assert earlier['path_hold_buckets'] and not earlier['producing_native_pids']
    m=save(H/'delivery_manifest.json',dict(status=status,preflight=fp,original_path_incompatibility=earlier_pin,readback=result,native_evidence=pins,
        code=[dict(path=str(x),bytes=x.stat().st_size,sha256=hashlib.sha256(x.read_bytes()).hexdigest())
              for x in (H/'collect.py',H/'preflight.py',H/'README.md')],
        completed_cache_manifests=[r['prepared_manifest'] for r in good]))
    save(H/'DATA_READY.json',dict(status=status,manifest=m,complete=len(good),missing_or_failed=sorted(incomplete,key=int),input_issues=issues))
    print(status,'complete',len(good),'issues',len(issues),'missing',len(incomplete),m['sha256'])


if __name__=='__main__':
    main()
