"""Audit only pinned, committed C127 outputs and their own window checkpoints."""
import argparse
from collections import Counter
import csv
from datetime import timedelta
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import sys

from independent_core import (
    PROFILE, SAMPLE, check_locators, digest, expand, expected_sample, grid, need,
    pack_from_gzip, scalar_check, source_components, time, tuple_key, validate_grid,
    verify_checkpoint, verify_identity, verify_seed, wire, within,
)

HOME_DIR = Path(__file__).resolve().parent
NUM = HOME_DIR.parent
CTL = NUM.parent.parent/'中控'/'新中控接手_2026-12-01'
PRODUCER = NUM/'C_技术265六日固定参考边界修复_v127'
READSET = dict(path=str(NUM/'C_技术265六日两桶校准入口准备_v125'/'readset.json'),
               bytes=855485, sha256='2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
CAP = dict(control=32<<20, checkpoint=12<<20, bucket=64<<20, decoded_gzip=64<<20,
           decoded_arrow=256<<20, rss=1<<30, output=16<<20, reserve=8<<30, threads=2)
STATUS = 'ROOT_RELEASED_B129_C127_COMMITTED_BUCKETS_ONLY_V1'
EXPECTED_KEYS = {35:91008, 44:71100}


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)


def pin_path(ref, path):
    return (Path(ref['path']) == path and path.resolve() == path
            and type(ref['bytes']) is int and ref['bytes'] > 0
            and len(ref['sha256']) == 64 and
            all(c in '0123456789abcdef' for c in ref['sha256']))


def read(ref, path, ledger, *, category='control', bucket=None):
    need(pin_path(ref,path),'UNBOUND_PATH_OR_PIN')
    cap=CAP['control' if category=='control' else 'bucket']
    amount=sum(x['bytes_requested'] for x in ledger if
               (x['category']=='control' if category=='control' else x['bucket']==bucket and x['category']!='control'))
    need(ref['bytes']+amount<=cap and not any(x['path']==str(path) for x in ledger),'ONE_OPEN_OR_BYTE_CAP')
    item=dict(path=str(path),category=category,bucket=bucket,bytes_requested=ref['bytes'],returned=0,verified=False)
    ledger.append(item)
    need(path.stat().st_size==ref['bytes'],'PIN_SIZE')
    with path.open('rb') as source:
        raw=source.read(ref['bytes']+1)
    item['returned']=len(raw)
    need(len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'],'PIN_SIZE_OR_SHA256')
    item['verified']=True
    need(rss()<=CAP['rss'],'RSS_CAP')
    return raw


def setup(plan, calendar):
    catalog=source_components(plan)
    bounds={b['bucket']:b for b in plan['expected_bucket_bounds']}
    need(len(bounds)==2 and {b:x['keys'] for b,x in bounds.items()}==EXPECTED_KEYS
         and plan['price_key_count']==sum(EXPECTED_KEYS.values()),'EXACT_FIXED_REFERENCE_DENOMINATOR')
    days=[r['session_date'] for r in calendar]
    need(days==sorted(set(days)),'CANONICAL_XNAS_AXIS')
    clocks={day:time(nxt['close']) for day,nxt in zip(days,calendar[1:])}
    dates=list(clocks); positions={d:i for i,d in enumerate(dates)}
    schedule={q['observation_session']:q for q in plan['adopted_price_days']}
    need(len(schedule)==len(plan['adopted_price_days'])==6,'EXACT_SIX_OBSERVATION_DATES')
    for day,q in schedule.items():
        close=clocks[day]
        need(q['decision_session']==dates[positions[day]+1]
             and time(q['quote_ready_at'])==time(q['qualification_asof_at'])==close
             and time(q['score_at'])==close+timedelta(seconds=1)
             and q['actual_available_at'] is q['actual_published_at'] is None,'FROZEN_MODEL_CLOCKS')
    samples=set()
    for label,selected in plan['proposed_anchor_selection'].items():
        day=label.removeprefix('prevalue_').replace('_','-')
        for bucket,native in selected:
            samples.add((bucket,int(str(native).split(':')[-1]),day))
    need(len(samples)==8 and len({(b,n) for b,n,d in samples})==8,'EXACT_EIGHT_PREVALUE_NATIVE_DATES')
    for bucket,bound in bounds.items():
        membership=[(t['native'],d) for t in bound['targets'] for d in t['dates']]
        native_days=set(membership)
        need(len({t['native'] for t in bound['targets']})==len(bound['targets'])
             and len(native_days)==len(membership) and len(membership)*316==bound['keys']
             and set(d for n,d in membership)<=set(schedule),'EXACT_BUCKET_NATIVE_OBSERVATION_MEMBERSHIP')
        need({(n,d) for b,n,d in samples if b==bucket}<=native_days,'SAMPLE_ANCHOR_NOT_ELIGIBLE')
        keys=sorted(k for t in bound['targets'] for k in grid(t['native'],t['dates'],catalog))
        need(digest(keys)==bound['keys_sha256'],'PUBLIC_EXACT_GRID_SHA')
    return catalog,bounds,schedule,dates,positions,clocks,samples


def preflight(commit,index,bound,folder):
    targets={t['native']:t for t in bound['targets']}
    items={Path(p['path']).name:p for p in commit['files']}
    checkpoints={p['native']:p for p in index}
    need(len(items)==len(commit['files'])==len(checkpoints)==len(index)==len(targets)
         and set(checkpoints)==set(targets) and set(items)=={f'{n}.native.json.gz' for n in targets},
         'EXACT_COMMITTED_NATIVE_FILE_SET')
    base=bound['parts']
    expected_cache=[dict(path=p['pin']['path'],bytes=p['pin']['bytes'],returned=True,pin_verified=True) for p in base]
    need(commit['role']==PROFILE and commit['keys']==bound['keys'] and commit['keys_sha256']==bound['keys_sha256']
         and commit['cache_objects']==expected_cache,'EXACT_COMMIT_ROLE_KEYS_AND_PRODUCER_IO')
    amount=0
    for native,t in targets.items():
        f=items[f'{native}.native.json.gz']; ck=checkpoints[native]
        ck_folder=folder/'native_checkpoints'/str(native)
        body=ck['body']|dict(path=str(ck_folder/'window.parquet'))
        need(pin_path(f,folder/f'{native}.native.json.gz') and f['keys']==316*len(t['dates'])
             and pin_path(ck['manifest'],ck_folder/'window_manifest.json')
             and pin_path(body,ck_folder/'window.parquet') and body['bytes']<=CAP['checkpoint'],
             'EXACT_RESULT_AND_CHECKPOINT_MEMBER_PINS')
        amount+=f['bytes']+body['bytes']
    need(amount<=CAP['bucket'],'PREOPEN_BUCKET_BODY_BUDGET')
    return targets,items,checkpoints


def audit_bucket(ticket,run,authority,prepared,ledger):
    import pyarrow as pa
    import pyarrow.parquet as pq
    catalog,bounds,schedule,dates,positions,clocks,samples=prepared
    bucket=ticket['bucket']; bound=bounds[bucket]
    folder=run/f'bucket_{bucket}'
    commit=json.loads(read(ticket['commit'],folder/'COMMIT.json',ledger))
    index=json.loads(read(ticket['checkpoints'],folder/'CHECKPOINTS.json',ledger))
    targets,items,checkpoints=preflight(commit,index,bound,folder)
    binding=dict(release=authority['producer_release'],readset=READSET,bucket=bucket,inputs=[p['pin'] for p in bound['parts']])
    full_keys=[]; states=Counter(); samples_out=[]; issues=[]; issue_count=0; duplicates=0; leaves=0; early=0
    for native,target in targets.items():
        ck=checkpoints[native]; ck_folder=folder/'native_checkpoints'/str(native)
        desc=json.loads(read(ck['manifest'],ck_folder/'window_manifest.json',ledger))
        need(desc['binding']==binding and desc['parquet']==ck['body'],'EXACT_CHECKPOINT_MANIFEST_BINDING')
        path=ck_folder/'window.parquet'
        raw=read(ck['body']|dict(path=str(path)),path,ledger,category='checkpoint',bucket=bucket)
        table=pq.read_table(pa.BufferReader(raw),use_threads=False)
        need(max(table.nbytes,pa.total_allocated_bytes())<=CAP['decoded_arrow'] and rss()<=CAP['rss'],'ARROW_OR_RSS_CAP')
        rows,coords=verify_checkpoint(table,desc,native,target)
        del raw,table
        pin=items[f'{native}.native.json.gz']
        pack=pack_from_gzip(read(pin,folder/f'{native}.native.json.gz',ledger,category='result',bucket=bucket),CAP['decoded_gzip'])
        expected=grid(native,target['dates'],catalog)
        canonical=sha256(); keys=[]; loc_cache={}
        for row in expand(pack):
            canonical.update(wire(row)+b'\n')
            key=tuple_key(row); keys.append(key)
            need(key in expected,'ROW_OUTSIDE_EXACT_ANNUAL_GRID')
            day,_,sid,_=key; spec=catalog[sid]
            states[row['status']]+=1
            try:
                scalar_check(row,spec)
                verify_identity(row,native,schedule[day])
                verify_seed(row,spec,positions)
                early+=bool(spec.get('prefix_seed_date') and day<spec['prefix_seed_date'])
                duplicates+=check_locators(row,coords,rows,clocks,loc_cache)
                leaves+=len(row['dependency_locators'])
                if (bucket,native,day) in samples and sid in SAMPLE:
                    state,value=expected_sample(sid,day,dates,positions,rows,clocks,time(schedule[day]['score_at']))
                    matches=state==row['status'] and within(row['raw'],value)
                    samples_out.append(dict(key=key,expected_state=state,actual_state=row['status'],matches=matches,
                                            expected=None if value is None else str(value),actual=row['raw']))
                    need(matches,'INDEPENDENT_LITERAL_STATE_OR_VALUE_DIFFERENCE')
            except (KeyError,ValueError,TypeError) as exc:
                issue_count+=1
                if len(issues)<100:
                    issues.append(dict(key=key,reason=str(exc)))
        validate_grid(keys,expected)
        need(canonical.hexdigest()==pin['canonical_sha256'],'INDEPENDENT_UNCOMPRESSED_CANONICAL_SHA')
        full_keys.extend(keys)
        need(rss()<=CAP['rss'],'RSS_CAP')
    need(len(full_keys)==len(set(full_keys))==bound['keys'] and digest(sorted(full_keys))==bound['keys_sha256']
         and dict(states)==commit['states'],'COMPLETE_BUCKET_KEY_DIGEST_AND_STATES')
    expected_samples=sum(b==bucket for b,n,d in samples)*len(SAMPLE)
    return dict(bucket=bucket,keys=len(full_keys),keys_sha256=bound['keys_sha256'],states=states,
                sample_count=len(samples_out),expected_samples=expected_samples,literal_samples=samples_out,
                early_registered_seed_null=early,ordered_locator_count=leaves,duplicate_locator_occurrences=duplicates,
                issue_count=issue_count,issues=issues,passed=not issue_count and len(samples_out)==expected_samples)


def main():
    import pyarrow as pa
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('release',type=Path)
    parser.add_argument('sha256')
    a=parser.parse_args()
    need(a.release.parent==CTL and a.release.is_absolute() and len(a.sha256)==64,'CONTROLLER_RELEASE_PATH')
    ledger=[]
    approval=dict(path=str(a.release),bytes=a.release.stat().st_size,sha256=a.sha256)
    authority=json.loads(read(approval,a.release,ledger))
    need(authority['status']==STATUS and authority['readset']==READSET and authority['effects'] is False
         and authority['resource_caps']==CAP,'EXACT_ROOT_BUCKET_READ_RELEASE')
    ready=json.loads(read(authority['audit_code_ready'],HOME_DIR/'CODE_READY.json',ledger))
    manifest=json.loads(read(ready['manifest'],HOME_DIR/'delivery_manifest.json',ledger))
    need(ready['readset']==READSET and ready['status']=='PUBLIC_C127_INDEPENDENT_AUDIT_CODE_READY_ONLY'
         and manifest['original_or_real_output_reads']==0,'AUDIT_CODE_FIXED_VERSION')
    for name in ('audit_c127.py','independent_core.py'):
        read(manifest['members'][name],HOME_DIR/name,ledger)
    own=HOME_DIR/f'actual_{a.sha256[:12]}'
    need(shutil.disk_usage(HOME_DIR).free>=CAP['reserve']+CAP['output'],'DISK_RESERVE')
    own.mkdir()
    results=[]
    outcome=dict(pid=os.getpid(),argv=sys.argv,release=approval,effects=False,original_quote_source_reads=0,
                 other_prepare_cache_reads=0,results=results,ledger=ledger)
    print(f'B129_START pid={os.getpid()} release={a.sha256}',flush=True)
    try:
        pa.set_cpu_count(CAP['threads']); pa.set_io_thread_count(CAP['threads'])
        producer_pin=authority['producer_release']; previous=Path(producer_pin['path'])
        need(previous.parent==CTL,'PRODUCER_ROOT_RELEASE_PATH')
        producer=json.loads(read(producer_pin,previous,ledger))
        run=Path(producer['out'])
        need(producer['status']=='ROOT_RELEASED_C127_SIX_PRICE_DATES_TWO_BUCKETS_FIXED_REFERENCE'
             and producer['readset']==READSET and producer['keys']==162108 and producer['profiles']==[PROFILE]
             and producer['effects'] is False and producer['native_first_enabled'] is False
             and run.parent==PRODUCER and run.resolve()==run,'ACTUAL_C127_SCOPE_AND_FIXED_PROFILE')
        plan=json.loads(read(READSET,Path(READSET['path']),ledger))
        public=plan['calendar']
        cal=read(public,Path(public['path']),ledger)
        prepared=setup(plan,list(csv.DictReader(gzip.decompress(cal).decode('utf-8-sig').splitlines())))
        tickets=authority['buckets']; scopes=[t['bucket'] for t in tickets]
        need(scopes==sorted(set(scopes)) and bool(scopes) and set(scopes)<=set(EXPECTED_KEYS),'BOUNDED_COMPLETE_BUCKETS_ONLY')
        if 'producer_native_exit' in authority:
            ref=authority['producer_native_exit']
            path=Path(ref['path'])
            need(path.parent in {CTL,run},'PRODUCER_EXIT_CONTROL_ONLY')
            outcome['provided_producer_native_exit_pin']=ref
            read(ref,path,ledger)
        for ticket in tickets:
            results.append(audit_bucket(ticket,run,authority,prepared,ledger))
        need(all(item['passed'] for item in results),'STRUCTURAL_OR_LITERAL_DIFFERENCES')
        outcome['status']='PASS_COMMITTED_FIXED_REFERENCE_BUCKETS'
    except BaseException as exc:
        outcome.update(status='FAILED_OR_PARTIAL',exception=repr(exc))
        raise
    finally:
        outcome['peak_rss_bytes']=rss()
        raw=wire(outcome)+b'\n'
        need(len(raw)<=CAP['output'],'AUDIT_OUTPUT_CAP')
        with (own/'result.json').open('xb') as f:
            f.write(raw)
        print(json.dumps(dict(status=outcome['status'],result=str(own/'result.json'),sha256=sha256(raw).hexdigest())),flush=True)


if __name__=='__main__':
    main()
