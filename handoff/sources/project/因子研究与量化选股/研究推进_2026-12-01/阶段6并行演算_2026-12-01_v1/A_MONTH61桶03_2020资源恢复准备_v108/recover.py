"""Resume only the frozen 03/2020 A92 scope in a new 3 GiB execution directory."""
import argparse
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import mkdtemp
from types import ModuleType


HERE = Path(__file__).resolve().parent
PLAN = HERE / 'recovery_plan.json'
PLAN_SHA = 'eaf8ed683a7753b3ff4c78672354deed04a1d7c5c7d0eb6986e2294bffe95c61'
RUNTIME = HERE / 'runtime_recovery.json'
CTL = HERE.parents[2] / '中控/新中控接手_2026-12-01'
PARTS = ('H1_01', 'H1_02')
CONFIG_FIELDS = {
    'schema_version': 'A108_ONE_BUCKET_YEAR_EXECUTION_RESOURCES_V1',
    'bucket': 3, 'year': 2020,
    'peak_process_rss_cap_bytes': 3 * 2**30,
    'prepared_encoded_plus_decoded_cap_bytes': 175798050,
    'threads': 2, 'output_cap_bytes': 64 * 2**20, 'disk_reserve_bytes': 8 * 2**30,
}


def need(ok, reason):
    if not ok:
        raise ValueError(reason)


def pin(path, raw):
    return {'path': str(path), 'bytes': len(raw), 'sha256': sha256(raw).hexdigest()}


def identity(p):
    s = p.stat()
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns


def read(path, expected=None):
    p = Path(path)
    need(p.is_absolute() and p.resolve() == p and p.is_file(), ('EXACT_REGULAR_INPUT', p))
    first = identity(p)
    if isinstance(expected, dict):
        need(first[2] == expected['bytes'], ('SIZE_MISMATCH', p))
    raw = p.read_bytes()
    ref = pin(p, raw)
    need(identity(p) == first and len(raw) == first[2], ('SOURCE_CHANGED_DURING_READ', p))
    need(expected is None or (ref['sha256'] == expected if isinstance(expected,str) else ref == expected),
         ('SHA_MISMATCH', str(p)))
    return raw, ref


def ref_doc(ref):
    return json.loads(read(Path(ref['path']),ref)[0])


def dump(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',',':'))+'\n').encode()


def publish(path, raw):
    with path.open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    return pin(path, raw)


def config():
    raw, plan_ref = read(PLAN, PLAN_SHA)
    plan = json.loads(raw)
    raw, execution = read(RUNTIME)
    options = json.loads(raw)
    need(options == CONFIG_FIELDS, 'EXACT_A108_RUNTIME_OPTIONS')
    need(plan['scope'] == {'bucket':3,'year':2020,'phase':'baseline'}
         and plan['read_ceiling']['prepared_encoded_plus_decoded'] == options['prepared_encoded_plus_decoded_cap_bytes']
         and plan['formal_keys'] == plan['known_prefix_keys']+plan['remaining_keys'] == 26718,
         'EXACT_RECOVERY_SCOPE')
    return plan, plan_ref, options, execution


def prepare_prefix(plan):
    old = Path(plan['original_run'])
    owned = plan['existing_artifact_pins']
    commits = plan['expected_existing_commits']
    need(tuple(sorted(commits)) == PARTS, 'EXACT_TWO_COMMITTED_PARTS')
    notes = {}
    binary = {}
    markers = {}
    for tag in PARTS:
        ref = commits[tag]
        p = old/'baseline'/tag/'commit.json'
        need(ref == owned[str(p)], 'PINNED_OLD_COMMIT')
        value = ref_doc(ref)
        need(value['part'] == tag and value['identity'] == plan['original_wire_identity']
             and value['result_origin'] == 'REAL' and value['complete_wire_match'] is True
             and set(value['files']) == {'facts','dictionaries','atoms','paths','derived','graphs','states'},
             ('OLD_COMMIT_CONTENT',tag))
        notes[tag] = value
        for name,r in value['files'].items():
            q = old/'baseline'/tag/f'{name}.parquet'
            need(r == owned[str(q)], ('EXACT_OLD_TABLE',q))
            binary[q] = r
        for r in value['coordinate_pins']:
            q = Path(r['path'])
            need(q.parent == old/'native_coordinates' and q.suffix == '.parquet'
                 and q.stem.isdecimal() and r == owned[str(q)], ('EXACT_OLD_COORDINATE',q))
            binary[q] = r
            mark = q.with_suffix('.json')
            need(ref_doc(owned[str(mark)]) == r, ('EXACT_OLD_COORDINATE_MARKER',mark))
            markers[mark] = r
    closure = {str(p) for p in (*binary,*markers)} | {x['path'] for x in commits.values()}
    need(closure == set(owned) and sum(r['bytes'] for r in binary.values())==plan['existing_parquet_bytes']
         and sum(r['bytes'] for r in owned.values())==plan['existing_full_read_bytes']
         and sum(n['keys'] for n in notes.values())==plan['known_prefix_keys'], 'EXACT_OLD_PREFIX_CLOSURE')
    for q,r in binary.items():
        need(q.resolve()==q and q.is_file() and q.stat().st_size==r['bytes'], ('OLD_PREFIX_STAT',q))
    return notes,binary,markers


def stage_prefix(plan, parts, provenance):
    """Read each approved old table once, carrying its bytes and original wire identity."""
    old, fresh = map(Path,(plan['original_run'],plan['fresh_run']))
    need(not fresh.exists(), 'FRESH_OUTPUT_REQUIRED_NO_AUTOMATIC_RETRY')
    notes,binary,markers=parts
    staged=Path(mkdtemp(prefix='.prefix_staging_',dir=fresh.parent))
    outputs={}
    def moved(ref):
        return ref|{'path':str(fresh/Path(ref['path']).relative_to(old))}
    def emit(path, raw):
        p=staged/path
        p.parent.mkdir(parents=True,exist_ok=True)
        r=publish(p,raw)
        return r|{'path':str(fresh/path)}
    for q,ref in sorted(binary.items()):
        raw=read(q,ref)[0]
        rel=q.relative_to(old)
        outputs[str(rel)]=emit(rel,raw)
        need(outputs[str(rel)]==moved(ref), ('PREFIX_TABLE_CHANGED',q))
    for q,ref in sorted(markers.items()):
        rel=q.relative_to(old)
        outputs[str(rel)]=emit(rel,dump(moved(ref)))
    for tag,note in notes.items():
        rel=Path('baseline')/tag/'commit.json'
        copy=note|dict(files={k:moved(r) for k,r in note['files'].items()},
                       coordinate_pins=[moved(r) for r in note['coordinate_pins']])
        need({k:v for k,v in copy.items() if k not in ('files','coordinate_pins')} ==
             {k:v for k,v in note.items() if k not in ('files','coordinate_pins')}, 'PREFIX_CONTROL_MUTATION')
        outputs[str(rel)]=emit(rel,dump(copy))
    seed=dict(status='EXACT_PREFIX_BYTES_STAGED_FOR_FROZEN_A92_VERIFIER',verified_prefix_keys=plan['known_prefix_keys'],
              source_identity=plan['original_wire_identity'],original_reads=sum(r['bytes'] for r in binary.values()),
              rebased_copy_pins=outputs,execution=provenance)
    emit(Path('recovery_prefix_stage.json'),dump(seed))
    need(not fresh.exists(), 'NEW_RUN_PATH_APPEARED')
    os.rename(staged,fresh)
    return seed


def bind_release(p, digest, plan, refs, options, wrapper):
    need(p.parent==CTL and p.suffix=='.json', 'EXACT_CONTROLLER_RECOVERY_RELEASE_PATH')
    raw,released=read(p,digest)
    active=json.loads(raw)
    original=ref_doc(plan['original_annual_release'])
    demanded=original|dict(
        status='RELEASED_A108_BUCKET03_2020_RECOVERY',run_path=plan['fresh_run'],
        peak_rss_cap_bytes=options['peak_process_rss_cap_bytes'],released_phases=['baseline'],
        original_annual_release=plan['original_annual_release'],recovery_plan=refs[0],
        actual_recovery_runtime=refs[1],recovery_wrapper=wrapper,
        prefix_wire_identity=plan['original_wire_identity'],
        real_factor_execution_released=True,stop_before_efficacy=True,efficacy_started=False)
    need(all(active.get(k)==v for k,v in demanded.items()), 'EXACT_A108_CONTROLLER_DECISION')
    return active,released


def reuse_a92(plan, options, provenance):
    base=Path(plan['frozen_a92']['path'])
    raw=read(base,plan['frozen_a92'])[0]
    for ref in (plan['checkpoint_runtime_config'],plan['checkpoint_verifier']):
        read(Path(ref['path']),ref)
    sys.path.insert(0,str(base.parent))
    m=ModuleType('_a108_frozen_a92')
    m.__file__=str(base)
    exec(compile(raw,str(base),'exec'),vars(m))
    need(m.H==base.parent and m.LAUNCHER_SHA==plan['frozen_a92']['sha256']
         and m.RUNTIME_SHA==plan['checkpoint_runtime_config']['sha256']
         and m.VERIFIER_SHA==plan['checkpoint_verifier']['sha256'] and m.RSS_CAP==2*2**30,
         'ORIGINAL_CHECKPOINT_IDENTITY_CONFIG')
    m.H=HERE
    m.RSS_CAP=options['peak_process_rss_cap_bytes']
    m.CAP=m.CAP|{'encoded_plus_arrow':options['prepared_encoded_plus_decoded_cap_bytes']}
    need(m.CAP['disk']==options['disk_reserve_bytes'] and m.OWNED_OUTPUT_CAP==options['output_cap_bytes'],
         'DISK_AND_OUTPUT_CONTRACT')
    # A92 hashes its original code and original runtime config into numerical rows.
    # The real 3 GiB limit has a separate pin in every new commit and run receipt.
    original_save=m.save
    def annotate(path, value):
        if path.name=='commit.json' or path.name.startswith(('invocation_','io_')):
            value=value|{'recovery_execution':provenance}
        return original_save(path,value)
    m.save=annotate
    original_failure=m.failure_metrics
    def failure_metrics(*args):
        return original_failure(*args)|{'recovery_execution':provenance}
    m.failure_metrics=failure_metrics
    schedule=[(r['native'],r['asof_price_day'],r['frames'])
              for tag in sorted(plan['exact_prepared_frames_by_missing_part'])
              for r in plan['exact_prepared_frames_by_missing_part'][tag]]
    index=0
    original_native=m.PreparedCache.native
    def native(cache,n,cap):
        nonlocal index
        need(index<len(schedule) and schedule[index][:2]==(n,cap),
             ('SCOPE_MISMATCH_BEFORE_PREPARED_READ',n,cap,index))
        planned=schedule[index][2]
        begin=len(cache.cache_physical_events)
        table=original_native(cache,n,cap)
        actual=cache.cache_physical_events[begin:]
        observed=lambda r:(r['path'],r['cache_rg'],r['observed_rows'],r['logical_hash'])
        expected=lambda r:(r['path'],r['cache_row_group'],r['rows'],r['hash'])
        need(list(map(observed,actual))==list(map(expected,planned)), 'EXACT_MISSING_PART_PREPARED_WINDOWS')
        index+=1
        return table
    m.PreparedCache.native=native
    return m, lambda: (index,len(schedule))


def run(args, plan, refs, options):
    wrapper=read(Path(__file__).resolve())[1]
    active, release=bind_release(args.release,args.release_sha256,plan,refs,options,wrapper)
    fresh=Path(plan['fresh_run'])
    need(fresh.parent==HERE and shutil.disk_usage(HERE).free>=options['disk_reserve_bytes']+options['output_cap_bytes'],
         'EXACT_OWNED_RECOVERY_PATH_AND_DISK')
    provenance=dict(actual_recovery_runtime=refs[1],recovery_wrapper=wrapper,controller_release=release,
                    checkpoint_identity_runtime=plan['checkpoint_runtime_config'],peak_rss_cap_bytes=options['peak_process_rss_cap_bytes'])
    with (HERE/'.recovery.lock').open('a+b') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        m,count=reuse_a92(plan,options,provenance)
        seed=stage_prefix(plan,prepare_prefix(plan),provenance)
        os.environ['A73_FIRST_YEAR_RELEASE_SHA256']=release['sha256']
        sys.argv=[m.__file__,'--real','--phase','baseline','--bucket','3','--year','2020',
                  '--batch-plan',active['batch_plan']['path'],'--prepared-manifest',active['prepared_manifest']['path'],
                  '--run-dir',str(fresh),'--release',str(args.release)]
        print(json.dumps(dict(event='A108_PREFIX_READY',pid=os.getpid(),prefix_keys=plan['known_prefix_keys'],
                              fresh_run=str(fresh)),ensure_ascii=False),flush=True)
        m.main()
        inv_path=fresh/f'invocation_baseline_{os.getpid()}.json'
        raw,inv=read(inv_path)
        value=json.loads(raw)
        completed,expected=count()
        parts=sorted(p.name for p in (fresh/'baseline').iterdir())
        need(value['identity']==plan['original_wire_identity']
             and value['counts']['skipped_existing_keys']==plan['known_prefix_keys']
             and value['counts']['new_keys']==plan['remaining_keys'] and completed==expected
             and parts==sorted((*PARTS,*plan['remaining_microbatches'])),
             'COMPLETE_END_STATE_WITH_EXACT_REUSED_PREFIX')
        for rel,ref in seed['rebased_copy_pins'].items():
            read(fresh/rel,ref)
        summary=dict(status='RECOVERY_COMPUTED_AWAITING_INDEPENDENT_COMPARISON',pid=os.getpid(),
                     original_wire_identity=plan['original_wire_identity'],reused_keys=plan['known_prefix_keys'],
                     new_keys=plan['remaining_keys'],total_keys=plan['formal_keys'],part_names=parts,
                     measured_peak_rss=value['peak_rss_bytes'],invocation=inv,execution=provenance,
                     prepared_native_requests=completed,effect_calls=0)
        print(json.dumps(publish(fresh/'recovery_completed.json',dump(summary)),ensure_ascii=False),flush=True)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('mode',choices=('check','run'))
    parser.add_argument('--release',type=Path)
    parser.add_argument('--release-sha256')
    a=parser.parse_args()
    plan,pref,opts,ref=config()
    if a.mode=='run':
        need(a.release is not None and type(a.release_sha256)is str and len(a.release_sha256)==64,
             'EXPLICIT_RECOVERY_AUTHORITY_REQUIRED')
        return run(a,plan,(pref,ref),opts)
    need(a.release is None and a.release_sha256 is None,'PUBLIC_CHECK_ACCEPTS_NO_RELEASE')
    _,binary,markers=prepare_prefix(plan)
    print(json.dumps(dict(bucket=3,year=2020,prefix_files=len(binary)+len(markers)+2,
                          missing_parts=len(plan['remaining_microbatches']),body_reads=0,formula_calls=0,
                          runtime=ref,plan=pref),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
