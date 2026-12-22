"""Bind the new H1 outputs without running the engine or reopening any inputs."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys


HERE=Path(__file__).resolve().parent
TABLES={'facts','dictionaries','atoms','paths','derived','graphs','states'}


def canonical(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def pin(path):
    digest=sha256()
    length=0
    with path.open('rb') as f:
        for buf in iter(lambda:f.read(1024*1024),b''):
            length+=len(buf)
            digest.update(buf)
    return dict(path=str(path),bytes=length,sha256=digest.hexdigest())


def load(path):
    with path.open('rb') as f:
        return json.load(f)


def write(name,obj):
    with (HERE/name).open('xb') as f:
        f.write(canonical(obj)+b'\n')


def main():
    release_path=Path(sys.argv[1])
    start=load(HERE/'start_receipt.json')
    release=load(release_path)
    assert pin(release_path)==start['release']
    root=Path(release['run_path'])
    plan_path=HERE.parent/'A_MONTH61物理编码优化_v72'/'first_bucketyear_thinrunner_plan.json'
    plan=load(plan_path)
    phase=plan['phase_keys']['H1']
    scope=plan['exact_scope']
    allkeys=sorted((period,native,source,'raw') for period,ns in scope['membership'].items()
                   for native in ns for source in scope['source_ids'])
    h1keys=[k for k in allkeys if k[0] in set(phase['periods'])]
    assert len(allkeys)==len(set(allkeys))==release['expected_keys']==36844
    assert sha256(canonical(allkeys)).hexdigest()==release['c79_key_sha256']
    assert len(h1keys)==len(set(h1keys))==release['phase_expected_keys']==phase['keys']==18666
    assert sha256(canonical(h1keys)).hexdigest()==phase['key_sha256']
    axis={f'H1_{node["sequence"]:02d}':node for node in phase['microbatches']}
    refs={}
    parts=[]
    states=Counter()
    declared_keys=set()
    identity=None
    exit_code=int((HERE/'native_run.exit').read_text())
    for d in sorted((root/'committed').glob('H1_*')):
        node=axis[d.name]
        commit_path=d/'commit.json'
        c=load(commit_path)
        identity=c['identity'] if identity is None else identity
        assert c['phase']=='H1' and c['part']==d.name and c['identity']==identity and c['result_origin']=='REAL'
        assert c['keys']==node['keys'] and c['key_sha256']==node['expected_canonical_key_sha256']
        assert c['commit_schema_version']==release['a74_commit_schema_version']
        assert c['checkpoint_launcher_sha256']==release['a75_launcher_sha256']
        assert c['commit_verifier_sha256']==release['a74_commit_verifier_sha256']
        assert c['complete_wire_match'] is c['no_intermediate_gzip'] is True and len(c['plain_sha256'])==64
        keys=[k for k in h1keys if k[1] in node['native_ids']]
        assert len(keys)==c['keys'] and declared_keys.isdisjoint(keys)
        assert sha256(canonical(keys)).hexdigest()==c['key_sha256']
        declared_keys.update(keys)
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(node['native_ids'])
        for kind,ref in c['files'].items():
            path=d/f'{kind}.parquet'
            assert ref['path']==str(path) and path.resolve()==path
            assert path not in refs
            refs[path]=ref
        for native,ref in zip(node['native_ids'],c['coordinate_pins'],strict=True):
            path=root/'native_coordinates'/f'{native}.parquet'
            assert ref['path']==str(path) and path.resolve()==path
            marker=path.with_suffix('.json')
            assert load(marker)==ref
            assert path not in refs or refs[path]==ref
            refs[path]=ref
            refs[marker]=pin(marker)
        assert set(c['states'])<={'FINITE','SOURCE_NULL','HELD'} and sum(c['states'].values())==c['keys']
        states.update(c['states'])
        parts.append(dict(part=d.name,keys=c['keys'],states=c['states'],commit=pin(commit_path),
                          key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))
    for path,ref in refs.items():
        assert pin(path)==ref
    real_quotes=None
    invocation_path=root/f'invocation_H1_{start["pid"]}.json'
    io_path=root/f'io_H1_{start["pid"]}.json'
    i=load(invocation_path) if invocation_path.exists() else None
    audit=load(io_path) if io_path.exists() else None
    if exit_code==0:
        assert set(p['part'] for p in parts)==set(axis) and sorted(declared_keys)==h1keys
        assert set(x.name for x in (root/'committed').iterdir())==set(axis)
        assert not list(root.glob('*_pending_*')) and not list(root.glob('failed_*.json'))
        assert i['pid']==start['pid'] and i['phase']=='H1' and i['origin']=='REAL' and i['identity']==identity
        assert i['counts']['new_keys']==18666 and i['counts'].get('skipped_existing_keys',0)==0
        assert 0<i['peak_rss_bytes']<1024**3 and i['emitted_intermediate_gzip']==0
        assert 0<i['owned_cache_encoded_bytes']+i['owned_cache_arrow_bytes']<=256*1024**2
        assert i['reference_cache_bytes']<=301548
        assert audit['native_origin']=='REAL' and audit['formula_native_calls']==i['counts']['engine_native_calls']
        assert {v['role'] for v in audit['paths']}<={'control','references','A73_OWNED_NATIVE_PART'}
        assert 0<=audit['control_bytes_actual_audit']<=64*1024**2
        assert audit['raw_source_opens']==i['original_quote_opens']==0
        real_quotes=0
    status=('REAL_H1_PRODUCED_PENDING_INDEPENDENT_NUMERICAL_ACCEPTANCE'
            if exit_code==0 else 'REAL_H1_FAILED_COMMITTED_PREFIX_RETAINED')
    retained=[pin(p) for p in sorted(root.glob('failed_*.json'))]
    scope_report=dict(status=status,pid=start['pid'],native_exit=exit_code,run_path=str(root),
                      release=start['release'],plan=pin(plan_path),identity=identity,
                      months=phase['periods'],full_year_keys_unchanged=36844,expected_h1_keys=18666,
                      committed_keys=len(declared_keys),actual_states=dict(states),h1_key_sha256=phase['key_sha256'],
                      committed_parts=parts,output_pins=list(refs.values()),failure_receipts=retained,
                      native_result=pin(invocation_path) if i is not None else None,
                      io_result=pin(io_path) if audit is not None else None,
                      runtime=None if i is None else {k:i[k] for k in (
                          'wall_s','peak_rss_bytes','owned_cache_encoded_bytes','owned_cache_arrow_bytes',
                          'reference_cache_bytes','control_bytes','counts')},
                      audited_control_bytes=None if audit is None else audit['control_bytes_actual_audit'],
                      original_quote_body_opens=real_quotes,raw_input_opened_by_finalizer=0,
                      own_encoded_output_pins_checked_bytes=sum(x['bytes'] for x in refs.values()),
                      production_readback='SHA and planned key set; runner attests to complete per-part decoder roundtrip',
                      independently_validated_values=False,independent_expectation_count=1464,
                      no_effect_tests=True,additional_phase_executed=False)
    write('production_result.json',scope_report)
    members=[pin(path) for path in sorted(HERE.iterdir())
             if path.is_file() and path.name not in ('delivery_manifest.json','RESULT_READY.json')]
    write('delivery_manifest.json',dict(status=status,files=members,linked_immutable_parts=len(parts),
                                       linked_immutable_outputs=len(refs),raw_data_copies=0))
    write('RESULT_READY.json',dict(status=status,manifest=pin(HERE/'delivery_manifest.json'),
                                  result=pin(HERE/'production_result.json')))
    print(json.dumps({k:scope_report[k] for k in ('status','pid','native_exit','committed_keys',
                                            'actual_states','runtime')},ensure_ascii=False))


if __name__=='__main__':
    main()
