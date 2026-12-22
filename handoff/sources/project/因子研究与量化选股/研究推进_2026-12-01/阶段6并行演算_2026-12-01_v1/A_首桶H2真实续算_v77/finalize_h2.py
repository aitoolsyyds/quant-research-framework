"""Check the H2 publication and the unchanged H1 prefix without opening inputs."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import runpy
import sys


HERE=Path(__file__).resolve().parent
H1=HERE.parent/'A_首桶H1真实核算_v76'
HELPERS=H1/'finalize_h1.py'
assert sha256(HELPERS.read_bytes()).hexdigest()=='0cabf00ba61a04813a65a7d335c1877af5a03089207a14effcdd79f2e7554d74'
shared=runpy.run_path(str(HELPERS))
canonical,load,pin,TABLES=(shared[n] for n in ('canonical','load','pin','TABLES'))


def write(name,value):
    with (HERE/name).open('xb') as f:
        f.write(canonical(value)+b'\n')


def key_digest(keys):
    return sha256(canonical(sorted(keys))).hexdigest()


def main():
    start=load(HERE/'start_receipt.json')
    release_path=Path(sys.argv[1])
    release=load(release_path)
    assert start['release']==pin(release_path)
    h1_file=H1/'production_result.json'
    h1=load(h1_file)
    h1_pin=pin(h1_file)
    assert h1_pin['sha256']==release['H1_result_sha256']
    assert h1['identity']==release['H1_identity'] and h1['committed_keys']==18666
    root=Path(release['run_path'])
    assert root==Path(h1['run_path'])
    exit_code=int((HERE/'native_run.exit').read_text())

    plan_path=Path(h1['plan']['path'])
    assert pin(plan_path)==h1['plan']
    plan=load(plan_path)
    scope=plan['exact_scope']
    allkeys={(period,native,source,'raw') for period,ns in scope['membership'].items()
             for native in ns for source in scope['source_ids']}
    assert len(allkeys)==release['expected_keys']==36844 and key_digest(allkeys)==release['c79_key_sha256']
    h1plan,h2plan=(plan['phase_keys'][phase] for phase in ('H1','H2'))
    h1keys,h2keys=({k for k in allkeys if k[0] in phase['periods']} for phase in (h1plan,h2plan))
    assert h1keys.isdisjoint(h2keys) and h1keys|h2keys==allkeys
    assert len(h1keys)==18666 and key_digest(h1keys)==h1['h1_key_sha256']==h1plan['key_sha256']
    assert len(h2keys)==release['phase_expected_keys']==18178 and key_digest(h2keys)==h2plan['key_sha256']

    checked={}
    for ref in h1['output_pins']+[p['commit'] for p in h1['committed_parts']]:
        p=Path(ref['path'])
        assert pin(p)==ref
        checked[p]=ref
    assert len(h1['output_pins'])==183 and len(h1['committed_parts'])==11 and len(checked)==194
    old_paths=set(checked)

    def verify(path,expected=None):
        assert path.resolve()==path
        if path not in checked:
            checked[path]=pin(path)
        if expected is not None:
            assert expected==checked[path]
        return checked[path]

    groups={f'H2_{node["sequence"]:02d}':node for node in h2plan['microbatches']}
    states=Counter()
    h2_parts=[]
    h2_files={}
    actual=set()
    for d in sorted((root/'committed').glob('H2_*')):
        node=groups[d.name]
        commit_path=d/'commit.json'
        c=load(commit_path)
        assert c['part']==d.name and c['phase']=='H2' and c['identity']==h1['identity']
        assert c['result_origin']=='REAL' and c['complete_wire_match'] is c['no_intermediate_gzip'] is True
        assert c['commit_schema_version']==release['a74_commit_schema_version']
        assert c['checkpoint_launcher_sha256']==release['a75_launcher_sha256']
        assert c['commit_verifier_sha256']==release['a74_commit_verifier_sha256']
        keys={k for k in h2keys if k[1] in node['native_ids']}
        assert actual.isdisjoint(keys) and len(keys)==c['keys']==node['keys']
        assert key_digest(keys)==c['key_sha256']==node['expected_canonical_key_sha256']
        actual.update(keys)
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(node['native_ids'])
        for kind,ref in c['files'].items():
            path=d/f'{kind}.parquet'
            h2_files[path]=verify(path,ref)
        for native,ref in zip(node['native_ids'],c['coordinate_pins'],strict=True):
            path=root/'native_coordinates'/f'{native}.parquet'
            h2_files[path]=verify(path,ref)
            marker=path.with_suffix('.json')
            assert load(marker)==ref
            h2_files[marker]=verify(marker)
        assert set(c['states'])<={'FINITE','SOURCE_NULL','HELD'} and sum(c['states'].values())==len(keys)
        states.update(c['states'])
        h2_parts.append(dict(part=d.name,commit=verify(commit_path),keys=c['keys'],states=c['states'],
                            key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))
    assert actual.isdisjoint(h1keys)

    pid=start['pid']
    invocation=root/f'invocation_H2_{pid}.json'
    io_path=root/f'io_H2_{pid}.json'
    i=load(invocation) if invocation.exists() else None
    io=load(io_path) if io_path.exists() else None
    if exit_code==0:
        assert len(h2_parts)==10 and actual==h2keys and h1keys|actual==allkeys
        assert len(list((root/'committed').iterdir()))==21 and not list(root.glob('*_pending_*'))
        assert not list(root.glob('failed_*.json'))
        assert i['pid']==pid and i['phase']=='H2' and i['origin']=='REAL' and i['identity']==h1['identity']
        assert i['counts']['new_keys']==18178 and i['counts'].get('skipped_existing_keys',0)==0
        assert i['checkpoint_owned_read_bytes']>0 and i['checkpoint_control_read_bytes']>0
        assert i['emitted_intermediate_gzip']==0 and 0<i['peak_rss_bytes']<1024**3
        assert 0<i['owned_cache_encoded_bytes']+i['owned_cache_arrow_bytes']<=256*1024**2
        assert i['reference_cache_bytes']<=301548 and io['control_bytes_actual_audit']<=64*1024**2
        assert io['native_origin']=='REAL' and io['formula_native_calls']==i['counts']['engine_native_calls']
        assert {v['role'] for v in io['paths']}<={'control','references','A73_OWNED_NATIVE_PART'}
        assert io['raw_source_opens']==i['original_quote_opens']==0
    status=('REAL_FULL_YEAR_PRODUCED_PENDING_INDEPENDENT_NUMERICAL_ACCEPTANCE'
            if exit_code==0 else 'REAL_H2_FAILED_COMMITTED_PREFIX_RETAINED')
    whole=Counter(h1['actual_states'])+states
    new_files=[r for p,r in checked.items() if p not in old_paths]
    report=dict(status=status,pid=pid,native_exit=exit_code,identity=h1['identity'],run_path=str(root),
                release=start['release'],plan=h1['plan'],h1_result=h1_pin,h1_commit_and_output_pins_unchanged=len(old_paths),
                h1_output_pins_unchanged=183,h1_keys=18666,h2_expected_keys=18178,h2_actual_keys=len(actual),
                h2_parts=h2_parts,h2_referenced_output_pins=list(h2_files.values()),h2_new_output_pins=new_files,
                h2_new_output_bytes=sum(x['bytes'] for x in new_files),h2_actual_states=dict(states),
                whole_year_keys=len(h1keys|actual),whole_year_key_sha256=key_digest(h1keys|actual),
                h1_h2_overlap_keys=0,whole_year_states=dict(whole),exact_complete_2010_axis=h1keys|actual==allkeys,
                checkpoint_pin_check='H2 startup decoded and verified H1; output publication check compares SHA against A76',
                invocation=verify(invocation) if i is not None else None,
                io=verify(io_path) if io is not None else None,
                failures=[verify(p) for p in sorted(root.glob('failed_*.json'))],
                runtime=None if i is None else {k:i[k] for k in (
                    'wall_s','peak_rss_bytes','owned_cache_encoded_bytes','owned_cache_arrow_bytes',
                    'checkpoint_owned_read_bytes','checkpoint_control_read_bytes','reference_cache_bytes','counts')},
                audited_control_bytes=None if io is None else io['control_bytes_actual_audit'],
                original_quote_body_opens=None if i is None else i['original_quote_opens'],
                inputs_opened_by_publication_check=0,independently_validated_values=False,
                independent_expectation_count=1464,effects_started=False,baseline_or_old_jan_executed=False)
    write('production_result.json',report)
    members=[pin(p) for p in sorted(HERE.iterdir())
             if p.is_file() and p.name not in ('delivery_manifest.json','RESULT_READY.json')]
    write('delivery_manifest.json',dict(status=status,files=members,h1_result=h1_pin,
                                        h1_h2_commits=11+len(h2_parts),raw_data_copies=0))
    write('RESULT_READY.json',dict(status=status,manifest=pin(HERE/'delivery_manifest.json'),
                                  result=pin(HERE/'production_result.json')))
    print(json.dumps({k:report[k] for k in ('status','native_exit','h2_actual_keys','h2_actual_states',
                                             'whole_year_keys','whole_year_states','runtime')},ensure_ascii=False))


if __name__=='__main__':
    main()
