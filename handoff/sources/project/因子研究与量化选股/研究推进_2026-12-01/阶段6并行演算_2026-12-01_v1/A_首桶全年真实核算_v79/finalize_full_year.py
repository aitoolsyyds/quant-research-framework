"""Verify actual encoded keys, states and byte pins of the A78 run."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
import re
import runpy
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


HERE=Path(__file__).resolve().parent
H1=HERE.parent/'A_首桶H1真实核算_v76'
FAILED=HERE.parent/'A_首桶H2真实续算_v77'
HELPERS=H1/'finalize_h1.py'
assert sha256(HELPERS.read_bytes()).hexdigest()=='0cabf00ba61a04813a65a7d335c1877af5a03089207a14effcdd79f2e7554d74'
shared=runpy.run_path(str(HELPERS))
canonical,load,pin,TABLES=(shared[n] for n in ('canonical','load','pin','TABLES'))
STATES=('FINITE','SOURCE_NULL','HELD')


def key_digest(keys):
    return sha256(canonical(sorted(keys))).hexdigest()


def project(path,ref,columns):
    encoded=path.read_bytes()
    assert len(encoded)==ref['bytes'] and sha256(encoded).hexdigest()==ref['sha256']
    return pq.ParquetFile(pa.BufferReader(encoded)).read(columns=columns,use_threads=False)


def keys_and_states(paths):
    d=project(*paths['dictionaries'],['family','index','bytes'])
    by_source={}
    for row in d.filter(pc.equal(d['family'],'source')).to_pylist():
        source=json.loads(row['bytes'])
        assert row['index'] not in by_source and source['component_id']=='raw'
        assert source['raw_kind']=='float64'
        by_source[row['index']]=(source['source_id'],source['component_id'])
    f=project(*paths['facts'],['native','period','source','state'])
    keys=set()
    states=Counter()
    for row in f.to_pylist():
        k=(str(row['period']),row['native'],*by_source[row['source']])
        assert k not in keys and 0<=row['state']<len(STATES)
        keys.add(k)
        states[STATES[row['state']]]+=1
    return keys,dict(states)


def write(name,value):
    with (HERE/name).open('xb') as f:
        f.write(canonical(value)+b'\n')


def main():
    release_path=Path(sys.argv[1])
    start=load(HERE/'start_receipt.json')
    end=load(HERE/'exit_receipt.json')
    assert start['release']==pin(release_path)
    release=load(release_path)
    root=Path(release['run_path'])
    oldh1=pin(H1/'production_result.json')
    oldfailure=pin(FAILED/'failure_scope.json')
    assert oldh1['sha256']=='fe4399cde1734c0f4fce2c3071f93f06b98f3678ee71d9a4395329e73e5e26bf'
    assert oldfailure['sha256']=='60185cb8283b5345ee03fad4acf1c914f6e7c5d9f6ef54b85633de67c05a8029'
    previous=load(Path(oldh1['path']))
    plan_pin=previous['plan']
    plan_path=Path(plan_pin['path'])
    assert pin(plan_path)==plan_pin
    plan=load(plan_path)
    exact=plan['exact_scope']
    codes=exact['source_ids']
    planned={(m,n,s,'raw') for m,ns in exact['membership'].items() for n in ns for s in codes}
    assert len(planned)==release['expected_keys']==36844
    assert len(codes)==61 and len(exact['native_ids'])==54 and key_digest(planned)==release['c79_key_sha256']
    expected={}
    for phase in ('H1','H2'):
        spec=plan['phase_keys'][phase]
        for row in spec['microbatches']:
            matched={k for k in planned if k[0] in spec['periods'] and k[1] in row['native_ids']}
            assert len(matched)==row['keys']<=2048 and key_digest(matched)==row['expected_canonical_key_sha256']
            expected[f'{phase}_{row["sequence"]:02d}']=(row,matched)
    assert len(expected)==21

    checked={}
    def verify(path,ref=None):
        assert path.resolve()==path
        if path not in checked:
            checked[path]=pin(path)
        if ref is not None:
            assert checked[path]==ref
        return checked[path]

    seen=set()
    by_phase=defaultdict(set)
    counts=Counter()
    phase_states=defaultdict(Counter)
    parts=[]
    identity=None
    baseline=root/'baseline'
    for d in sorted(baseline.iterdir() if baseline.exists() else ()):
        axis,required=expected[d.name]
        commit=d/'commit.json'
        c=load(commit)
        phase=d.name.split('_',1)[0]
        identity=c['identity'] if identity is None else identity
        assert c['part']==d.name and c['phase']==phase and c['identity']==identity!=previous['identity']
        assert c['result_origin']=='REAL' and c['complete_wire_match'] is c['no_intermediate_gzip'] is True
        assert c['commit_schema_version']==release['a78_checkpoint_schema_version']
        assert c['commit_verifier_sha256']==release['a78_commit_verifier_sha256']
        assert c['checkpoint_launcher_sha256']==release['a78_launcher_sha256']
        assert c['checkpoint_runtime_config_sha256']==release['a78_runtime_config_sha256']
        assert set(c['files'])==TABLES and len(c['coordinate_pins'])==len(axis['native_ids'])
        paths={}
        for kind,ref in c['files'].items():
            path=d/f'{kind}.parquet'
            assert ref['path']==str(path) and path.resolve()==path
            if kind in ('facts','dictionaries'):
                paths[kind]=(path,ref)
            else:
                verify(path,ref)
        actual,states=keys_and_states(paths)
        checked.update(paths.values())
        assert actual==required and seen.isdisjoint(actual)
        assert len(actual)==c['keys'] and key_digest(actual)==c['key_sha256']
        assert states==c['states']
        seen|=actual
        by_phase[phase]|=actual
        counts.update(states)
        phase_states[phase].update(states)
        for n,ref in zip(axis['native_ids'],c['coordinate_pins'],strict=True):
            path=root/'native_coordinates'/f'{n}.parquet'
            verify(path,ref)
            marker=path.with_suffix('.json')
            assert load(marker)==ref
            verify(marker)
        parts.append(dict(part=d.name,phase=phase,keys=c['keys'],states=states,commit=verify(commit),
                          key_sha256=c['key_sha256'],plain_sha256=c['plain_sha256']))
    failures=[verify(p) for p in sorted(root.glob('failed_*.json'))]
    pending=[dict(path=str(d),files=[verify(p) for p in sorted(d.iterdir()) if p.is_file()])
             for d in sorted(root.glob('*_pending_*'))]
    pid=start['production_pid']
    ip=root/f'invocation_baseline_{pid}.json'
    apath=root/f'io_baseline_{pid}.json'
    i=load(ip) if ip.exists() else None
    audit=load(apath) if apath.exists() else None
    exit_code=int((HERE/'native_run.exit').read_text())
    assert exit_code==end['native_exit']==end['tool_exit']
    log=(HERE/'native_run.log').read_text()
    os_peak=re.findall(r'^\s*(\d+)\s+maximum resident set size\s*$',log,re.M)
    assert len(os_peak)<=1
    if exit_code==0:
        assert seen==planned and len(parts)==21 and not failures and not pending
        assert {k:len(v) for k,v in by_phase.items()}=={'H1':18666,'H2':18178}
        assert i['identity']==identity and i['phase']=='baseline' and i['origin']=='REAL' and i['pid']==pid
        assert i['counts']['new_keys']==36844 and i['counts'].get('skipped_existing_keys',0)==0
        assert i['runtime_config_sha256']==release['a78_runtime_config_sha256']
        assert 0<i['peak_rss_bytes']<i['peak_rss_cap_bytes']==release['a78_peak_rss_cap_bytes']
        assert i['checkpoint_owned_read_bytes']==i['checkpoint_control_read_bytes']==0
        assert i['original_quote_opens']==audit['raw_source_opens']==0 and i['emitted_intermediate_gzip']==0
        assert i['owned_cache_encoded_bytes']+i['owned_cache_arrow_bytes']<=256*1024**2
        assert i['reference_cache_bytes']<=301548 and audit['control_bytes_actual_audit']<=64*1024**2
        assert audit['formula_native_calls']==i['counts']['engine_native_calls'] and audit['native_origin']=='REAL'
        assert {x['role'] for x in audit['paths']}<={'control','references','A73_OWNED_NATIVE_PART'}
    result=dict(status='REAL_FULL_YEAR_PRODUCED_PENDING_INDEPENDENT_NUMERICAL_ACCEPTANCE' if exit_code==0
                else 'REAL_A78_FULL_YEAR_FAILED_COMMITTED_PREFIX_RETAINED',
                run_path=str(root),native_exit=exit_code,pid=pid,identity=identity,release=start['release'],
                plan=plan_pin,old_h1_metadata=oldh1,old_failed_h2_metadata=oldfailure,
                full_year_expected_keys=36844,committed_keys=len(seen),actual_key_sha256=key_digest(seen),
                actual_states=dict(counts),h1_h2_no_overlap=by_phase['H1'].isdisjoint(by_phase['H2']),
                h1_recomputed_for_new_identity=len(by_phase['H1']),h2_first_production=len(by_phase['H2']),
                actual_phases={k:dict(keys=len(v),key_sha256=key_digest(v),states=dict(phase_states[k]))
                               for k,v in sorted(by_phase.items())},
                parts=parts,linked_pins=list(checked.values()),linked_bytes=sum(p['bytes'] for p in checked.values()),
                coverage_method='Projected facts native/period/source/state and source dictionary; SHA on each physical artifact.',
                failures=failures,uncommitted_attempts=pending,
                native_invocation=pin(ip) if i is not None else None,io_receipt=pin(apath) if audit is not None else None,
                tool_time_maximum_resident_set_size=int(os_peak[0]) if os_peak else None,
                runtime=None if i is None else {k:i[k] for k in (
                    'wall_s','peak_rss_bytes','peak_rss_cap_bytes','owned_cache_encoded_bytes',
                    'owned_cache_arrow_bytes','reference_cache_bytes','counts')},
                audited_control_bytes=None if audit is None else audit['control_bytes_actual_audit'],
                source_quote_body_opens=None if i is None else i['original_quote_opens'],
                old_numeric_answers_or_source_inputs_opened_by_finalizer=0,
                independent_numerical_acceptance=False,independent_expectation_count=1464,effects_started=False)
    write('production_result.json',result)
    members=[pin(p) for p in sorted(HERE.iterdir())
             if p.is_file() and p.name not in ('delivery_manifest.json','RESULT_READY.json')]
    write('delivery_manifest.json',dict(status=result['status'],files=members,linked_parts=len(parts),
                                        linked_outputs=len(checked),raw_data_copies=0))
    write('RESULT_READY.json',dict(status=result['status'],manifest=pin(HERE/'delivery_manifest.json'),
                                  result=pin(HERE/'production_result.json')))
    print(json.dumps({k:result[k] for k in ('status','native_exit','committed_keys','actual_key_sha256',
                                           'actual_states','runtime')},ensure_ascii=False))


if __name__=='__main__':
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    main()
