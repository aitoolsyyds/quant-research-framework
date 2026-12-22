"""Native subprocess proof of A73 direct-to-codec H1 stop, H2 recovery and baseline."""
from collections import Counter
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

from thinrunner import H, PREPARE_SHA, COMMIT_VERSION, VERIFIER_SHA, LAUNCHER_SHA, decoded_microbatch, comparison_projection, rows_key
from frozen_a73 import A73
from prepare_bucket import A71, Inputs, canonical, pin, save, sha


def load(p):
    return json.loads(p.read_bytes())


def main():
    tag=sys.argv[1] if len(sys.argv)==2 else 'run_thin_acceptance_v1'
    root=H/tag
    assert root.parent==H and root.name.startswith('run_') and not root.exists()
    proc=[]
    def run(out,label,phase='H1',expected=0,real=False):
        cmd=[sys.executable,'-B','-u',str(H/'thinrunner.py'),'--real' if real else '--artificial',
             '--run-dir',str(out),'--phase',phase]
        returned=subprocess.run(cmd,capture_output=True,cwd=H,env=dict(os.environ,OPENBLAS_NUM_THREADS='2',
                                OMP_NUM_THREADS='2',POLARS_MAX_THREADS='2'))
        with (H/(tag+'_'+label+'.log')).open('xb') as f:
            f.write(returned.stdout+returned.stderr)
        assert returned.returncode==expected, returned.stderr.decode()
        lines=[json.loads(s) for s in returned.stdout.splitlines()]
        for line in lines:
            print(json.dumps(line,ensure_ascii=False),flush=True)
        proc.append(dict(label=label,argv=cmd,exit=returned.returncode,stdout=lines))
        return lines[-1]['pid'] if lines else None
    h1=run(root,'first')
    paths=sorted((root/'committed').glob('H1_*/commit.json'))
    frozen=[pin(p) for p in paths]
    side=[pin(p) for p in sorted((root/'native_coordinates').glob('*.parquet'))]
    assert len(frozen)==2 and len(side)==2 and sum(load(p)['keys'] for p in paths)==488
    h2=run(root,'resumed','H2')
    duplicate=run(root,'idempotent','H2')
    base=run(root,'uninterrupted','baseline')
    require_pids={h1,h2,duplicate,base}
    assert len(require_pids)==4
    for x in frozen+side:
        assert pin(Path(x['path']))==x
    reports={label:load(root/f'invocation_{phase}_{pid}.json') for label,phase,pid in (
        ('H1','H1',h1),('H2','H2',h2),('retry','H2',duplicate),('baseline','baseline',base))}
    assert reports['H2']['counts']['new_keys']==732 and reports['retry']['counts']=={'skipped_existing_keys':732}
    assert report_is_artificial(reports)
    outcomes=Counter()
    observed={}
    px=Inputs()
    c=px.import_member('codec',A71,'codec.py')
    fixed=load(root/'synthetic_input'/'input.json')
    geom=fixed['geometry']
    for part in sorted((root/'committed').iterdir()):
        alt=root/'baseline'/part.name
        x,y=load(part/'commit.json'),load(alt/'commit.json')
        assert {k:x[k] for k in ('identity','plain_sha256','key_sha256','keys','states')}=={
                     k:y[k] for k in ('identity','plain_sha256','key_sha256','keys','states')}
        for a,b in zip(decoded_microbatch(c,part,x,geom),decoded_microbatch(c,alt,y,geom),strict=True):
            k=rows_key(a)
            assert k not in observed and canonical(a)==canonical(b)
            assert a['origin']=='ARTIFICIAL_NATIVE_SHAPE' and a['actual_available_at'] is a['actual_published_at'] is None
            altered=dict(a,scope_profile='OLD_FROZEN_SCOPE',prepared_context_hash='CHANGED_SCOPE_CONTEXT')
            assert comparison_projection(a)==comparison_projection(altered)
            altered['unit_basis']='BAD_UNIT'
            assert comparison_projection(a)!=comparison_projection(altered)
            observed[k]=dict(state=a['state'],raw=a['raw_value'])
            outcomes[a['state']]+=1
    assert all(r['checkpoint_validation_versions']==dict(commit_schema_version=COMMIT_VERSION,
        commit_verifier_sha256=VERIFIER_SHA,checkpoint_launcher_sha256=LAUNCHER_SHA,
        codec_schema_version=c.VERSION) for r in reports.values())
    assert reports['H2']['checkpoint_owned_read_bytes']>0 and reports['retry']['checkpoint_owned_read_bytes']>0
    assert len(observed)==1220 and len({k[2] for k in observed})==61 and set(outcomes)=={'FINITE','SOURCE_NULL','HELD'}
    assert observed['201007',800072,'OSAP:2026.10:Price','raw']==dict(state='HELD',raw=None)
    assert all(all(e['excluded_after_native_cap']>0 for e in r['owned_native_events'])
               for r in reports.values())
    full=reports['baseline']['owned_native_events']
    assert len(full)==4 and len({e['path'] for e in full})==2 and sum(e['footer_bytes']>0 for e in full)==2
    assert list(root.rglob('*.gz'))==[]
    denied=H/(tag+'_denied')
    run(denied,'unreleased','H1',expected=1,real=True)
    f=next(denied.glob('failed_*.json')); diag=load(f)
    assert 'REAL_FIRST_BUCKET_FORMULA_RELEASE_PENDING' in diag['traceback']
    assert all(x['role']=='control' and Path(x['path']).parent in (H,A73)
               and Path(x['path']).name in ('thinrunner.py','prepare_bucket.py') for x in diag['read_control_events'])
    result=dict(status='A75_ARTIFICIAL_H1_H2_DIRECT_CODEC_WIRE_MATCH',pid=os.getpid(),
        run_identity=reports['H1']['identity'],commands=proc,raw_keys=len(observed),sources=61,months=12,
        raw_bits_clock_unit_state_and_whole_leaf_wire_equal=1220,
        h1_unchanged_after_h2=True,immutable_coordinate_sidecars_shared=True,
        base_opened_each_native_cache_footer_once=True,future_observations_clipped_before_kernel=True,known_late_price_held=True,
        native_local_projections={k:v['owned_native_events'] for k,v in reports.items()},
        commit_schema_version=COMMIT_VERSION,commit_verifier_sha256=VERIFIER_SHA,launcher_sha256=LAUNCHER_SHA,
        negative_traceback_control_opens=diag['read_control_events'],rejected_unreleased_real_before_private_reads=True,actual_quote_opens=0,real_formula_calls=0,
        explicit_states=outcomes,artificial_read_budget_per_process={k:v['owned_cache_encoded_bytes'] for k,v in reports.items()},
        notes='All test payloads generated for this fixture. A70 overlap comparator is supplied but no old answer file is read.')
    save(H/(tag+'_result.json'),result)
    print(json.dumps(dict(stage=result['status'],pid=os.getpid(),keys=len(observed),states=outcomes)),flush=True)


def report_is_artificial(reports):
    return (len({r['identity'] for r in reports.values()})==1 and
            all(r['origin']=='ARTIFICIAL_NATIVE_SHAPE' and r['original_quote_opens']==0 and
                r['reference_cache_bytes']==0 and r['emitted_intermediate_gzip']==0 for r in reports.values()))


if __name__=='__main__':
    main()
