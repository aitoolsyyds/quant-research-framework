"""Check the frozen A73 thin runner using only synthetic packets and controls."""
from collections import Counter
from copy import deepcopy
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import json
import os
import resource
import subprocess
import sys
import time

H=Path(__file__).resolve().parent
N=H.parent
A=N/'A_首完整桶年共享输入与薄接入_v73'
A72=N/'A_MONTH61物理编码优化_v72'
B65=N/'B_首完整桶年独立核验准备_v65'
CODE='df9c3a0cfd3dcabfe6315c3eced027c39f61312b498c47016157294d32869545'
AXIS='6f5a2483e235ad46cf80c3ebe983491adcedb0ef541beac56355cdc1633d1cb6'
MIB=1<<20
PHYSICAL_KINDS={'facts','dictionaries','atoms','paths','derived','graphs','states'}
IO=Counter()
PROCS=[]
CHECKS={}
FINDINGS=[]


def wire(v):
    return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def need(ok,msg):
    if not ok:
        raise AssertionError(msg)


def read(p,sha=None):
    b=p.read_bytes()
    IO['qa_named_reads']+=len(b)
    need(sum(IO.values())<=64*MIB,'B66_CONTROL_LIMIT')
    if sha is not None:
        need(sha256(b).hexdigest()==sha,f'FROZEN_SHA:{p}')
    return b


def get(p,sha=None):
    return json.loads(read(p,sha=sha))


def save(p,v):
    b=wire(v)+b'\n'
    need(sum(x.stat().st_size for x in H.rglob('*') if x.is_file())+len(b)<=64*MIB,'B66_OUTPUT_LIMIT')
    with p.open('xb') as f:
        f.write(b)


def assert_case(case,passed,detail=None):
    CHECKS[case]={'pass':bool(passed),'detail':detail}
    need(passed,case)


def verify_frozen_files():
    manifest=get(A/'THIN_CODE_MANIFEST.json',CODE)
    assert_case('frozen_artificial_control_manifest',manifest['member_count']==len(manifest['files'])==90
                and manifest['real_formula_calls']==0 and manifest['actual_quote_body_in_code_tests']==0)
    for r in manifest['files']:
        p=A/r['relative_path']
        need(p==Path(r['path']) and p.resolve()==p and p.is_relative_to(A),'EXACT_A73_PIN')
        if p.suffix=='.parquet':
            need(p.is_relative_to(A/'run_artificial_v6'),'ONLY_FROZEN_ARTIFICIAL_PARQUET_PINS')
        need(len(read(p,sha=r['sha256']))==r['bytes'],'EXACT_A73_SIZE')
    return manifest


def import_frozen_thin():
    sys.path.insert(0,str(A))
    spec=spec_from_file_location('_b66_A73thin',A/'thinrunner.py')
    module=module_from_spec(spec)
    sys.modules[spec.name]=module
    spec.loader.exec_module(module)
    sys.path.pop(0)
    return module


def command(root,label,phase,expected=0):
    argv=[sys.executable,'-B','-u',str(A/'thinrunner.py'),'--artificial','--run-dir',str(root),'--phase',phase]
    start=time.monotonic()
    with subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,cwd=A,
        env=dict(os.environ,OMP_NUM_THREADS='2',OPENBLAS_NUM_THREADS='2',POLARS_MAX_THREADS='2')) as p:
        stdout,stderr=p.communicate(timeout=45)
        r=p.returncode
        process=dict(label=label,pid=p.pid,exit=r,wall_s=time.monotonic()-start,command=argv)
    with (H/f'{label}.log').open('xb') as f:
        f.write(stdout+stderr)
    PROCS.append(process)
    need(r==expected,f'{label}: unexpected exit {r}')
    if r:
        failure=list(root.glob('failed_*.json'))
        need(len(failure)==1,'EXACT_FAILURE_ARTIFACT')
        read(failure[0])
        return {'failure':str(failure[0])}
    io=get(root/f'io_{phase}_{process["pid"]}.json')
    IO['all_child_control']=IO['all_child_control']+io['control_bytes_actual_audit']
    need(sum(IO.values())<=64*MIB,'B66_COMBINED_CONTROL_LIMIT')
    assert_case(label+'_no_real_opens',io['native_origin']=='ARTIFICIAL_NATIVE_SHAPE' and
        io['raw_source_opens']==0 and all(x['role']=='control' for x in io['paths']))
    return get(root/f'invocation_{phase}_{process["pid"]}.json')


def plan_axis(m):
    manifest=get(A72/'delivery_manifest.json','aa753d01b73d96c6e78e0fe244b30c2450e502030dccdaa5464b7dec561a5cfd')
    rows=manifest.get('files') or manifest['members']
    if isinstance(rows,dict): rows=rows.values()
    ref=next(x for x in rows if Path(x.get('relative_path') or x['path']).name=='first_bucketyear_thinrunner_plan.json')
    plan=get(A72/'first_bucketyear_thinrunner_plan.json',ref['sha256'])
    approved=get(B65/'EXPECTED_READY.json','73b36bad75f1ae05efb67845c0d9574bcd91c41d18996099483d9c66912fff11')
    axes_ref=next(x for x in approved['files'] if x['relative_path']=='expected_keys36844.json')
    expected=get(B65/'expected_keys36844.json',axes_ref['sha256'])
    actual=m.staged_phase_axis(plan)
    assert_case('frozen_full_year_matches_independent_B65_exact_keys',actual==list(map(tuple,expected))
        and len(actual)==36844 and sha256(wire(expected)).hexdigest()==AXIS)
    phases=plan['phase_keys']
    assert_case('frozen_phase_cut_chronological_exact',list(phases['H1']['periods'])==[f'2010{x:02d}' for x in range(1,7)]
                and list(phases['H2']['periods'])==[f'2010{x:02d}' for x in range(7,13)]
                and [len(phases[k]['microbatches']) for k in ('H1','H2')]==[11,10]
                and [phases[k]['keys'] for k in ('H1','H2')]==[18666,18178])
    union=set()
    for phase,node in phases.items():
        for sm in node['microbatches']:
            exact={k for k in actual if k[0] in node['periods'] and k[1] in sm['native_ids']}
            need(len(exact)==sm['keys']<=2048 and not exact.intersection(union) and
                 sha256(wire(sorted(exact))).hexdigest()==sm['expected_canonical_key_sha256'],
                 'INDEPENDENT_POINTED_MICROBATCH_LIMIT')
            union.update(exact)
    assert_case('full_disjoint_microbatch_union_and_max_cap',union==set(actual),
                {'count':len(union),'max':max(sm['keys'] for v in phases.values() for sm in v['microbatches'])})
    for name,mutator in [
        ('microbatch_dropped',lambda p:p['phase_keys']['H1']['microbatches'].pop()),
        ('over_2048_declaration',lambda p:p['phase_keys']['H1']['microbatches'][0].update(keys=2049)),
        ('cross_half_duplicate',lambda p:p['phase_keys']['H2'].update(p['phase_keys']['H1'])),
    ]:
        alt=deepcopy(plan)
        mutator(alt)
        try:
            m.staged_phase_axis(alt)
        except ValueError as e:
            assert_case(name+'_rejected',True,str(e))
        else:
            assert_case(name+'_rejected',False)
    return plan


def pins(root):
    return {str(p.relative_to(root)):sha256(read(p)).hexdigest() for p in sorted(root.rglob('*')) if p.is_file()}


def evaluate_positive(m,root):
    h1=command(root,'independent_h1','H1')
    original=pins(root/'committed')
    initial_coords=pins(root/'native_coordinates')
    h2=command(root,'independent_h2','H2')
    retry=command(root,'independent_h2_retry','H2')
    base=command(root,'independent_uninterrupted','baseline')
    assert_case('separate_native_processes_H1_H2_retry_baseline',len({p['pid'] for p in PROCS})==4
        and {x['identity'] for x in (h1,h2,retry,base)}=={h1['identity']})
    assert_case('idempotent_H2_no_native_operand_reread',retry['counts']=={'skipped_existing_keys':732}
                and retry['owned_native_events']==[] and retry['owned_cache_arrow_bytes']==0)
    now=pins(root/'committed')
    assert_case('H1_every_file_unchanged_not_only_commit_markers',all(now[k]==v for k,v in original.items())
        and pins(root/'native_coordinates')==initial_coords,{'h1_files':len(original)})
    assert_case('normal_observation_cap_applied_before_engine_outputs',
        all(r['excluded_after_native_cap']>0 for v in (h1,h2,base) for r in v['owned_native_events']))
    geo=get(root/'synthetic_input'/'input.json')
    origin=geo['annotation']
    assert_case('producer_fixture_declares_ARTIFICIAL',origin=='ARTIFICIAL_SYNTHETIC_ROWS_ONLY_NO_ACTUAL_QUOTE_SOURCES')
    rx=m.Inputs()
    codec=rx.import_member('codec',m.A71,'codec.py')
    counts=Counter()
    result_keys=set()
    max_date={}
    duplicate_leaf_rows=0
    signed_zero_count=0
    for r in sorted((root/'committed').glob('*/commit.json')):
        d=r.parent
        peer=root/'baseline'/d.name
        cm=get(r)
        br=get(peer/'commit.json')
        need(cm['complete_wire_match'] and set(cm['files'])==PHYSICAL_KINDS,'PRODUCER_CODEC_MEMBER_SCOPE')
        for x,y in zip(m.decoded_microbatch(codec,d,cm,geo['geometry']),
                        m.decoded_microbatch(codec,peer,br,geo['geometry']),strict=True):
            k=m.rows_key(x)
            need(k not in result_keys and wire(x)==wire(y) and x['origin']=='ARTIFICIAL_NATIVE_SHAPE' and
                 x['actual_published_at'] is x['actual_available_at'] is None,'INDEPENDENT_FULL_WIRE_REPLAY')
            result_keys.add(k)
            counts[x['state']]+=1
            if codec.fbits(x['raw_value'])==1<<63: signed_zero_count+=1
            ds=x['dependency_locators']
            direct=list(ds.values()) if isinstance(ds,dict) else ds
            if len(direct)!=len(set(direct)):duplicate_leaf_rows+=1
            max_date[k[1]]=max(max_date.get(k[1],''),x['observation_endpoint'])
    expected_rules=geo['plan']['exact_scope']
    exact={(p,n,s,'raw') for p,ns in expected_rules['membership'].items() for n in ns for s in expected_rules['source_ids']}
    from datetime import date,timedelta
    import pyarrow.parquet as pq
    for s in sorted((root/'native_coordinates').glob('*.parquet')):
        native=int(s.stem)
        t=pq.read_table(s,columns=['date','native'],use_threads=False)
        need(set(t['native'].to_pylist())=={native} and
             all((date(1970,1,1)+timedelta(days=x)).isoformat()<=max_date[native] for x in t['date'].to_pylist()),
             'COORDINATES_NEVER_EXTEND_PAST_2010_NATIVE_OUTPUT_MAX')
    assert_case('own_1220_unique_roundtrip_same_resume_and_baseline',
                result_keys==exact and len(exact)==1220 and set(counts)=={'FINITE','SOURCE_NULL','HELD'},
                dict(states=dict(counts),duplicate_leaf_rows=duplicate_leaf_rows,signed_zero_outputs=signed_zero_count))
    return geo,codec


def omitted_artifacts_counterexample(m,root,fixture):
    # Simulate an incomplete stale handoff in a new B66-owned directory.
    # Do not mutate any original or successful artificial result.
    good=root/'committed'/'H1_01'
    full=get(good/'commit.json')
    node=fixture['plan']['phase_keys']['H1']['microbatches'][0]
    cases={'all_codec_file_refs_missing':{'files':{}},
           'all_coordinate_refs_missing':{'coordinate_pins':[]},
           'claimed_complete_false':{'complete_wire_match':False},
           'claimed_wrong_origin':{'result_origin':'REAL'}}
    for name,patch in cases.items():
        scratch=H/'negative_commits'/name
        scratch.mkdir(parents=True)
        mutated={**full,**patch}
        # Existing, unchanged codec and coordinate paths may be read per the
        # real verifier's local layout. Missing-list case omits the pins.
        if name=='all_codec_file_refs_missing':
            mutated['coordinate_pins']=[]
        if name!='all_codec_file_refs_missing':
            original_for=good/'commit.json'
            # Use a real synthetic part directory clone with its own canonical
            # references, preserving all source files and the success fixture.
            import shutil
            trial=scratch/'committed'/'H1_01'
            trial.mkdir(parents=True)
            sides=scratch/'native_coordinates'
            sides.mkdir()
            for entry in mutated['files'].values():
                orig=Path(entry['path'])
                dst=trial/orig.name
                shutil.copyfile(orig,dst)
            if mutated['coordinate_pins']:
                for rr in mutated['coordinate_pins']:
                    orig=Path(rr['path'])
                    shutil.copyfile(orig,sides/orig.name)
            mutated['files']={kind:dict(r,path=str(trial/Path(r['path']).name))
                              for kind,r in mutated['files'].items()}
        else:
            trial=scratch
        save(trial/'commit.json',mutated)
        accepted=m.verify_commit(trial,full['identity'],node)
        FINDINGS.append(dict(case=name,observed='ACCEPTED_AS_COMMITTED',
            expected='REJECT_INCOMPLETE_OR_INVALID_COMMIT_BEFORE_SKIP_OR_H2',keys=accepted['keys'],
            real_source_reads=0,mutated_own_only=str(trial/'commit.json')))


def main():
    verify_frozen_files()
    m=import_frozen_thin()
    plan_axis(m)
    root=A/'run_B66_independent_artificial_v1'
    need(not root.exists(),'INDEPENDENT_NEW_ARTIFICIAL_ROOT')
    fixture,codec=evaluate_positive(m,root)
    omitted_artifacts_counterexample(m,root,fixture)
    save(H/'qa_result.json',dict(status='FOUND_RESUME_COMMIT_COMPLETENESS_DEFECT',pid=os.getpid(),
        checks=CHECKS,findings=FINDINGS,processes=PROCS,control_bytes=dict(IO),
        independent_artificial_root=str(root),real_cache_reads=0,true_factor_calls=0,efficacy=0,
        peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)))
    print('B66',os.getpid(),'checks',len(CHECKS),'defects reproduced',len(FINDINGS),flush=True)


if __name__=='__main__':main()
