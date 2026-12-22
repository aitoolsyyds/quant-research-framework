"""Check the exact 10/11 control files with frozen A104 and B121 validators."""
from collections import Counter
from contextlib import nullcontext
from hashlib import sha256
from pathlib import Path
from types import ModuleType
from unittest.mock import patch
import json
import os
import resource
import sys

HERE=Path(__file__).resolve().parent
PUBLICATION=HERE/'candidate_publication_map.json'
BLOCKED={'.parquet','.arrow','.npz','.gz','.zip','.zst','.csv'}
DENIED={'dependency_windows.json','production_result.json','comparison_ticket.json'}


def audit(event,args):
    if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
        p=Path(os.fsdecode(args[0]))
        assert p.suffix not in BLOCKED and p.name not in DENIED, ('NO_BODY_OPEN',str(p))
        assert not args[2]&(os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC), ('READ_ONLY',str(p))
    if event in {'subprocess.Popen','os.system','os.exec','os.posix_spawn'}:
        raise AssertionError(('PREFLIGHT_CANNOT_LAUNCH',event))


def checked(ref,path=None):
    actual=Path(ref['path']) if path is None else path
    raw=actual.read_bytes()
    assert len(raw)==ref['bytes'] and sha256(raw).hexdigest()==ref['sha256'], str(actual)
    return raw


def frozen(name,ref):
    p=Path(ref['path'])
    code=checked(ref)
    m=ModuleType(name)
    m.__file__=str(p)
    exec(compile(code,str(p),'exec'),vars(m))
    return m


def preflight(published):
    pub=json.loads(PUBLICATION.read_bytes())
    maps={Path(row['controller_target']):row['candidate'] for row in pub['members']}
    by_role={row['role']:Path(row['controller_target']) for row in pub['members'] if row['role']!='annual_release'}
    index=by_role['wave_index']
    assert len(maps)==34 and all(p.is_absolute() and p.parent==index.parent for p in maps)
    assert sum(r['role']=='annual_release' for r in pub['members'])==32
    for p,r in maps.items():
        assert Path(r['path']).parent==HERE/'candidate_controls' and Path(r['path']).name==p.name
        checked(r,p if published else None)
        if not published:
            assert not p.exists(), ('CANDIDATE_EXISTS_AT_CONTROLLER',str(p))
    body=json.loads(checked(maps[index], index if published else None))
    assert body['adoption_basis']==pub['current_bindings']
    for pin in body['adoption_basis'].values():
        checked(pin)
    assert body['comparison']['automatic_numeric_comparison_authorized'] is True
    manifest=json.loads(checked(body['A104_manifest']))
    a104_ref,=manifest['files']
    a104=frozen('_a120_exact_a104',a104_ref)
    b121=frozen('_a120_exact_b121',body['comparison']['comparator'])
    _,adapter,_=a104.components()
    bridge=b121.original()
    active_roots=a104.locations(body,Path(body['wave_plan']['path']).parent)
    assert all(not p.exists() for p in active_roots), ('EXISTING_REAL_ARCHIVE',active_roots)
    read_bytes=Path.read_bytes
    a_hits=Counter()
    b_hits=Counter()
    def local_candidate_read(p):
        if p in maps:
            a_hits[str(p)]+=1
            return read_bytes(Path(maps[p]['path']))
        return read_bytes(p)

    class CandidateControls(bridge.Controls):
        def small(self,p,limit=2**20):
            if p in maps:
                b_hits[str(p)]+=1
                return super().small(Path(maps[p]['path']),limit)
            return super().small(p,limit)

    digest=maps[index]['sha256']
    with patch.object(Path,'read_bytes',local_candidate_read) if not published else nullcontext():
        root,_,wave,plan_home,expected,comparator=a104.validate_controls(adapter,index,digest)
        jobs=a104.fresh_jobs(adapter,index,digest,plan_home,wave)
    if not published:
        assert sum(a_hits.values())==34 and all(str(x) in a_hits for x in maps if x!=by_role['comparison_policy'])
    controls=bridge.Controls() if published else CandidateControls()
    b_root,pol,b_jobs,b_home,b_plan=b121.load_policy(controls,bridge,index,digest)
    assert root==b_root and root['path']==str(index) and root['sha256']==digest
    assert comparator==pol['comparison']==body['comparison']
    assert b_home==Path(a104_ref['path']).parent and b_plan==Path(body['wave_plan']['path'])
    assert [(j['bucket'],j['calendar_year']) for j in jobs]==[(y0,y) for y in range(2010,2026) for y0 in (10,11)]
    assert set(b_jobs)=={(j['bucket'],j['calendar_year']) for j in jobs}
    assert len(jobs)==len(b_jobs)==32 and sum(r['sample_keys'] for r in expected.values())==46848
    assert wave['expected_keys']==1004304 and wave['year_output_cap']==64*2**20 and wave['rss_cap']==2**31
    assert wave['threads_per_process']==2 and wave['reserve_disk']==8*2**30
    assert all(not p.exists() for p in active_roots), ('PREFLIGHT_CREATED_ARCHIVE',active_roots)
    if not published:
        assert b_hits=={str(index):1,str(by_role['comparison_policy']):1}
        assert all(not p.exists() for p in maps)
    report=dict(status='PASS_A104_AND_B121_CONTROL_ONLY',mode='PUBLISHED_READ_ONLY' if published else 'LOCAL_CANDIDATE_BYTES_ALIASED_ONLY_FOR_CONTROL_VALIDATION',
        index=root,policy=body['comparison']['wave_policy'],expectation_buckets=expected,
        a104_preflight_jobs=len(jobs),b121_policy_slots=len(b_jobs),wave_keys=wave['expected_keys'],
        expectation_samples=46848,preserved_early_history_keys=183,actual_formula_calls=0,
        expected_or_quote_body_opens=0,forbidden_dependency_open_attempts=0,production_started=False,
        controller_writes=0,controller_paths_exercised_without_publication=not published,
        a104_candidate_reads=sum(a_hits.values()),b121_candidate_reads=sum(b_hits.values()),
        b121_control_bytes=controls.bytes,automatic_numeric_comparison_authorized=True,effects=False,
        caps=dict(producer_threads=wave['threads_per_process'],producer_rss=wave['rss_cap'],
                  producer_parallel=wave['process_limit'],annual_output=wave['year_output_cap'],
                  disk_reserve=wave['reserve_disk'],comparator_parallel=comparator['max_parallel']),
        pid=os.getpid(),peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    print(json.dumps(report,ensure_ascii=False,sort_keys=True),flush=True)


if __name__=='__main__':
    # Positional subcommands avoid any possibility of falling into a run path.
    mode=sys.argv[1:]
    if mode not in (['candidate'],['published']):
        raise SystemExit('usage: candidate_preflight.py candidate|published')
    sys.addaudithook(audit)
    preflight(mode==['published'])
