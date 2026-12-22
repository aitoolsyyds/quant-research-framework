"""Metadata-only diagnosis of v1 and an artificial locator workspace probe."""
import argparse
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys

from adopt import REAL, REAL_PINS
from locators import LocatorSets, LocatorReader, verify_capture_site
from phases import CAND, scope
from runtime import HERE, digest, encoded, metadata, pin, require

NROWS=300
NLOC=24000


def probe_mode(mode):
    pool={f'D73:ARTIFICIAL:{i:08d}:USD' for i in range(NLOC)}
    holder=LocatorSets()
    rows=[]
    for i in range(NROWS):
        names=pool|{f'target-{i%23}'}
        rows.append(dict(key=i,input_locators=sorted(names) if mode=='plain' else holder.capture(names)))
    if mode=='plain':
        packed=rows
        expanded=lambda row:row['input_locators']
        source=rows
    else:
        packed=holder.freeze(rows)
        reader=LocatorReader(packed)
        expanded=reader.expanded
        source=packed['rows']
    hashes=[digest(encoded(expanded(source[i]))) for i in (0,1,22,NROWS-1)]
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    wire=encoded(packed)
    after=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    print(json.dumps(dict(mode=mode,peak_rss_before_serialization=rss,peak_rss_after_serialization=after,simulated_rows=NROWS,
                          common_locators=NLOC,canonical_sample_sha=hashes,
                          representation_bytes=len(wire)),ensure_ascii=False))


def v1_metadata():
    for name,sha in REAL_PINS.items():
        require(pin(REAL/name)['sha256']==sha,'V1_ARCHIVED_PIN')
    old=metadata(REAL/'BINDING.json')['config']
    require(old==scope('real'),'SAME_OWNED_REAL_SCOPE')
    input_commit=metadata(REAL/'input'/'COMMIT.json')
    expected=metadata(REAL/'expected'/'COMMIT.json')
    input_index=metadata(REAL/'input'/'INDEX.json')
    compute_objects=[x['pin'] for x in input_index['objects'].values()
                     if not x['pin']['path'].endswith('binding.json.gz')
                     and x['pin']!=old['pins']['original_strict_rows']]
    require(len(compute_objects)==539 and len(input_index['objects'])==717,
            'OWNED_RESUMED_PRODUCER_READSET_LENGTH')
    current=sum(p.stat().st_size for p in REAL.rglob('*') if p.is_file())
    control=HERE.parent/'controller_checks/history2_real_first_resource_failure.json'
    require(pin(control)['sha256']=='89bcbf19a3ba939f66f5eea2f61db439bd11dae2c851b4f360f30d1f65fd9cc4',
            'FROZEN_ROOT_FAILURE_EVIDENCE')
    evidence=metadata(control)
    stack=(REAL/'compute'/'attempts'/'1.log').read_text()
    require('OWNED_STORAGE_MEMORY_OR_FREE_SPACE' in stack and not list((REAL/'compute'/'work_01').iterdir()),
            'V1_PREPUBLICATION_RESOURCE_FAILURE')
    m=metadata(CAND/'first_month_candidate_plan.json')
    legacy=Path(m['prerequisite_inputs']['scope_first']['path']).parent/'history_adapter.py'
    sys.path.insert(0,str(legacy.parent))
    try:
        from history_adapter import bindings
        legacyplan,_,_=bindings()
    finally:
        sys.path.pop(0)
    py=legacyplan['code']['orchestrator']
    verify_capture_site(Path(py['path']).read_bytes(),py['sha256'])
    return dict(worker_exit=dict(input=0,expected=0,compute=metadata(REAL/'compute'/'attempts'/'1.json')['exit']),
                real_compute_checkpoint=False,input_objects=input_commit['objects'],
                expected_peak_rss=expected['rss'],expected_members=expected['members'],
                v1_frozen_run_bytes=current,terminal_disk_free_bytes=None,terminal_rss_bytes=None,
                root_observed_post_failure_free_bytes=evidence['observed_free_disk_bytes'],
                root_failure_evidence=dict(path=str(control),**pin(control)),
                current_disk_free_bytes=shutil.disk_usage(REAL).free,caps={k:old[k] for k in
                    ('max_total_bytes','rss_bytes','disk_reserve_bytes')},
                failing_site='limits() after full typed JSON encoding, before publish',
                diagnosis='Root same-incident storage and free space were in bounds. Failure points to RSS over 2 GiB; exact terminal peak was not captured.',
                current_scope_actual_body_reads=0,real_calculations=0,
                next_compute_owned_readset=dict(objects=len(compute_objects),bytes=sum(x['bytes'] for x in compute_objects),
                                                  originals_to_open=0,owned_base=str(REAL/'input')))


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--probe',choices=('plain','compact'))
    a=p.parse_args()
    if a.probe:
        return probe_mode(a.probe)
    meta=v1_metadata()
    probes=[json.loads(subprocess.check_output([sys.executable,'-B',str(Path(__file__).resolve()),'--probe',mode]))
            for mode in ('plain','compact')]
    require(probes[0]['canonical_sample_sha']==probes[1]['canonical_sample_sha'],'LOSSLESS_CANONICAL_LOCATOR_SAMPLE')
    print(json.dumps(dict(v1=meta,synthetic_probe=probes,pid=os.getpid()),ensure_ascii=False,indent=2,sort_keys=True))


if __name__=='__main__':
    main()
