"""Metadata-only compilation of 43 native jobs and one preserved capacity source."""
from pathlib import Path
from hashlib import sha256
import json
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[1]
PIPE=BASE/'本地自动流水线_2026-12-03'
ANNUAL=PIPE/'technical_adapter/price265_full_native_adapter_v1'
WIRE=PIPE/'tech265_capacity_checkpoint_wire_v2'
def require(ok,reason):
    if not ok:raise ValueError(reason)
def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def digest(x):return sha256(wire(x)).hexdigest()
def pin(p):
    raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
def checked(ref):
    p=Path(ref['path']);require(p.is_absolute() and (p.resolve()==p or p==BASE.parent/'.venv-qlib/bin/python'),'CANONICAL_PIN_OR_REGISTERED_PYTHON');require(pin(p)==ref,'PIN_DRIFT:'+p.name);return p

def projected_binding(original,native,days):
    require(days and days==sorted(set(days)),'EXACT_NATIVE_DATES')
    return original|dict(schedule=digest({str(native):days}),scope=[native])

def main():
    plan_path=ANNUAL/'ANNUAL_PLAN.json';plan=json.loads(plan_path.read_bytes())
    root=ANNUAL/'capacity_122988_2010';binding=json.loads((root/'SCOPE.json').read_bytes());ready=json.loads((root/'READY.json').read_bytes())
    require(ready['binding']==binding and ready['keys']==79632 and ready['effects'] is False,'CAPACITY_ROOT')
    require(projected_binding(binding,122988,plan['native_schedule']['122988']['days'])==binding,'CAPACITY_PROJECTION')
    native_ready=json.loads((root/'122988/READY.json').read_bytes())
    require(native_ready['binding']==binding and len(native_ready['blocks'])==63 and native_ready['keys']==79632,'CAPACITY_NATIVE')
    preserved=[pin(root/'SCOPE.json'),pin(root/'READY.json'),pin(root/'122988/READY.json'),pin(root/'122988/source_frame/BOUNDARY.json'),pin(root/'122988/source_frame/window_manifest.json')]
    for ref in native_ready['blocks']:checked(ref);preserved.append(ref)
    refs=[*plan['base_scope'].values(),plan['original_expectation'],*plan['stc'].values(),plan['ordered_dependencies']]
    # These are metadata/expected controls. Retain all pins but do not open expectation values or price parts.
    for ref in refs:
        p=Path(ref['path']);require(p.is_file() and p.stat().st_size==ref['bytes'],'REFERENCED_CONTROL_SIZE')
    control=json.loads((PIPE/'tech265_capacity_queue_append_v1/TECH265_CAPACITY_CONTROL.json').read_bytes())
    registry=json.loads(checked(control['registry']).read_bytes())
    original_pins={}
    for entry in registry['entries']:
        if any('price265_full_native_adapter_v1/entry.py' in s for s in entry['argv_prefix']):
            for ref in entry['pins']:checked(ref);original_pins[ref['path']]=ref
    require(original_pins,'ORIGINAL_CAPACITY_CODE_PINS')
    for p in [ANNUAL/'annual.py',ANNUAL/'compact.py',ANNUAL/'entry.py',WIRE/'wire_book.py',WIRE/'resume_entry.py',PIPE/'tech265_capacity_checkpoint_resume_v1/resume_entry.py',HERE/'prepare.py',HERE/'adapter.py',HERE/'test_structure.py']:
        original_pins[str(p)]=pin(p)
    jobs=[];sources={}
    for sid,item in sorted(plan['native_schedule'].items(),key=lambda x:int(x[0])):
        native=int(sid);days=item['days'];require(item['keys']==316*len(days),'EXACT_COMPONENT_KEYS')
        source_root=root if native==122988 else HERE/'runs'/sid
        source=dict(native=native,dates=days,keys=item['keys'],output_root=str(source_root),expected_binding=projected_binding(binding,native,days),retained=(native==122988))
        if native==122988:source['preserved_metadata_pins']=preserved
        else:
            source['budget']=dict(output_bytes=256<<20,rss_bytes=1<<30,threads=2,max_new_blocks=12,disk_reserve_bytes=8<<30)
            jobs.append(source)
        sources[sid]=source
    require(len(jobs)==43 and len(sources)==44 and sum(x['keys'] for x in sources.values())==3208032,'EXACT_ALL44_SCOPE')
    manifest=dict(status='METADATA_PREPARATION_ONLY_NOT_EXECUTION_RELEASE',stage='calculation_correctness_only',efficacy_authorized=False,annual_plan=pin(plan_path),original_scope_refs=refs,market_part_refs=plan['real_prepared_parts'],code_pins=list(original_pins.values()),source_map=sources,jobs=jobs,total_keys=3208032,complete_check_sample_count=56,formula_changed=False,capacity_formal_credit=0,aggregate_checker_status='NOT_IMPLEMENTED_NOT_VERIFIED',per_native_budget_is_trial_not_capacity_prediction=True,effects=False)
    (HERE/'PLAN.json').write_bytes(wire(manifest)+b'\n')
    print('prepared43native jobs and preserved capacity source; no compute')
if __name__=='__main__':main()
