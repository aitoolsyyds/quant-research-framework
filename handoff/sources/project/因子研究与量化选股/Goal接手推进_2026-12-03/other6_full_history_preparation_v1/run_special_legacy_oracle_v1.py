"""Original two bounded native oracle phases, one new full-history smoke job."""
from pathlib import Path
import sys,json,ast,importlib.util,hashlib
HERE=Path(__file__).resolve().parent;ORACLE=HERE.parent/'other6_preparation';task=sys.argv[1];job,=(r for r in json.loads((HERE/'ALL_SCOPE_READY.json').read_bytes())['records'] if r['task']==task);assert job['bucket'] in {27,30} and int(job['year'])<2024 and job['status']!='ALREADY_FORMALLY_ACCEPTED_DO_NOT_RECOMPUTE';own=HERE/task/'execution_v1'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_full6_existing_phase',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
raw=source.read_bytes();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw.decode(),node);assert code.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1;code=code.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30');code=code.replace("HERE/'recover.py'","HERE/'recover_special_legacy_v1.py'");exec(compile(code,str(source)+':oneGiB_independent_samples','exec'),vars(s))
pins=[pin(HERE/n) for n in ['oracle_job.py','recover_special_legacy_v1.py']]+[pin(own/n) for n in ['READY.json','PLAN.json','TARGETS.json','SAMPLES.json','PROJECTION_SCOPE.json']]
(own/'ORACLE_CODE_PINS.json').write_text(json.dumps(pins,indent=2)+'\n')
def verify():
 for ref in pins:assert pin(Path(ref['path']))==ref,'CODE_OR_SCOPE_DRIFT'
verify();s.phase(task,'projection');verify();projection=pin(own/'PROJECTION.json');ready=json.loads((own/'READY.json').read_bytes());release=dict(status='RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION',stage='calculation_correctness_only',efficacy_authorized=False,projection=projection,samples=ready['sample_plan'],code={name:pin(ORACLE/name) for name in ['calculate_expected.py','oracle_adapter.py','materialize_samples.py']})
with (own/'EXPECTED_SCOPE.json').open('x') as f:json.dump(release,f,ensure_ascii=False,indent=2)
s.phase(task,'expected');candidate=pin(own/'EXPECTED_CANDIDATE.json');record=json.loads(Path(candidate['path']).read_bytes());assert record['sample_count']==72 and record['production_results_opened'] is False
(own/'ORACLE_TERMINAL.json').write_text(json.dumps(dict(status='NEW_ORDINARY_SCOPE_TWO_NATIVE_ORACLE_PHASES_PASSED_NOT_PRODUCTION',task=task,keys=json.loads((own/'PLAN.json').read_bytes())['output_keys'],samples=72,candidate=candidate,finite=record['finite_count'],effects=False),ensure_ascii=False,indent=2)+'\n')
