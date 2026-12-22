from pathlib import Path
import json,sys,ast,importlib.util
HERE=Path(__file__).resolve().parent;PREP=HERE.parent/'other6_preparation'
sys.path.insert(0,str(HERE));from recover import verify,pin

def main():
 verify();source=HERE.parent/'fiscal_partial_recovery/supervise.py';spec=importlib.util.spec_from_file_location('_existing_other6_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
 raw=source.read_bytes();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase'];body=ast.get_source_segment(raw.decode(),node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert body.count(needle)==1;body=body.replace(needle,'cap=1<<30');exec(compile(body,str(source)+':oneGiBsampleonly','exec'),vars(s))
 s.phase('sample72','projection');projection=PREP/'REAL_SAMPLE_PROJECTION_v1.json';value=json.loads(projection.read_bytes());assert len(value['sample_rows'])==72 and value['formula_execution'] is False
 ready=json.loads((PREP/'READY.json').read_bytes());release=dict(status='RELEASED_OTHER6_72_INDEPENDENT_EXPECTATION',stage='calculation_correctness_only',efficacy_authorized=False,projection=pin(projection),samples=ready['sample_plan'],code={n:pin(PREP/n) for n in ['calculate_expected.py','oracle_adapter.py','materialize_samples.py']})
 with (HERE/'EXPECTED_RELEASE.json').open('x') as f:json.dump(release,f,ensure_ascii=False,indent=2)
 s.phase('sample72','expected');candidate=PREP/'REAL_EXPECTATION_CANDIDATE_v1.json';v=json.loads(candidate.read_bytes());assert v['sample_count']==72 and v['production_results_opened'] is False
 (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='REAL72_INDEPENDENT_CANDIDATE_NATIVE_PHASES_PASSED_NOT_ACCEPTED',candidate=pin(candidate),finite_count=v['finite_count'],formal_credit=0,effects=False),indent=2))
if __name__=='__main__':main()
