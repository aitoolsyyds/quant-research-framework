"""Exact2025 adopted input and independent expected chain; original role loader reused."""
from pathlib import Path
import json,importlib.util
H=Path(__file__).resolve().parent;G=H.parent;OWN=G/'cross26_ns2_input_candidate_v1/scopes/2025/bucket_00';EXPECTED=G/'cross26_2025_expected_execution_candidate_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
prior=load(EXPECTED/'recover.py','_reviewed2025_input_admission_for_segment');sources=prior.sources;input_admission=prior.input_admission
# Reviewed loader accepts explicit request/calendar and retains year2025 terminal guard.
production_loader=load(G/'cross26_2024_production_execution_v1/recover.py','_original_explicit_role_loader2025').production_loader

def expected_admission():
 a,m=sources();rootpath=EXPECTED/'ROOT_EXPECTED_ACCEPTANCE.json';root=json.loads(rootpath.read_bytes());gold=json.loads((OWN/'GOLD_READY.json').read_bytes());assert root['status']=='ROOT2025_ORIGINAL_INDEPENDENT_EXPECTED_AND_PROMOTION_ADOPTED_NOT_FACTOR' and root['gold']==a.pin(OWN/'GOLD_READY.json') and root['original_samples']==len(gold['values'])==gold['sample_count']==312 and root['planned_factor_keys']==240578 and root['states']==gold['states']=={'HELD':312} and root['finite_arithmetic_cases']==gold['finite_arithmetic_cases']==0 and root['factor_keys']==0 and root['input_admission']==input_admission()
 bridge=load(G/'cross26_2024_2025_input_bridge_candidate_v1/bridge.py','_exact2025_expected_native');d=EXPECTED/'native/cross26.2025.bucket00.expected'
 for kind,pid in [('expected',67307),('promotion',67412)]:
  argv=[str(bridge.PY),'-B','-u',str(OWN/'build_expected.py')]if kind=='expected'else[str(bridge.PY),'-B','-u',str(EXPECTED/'recover.py'),kind,'cross26.2025.bucket00.expected'];refs=bridge.native(d,kind,argv,pid);assert root['native'][kind]==dict(launch=refs[0],exit=refs[1])
 assert gold['request']==a.pin(OWN/'REQUEST.json') and gold['sample_plan']==a.pin(OWN/'PRESPECIFIED_SAMPLES.json') and gold['input_capsule']==a.pin(OWN/'shared_market/INPUT_READY.json') and gold['input_qa']==a.pin(OWN/'INPUT_QA.json')
 assert json.loads((EXPECTED/'TERMINAL.json').read_bytes())['status']=='INDEPENDENT_EXPECTED_AND_PROMOTION_NATIVE0_WAIT_ROOT_REVIEW_NOT_FACTOR_PASS'
 return a.pin(rootpath)
