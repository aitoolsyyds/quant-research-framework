from pathlib import Path
import json,sys,fcntl,importlib.util
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
spec=importlib.util.spec_from_file_location('_original_retry_supervisor',PIPE/'tech265_capacity_native_run_v1/run_once.py');s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s)
scope='month61.27.2024';node=json.loads((HERE/(scope+'.check_retry_plan.json')).read_bytes());s.ID=scope;s.ATTEMPT=2;s.HERE=HERE/'check_retry_002';s.HERE.mkdir()
for ref in node['task']['inputs']+node['code_pins']:
 actual=ref
 if ref['path']=='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python':actual=ref|{'path':str(Path(ref['path']).resolve())}
 s.pinned(actual)
with (s.HERE/'check.lock').open('xb') as lease:
 fcntl.flock(lease,fcntl.LOCK_EX|fcntl.LOCK_NB);receipt=s.phase(HERE/'native_state',node,'check',lease.fileno());identity=s.checked_receipt(receipt,node)
s.write_marker(s.HERE/'TERMINAL.json',dict(status='SEPARATE_CHECK002_NATIVE_PASSED_NOT_FORMAL_POSTING',receipt=str(receipt),identity=identity,original_calculation_identity=node['identity'],compute_repeated=False,effects=False))
