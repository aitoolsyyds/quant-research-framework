"""Existing native supervisor,1GiB, for two independent-input/witness demonstrations only."""
from pathlib import Path
import ast,importlib.util,json,hashlib,os
os.environ.update({k:'2' for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS']})
HERE=Path(__file__).resolve().parent;source=HERE.parent/'fiscal_partial_recovery/supervise.py'
release=json.loads((HERE/'DEMO_RELEASE.json').read_bytes());assert hashlib.sha256(source.read_bytes()).hexdigest()==release['supervisor_sha256']
spec=importlib.util.spec_from_file_location('_existing_independent_demo_supervisor',source);s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s);s.HERE=HERE
raw=source.read_text();node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase'];body=ast.get_source_segment(raw,node);needle="cap=(3 if kind=='compute' else 2)*(1<<30)";assert body.count(needle)==1;exec(compile(body.replace(needle,'cap=1<<30'),str(source)+':independent_demo_oneGiB','exec'),vars(s))
for task in ('bucket_00','bucket_35'):
 for phase in ('expected','check'):s.phase(task,phase)
(HERE/'DEMO_TERMINAL.json').write_text(json.dumps(dict(status='TWO_NEW_BUCKET_INDEPENDENT_EXPECTATION_AND_WITNESS_NATIVE_PASSED_NO_PRODUCTION',buckets=[0,35],rss_cap=1<<30,production_started=False,effects=False),indent=2))
