"""One-scope native metadata preparation, fresh interpreter required for original NS2 binding import policy."""
from pathlib import Path
import importlib.util,json,sys,hashlib
H=Path(__file__).resolve().parent;G=H.parent
CASES={
 '2011_01':'cross26_2011_bucket01_artifact_continuation_v1',
 '2011_02':'cross26_2011_bucket02_artifact_continuation_v1',
 '2011_03':'cross26_2011_bucket03_artifact_continuation_v1',
 '2024_00':'cross26_2024_artifact_continuation_v1',
 '2025_00':'cross26_2025_artifact_continuation_v1'}
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
if __name__=='__main__':
 assert len(sys.argv)==2 and sys.argv[1]in CASES;key=sys.argv[1];cont=G/CASES[key];s=importlib.util.spec_from_file_location('_remaining5_metadata_'+key,cont/'run.py');A=importlib.util.module_from_spec(s);s.loader.exec_module(A);selection,q,job,d=A.admission();scope=H/'scopes'/key;scope.mkdir(parents=True)
 year,bucket=key.split('_');cfg=dict(key=key,task=q['scope'],year=year,bucket=int(bucket),keys=q['keys'],samples=q['sample_count'],full_endpoints=q['full_output_endpoints'],queue=selection['scope_queue'],continuation=str(cont),original_owner=str(A.B.H),orphan_job=A.SID,ns2=year in ['2024','2025']);assert cfg['samples']==312 and len(q['jobs'])==16
 with(scope/'BINDING.json').open('x')as f:json.dump(cfg,f,indent=2);f.write('\n')
 paths=[cont/'run.py',cont/'RELEASE.json',cont/'STARTED.json',cont/'ORPHAN_ARTIFACT_PROOF.json',cont/'ORPHAN_ARTIFACT_COMPLETED.json',Path(selection['scope_queue']['path']),Path(A.B.__file__),Path(q['request']['path']),Path(q['gold']['path']),G/'cross26_2012_mixed_full_collection_v1/RELEASE.json']+[Path(j['plan']['path'])for j in q['jobs']]
 plan=dict(status='EXACT_SCOPE_PARAMETERS_OF_FROZEN_MIXED_COLLECTOR_NOT_RUN',scope=q['scope'],expected_keys=q['keys'],expected_samples=312,expected_jobs=16,full_offsets=q['full_offsets'],orphan_job=A.SID,orphan_proof=pin(cont/'ORPHAN_ARTIFACT_PROOF.json'),orphan_completed=pin(cont/'ORPHAN_ARTIFACT_COMPLETED.json'),continuation_started_document=json.loads((cont/'STARTED.json').read_text()),pins=[pin(p)for p in paths],preserves_private_NS2_context_receipts_loader=cfg['ns2'],compute_exit_unknown_preserved=True,fullcheck_cap=1<<30,output_cap=256<<20,formal_posted=False)
 with(scope/'PLAN.json').open('x')as f:json.dump(plan,f,indent=2);f.write('\n')
 (scope/'recover.py').write_text("from pathlib import Path\nimport importlib.util,sys\nH=Path(__file__).resolve().parent;M=H.parents[1]\ns=importlib.util.spec_from_file_location('_remaining5_mixed_binding',M/'binding.py');b=importlib.util.module_from_spec(s);sys.modules[s.name]=b;s.loader.exec_module(b)\nif __name__=='__main__':b.bind(H)['recover_main']()\n")
 print(json.dumps(cfg))
