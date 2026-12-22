from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
m=json.loads((H/'delivery_manifest.json').read_text())
for r in m['files']:
 p=H/r['relative'];assert p.is_file()and p.stat().st_size==r['bytes']and sha(p)==r['sha256'],str(p)
for d in [H,H/'execution_retry_v2']:
 for n,b in json.loads((d/'READY.json').read_text())['core_files'].items():assert (d/n).stat().st_size==b['bytes']and sha(d/n)==b['sha256'],n
c=json.loads((H/'coverage533_pending_increment.json').read_text());assert len(c['records'])==len({r['source_id']for r in c['records']})==533 and len(c['pending_new_IDs'])==18
p=json.loads((H/'remaining114_dependency_plan.json').read_text());assert len(p['records'])==len({r['source_id']for r in p['records']})==114 and not set(p['remaining_source_IDs'])&set(c['pending_new_IDs'])
r=json.loads((H/'execution_retry_v2/run_result.json').read_text());assert r['case_count']==96 and r['counts']=={'VALID':22,'MISSING_REQUIRED_WINDOW':4,'MISSING_REQUIRED_PREFIX':70}and r['real_native_failed_scalars']==0
print(json.dumps({'status':'PASS_LOCAL_DELIVERY_BINDINGS_AND_COVERAGE_ONLY','files':len(m['files']),'bytes':sum(r['bytes']for r in m['files']),'coverage533':533,'pending18':18,'remainingA114':114,'source_reads':0,'numerics_rerun':0}))
