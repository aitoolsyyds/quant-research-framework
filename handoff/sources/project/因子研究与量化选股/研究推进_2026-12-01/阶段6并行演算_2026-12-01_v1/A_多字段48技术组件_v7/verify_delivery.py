from pathlib import Path
import json,hashlib
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
m=json.loads((H/'delivery_manifest.json').read_text())
for r in m['files']:
 p=H/r['relative'];assert p.stat().st_size==r['bytes']and sha(p)==r['sha256'],r['relative']
for n,r in json.loads((H/'READY.json').read_text())['core_files'].items():assert (H/n).stat().st_size==r['bytes']and sha(H/n)==r['sha256'],n
r=json.loads((H/'run_result.json').read_text());assert r['case_count']==243 and r['native_history_scalars']==40656 and r['native_failed_scalars']==1167 and r['project_failed_scalars']==0
p=json.loads((H/'function_acceptance_proposal.json').read_text());assert len(p['native_candidate_IDs'])==38 and len(p['project_candidate_IDs'])==9 and p['held_IDs']==['TALIB::WAVETREND']
c=json.loads((H/'coverage533_pending_increment.json').read_text());assert len(c['records'])==len({r['source_id']for r in c['records']})==533
assert pq.ParquetFile(H/'real_history.parquet').metadata.num_rows==24385
print(json.dumps({'status':'PASS_LOCAL_FINAL_BINDINGS_AND_SCOPE_ONLY','files':len(m['files']),'bytes':m['total_bytes'],'coreREADY_unchanged':True,'coverage533':533,'current48':48,'remaining66':66,'source_body_reads':0,'matrix_replays':0}))
