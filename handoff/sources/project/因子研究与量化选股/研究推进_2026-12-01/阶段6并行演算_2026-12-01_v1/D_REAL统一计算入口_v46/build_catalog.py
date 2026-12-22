from pathlib import Path
import json,hashlib,ast
H=Path(__file__).resolve().parent;D=H.parent/'D_REAL统一交付就绪盘点_v45'
ready=json.loads((D/'READY.json').read_text());assert ready['manifest']['sha256']=='0146dd0de784040ddbe23df37f3cbf1124167d2e59d1bdac133fd5e03b724ef7'
m=(D/'delivery_manifest.json').read_bytes();assert hashlib.sha256(m).hexdigest()==ready['manifest']['sha256'];pins={r['path']:r for r in json.loads(m)['files']}
def read(n):
 p=D/n;b=p.read_bytes();assert hashlib.sha256(b).hexdigest()==pins[str(p)]['sha256'];return json.loads(b)
index=read('source_index527.json');batches=read('batch_inventory.json');sets=read('source_sets.json');proof=read('input_manifest.json');records={r['source_id']:r for r in index['rows']};assert len(records)==527
for sid,r in records.items():r['contract_hash']=hashlib.sha256(json.dumps(r,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
# Root latest acknowledgement updates only readiness metadata; pendingBeta is retained.
for name,b in batches.items():b['controller_REAL_acceptance']='PENDING_INDEPENDENT_CONTROLLER_ACCEPTANCE'if name=='BETA1'else'ACCEPTED_SCOPED_REAL'
catalog=dict(version='D46_SUPPLIED_REAL_THIN_DISPATCHER_V1',records=records,batches=batches,sets=sets,scope_version='FIXED_202012_ACCEPTED_NATIVE_PROJECT_SCOPES',real_execution_in_this_task=False,accepted_standalone_REAL=526,pending_standalone_REAL=['BETA1'],math527_skip6_unchanged=True)
(H/'catalog.json').write_text(json.dumps(catalog,ensure_ascii=False,indent=2)+'\n')
codepins={}
for r in proof['files']:
 if Path(r['path']).suffix=='.py':codepins[r['path']]=r
(H/'upstream_pins.json').write_text(json.dumps(dict(D45_manifest=ready['manifest'],direct_code_pins=codepins,metadata_read_policy='Explicit sourcecontracts and existing public closure only; no value bodies'),ensure_ascii=False,indent=2)+'\n')
print('CATALOG527',len(records))
