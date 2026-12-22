from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent
r=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in r['pins']:
 p=Path(ref['path']);assert p.suffix!='.parquet' and 'dependency_windows' not in p.name,'METADATA_ONLY';b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'PIN_DRIFT'
s=json.loads((HERE/'SUMMARY.json').read_bytes());d=json.loads((HERE/'DISPATCH.json').read_bytes());assert len(d['scopes'])==1008 and not d['registered'] and not d['execution_started'];assert all(not Path(x['unique_future_write_path']).exists() for x in d['scopes'])
print(json.dumps(dict(status='1008_SCOPE_METADATA_PREFLIGHT_PASSED_NOT_EXECUTION',scope_counts=s['scope_counts'],remaining_keys=s['remaining_keys'],prespecified_cases=s['prespecified_cases'],quote_reads=0,oracle_calls=0,formal_increment=0,effects=False)))
