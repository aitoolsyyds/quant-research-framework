from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent
release=json.loads((HERE/'RELEASE.json').read_bytes())
for ref in release['pins']:
 p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'RELEASE_DRIFT'
jobs=json.loads((HERE/'JOBS.json').read_bytes())
for job in jobs['years']:
 assert job['ready'] and job['runtime_ready'] is False
 own=HERE/job['year'];assert not any((own/x).exists() for x in ['QUOTE_READ_STARTED.json','EXPECTED_READY.json','PRODUCTION_RELEASE.json','native','runs','TERMINAL.json']),'REAL_WORK_ALREADY_STARTED'
 for ref in json.loads((own/'EXPECTED_RELEASE.json').read_bytes())['pins']:
  p=Path(ref['path']);b=p.read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256'],'YEAR_SOURCE_DRIFT'
print(json.dumps(dict(status='14_YEAR_METADATA_CODE_PREFLIGHT_PASSED_NOT_EXECUTION',years=14,keys=jobs['total_keys'],sample_cases=sum(x['sample_cases'] for x in jobs['years']),native_years=sum(x['natives'] for x in jobs['years']),resource_capacity_proven=False,quote_reads=0,oracle_calls=0,formal_increment=0,effects=False)))
