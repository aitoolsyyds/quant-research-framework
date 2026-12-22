from pathlib import Path
import sys,json,subprocess,hashlib
HERE=Path(__file__).resolve().parent;PY='/Users/LOCAL_USER/Documents/项目/量化研究/.venv-qlib/bin/python'
records=[]
for row in json.loads((HERE/'READY.json').read_bytes())['records']:
 bucket=row['bucket']
 if bucket==15:continue
 own=HERE/f'bucket_{bucket:02d}';assert not (own/'annual_execution_scope.json').exists()
 with (own/'annual_preflight.log').open('x') as log:r=subprocess.run([PY,'-B',str(HERE/'preflight_annual_remaining.py'),str(bucket)],stdout=log,stderr=subprocess.STDOUT)
 assert r.returncode==0,('ANNUAL_BINDING_FAILED',bucket)
 proof=json.loads((own/'ANNUAL_PREFLIGHT.json').read_bytes());records.append(dict(bucket=bucket,years=len(proof['results']),keys=proof['keys'],samples=proof['samples']))
 (HERE/'REMAINING_ANNUAL_BINDING_PROGRESS.json').write_text(json.dumps(records,indent=2))
(HERE/'REMAINING_ANNUAL_BINDING_READY.json').write_text(json.dumps(dict(status='REMAINING46_ORDINARY_BUCKET_BINDINGS_PASSED_NOT_PRODUCTION',records=records,bucket_years=sum(x['years'] for x in records),keys=sum(x['keys'] for x in records),effects=False),indent=2))
