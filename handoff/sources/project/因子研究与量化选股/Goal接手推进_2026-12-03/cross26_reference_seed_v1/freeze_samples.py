"""Predeclare exact samples from accepted output qualification only, before factor computation."""
from pathlib import Path
import json,hashlib,io,collections
import numpy as np
HERE=Path(__file__).resolve().parent
r=json.loads((HERE/'SHARED_REQUEST.json').read_bytes());ref=r['input']['output_mask'];b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes'] and hashlib.sha256(b).hexdigest()==ref['sha256']
with np.load(io.BytesIO(b),allow_pickle=False) as z:
 coordinates=sorted((str(d),int(n)) for d,row in zip(z['observations'],z['state'],strict=True) for n,s in zip(z['native'],row,strict=True) if int(n)%64==r['scope']['bucket'] and int(s)==1)
assert len(coordinates)==10152 and len(set(coordinates))==len(coordinates)
samples=[]
for source in sorted(r['sources'],key=lambda x:x['source_id']):
 sid=source['source_id'];chosen={coordinates[0],coordinates[-1]}
 def score(c):return hashlib.sha256(json.dumps([sid,*c],separators=(',',':')).encode()).hexdigest()
 for q in range(4):
  options=[c for c in coordinates if (int(c[0][5:7])-1)//3==q];chosen.update(sorted(options,key=lambda c:(score(c),c))[:2])
 for c in sorted(coordinates,key=lambda c:(score(c),c)):
  if len(chosen)==12:break
  chosen.add(c)
 assert len(chosen)==12
 for d,n in sorted(chosen):samples.append(dict(key=[d,n,sid,'raw'],source_version=source['source_version'],project_version=source['project_version'],fields=source['fields'],full_slots=source['full_slots']))
assert len(samples)==len({tuple(x['key']) for x in samples})==312
record=dict(status='CROSS26_312_SAMPLE_KEYS_FROZEN_BEFORE_FACTOR_PRODUCTION_NOT_EXPECTED_VALUES',scope=r['scope'],full_output_keys=len(coordinates)*26,eligible_security_dates=len(coordinates),source_count=26,samples_per_source=12,sample_count=312,samples=samples,selection='First/last eligible coordinates;two SHA256 minimum per calendar quarter;fill to12 per source by same source-key digest',output_qualification=ref,source_bindings=r['source_bindings'],input_quote_payload_opens=0,production_factor_results_opened=False,independent_expected_values_ready=False,efficacy_authorized=False,effects=False)
with (HERE/'PRESPECIFIED_SAMPLES.json').open('x') as f:json.dump(record,f,ensure_ascii=False,indent=2);f.write('\n')
print(json.dumps(dict(full_output_keys=record['full_output_keys'],sample_count=312,source_count=26)))
