import json
from pathlib import Path
import adapter as a
import hashlib
for r in json.loads((a.H/'RELEASE.json').read_bytes())['pins']:
 p=Path(r['path']);b=p.read_bytes();assert len(b)==r['bytes']and hashlib.sha256(b).hexdigest()==r['sha256']
m=json.loads((a.H/'CARRIER_AND_CALENDAR.json').read_bytes());assert len(set(m['carrier_natives']))==2927 and m['full_candidate_axis']==21052 and max(m['reference_dates'])=='2025-12-31';assert a.boundary(dict(scope=dict(year='2025',last='2025-12-31')),m['calendar'])==499;a.preparation_sources()
print(json.dumps(dict(status='CALENDAR_ONLY_CANDIDATE_PREFLIGHT_NOT_REAL_INPUT_OR_FACTOR_PASS',carrier_natives=2927,namespace2_pending=m['namespace2_natives'],quote_reads=0,formula_calls=0,effects=False)))
