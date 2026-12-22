import copy,json,sys
from pathlib import Path
from unittest.mock import patch
import pyarrow.parquet as pq
from gate import require
P=Path(__file__).resolve().parent;c=json.loads((P/'run_contract.json').read_text());original=Path.read_bytes;events=[]
def rb(p,*a,**kw):
 if p.suffix=='.parquet':events.append('hash');raise AssertionError('payloadbeforegate')
 return original(p,*a,**kw)
def forbidden(*a,**kw):events.append('decode');raise AssertionError('decodebeforegate')
checks=[]
with patch.object(Path,'read_bytes',rb),patch.object(pq,'read_table',forbidden),patch.object(pq,'ParquetFile',forbidden):
 decision=require(c);checks.append({'case':'actual8roles_and3controlleracceptances_allow','pass':True})
 for name,key,v in [('purpose','purpose','effectresearch'),('source','source_ids',['OSAP:wrong']),('sourceversion','source_version','wrong'),('fields','numeric_fields',['rnd','revenue','revenueusd','fxusd']),('Decimal','Decimal',{'precision':28,'rounding':'ROUND_HALF_UP'}),('crosscheck','RD_crosscheck_required',False),('clock','decision_at','2021-01-05T21:00:00+00:00'),('root_input_acceptance','input_acceptance',dict(c['input_acceptance'],sha256='bad'))]:
  x=copy.deepcopy(c);x[key]=v
  try:require(x)
  except (AssertionError,ValueError):checks.append({'case':name,'pass':True})
  else:raise AssertionError('bad scopeallowed')
assert not events
(P/'preflight_tests.json').write_text(json.dumps({'status':'PASS_REAL_METADATA_PREFLIGHT','checks':checks,'payload_hash_read_decode_before_gate':0},ensure_ascii=False,indent=2)+'\n');print('PASS_GATE',len(checks))
