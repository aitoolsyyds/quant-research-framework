import copy,json,sys
from pathlib import Path
from unittest.mock import patch
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent
from signed_input_gate import require
c=json.loads((P/'input_contract.json').read_text());events=[];original=Path.read_bytes
# Actual gate plus originalStage5; fail if anyParquet hash/decode isattempted.
def read(p,*a,**kw):
 if p.suffix=='.parquet':events.append('payloadhash');raise AssertionError('payload beforegate')
 return original(p,*a,**kw)
def no(*a,**kw):events.append('payloaddecode');raise AssertionError('payload beforegate')
checks=[]
with patch.object(Path,'read_bytes',read),patch.object(pq,'read_table',no),patch.object(pq,'ParquetFile',no):
 out=require(c);checks.append({'case':'actualoriginal8plusadoptionallow','pass':True})
 for name,key,value in [('purpose','purpose','predictor_compute'),('fields','numeric_fields',['revenue','revenueusd','rnd','fxusd']),('clock','decision_at','2021-01-05T21:00:00+00:00'),('dims','dimensions',['ARQ']),('nativepool','native_universe','CURRENT_SURVIVORS'),('version','project_versions',['wrong']),('sourceID','source_ids',['OSAP:wrong'])]:
  x=copy.deepcopy(c);x[key]=value
  try:require(x)
  except (AssertionError,ValueError)as e:checks.append({'case':name,'pass':True,'exception':type(e).__name__})
  else:raise AssertionError('negativeaccepted')
assert not events
(P/'preflight_checks.json').write_text(json.dumps({'status':'PASS_ACTUAL_METADATA_GATE','checks':checks,'sourcecachehash_decode':0},ensure_ascii=False,indent=2)+'\n');print('PASS_PREFLIGHT',len(checks))
