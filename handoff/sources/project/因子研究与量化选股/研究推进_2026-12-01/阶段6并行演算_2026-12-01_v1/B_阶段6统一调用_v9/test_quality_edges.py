from pathlib import Path
from dataclasses import asdict
from unittest.mock import patch
from datetime import datetime
import copy,json,hashlib,os,math
import pyarrow as pa,pyarrow.parquet as pq
from api import H,Registry,calculate_batch
from prepared_technical import preflight
F=H/'tests/quality_edges';F.mkdir(exist_ok=True,parents=True);r=Registry();m=json.loads((H/'tests/finite_shared/input_manifest.json').read_text());table=pq.read_table(m['packet']['path']);rows=table.to_pylist();calls=json.loads((H/'tests/finite_shared/calls.json').read_text());checks=[]
def put(p,x):p.write_text(json.dumps(x,indent=2,default=str,allow_nan=False)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def run(name,rr,ss,cc,cal):
 d=F/name;d.mkdir(exist_ok=True);p=d/'bars.parquet';pq.write_table(pa.Table.from_pylist(rr,schema=table.schema),p);z=copy.deepcopy(m);z.update(scope=ss,packet=pin(p),rows=len(rr),calendar=cal,logical_fields=sorted({f for c in cc for rt in r.routes(c['source_id'])if rt['route_id']==c['route_id']for f in rt['source_entry'].get('fields',['close'])}));mp=d/'input.json';put(mp,z);out,rc=calculate_batch(cc,scope=ss,input_manifest=pin(mp),execution=dict(artifact_root=str(d/'run'),resume=False),registry=r);put(d/'outputs.json',[asdict(x)for x in out]);put(d/'receipts.json',rc);return out
# No speculative volume rejection: zero stays a valid observation; VWMA 0/0 is held by source result/domain.
cc=[c for c in calls if c['source_id']=='TALIB::VWMA'];assert cc
rr=copy.deepcopy(rows)
for row in rr:row['volume']=0.
a=run('zero_volume',rr,m['scope'],cc,m['calendar']);assert len(a)==4 and all(x.raw_value is None and x.value_status!='VALID'for x in a);checks.append('ZERO_VOLUME_PRESERVED_VWMA_UNDEFINED_HELD')
# A multi-bar candle must hold instead of entering native code with too little history.
cc=[]
for c in calls:
 rt=next(t for t in r.routes(c['source_id'])if t['route_id']==c['route_id']);g=r.data['groups'][rt['group']]
 if g.get('technical_kind')=='v4'and rt['source_entry']['container_bars']>1:cc=[c];break
assert cc
ss=copy.deepcopy(m['scope']);ss['observation_end']=ss['observation_start'];ss['signal_schedule']=[dict(period_id=ss['observation_start'][:7].replace('-',''),observation_cutoff=ss['observation_start'],signal_at=m['calendar'][0]['assumed_available_at'])];rr=[x for x in rows if str(x['session_date'])==ss['observation_start']];a=run('short_candle',rr,ss,cc,m['calendar'][:1]);assert len(a)==2 and all(x.raw_value is None and x.value_status=='INSUFFICIENT_DECLARED_CALENDAR_HISTORY'for x in a);checks.append('SHORT_CANDLE_CALENDAR_HOLD_BEFORE_NATIVE')
# Mutating consumed role union is rejected before opening the actual packet.
d=F/'wrong_fields';d.mkdir(exist_ok=True);z=copy.deepcopy(m);z['logical_fields']=['closeunadj'];mp=d/'input.json';put(mp,z);packet=Path(m['packet']['path']);opened=[];orig=Path.read_bytes
def trap(p):
 if p.resolve()==packet.resolve():opened.append(str(p));raise AssertionError('PACKET_OPEN')
 return orig(p)
with patch.object(Path,'read_bytes',trap):
 try:preflight(calls,m['scope'],pin(mp),dict(artifact_root=str(d/'run'),resume=False),r)
 except ValueError as e:assert str(e)=='EXACT_CONSUMED_ROLE_FIELD_UNION'
 else:raise AssertionError('WRONG_FIELDS_ALLOWED')
assert not opened;checks.append('WRONG_FIELD_UNION_REJECTED_ZERO_PACKET_OPEN')
put(F/'result.json',dict(status='PASS_QUALITY_EDGES',PID=os.getpid(),checks=checks,paid_body_reads=0));print('PASS',len(checks))
