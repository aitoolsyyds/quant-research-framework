"""ARTIFICIAL short history never indexes negative/future historical pools."""
from pathlib import Path
from copy import deepcopy
import json,hashlib
from api import H,Registry,calculate_batch
F=H/'tests/artificial_cross_short';F.mkdir(parents=True,exist_ok=True)
def put(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def pin(p):return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
base=json.loads((H/'tests/artificial_cross029/base_input/manifest.json').read_text());sc=deepcopy(base['scope']);calendar=base['calendar'][:10];dates=[x['date']for x in calendar];ids=sc['security_ids'][:3];sc['security_ids']=ids;sc['observation_end']=dates[-1];sc['signal_schedule']=[dict(period_id='201801',observation_cutoff=dates[-1],signal_at=calendar[-1]['assumed_available_at'])]
pool=dict(origin='ARTIFICIAL',qualification_version='ARTIFICIAL_DECLARED_DYNAMIC_HISTORY_V1',dates=dates,members_by_date={d:ids for d in dates},expected_count_by_date={d:len(ids)for d in dates},knowledge_at_by_date={x['date']:x['bar_close_at']for x in calendar},endpoint_ids_by_period={'201801':ids});pp=F/'pool.json';put(pp,pool);sc['pool_binding']['manifest']=pin(pp)
source=json.loads(Path(base['payload']['path']).read_text());rows=[x for x in source if x['date']in dates and x['security_id']in ids];p=F/'input.json';put(p,rows);m=deepcopy(base);m.update(scope=sc,rows=len(rows),payload=pin(p),calendar=calendar);mp=F/'manifest.json';put(mp,m)
r=Registry();sid='FORMULAIC101:029';rt=r.routes(sid)[0];call=r.call(sid,source_version=r.data['records'][sid]['source_version'],project_version=rt['project_version'],input_basis=rt['input_basis'],parameters=rt['parameters'],variant_key=rt.get('variant_key'));out,rr=calculate_batch([call],scope=sc,input_manifest=pin(mp),execution=dict(artifact_root=str(F/'run'),resume=False),registry=r)
assert len(out)==3 and all(x.raw_value is None and x.value_status=='INSUFFICIENT_HISTORY'for x in out);assert rr[0]['pool_proofs'][0]['intermediate_nodes']==[]
put(F/'result.json',dict(status='PASS',origin='ARTIFICIAL',rows=3,input_sessions=10,required_sessions=12,negative_or_future_rank_node_calls=0,receipt=rr[0],new_real_body_reads=0));print('PASS short3')
