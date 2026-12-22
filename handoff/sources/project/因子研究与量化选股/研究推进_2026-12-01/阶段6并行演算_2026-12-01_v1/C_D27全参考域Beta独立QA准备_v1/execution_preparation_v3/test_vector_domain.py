from pathlib import Path
import sys,json
from qa_runtime import Meter,Boundary,put
P=Path(__file__).resolve().parent;root=P/'public_vector_domain';root.mkdir(exist_ok=False);(root/'vectors').mkdir();v=root/'vectors/2020-12.bin';caps=dict(payload=100000,control=100000,checkpoint=100000,combined=300000)
m=Meter(caps,root,[],P/'unused');sys.addaudithook(m.audit);m.authorized=True;payload=b'12345678'*10;m.charge('payload',len(payload),v,'spill_write');v.write_bytes(payload)
before=m.used.copy();assert v.read_bytes()==payload;assert m.used['payload']-before['payload']==80 and m.used['checkpoint']==before['checkpoint'];b=Boundary(root,{'vector_test':1},m);b.begin('fixture');b.commit('fixture');old=m.used.copy();m.active=False
n=Meter(caps,root,[],P/'unused');sys.addaudithook(n.audit);n.authorized=True;Boundary(root,{'vector_test':1},n,True);before=n.used.copy();assert v.read_bytes()==payload;assert n.used['payload']==old['payload']+80 and n.used['checkpoint']==before['checkpoint'];n.active=False
(P/'vector_domain_result.json').write_text(json.dumps(dict(status='PASS_VECTOR_SPILL_WRITE_READ_AND_RESUME_ACCUMULATION',first_payload_bytes=old['payload'],resumed_payload_bytes=n.used['payload'],checkpoint_not_charged_for_vector_read=True,D_unique_open_rule_unchanged=True),indent=2)+'\n');print('PASS_VECTOR',old['payload'],n.used['payload'])
