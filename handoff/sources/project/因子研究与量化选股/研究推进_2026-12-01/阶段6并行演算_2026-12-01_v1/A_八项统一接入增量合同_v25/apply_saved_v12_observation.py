"""Apply retained v12 DEVELOPMENT metadata observation, never re-read liveB orpayload."""
from pathlib import Path
import json,csv
H=Path(__file__).resolve().parent
obs=json.loads((H/'observed_v12_registry_states.json').read_text());states=obs['eight_states'];p=H/'eight_source_integration_contracts.json';d=json.loads(p.read_text())
for row in d['records']:
 s=states[row['source_id']];assert s['routes']==0 and s['execution_state']=='NEW_MATH_ACCEPTED_ADAPTER_PENDING'
 row.update(B_snapshot='v11_frozen_plus_v12_development_observation',B_current_execution_state=s['execution_state'],B_integration='V12_MATH_SLOT_PRESENT_ADAPTER_PENDING_NO_ROUTE',B_current_routes=0)
 row['integration_steps']=[x.replace('Addnewlyacceptedv52mathslot+receipt withoutchangingunrelatedheldseven; bothcurrentlyHELD_UNACCEPTEDinBv11.','Reusealreadycreatedv12mathacceptedpendingslotsandv52receipt; donotduplicateAge/FAMregistration; preservepending7.')for x in row['integration_steps']]
d['B_latest_development_observation_ref']=str(H/'observed_v12_registry_states.json');d['B_adapters_not_implemented_by_this_Acontract']=True;p.write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')
p=H/'all533_delta_destinations.json';rows=json.loads(p.read_text())
for row in rows:
 if row['source_id']in states:row['B_execution_state']=states[row['source_id']]['execution_state']
p.write_text(json.dumps(rows,ensure_ascii=False,indent=2)+'\n')
with (H/'eight_source_integration_contracts.csv').open('w',newline='')as f:
 keys=['source_id','project_version','engineering_patch','B_integration','component_group','cache_key','B_should_call'];w=csv.DictWriter(f,fieldnames=keys);w.writeheader();w.writerows({k:r[k]for k in keys}for r in d['records'])
