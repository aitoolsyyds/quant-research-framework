from pathlib import Path
import json,copy
from validate_schema import fixture,validate
H=Path(__file__).resolve().parent;records=json.loads((H/'eight_source_integration_contracts.json').read_text())['records'];checks=[];fixtures=[]
for r in records:
 p=fixture(r['source_id']);fixtures.append(p);assert validate(p)['payload_reads']==0;checks.append(dict(source_id=r['source_id'],case='positive_metadata_only',pass_=True))
 for key in ['source_version','project_version','engineering_patch','parameter_profile','input_basis_profile','clock_profile','scope_profile','component_group','input_manifest_ref','purpose']:
  x=copy.deepcopy(p);x[key]='WRONG_OR_UNAPPROVED'
  try:validate(x)
  except ValueError:checks.append(dict(source_id=r['source_id'],case='reject_'+key,pass_=True))
  else:raise AssertionError((r['source_id'],key))
for sid in ['JKP153:age','OSAP:2026.10:BetaTailRisk','JKP153:cop_at','JKP153:cop_atl1','JKP-EXT251:eqpo_gr1a','JKP-EXT251:eqpo_gr3a','JKP153:niq_at_chg1']:
 p=fixture(records[0]['source_id']);p['source_id']=sid
 try:validate(p)
 except ValueError:checks.append(dict(source_id=sid,case='pending_held_not_unlocked',pass_=True))
 else:raise AssertionError(sid)
allrows=json.loads((H/'all533_delta_destinations.json').read_text());assert len(allrows)==len({x['source_id']for x in allrows})==533
counts={k:sum(x['destination']==k for x in allrows)for k in ['EXISTING518_FIXED_ROUTE_UNCHANGED','NEW8_INTEGRATION_PROPOSAL','PENDING7_RETAINED']};assert list(counts.values())==[518,8,7]
(H/'public_metadata_fixtures.json').write_text(json.dumps(fixtures,ensure_ascii=False,indent=2)+'\n');(H/'schema_test_result.json').write_text(json.dumps(dict(status='PASS_METADATA_SCHEMA_ONLY',checks=len(checks),results=checks,destinations=counts,real_payload_reads=0,numeric_calls=0,Bdirectory_writes=0),ensure_ascii=False,indent=2)+'\n');print('PASS',len(checks),'publicschema checks;518+8+7exact;0payload')
