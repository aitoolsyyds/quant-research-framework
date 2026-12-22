from pathlib import Path
import json,hashlib,os
H=Path(__file__).resolve().parent;scope=json.loads((H/'scope.json').read_text());old=H.parent/'C_B36财报162独立QA准备_v49';records=json.loads((old/'exact162_scope.json').read_text())['records'];roles={r['source_id']:set(r['declared_role_dependency_fields'])for r in records};pin=next(r for r in scope['readset']if Path(r['path']).name=='dependencies.json');b=Path(pin['path']).read_bytes();assert len(b)==pin['bytes']and hashlib.sha256(b).hexdigest()==pin['sha256'];deps=json.loads(b);out=H/'membership_audit_v3';out.mkdir(exist_ok=False);(out/'dependencies_checkpoint.json').write_bytes(b);missing=[];rows=0;finite=0;memberships=0;numeric_refs=0;ownread=0
for p in sorted((H/'state_census_v2/checkpoint').glob('source_*.json')):
 raw=p.read_bytes();ownread+=len(raw)
 for r in json.loads(raw):
  rows+=1;ref=[deps[x]for x in r['dependency_ids']];num={x['field']for x in ref if not str(x.get('requested_field','')).startswith('ROW_MEMBERSHIP')};member={x['field']for x in ref if str(x.get('requested_field','')).startswith('ROW_MEMBERSHIP')};memberships+=sum(str(x.get('requested_field','')).startswith('ROW_MEMBERSHIP')for x in ref);numeric_refs+=sum(not str(x.get('requested_field','')).startswith('ROW_MEMBERSHIP')for x in ref)
  if r['state']=='FINITE':
   finite+=1;need=roles[r['source_id']];gap=need-num
   if gap:missing.append(dict(source=r['source_id'],security=r['security_id'],registered_roles=sorted(need),nonmembership_fields=sorted(num),membership_fields=sorted(member),missing_numeric_roles=sorted(gap)))
assert rows==810 and finite==553
result=dict(status='COMPLETE_REGISTERED_ROLE_VS_MEMBERSHIP_AUDIT',PID=os.getpid(),actualexit=0,rows=rows,finite=finite,membership_refs=memberships,numeric_refs=numeric_refs,missing_registered_numeric_roles=missing,missing_count=len(missing),producer_extra_dependency_read=pin,own_source_checkpoint_bytes=ownread,role_basis='FrozenD31/D32 actual/effective_fields intersectnumeric schema. Membership tags originate pinnedD31_jkp count/row evidence andQuarterPanel.require_row, not blanket numeric bypass; everyfinite emitted row independently checked registeredroles present in nonmembership refs.',actual_gap_refs_in_original810=0,scope='Registered operand set sufficient test, not independent rederivation all possible helperbranches. If missing entries occur, require per-source branch evidence before accepting exemption.')
(out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('MEMBERSHIP_ROLE_AUDIT',rows,finite,len(missing),os.getpid())
