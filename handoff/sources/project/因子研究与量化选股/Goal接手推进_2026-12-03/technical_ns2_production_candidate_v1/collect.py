"""Thin original collector native proof, split namespaces then reunite exact year axis.
Never produces factors or posts formal ledgers. Execute only after actual native checks.
"""
import ast,json
from collections import Counter
import production as p
ORIGINAL=p.GOAL/'technical_bucketyear_collection_v1/collect.py'
def native_verifier(mode):
 old=p.load(ORIGINAL,'_ns2_original_collection');raw=ORIGINAL.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='verify_native');code=ast.get_source_segment(raw,node)
 a="f'{year}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED'";p.need(code.count(a)==1,'COLLECT_STATUS_SITE');code=code.replace(a,"f\"{year}_BUCKET{target['bucket']}_SINGLE_NATIVE_STRUCTURE_AND_FROZEN_SAMPLES_PASSED\"")
 if mode=='ns2':
  a="complete,=[r for r in scope['input_controls'] if Path(r['path']).name=='INPUT_COMPLETE.json']";p.need(code.count(a)==1,'COLLECT_COMPLETE_SITE');code=code.replace(a,"complete=scope['ns2_source_acceptance']")
  a="b=boundary['boundary'];";p.need(code.count(a)==1,'COLLECT_BOUNDARY_SITE');code=code.replace(a,"b=boundary['boundary'];need(b['namespace']==2 and b['profile']==PROFILE and b['seed_boundary_is_ipo']is False and b['source_input_acceptance_sha256']==scope['ns2_source_acceptance']['sha256'],'NS2_SOURCE_PROFILE_BOUNDARY');")
 ns=vars(old)|dict(PROFILE='NS2_FIXED_SNAPSHOT_FIRST_CONFIRMED_COMMON_PHYSICAL_ROW_V1_CANDIDATE');exec(compile(code,str(ORIGINAL)+':split_ns2_binding_only','exec'),ns)
 return ns['verify_native'],old

def collect(bucket,year,mode):
 own=p.scope_path(bucket,year,mode);source=p.EXPECTED/'scopes'/f'bucket_{bucket}'/year/mode
 scope,target,pre,expected=p.expected_binding(source)
 for name in['SCOPE_READY.json','TARGETS.json','PRESPECIFIED_READY.json','EXPECTED_READY.json']:p.need((source/name).read_bytes()==(own/name).read_bytes(),'BYTE_EXACT_EXPECTED_SOURCE_COPY')
 queue=p.doc(own/'QUEUE.json');verify,old=native_verifier(mode);records=[];states=Counter()
 for job in queue['jobs']:
  native=job['native'];req=p.doc(p.checked(job['request']));p.need(req['target_sha256']==p.digest({str(native):target['targets'][str(native)]}),'REQUEST_SINGLE_NATIVE_SHA')
  if mode=='ns2':
   p.need(req['ns2_input_manifest']['sha256']==req['input_manifest_sha256'],'MANIFEST_BYTE_SHA');p.checked(req['ns2_input_manifest'])
  record,census=verify(own,target,scope,expected,expected['expected_rows']+expected['stc_expected_rows'],req['input_manifest_sha256'],native,own);records.append(record);states.update(census)
  if mode=='ns2':
   frame=own/'runs'/str(native)/str(native)/'source_frame';commit=p.doc(frame/'NS2_CHECKPOINT_COMMIT.json')
   p.need(commit['profile']==req['ns2_input_profile']and commit['source_role_audit_sha256']==p.doc(p.checked(req['ns2_input_manifest']))['source_role_audit_sha256'],'CHECKPOINT_NS2_ROLE_PROFILE')
   for field in['numeric_manifest','identity']:
    member=commit[field];p.need(set(member)=={'name','bytes','sha256'}and member['name']in['window_manifest.json','NS2_SOURCE_IDENTITY.json'],'EXACT_LOCAL_CHECKPOINT_MEMBER')
    actual=p.pin(frame/member['name']);p.need(all(actual[k]==member[k]for k in['bytes','sha256']),'CHECKPOINT_MEMBER_SHA')
   record['namespace2_checkpoint_commit']=p.pin(frame/'NS2_CHECKPOINT_COMMIT.json')
 p.need(sum(r['keys']for r in records)==queue['keys']==target['component_keys']and sum(r['samples']for r in records)==pre['sample_cases'],'FULL_SPLIT_SCOPE_COUNTS')
 result=dict(status='SPLIT_SCOPE_STRUCTURE_AND_FIXED_SAMPLES_VERIFIED_NOT_POSTED',bucket=bucket,year=year,namespace=mode,keys=queue['keys'],samples=pre['sample_cases'],states=dict(states),records=records,source_expected=p.pin(source/'EXPECTED_READY.json'),source_full_scope=scope['full_scope'],target_sha256=target['target_sha256'],all_keys_independent_arithmetic=False,formal_increment=0,effects=False)
 p.save(own/'COLLECTED.json',result);return result

def ledger_interface(bucket,year):
 """Both split axes mandatory; parent alone decides actual full-scope ledger adoption."""
 rows=[p.doc(p.scope_path(bucket,year,m)/'COLLECTED.json')for m in['ns1','ns2']]
 targets=[p.doc(p.scope_path(bucket,year,m)/'TARGETS.json')for m in['ns1','ns2']]
 p.need(not(set(targets[0]['targets'])&set(targets[1]['targets'])),'DISJOINT_NAMESPACE_NATIVE_AXIS')
 merged=targets[0]['targets']|targets[1]['targets'];scope=p.doc(p.scope_path(bucket,year,'ns2')/'SCOPE_READY.json')
 p.need(p.digest(merged)==scope['full_target_sha256'],'RECONSTITUTED_ORIGINAL_FULL_TARGET_SHA')
 return dict(scope_id=f'tech265.{bucket:02d}.{year}',keys=sum(r['keys']for r in rows),samples=sum(r['samples']for r in rows),target_sha256=p.digest(merged),evidence=[p.pin(p.scope_path(bucket,year,m)/'COLLECTED.json')for m in['ns1','ns2']],formal_write=False,formal_increment=0,all_keys_independent_arithmetic=False)
if __name__=='__main__':
 import sys
 b,y,m=sys.argv[1:];print(json.dumps(collect(int(b),y,m)))
