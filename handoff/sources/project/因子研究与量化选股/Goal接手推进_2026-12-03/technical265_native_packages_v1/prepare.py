"""Exact original native-year packets; metadata only, existing owners unchanged."""
from pathlib import Path
import json,sys
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';sys.path.insert(0,str(R));import api

def main():
 plan=api.doc(G/'technical_27_30_single_lane_v1/PLAN.json');alljobs=[];proposals=[];usedscope=set()
 for scope in plan['scopes'][:4]:
  assert scope['kind']=='split_ns1';own=Path(scope['write_path']);queue=api.doc(own/'QUEUE.json');targets=api.doc(own/'TARGETS.json');expected=api.doc(own/'EXPECTED_READY.json');assert len(queue['jobs'])==scope['natives']and sum(j['keys']for j in queue['jobs'])==scope['keys'];api.checked(scope['inventory_scope'])
  for job in queue['jobs']:
   native=job['native'];request=api.doc(api.checked(job['request']));assert str(native)in targets['targets']and job['keys']==316*len(targets['targets'][str(native)])
   artifacts=[]
   for p in [own/'runs'/str(native),own/f'CHECK_{native}.json']:
    if p.exists():artifacts.append(str(p))
   for folder,pattern in [('native',str(native)+'*'),('segments',str(native)+'_segment*')]:
    artifacts.extend(str(p)for p in (own/folder).glob(pattern))
   if native==109467 and scope['year']=='2024':status='RESERVED_RECURSIVE_RECOVERY_AND_ACCEPTED_FINITE_NO_RECOMPUTE'
   elif artifacts:status='PRIOR_ARTIFACT_RECONCILIATION_REQUIRED_NOT_AUTORETRY'
   else:status='NO_ORIGINAL_NATIVE_ARTIFACTS_OBSERVED_CONDITIONAL_NEW_WORK'
   packet=dict(bucket=scope['bucket'],year=scope['year'],namespace=1,native=native,owner=str(own),keys=job['keys'],blocks=job['blocks'],maximum_native_segments=job['maximum_native_segments'],request=job['request'],queue=api.pin(own/'QUEUE.json'),targets=api.pin(own/'TARGETS.json'),target_sha256=targets['target_sha256'],expected=api.pin(own/'EXPECTED_READY.json'),production_release=api.pin(own/'PRODUCTION_RELEASE.json'),status=status,prior_artifact_paths=artifacts,full_original_seed_history_required=True,raw_reprepare=False,formal_credit=0)
   alljobs.append(packet)
   sid=(scope['bucket'],scope['year'])
   if status=='NO_ORIGINAL_NATIVE_ARTIFACTS_OBSERVED_CONDITIONAL_NEW_WORK'and sid not in usedscope:
    usedscope.add(sid);packet=packet.copy();packet.update(argv=[str(G.parents[1]/'.venv-qlib/bin/python'),'-B','-u',str(G/'technical_ns2_production_candidate_v3/run.py'),'native',str(scope['bucket']),scope['year'],'ns1',str(native)],admission='WAIT_ROOT_SOURCE_CLOSURE_CAPACITY_AND_SCOPE_OWNER_REVIEW_NOT_LAUNCH_RELEASE');proposals.append(packet)
 assert len(alljobs)==185 and sum(x['keys']for x in alljobs)==13490356
 with(H/'PACKETS.json').open('x')as f:json.dump(dict(status='185_EXACT_ORIGINAL_NATIVE_YEAR_METADATA_PACKETS_NOT_PRODUCTION_READY',subtodo='02-06/其他证券年份与桶、全历史范围重复与中断核对',source_queue=api.pin(G/'technical_27_30_single_lane_v1/PLAN.json'),native_years=185,keys=13490356,packets=alljobs,proposed_first_per_disjoint_scope=proposals,notes=['Same scope original owner.lock serializes writers; proposals have four separate original scope directories.','Do not invoke original failed queue wholesale. Native partial requires original proof adoption first.','Original whole265 producer may still exceed original budget for long history; no performance or capacity pass is implied by metadata readiness.','Do not move namespace1 fields to namespace2 or restart already checked special ns2.'],factor_calls=0,formal_credit=0),f,ensure_ascii=False,indent=2)
 refs=[api.pin(H/'prepare.py'),api.pin(H/'PACKETS.json')]
 with(H/'RELEASE.json').open('x')as f:json.dump(dict(status='FROZEN_METADATA_ONLY',pins=refs,production_launched=False),f,indent=2)
 print(dict(proposals=[(x['bucket'],x['year'],x['native'],x['keys'])for x in proposals],release=api.pin(H/'RELEASE.json')))
if __name__=='__main__':main()
