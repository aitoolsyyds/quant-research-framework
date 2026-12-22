"""Independent delta AXIS in original three ledgers; original base axis/writer untouched."""
from pathlib import Path
from types import FunctionType
import importlib.util,sys,json
H=Path(__file__).resolve().parent;G=H.parent;C=G/'other6_CHNR_collection_v1'
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);sys.modules[n]=m;s.loader.exec_module(m);return m
B=load(G/'other6_full_history_smoke_v1/post.py','_CHNR_original_daily6_writer');S,L=B.S,B.L
O=load(G/'momrev_final_state_post_v1/post.py','_CHNR_original_shared_transaction_post');AXIS='OTHER39_daily6_CHNR_delta_formal_axis_current';BASE_AXIS=B.AXIS;EVENT='OTHER39_DAILY6_CHNR_NATIVE119247_DELTA16YEARS_ACCEPTED_V1';TASK='other39-daily6.CHNR.full2010-2025.delta24144'
def collect():
 a=O.Audit()
 if (H/'RELEASE.json').exists():a.closure(json.loads((H/'RELEASE.json').read_text()))
 rootref=B.pin(G/'other6_CHNR_execution_v3/ROOT_ALL16_DELTA_ACCEPTANCE.json');root=json.loads(a.checked(rootref).read_text());assert root['status']=='ROOT_ALL16_CHNR_DAILY6_DELTA_FULL_STRUCTURE_AND1152_SAMPLES_ADOPTED_WAIT_SEPARATE_FORMAL_DELTA'and root['keys']==24144 and root['samples']==1152 and root['years']==16 and root['native']==119247 and root['target_dates']==4024 and root['all_keys_independent_arithmetic']is False
 collection=json.loads((C/'COLLECTION.json').read_text());assert root['states']==collection['states']=={'FINITE':22142,'SOURCE_NULL':2002}and collection['keys']==24144 and collection['zero_overlap_old']is True and collection['not_new_bucket_years']is True and collection['global_qualification_deployed']is False
 actual=[dict(year=r['year'],keys=r['keys'],samples=r['samples'],receipt=r['receipt']['path'])for r in collection['records']];assert root['proofs']==actual;a.closure(collection)
 return dict(task=TASK,evidence=rootref,collection=B.pin(C/'COLLECTION.json'),keys=24144,states=collection['states'],samples=1152,native=119247,native_years=16,dates=4024,zero_overlap_old=True,global_qualification_deployed=False)
def metric(r):
 return dict(accepted_keys=24144,planned_keys=24144,percent=100.0,coverage_meaning='CHNR119247_DELTA_COMPONENT_KEYS_ONLY_NOT_WHOLE_BUCKET_OR_USABLE_FACTOR',accepted_native_years=16,planned_native_years=16,native=119247,scoring_dates=4024,source_definitions=6,output_components=6,states=r['states'],independent_sample_cases=1152,all_keys_independent_arithmetic=False,accepted_usable_factor_definitions=0,strict_historical_PIT=False,efficacy_authorized=False,global_qualification_deployed=False,base_axis_unmodified=True,base_planned_keys=61582770,derived_combined_planned_keys=61606914,accepted_task=r,effects=False)
def changes(ctl,state,records):
 assert len(records)<=1;raw=state['raw'];progress=json.loads(raw[L.PROGRESS]);events=[json.loads(x)for x in raw[L.EVENTS].splitlines()];prior=[x for x in events if x.get('event')==EVENT];assert len(prior)<=1 and progress[BASE_AXIS]['planned_keys']==61582770;existing=progress.get(AXIS);assert bool(prior)==(existing is not None)
 if prior:
  assert prior[0]['task']==TASK and existing==metric(prior[0]['record'])
  if records:assert records[0]==prior[0]['record']
  return [],{}
 if not records:return [],{}
 r=records[0];assert r['task']==TASK and r['keys']==24144 and r['samples']==1152 and r['native_years']==16 and r['native']==119247 and r['zero_overlap_old']is True and r['global_qualification_deployed']is False and r['states']=={'FINITE':22142,'SOURCE_NULL':2002}and r['evidence']==B.pin(G/'other6_CHNR_execution_v3/ROOT_ALL16_DELTA_ACCEPTANCE.json')and r['collection']==B.pin(C/'COLLECTION.json')
 assert not any(x.get('task')==TASK or x.get('task_id')==TASK or TASK in x.get('slots',[])for x in events);progress[AXIS]=metric(r);event=dict(event=EVENT,at=L.now(),task=TASK,slots=[TASK],record=r,keys=24144,samples=1152,native_years=16,not_bucket_years=True,effects=False)
 after=raw|{L.PROGRESS:L.wire(progress),L.EVENTS:raw[L.EVENTS]+(json.dumps(event,sort_keys=True,ensure_ascii=False)+'\n').encode()};assert after[L.INDEX]==raw[L.INDEX]and after[L.EVENTS].startswith(raw[L.EVENTS])
 old=json.loads(raw[L.PROGRESS]);other=json.loads(after[L.PROGRESS]);other.pop(AXIS);assert L.wire(old)==L.wire(other)and all(len(v)<=16<<20 for v in after.values());return [TASK],after
post_for_controller=FunctionType(O.post_for_controller.__code__,O.post_for_controller.__globals__|dict(S=S,L=L,AXIS=AXIS,collect=collect,changes=changes))
def plan():
 record=collect()
 if record is None:return dict(waiting_root_binding=True,official_write=False)
 before=S.snapshot(S.CTL);added,after=changes(S.CTL,before,[record]);assert not added or changes(S.CTL,{'raw':after},[record])==([],{})
 base=json.loads(before['raw'][L.PROGRESS])[BASE_AXIS];return dict(eligible=added,official_write=False,base_axis_untouched=True,derived_combined_accepted_keys=base['accepted_keys']+24144,derived_combined_planned_keys=61606914,derived_only_not_persisted_to_base=True,derived_metric_status='PROJECTED_IF_CANDIDATE_POSTS_NOT_CURRENT_LEDGER')
if __name__=='__main__':assert sys.argv[1:]==['plan'];print(json.dumps(plan()))
